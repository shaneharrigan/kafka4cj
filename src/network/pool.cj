package kafka4cj.network

import std.collection.*
import std.sync.*
import std.time.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.messages.*
import kafka4cj.security.sasl.SaslConfig
import kafka4cj.security.tls.TlsConfig

public class BrokerPool {
    private let hosts: Array<(String, UInt16)>
    private let clientId: String
    private let timeout: Duration
    private let sasl: Option<SaslConfig>
    private let tls: Option<TlsConfig>
    private let transport: Option<TransportProvider>
    private let allowExperimentalTls: Bool
    private let metadataMaxAge: Duration
    private let maxFrameBytes: Int64
    private let maxInFlight: Int64
    private let mutex = Mutex()
    private let refreshing = Mutex()
    private let connections = HashMap<Int32, BrokerConnection>()
    private var cache: Option<MetadataResponse> = None
    private var versions: Option<ApiVersionsResponse> = None
    private var closed = false
    private var refreshedAt = MonoTime.now()

    public init(hosts: Array<(String, UInt16)>, clientId!: String = "kafka4cj",
        timeout!: Duration = Duration.second * 30, sasl!: Option<SaslConfig> = None, tls!: Option<TlsConfig> = None,
        transport!: Option<TransportProvider> = None, allowExperimentalTls!: Bool = false,
        metadataMaxAgeMs!: Int64 = 300000, maxFrameBytes!: Int64 = 104857600, maxInFlight!: Int64 = 1024) {
        if (hosts.isEmpty() || metadataMaxAgeMs < 1) {
            throw KafkaProtocolError("Invalid broker pool configuration")
        }
        this.hosts = hosts.clone()
        this.clientId = clientId
        this.timeout = timeout
        this.sasl = sasl
        this.tls = tls
        this.transport = transport
        this.allowExperimentalTls = allowExperimentalTls
        this.metadataMaxAge = Duration.millisecond * metadataMaxAgeMs
        this.maxFrameBytes = maxFrameBytes
        this.maxInFlight = maxInFlight
    }
    public func refresh(): MetadataResponse {
        synchronized(refreshing) {
            return refreshInternal()
        }
    }
    private func refreshInternal(): MetadataResponse {
        let candidates = ArrayList<(String, UInt16)>()
        for (host in hosts) {
            candidates.add(host)
        }
        synchronized(mutex) {
            if (closed) {
                throw KafkaProtocolError("Broker pool closed")
            }
            if (let Some(metadata) <- cache) {
                for (broker in metadata.brokers) {
                    if (broker.port < 1 || broker.port > 65535) {
                        continue
                    }
                    var duplicate = false
                    for ((host, port) in candidates) {
                        if (host == broker.host && Int32(port) == broker.port) {
                            duplicate = true
                            break
                        }
                    }
                    if (!duplicate) {
                        candidates.add((broker.host, UInt16(broker.port)))
                    }
                }
            }
        }
        var reason = "No bootstrap servers"
        for ((host, port) in candidates) {
            try {
                let connection = BrokerConnection(host, port, clientId: Some(clientId), timeout: timeout, sasl: sasl,
                    tls: tls, transport: transport, allowExperimentalTls: allowExperimentalTls,
                    maxFrameBytes: maxFrameBytes, maxInFlight: maxInFlight)
                try {
                    let supported = connection.apiVersions()
                    let result = connection.metadata(supported)
                    updateMetadata(result, supported)
                    return result
                } finally {
                    connection.close()
                }
            } catch (e: Exception) {
                reason = e.message
            }
        }
        throw KafkaProtocolError("Metadata refresh failed: ${reason}")
    }
    private func updateMetadata(result: MetadataResponse, supported: ApiVersionsResponse): Unit {
        let retired = ArrayList<BrokerConnection>()
        synchronized(mutex) {
            if (closed) {
                throw KafkaProtocolError("Broker pool closed")
            }
            let stale = ArrayList<Int32>()
            if (let Some(previous) <- cache) {
                for ((id, connection) in connections) {
                    var unchanged = false
                    for (oldBroker in previous.brokers) {
                        if (oldBroker.nodeId != id) {
                            continue
                        }
                        for (newBroker in result.brokers) {
                            if (newBroker.nodeId == id && newBroker.host == oldBroker.host && newBroker.port == oldBroker
                                .port) {
                                unchanged = true
                            }
                        }
                    }
                    if (!unchanged) {
                        stale.add(id)
                        retired.add(connection)
                    }
                }
            }
            for (id in stale) {
                connections.remove(id)
            }
            cache = Some(result)
            versions = Some(supported)
            refreshedAt = MonoTime.now()
        }
        for (connection in retired) {
            connection.close()
        }
    }
    public func apiVersion(key: Int16, minimum: Int16, maximum: Int16): Int16 {
        synchronized(mutex) {
            if (let Some(v) <- versions) {
                return v.negotiate(key, minimum, maximum)
            }
        }
        refresh()
        synchronized(mutex) {
            return versions.getOrThrow().negotiate(key, minimum, maximum)
        }
    }
    public func topic(name: String): TopicMetadata {
        refreshExpired()
        for (attempt in 0..2) {
            synchronized(mutex) {
                if (closed) {
                    throw KafkaProtocolError("Broker pool closed")
                }
                if (let Some(metadata) <- cache) {
                    for (topic in metadata.topics) {
                        if (topic.name == Some(name)) {
                            if (topic.errorCode != 0) {
                                throw KafkaProtocolError("Topic metadata failed", code: topic.errorCode)
                            }
                            return topic
                        }
                    }
                }
            }
            if (attempt == 0) {
                refresh()
            }
        }
        throw KafkaProtocolError("Unknown topic ${name}", code: 3)
    }
    private func refreshExpired(): Unit {
        synchronized(refreshing) {
            var stale = false
            let now = MonoTime.now()
            synchronized(mutex) {
                if (closed) {
                    throw KafkaProtocolError("Broker pool closed")
                }
                stale = cache.isNone() || now - refreshedAt >= metadataMaxAge
            }
            if (stale) {
                refreshInternal()
            }
        }
    }
    public func broker(id: Int32): BrokerConnection {
        synchronized(mutex) {
            if (closed) {
                throw KafkaProtocolError("Broker pool closed")
            }
            if (let Some(existing) <- connections.get(id)) {
                if (!existing.isClosed) {
                    return existing
                }
                existing.close()
                connections.remove(id)
            }
            if (let Some(metadata) <- cache) {
                for (broker in metadata.brokers) {
                    if (broker.nodeId == id) {
                        return connect(id, broker.host, broker.port)
                    }
                }
            }
        }
        throw KafkaProtocolError("Unknown broker ${id}")
    }
    public func endpoint(id: Int32, host: String, port: Int32): BrokerConnection {
        synchronized(mutex) {
            if (closed) {
                throw KafkaProtocolError("Broker pool closed")
            }
            if (let Some(existing) <- connections.get(id)) {
                if (!existing.isClosed) {
                    return existing
                }
                existing.close()
                connections.remove(id)
            }
            return connect(id, host, port)
        }
    }
    private func connect(id: Int32, host: String, port: Int32): BrokerConnection {
        if (port < 1 || port > 65535) {
            throw KafkaProtocolError("Invalid broker port")
        }
        let connection = BrokerConnection(host, UInt16(port), clientId: Some(clientId), timeout: timeout, sasl: sasl,
            tls: tls, transport: transport, allowExperimentalTls: allowExperimentalTls, maxFrameBytes: maxFrameBytes,
            maxInFlight: maxInFlight)
        connections.add(id, connection)
        return connection
    }
    public func leader(topic: String, partition: Int32): BrokerConnection {
        for (p in this.topic(topic).partitions) {
            if (p.partitionIndex == partition) {
                if (p.errorCode != 0) {
                    throw KafkaProtocolError("Partition metadata failed", code: p.errorCode)
                }
                return broker(p.leaderId)
            }
        }
        throw KafkaProtocolError("Unknown partition", code: 3)
    }
    public func close(): Unit {
        let all = ArrayList<BrokerConnection>()
        synchronized(mutex) {
            closed = true
            for ((_, connection) in connections) {
                all.add(connection)
            }
            connections.clear()
        }
        for (connection in all) {
            connection.close()
        }
    }
}
