package kafka4cj.client

import kafka4cj.KafkaProtocolError
import kafka4cj.security.sasl.SaslConfig
import kafka4cj.security.tls.TlsConfig
import kafka4cj.network.TransportProvider

public struct BrokerAddress {
    public let host: String
    public let port: UInt16
    public init(host: String, port: UInt16) {
        if (host.isEmpty() || host.contains("\u{0000}") || port == 0) {
            throw KafkaProtocolError("Invalid broker address")
        }
        this.host = host
        this.port = port
    }
}

public class ClientConfig {
    public let bootstrapServers: Array<BrokerAddress>
    public let clientId: String
    public let requestTimeoutMs: Int32
    public let sasl: Option<SaslConfig>
    public let tls: Option<TlsConfig>
    public let transport: Option<TransportProvider>
    public let allowExperimentalTls: Bool
    public let metadataMaxAgeMs: Int64
    public let maxFrameBytes: Int64
    public let maxInFlight: Int64
    public init(bootstrapServers: Array<BrokerAddress>, clientId!: String = "kafka4cj",
        requestTimeoutMs!: Int32 = 30000, sasl!: Option<SaslConfig> = None, tls!: Option<TlsConfig> = None,
        transport!: Option<TransportProvider> = None, allowExperimentalTls!: Bool = false,
        metadataMaxAgeMs!: Int64 = 300000, maxFrameBytes!: Int64 = 104857600, maxInFlight!: Int64 = 1024) {
        if (bootstrapServers.isEmpty() || requestTimeoutMs <= 0 || metadataMaxAgeMs < 1 || maxFrameBytes < 1024 ||
            maxFrameBytes > 2147483647 || maxInFlight < 1 || clientId.size > 32767) {
            throw KafkaProtocolError("Invalid client configuration")
        }
        if (tls.isSome() && (transport.isSome() || !allowExperimentalTls)) {
            throw KafkaProtocolError("Bundled TLS requires explicit experimental opt-in and no transport provider")
        }
        this.bootstrapServers = bootstrapServers.clone()
        this.clientId = clientId
        this.requestTimeoutMs = requestTimeoutMs
        this.sasl = sasl
        this.tls = tls
        this.transport = transport
        this.allowExperimentalTls = allowExperimentalTls
        this.metadataMaxAgeMs = metadataMaxAgeMs
        this.maxFrameBytes = maxFrameBytes
        this.maxInFlight = maxInFlight
    }
}

public class ProducerConfig {
    public let client: ClientConfig
    public let acks: Int16
    public let lingerMs: Int64
    public let batchSize: Int64
    public let retries: Int64
    public let retryBackoffMs: Int64
    public let maxBufferedRecords: Int64
    public let compression: Int16
    public let maxBufferedBytes: Int64
    public let maxRecordBytes: Int64
    public init(client: ClientConfig, acks!: Int16 = -1, lingerMs!: Int64 = 5, batchSize!: Int64 = 16384,
        retries!: Int64 = 3, retryBackoffMs!: Int64 = 100, maxBufferedRecords!: Int64 = 100000, compression!: Int16 = 0,
        maxBufferedBytes!: Int64 = 33554432, maxRecordBytes!: Int64 = 1048576) {
        if ((acks != -1 && acks != 0 && acks != 1) || lingerMs < 0 || batchSize < 1 || retries < 0 || retryBackoffMs < 0 ||
            maxBufferedRecords < 1 || maxBufferedBytes < 1 || maxRecordBytes < 1 || maxRecordBytes > maxBufferedBytes ||
            maxRecordBytes > client.maxFrameBytes - 1024 || batchSize > client.maxFrameBytes - 1024) {
            throw KafkaProtocolError("Invalid producer configuration")
        }
        this.client = client
        this.acks = acks
        this.lingerMs = lingerMs
        this.batchSize = batchSize
        this.retries = retries
        this.retryBackoffMs = retryBackoffMs
        this.maxBufferedRecords = maxBufferedRecords
        if (compression != 0 && compression != 1 && compression != 3 && compression != 4) {
            throw KafkaProtocolError("Unsupported compression codec")
        }
        this.compression = compression
        this.maxBufferedBytes = maxBufferedBytes
        this.maxRecordBytes = maxRecordBytes
    }
}

public class ConsumerConfig {
    public let client: ClientConfig
    public let groupId: Option<String>
    public let autoOffsetReset: String
    public let enableAutoCommit: Bool
    public let sessionTimeoutMs: Int32
    public let heartbeatIntervalMs: Int32
    public let rebalanceTimeoutMs: Int32
    public let maxPollRecords: Int64
    public let fetchMaxBytes: Int32
    public let maxPollIntervalMs: Int64
    public init(client: ClientConfig, groupId!: Option<String> = None, autoOffsetReset!: String = "earliest",
        enableAutoCommit!: Bool = false, sessionTimeoutMs!: Int32 = 10000, heartbeatIntervalMs!: Int32 = 3000,
        rebalanceTimeoutMs!: Int32 = 10000, maxPollRecords!: Int64 = 500, fetchMaxBytes!: Int32 = 1048576,
        maxPollIntervalMs!: Int64 = 300000) {
        if ((autoOffsetReset != "earliest" && autoOffsetReset != "latest") || heartbeatIntervalMs < 1 ||
            sessionTimeoutMs <= heartbeatIntervalMs || rebalanceTimeoutMs < 1 || maxPollRecords < 1 || fetchMaxBytes <
            1024 || client.requestTimeoutMs <= rebalanceTimeoutMs || Int64(fetchMaxBytes) > client.maxFrameBytes - 1024 ||
            maxPollIntervalMs <= Int64(client.requestTimeoutMs)) {
            throw KafkaProtocolError("Invalid consumer configuration")
        }
        if (let Some(group) <- groupId) {
            if (group.isEmpty() || group.size > 32767) {
                throw KafkaProtocolError("Invalid consumer group ID")
            }
        }
        this.client = client
        this.groupId = groupId
        this.autoOffsetReset = autoOffsetReset
        this.enableAutoCommit = enableAutoCommit
        this.sessionTimeoutMs = sessionTimeoutMs
        this.heartbeatIntervalMs = heartbeatIntervalMs
        this.rebalanceTimeoutMs = rebalanceTimeoutMs
        this.maxPollRecords = maxPollRecords
        this.fetchMaxBytes = fetchMaxBytes
        this.maxPollIntervalMs = maxPollIntervalMs
    }
}

public struct TopicPartition <: Hashable & Equatable<TopicPartition> {
    public let topic: String
    public let partition: Int32
    public init(topic: String, partition: Int32) {
        this.topic = topic
        this.partition = partition
    }
    public func hashCode(): Int64 {
        topic.hashCode() ^ Int64(partition)
    }
    public operator func ==(other: TopicPartition): Bool {
        topic == other.topic && partition == other.partition
    }
    public operator func !=(other: TopicPartition): Bool {
        !(this == other)
    }
}
