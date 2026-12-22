package kafka4cj.network

import std.collection.*
import std.sync.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*
import kafka4cj.protocol.messages.*
import kafka4cj.security.sasl.*
import kafka4cj.security.tls.TlsConfig

private func lockedCondition(mutex: Mutex): Condition {
    synchronized(mutex) {
        return mutex.condition()
    }
}

class PendingResponse {
    let headerVersion: Int16
    var body: Option<Array<Byte>> = None

    init(headerVersion: Int16) {
        this.headerVersion = headerVersion
    }
}

public class BrokerConnection {
    private let socket: BrokerTransport
    private let secureChannel: Bool
    private let state = Mutex()
    private let changed: Condition
    private let writer = Mutex()
    private let pending = HashMap<Int32, PendingResponse>()
    private let timeout: Duration
    private let maxFrameBytes: Int64
    private let maxInFlight: Int64
    private let clientId: Option<String>
    private var nextCorrelationId: Int32 = 0
    private var failure: Option<String> = None
    private var reader: Option<Future<Unit>> = None

    public init(host: String, port: UInt16, clientId!: Option<String> = Some("kafka4cj"),
        timeout!: Duration = Duration.second * 10, maxFrameBytes!: Int64 = 104857600, maxInFlight!: Int64 = 1024,
        sasl!: Option<SaslConfig> = None, tls!: Option<TlsConfig> = None, transport!: Option<TransportProvider> = None,
        allowExperimentalTls!: Bool = false) {
        if (timeout <= Duration.Zero || maxFrameBytes < 4 || maxFrameBytes > 2147483647 || maxInFlight < 1) {
            throw KafkaProtocolError("Invalid connection limits")
        }
        if (tls.isSome() && transport.isSome()) {
            throw KafkaProtocolError("Choose either a transport provider or experimental TLS")
        }
        if (tls.isSome() && !allowExperimentalTls) {
            throw KafkaProtocolError("Bundled TLS is experimental; use a maintained TLS transport provider")
        }
        this.timeout = timeout
        this.maxFrameBytes = maxFrameBytes
        this.maxInFlight = maxInFlight
        this.clientId = clientId
        changed = lockedCondition(state)
        var secure = tls.isSome()
        if (let Some(provider) <- transport) {
            secure = provider.secure
        }
        secureChannel = secure
        socket = openTransport(host, port, timeout, tls, transport)
        reader = Some(spawn {receiveLoop()})
        if (let Some(authentication) <- sasl) {
            try {
                authenticate(authentication)
            } catch (e: Exception) {
                close();
                throw e
            }
        }
    }

    private func authenticate(config: SaslConfig): Unit {
        let mechanisms = decodeSaslHandshake(
            request(17, 1, encodeSaslHandshake(config.mechanism), requestHeaderVersion: 1, responseHeaderVersion: 0))
        var supported = false
        for (mechanism in mechanisms) {
            if (mechanism == config.mechanism) {
                supported = true
            }
        }
        if (!supported) {
            throw KafkaProtocolError("Broker does not support requested SASL mechanism", code: 33)
        }
        performSasl(config, {
            data => decodeSaslAuthenticate(
                request(36, 1, encodeSaslAuthenticate(data), requestHeaderVersion: 1, responseHeaderVersion: 0))
        }, secureChannel: secureChannel)
    }

    public func request(apiKey: Int16, apiVersion: Int16, body: Array<Byte>, requestHeaderVersion!: Int16,
        responseHeaderVersion!: Int16): Array<Byte> {
        checkVersion(requestHeaderVersion, 0, 2)
        checkVersion(responseHeaderVersion, 0, 1)
        let response = PendingResponse(responseHeaderVersion)
        var id: Int32 = 0
        synchronized(writer) {
            let e = ByteEncoder()
            synchronized(state) {
                if (let Some(reason) <- failure) {
                    throw KafkaProtocolError(reason)
                }
                if (pending.size >= maxInFlight) {
                    throw KafkaProtocolError("Too many in-flight requests")
                }
                while (pending.contains(nextCorrelationId)) {
                    advanceCorrelationId()
                }
                id = nextCorrelationId
                advanceCorrelationId()
                RequestHeader(apiKey, apiVersion, id, clientId: clientId).encode(e, requestHeaderVersion)
                if (body.size > maxFrameBytes - e.size) {
                    throw KafkaProtocolError("Request frame too large")
                }
                e.raw(body)
                pending.add(id, response)
            }
            let payload = e.toArray()
            let frame = ByteEncoder()
            frame.int32(Int32(payload.size))
            frame.raw(payload)
            try {
                socket.write(frame.toArray())
            } catch (e: Exception) {
                fail("Broker write failed: ${e.message}")
            }
        }
        var timedOut = false
        synchronized(state) {
            try {
                let ready = changed.waitUntil({=> response.body.isSome() || failure.isSome()}, timeout: timeout)
                if (!ready) {
                    timedOut = true
                    if (failure.isNone()) {
                        failure = Some("Broker request timed out")
                    }
                    changed.notifyAll()
                } else {
                    if (let Some(data) <- response.body) {
                        return data
                    }
                    throw KafkaProtocolError(failure.getOrThrow())
                }
            } finally {
                pending.remove(id)
            }
        }
        if (timedOut) {
            // A late response cannot be safely matched after retiring this ID.
            fail("Broker request timed out")
        }
        throw KafkaProtocolError("Broker request timed out")
    }

    public func apiVersions(): ApiVersionsResponse {
        let body = request(18, 3, ApiVersionsRequest().encode(3), requestHeaderVersion: 2, responseHeaderVersion: 0)
        // An unsupported ApiVersions version is answered using the v0 body schema.
        if (ByteDecoder(body).int16() == 35) {
            let fallback = request(18, 0, ApiVersionsRequest().encode(0), requestHeaderVersion: 1,
                responseHeaderVersion: 0)
            return ApiVersionsResponse.decode(fallback, 0)
        }
        return ApiVersionsResponse.decode(body, 3)
    }

    public prop isClosed: Bool {
        get() {
            synchronized(state) {
                return failure.isSome()
            }
        }
    }

    public func sendWithoutResponse(apiKey: Int16, apiVersion: Int16, body: Array<Byte>,
        requestHeaderVersion!: Int16 = 1): Unit {
        synchronized(writer) {
            let e = ByteEncoder()
            synchronized(state) {
                if (let Some(reason) <- failure) {
                    throw KafkaProtocolError(reason)
                }
                let id = nextCorrelationId
                advanceCorrelationId()
                RequestHeader(apiKey, apiVersion, id, clientId: clientId).encode(e, requestHeaderVersion)
            }
            if (body.size > maxFrameBytes - e.size) {
                throw KafkaProtocolError("Request frame too large")
            }
            e.raw(body)
            let payload = e.toArray()
            if (payload.size > maxFrameBytes) {
                throw KafkaProtocolError("Request frame too large")
            }
            let frame = ByteEncoder()
            frame.int32(Int32(payload.size))
            frame.raw(payload)
            try {
                socket.write(frame.toArray())
            } catch (e: Exception) {
                fail("Broker write failed: ${e.message}")
                throw KafkaProtocolError("Broker write failed: ${e.message}")
            }
        }
    }
    public func metadata(versions: ApiVersionsResponse, request!: MetadataRequest = MetadataRequest()): MetadataResponse {
        let version = versions.negotiate(3, 9, 12)
        let body = this.request(3, version, request.encode(version), requestHeaderVersion: 2, responseHeaderVersion: 1)
        return MetadataResponse.decode(body, version)
    }

    public func close(): Unit {
        fail("Broker connection closed")
        if (let Some(task) <- reader) {
            task.get()
        }
    }

    private func advanceCorrelationId(): Unit {
        nextCorrelationId = if (nextCorrelationId == 2147483647) {
            0
        } else {
            nextCorrelationId + 1
        }
    }

    private func readExactly(size: Int64): Array<Byte> {
        let data = Array<Byte>(size, repeat: 0)
        var received: Int64 = 0
        while (received < size) {
            let count = socket.read(data[received..size])
            if (count == 0) {
                throw KafkaProtocolError("Broker closed a truncated frame")
            }
            received += count
        }
        return data
    }

    private func receiveLoop(): Unit {
        try {
            while (true) {
                let size = Int64(ByteDecoder(readExactly(4)).int32())
                if (size < 4 || size > maxFrameBytes) {
                    throw KafkaProtocolError("Invalid response frame length")
                }
                let d = ByteDecoder(readExactly(size))
                let id = d.int32()
                dispatch(id, d)
            }
        } catch (e: Exception) {
            fail("Broker receive failed: ${e.message}")
        }
    }

    private func dispatch(id: Int32, d: ByteDecoder): Unit {
        synchronized(state) {
            if (failure.isSome()) {
                return
            }
            if (let Some(waiter) <- pending.get(id)) {
                if (waiter.body.isSome()) {
                    throw KafkaProtocolError("Duplicate correlation ID")
                }
                if (waiter.headerVersion == 1) {
                    d.taggedFields()
                }
                waiter.body = Some(d.raw(d.remaining))
                changed.notifyAll()
            } else {
                throw KafkaProtocolError("Unknown response correlation ID ${id}")
            }
        }
    }

    private func fail(reason: String): Unit {
        synchronized(state) {
            if (failure.isNone()) {
                failure = Some(reason)
            }
            changed.notifyAll()
        }
        socket.close()
    }
}
