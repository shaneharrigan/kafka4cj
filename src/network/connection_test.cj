package kafka4cj.network

import std.net.*
import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*
import kafka4cj.protocol.messages.*

func readFully(socket: TcpSocket, size: Int64): Array<Byte> {
    let data = Array<Byte>(size, repeat: 0)
    var offset: Int64 = 0
    while (offset < size) {
        let count = socket.read(data[offset..size])
        if (count == 0) {
            throw Exception("Unexpected test peer EOF")
        }
        offset += count
    }
    return data
}

func readRequest(socket: TcpSocket, headerVersion!: Int16 = 2): (RequestHeader, Array<Byte>) {
    let size = Int64(ByteDecoder(readFully(socket, 4)).int32())
    let d = ByteDecoder(readFully(socket, size))
    let header = RequestHeader.decode(d, headerVersion)
    return (header, d.raw(d.remaining))
}

func responseFrame(id: Int32, body: Array<Byte>, headerVersion: Int16): Array<Byte> {
    let e = ByteEncoder()
    ResponseHeader(id).encode(e, headerVersion)
    e.raw(body)
    let frame = ByteEncoder()
    frame.int32(Int32(e.toArray().size))
    frame.raw(e.toArray())
    return frame.toArray()
}

@Test
class ConnectionTests {
    @TestCase
    func fragmentedOutOfOrderResponses(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (first, firstBody) = readRequest(peer)
                    let (second, secondBody) = readRequest(peer)
                    for (b in responseFrame(second.correlationId, secondBody, 1)) {
                        peer.write([b])
                    }
                    for (b in responseFrame(first.correlationId, firstBody, 1)) {
                        peer.write([b])
                    }
                }
            }
            let connection = BrokerConnection("127.0.0.1", port)
            try {
                let first = spawn {
                    connection.request(18, 3, [11], requestHeaderVersion: 2, responseHeaderVersion: 1)
                }
                let second = spawn {
                    connection.request(18, 3, [22], requestHeaderVersion: 2, responseHeaderVersion: 1)
                }
                @Expect(first.get(), [11u8])
                @Expect(second.get(), [22u8])
            } finally {
                connection.close()
            }
            broker.get()
        }
    }

    @TestCase
    func malformedFrameAndCorrelationFailures(): Unit {
        let frames: Array<Array<Byte>> = [
            [255, 255, 255, 255],
            [0, 0, 0, 3],
            [0, 0, 1, 0],
            [0, 0, 0, 8, 0, 0],
            [0, 0, 0, 4, 0, 0, 0, 99],
            [0, 0]
        ]
        for (frame in frames) {
            try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
                server.bind()
                let port = (server.localAddress as IPSocketAddress).getOrThrow().port
                let broker = spawn {
                    try (peer = server.accept(timeout: Duration.second * 5)) {
                        peer.readTimeout = Duration.second * 5
                        readRequest(peer)
                        peer.write(frame)
                    }
                }
                let connection = BrokerConnection("127.0.0.1", port, maxFrameBytes: 128)
                var failed = false
                try {
                    connection.request(18, 3, [], requestHeaderVersion: 2, responseHeaderVersion: 0)
                } catch (_: KafkaProtocolError) {
                    failed = true
                } finally {
                    connection.close()
                }
                @Expect(failed)
                broker.get()
            }
        }
    }

    @TestCase
    func requestTimeoutClosesConnection(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    readRequest(peer)
                    @Expect(peer.read(Array<Byte>(1, repeat: 0)), 0)
                }
            }
            let connection = BrokerConnection("127.0.0.1", port, timeout: Duration.millisecond * 200)
            var failed = false
            try {
                connection.request(18, 3, [], requestHeaderVersion: 2, responseHeaderVersion: 0)
            } catch (e: KafkaProtocolError) {
                failed = e.message.contains("timed out")
            } finally {
                connection.close()
            }
            @Expect(failed)
            broker.get()
        }
    }

    @TestCase
    func handshakeAndMetadata(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (versions, versionsBody) = readRequest(peer)
                    @Expect(versions.apiKey, 18)
                    @Expect(ApiVersionsRequest.decode(versionsBody, 3).softwareName, "kafka4cj")
                    let supported = ApiVersionsResponse(0, [ApiVersion(3, 0, 12), ApiVersion(18, 0, 3)])
                    peer.write(responseFrame(versions.correlationId, supported.encode(3), 0))
                    let (metadata, metadataBody) = readRequest(peer)
                    @Expect(metadata.apiVersion, 12)
                    @Expect(MetadataRequest.decode(metadataBody, 12).topics.isNone())
                    let result = MetadataResponse([BrokerMetadata(1, "localhost", 9092)], Some("test"), 1, [])
                    peer.write(responseFrame(metadata.correlationId, result.encode(12), 1))
                }
            }
            let connection = BrokerConnection("127.0.0.1", port)
            try {
                let versions = connection.apiVersions()
                let metadata = connection.metadata(versions)
                @Expect(metadata.brokers[0].nodeId, 1)
                @Expect(metadata.clusterId, Some("test"))
            } finally {
                connection.close()
            }
            broker.get()
        }
    }

    @TestCase
    func apiVersionsV0Fallback(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (first, _) = readRequest(peer)
                    peer.write(responseFrame(first.correlationId, [0, 35, 0, 0, 0, 0], 0))
                    let (fallback, body) = readRequest(peer, headerVersion: 1)
                    @Expect(fallback.apiVersion, 0)
                    @Expect(body.size, 0)
                    let supported = ApiVersionsResponse(0, [ApiVersion(3, 0, 9)])
                    peer.write(responseFrame(fallback.correlationId, supported.encode(0), 0))
                }
            }
            let connection = BrokerConnection("127.0.0.1", port)
            try {
                @Expect(connection.apiVersions().negotiate(3, 9, 12), 9)
            } finally {
                connection.close()
            }
            broker.get()
        }
    }

    @TestCase
    func closeFailsPendingRequests(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let accepted = spawn {
                let peer = server.accept(timeout: Duration.second * 5)
                peer.readTimeout = Duration.second * 5
                readRequest(peer)
                peer
            }
            let connection = BrokerConnection("127.0.0.1", port)
            let waiting = spawn {
                try {
                    connection.request(18, 3, [], requestHeaderVersion: 2, responseHeaderVersion: 0)
                } catch (_: KafkaProtocolError) {
                    return true
                }
                return false
            }
            let peer = accepted.get()
            try {
                connection.close()
                connection.close()
                @Expect(waiting.get())
            } finally {
                peer.close()
            }
        }
    }
}
