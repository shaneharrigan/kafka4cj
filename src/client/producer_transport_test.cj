package kafka4cj.client

import std.net.*
import std.sync.*
import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*
import kafka4cj.protocol.messages.*

func testRead(socket: TcpSocket, size: Int64): Array<Byte> {
    let data = Array<Byte>(size, repeat: 0)
    var offset: Int64 = 0
    while (offset < size) {
        let count = socket.read(data[offset..size])
        if (count == 0) {
            throw Exception("Unexpected peer EOF")
        }
        offset += count
    }
    return data
}

func testRequest(socket: TcpSocket, version: Int16): (RequestHeader, ByteDecoder) {
    let length = ByteDecoder(testRead(socket, 4)).int32()
    let d = ByteDecoder(testRead(socket, Int64(length)))
    return (RequestHeader.decode(d, version), d)
}

func testReply(socket: TcpSocket, id: Int32, body: Array<Byte>, version: Int16): Unit {
    let e = ByteEncoder()
    ResponseHeader(id).encode(e, version)
    e.raw(body)
    let frame = ByteEncoder()
    frame.int32(Int32(e.toArray().size))
    frame.raw(e.toArray())
    socket.write(frame.toArray())
}

func testBootstrap(server: TcpServerSocket, port: UInt16): Unit {
    try (peer = server.accept(timeout: Duration.second * 5)) {
        peer.readTimeout = Duration.second * 5
        let (api, _) = testRequest(peer, 2)
        testReply(peer, api.correlationId,
            ApiVersionsResponse(0, [ApiVersion(0, 0, 7), ApiVersion(1, 0, 11), ApiVersion(2, 0, 5), ApiVersion(3, 0, 12)])
                .encode(3), 0)
        let (metadata, _) = testRequest(peer, 2)
        let partition = PartitionMetadata(0, 0, 1, 0, [1], [1])
        let response = MetadataResponse([BrokerMetadata(1, "127.0.0.1", Int32(port))], Some("test"), 1,
            [TopicMetadata(0, Some("t"), [partition])])
        testReply(peer, metadata.correlationId, response.encode(12), 1)
    }
}

func testProduceReply(peer: TcpSocket, id: Int32, error: Int16): Unit {
    let e = ByteEncoder()
    e.int32(1)
    e.string("t")
    e.int32(1)
    e.int32(0)
    e.int16(error)
    e.int64(42)
    e.int64(-1)
    e.int64(0)
    e.int32(0)
    testReply(peer, id, e.toArray(), 0)
}

func setProducerFlag(mutex: Mutex, changed: Condition, flags: Array<Bool>, index: Int64): Unit {
    synchronized(mutex) {
        flags[index] = true
        changed.notifyAll()
    }
}

func waitProducerFlag(mutex: Mutex, changed: Condition, flags: Array<Bool>, index: Int64): Bool {
    synchronized(mutex) {
        return changed.waitUntil({=> flags[index]}, timeout: Duration.second * 5)
    }
}

@Test
class ProducerTransportTests {
    @TestCase
    func rejectedDeliveryPreservesBrokerErrorAndFencesNewSends(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (request, _) = testRequest(peer, 1)
                    testProduceReply(peer, request.correlationId, 29)
                    @Expect(peer.read(Array<Byte>(1, repeat: 0)), 0)
                }
            }
            let producer = KafkaProducer(ProducerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), acks: 1))
            try {
                let delivery = producer.send("t", Some("v".toArray()))
                var code: Int16 = 0
                try {
                    delivery.get()
                } catch (e: KafkaProtocolError) {
                    code = e.code
                }
                @Expect(code, 29)
                var fenced = false
                try {
                    producer.send("t", Some("next".toArray()))
                } catch (_: KafkaProtocolError) {
                    fenced = true
                }
                @Expect(fenced)
            } finally {
                try {
                    producer.close()
                } catch (_: KafkaProtocolError) {
                }
            }
            broker.get()
        }
    }

    @TestCase
    func byteBackpressureIncludesInflightRecords(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let mutex = Mutex()
            let changed = newCondition(mutex)
            let flags: Array<Bool> = [false, false]
            let broker = spawn {
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (first, _) = testRequest(peer, 1)
                    setProducerFlag(mutex, changed, flags, 0)
                    @Expect(waitProducerFlag(mutex, changed, flags, 1))
                    testProduceReply(peer, first.correlationId, 0)
                    let (second, _) = testRequest(peer, 1)
                    testProduceReply(peer, second.correlationId, 0)
                }
            }
            let producer = KafkaProducer(
                ProducerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), acks: 1, lingerMs: 0, batchSize: 100,
                    maxBufferedBytes: 130, maxRecordBytes: 100))
            try {
                let first = producer.send("t", Some("1".toArray()))
                @Expect(waitProducerFlag(mutex, changed, flags, 0))
                producer.send("t", Some("2".toArray()))
                var full = false
                try {
                    producer.send("t", Some("3".toArray()))
                } catch (e: Exception) {
                    full = e.message.contains("byte buffer full")
                }
                @Expect(full)
                var tooLarge = false
                try {
                    producer.send("t", Some(Array<Byte>(101, repeat: 1)))
                } catch (e: Exception) {
                    tooLarge = e.message.contains("maxRecordBytes")
                }
                @Expect(tooLarge)
                var timedOut = false
                try {
                    first.get(timeoutMs: 1)
                } catch (e: Exception) {
                    timedOut = e.message.contains("remains pending")
                }
                @Expect(timedOut)
            } finally {
                setProducerFlag(mutex, changed, flags, 1)
                producer.close()
            }
            broker.get()
        }
    }

    @TestCase
    func transientMetadataFailureDoesNotAbortRetries(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (first, _) = testRequest(peer, 1)
                    testProduceReply(peer, first.correlationId, 6)
                    try (failedRefresh = server.accept(timeout: Duration.second * 5)) {
                        failedRefresh.readTimeout = Duration.second * 5
                        testRequest(failedRefresh, 2)
                    }
                    let (retry, _) = testRequest(peer, 1)
                    testProduceReply(peer, retry.correlationId, 0)
                }
            }
            let producer = KafkaProducer(
                ProducerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), acks: 1, retries: 1, retryBackoffMs: 0))
            try {
                @Expect(producer.sendSync("t", Some("v".toArray())).offset, 42)
            } finally {
                producer.close()
            }
            broker.get()
        }
    }

    @TestCase
    func batchedLeaderRefreshRetry(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (first, body) = testRequest(peer, 1)
                    @Expect(first.apiKey, 0)
                    @Expect(body.nullableString(), None)
                    @Expect(body.int16(), 1)
                    body.int32()
                    @Expect(body.arrayLength(false), 1)
                    @Expect(body.string(), "t")
                    @Expect(body.arrayLength(false), 1)
                    @Expect(body.int32(), 0)
                    let records = RecordBatch.decode(body.bytes().getOrThrow()).records
                    @Expect(records.size, 3)
                    @Expect(records[0].value.getOrThrow(), [49u8])
                    body.finish()
                    testProduceReply(peer, first.correlationId, 6)
                    testBootstrap(server, port)
                    let (retry, _) = testRequest(peer, 1)
                    testProduceReply(peer, retry.correlationId, 0)
                }
            }
            let producer = KafkaProducer(
                ProducerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), acks: 1, lingerMs: 200,
                    retryBackoffMs: 0))
            let mutablePayload = "1".toArray()
            let first = producer.send("t", Some(mutablePayload))
            mutablePayload[0] = 57
            let second = producer.send("t", Some("2".toArray()))
            let third = producer.send("t", Some("3".toArray()))
            producer.close()
            @Expect(first.get().offset, 42)
            @Expect(second.get().offset, 43)
            @Expect(third.get().offset, 44)
            broker.get()
        }
    }

    @TestCase
    func acksZeroDoesNotAwaitResponse(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (_, body) = testRequest(peer, 1)
                    body.nullableString()
                    @Expect(body.int16(), 0)
                    @Expect(peer.read(Array<Byte>(1, repeat: 0)), 0)
                }
            }
            let producer = KafkaProducer(ProducerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), acks: 0))
            try {
                @Expect(producer.sendSync("t", Some("value".toArray())).offset, -1)
            } finally {
                producer.close()
            }
            broker.get()
        }
    }
}
