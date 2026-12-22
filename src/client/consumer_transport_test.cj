package kafka4cj.client

import std.net.*
import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*

func testCoordinatorReply(peer: TcpSocket, port: UInt16): Unit {
    let (request, _) = testRequest(peer, 1)
    @Expect(request.apiKey, 10)
    let e = ByteEncoder()
    e.int32(0)
    e.int16(0)
    e.nullableString(None)
    e.int32(1)
    e.string("127.0.0.1")
    e.int32(Int32(port))
    testReply(peer, request.correlationId, e.toArray(), 0)
}

func testJoinReply(peer: TcpSocket, error: Int16): Unit {
    let (request, _) = testRequest(peer, 1)
    @Expect(request.apiKey, 11)
    let e = ByteEncoder()
    e.int32(0)
    e.int16(error)
    e.int32(1)
    e.string("range")
    e.string("leader")
    e.string("member")
    e.int32(0)
    testReply(peer, request.correlationId, e.toArray(), 0)
}

@Test
class ConsumerTransportTests {
    @TestCase
    func coordinatorChangesDuringJoinAndSyncAreRetried(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    for (phase in 0..7) {
                        if (phase > 0) {
                            testBootstrap(server, port)
                        }
                        testCoordinatorReply(peer, port)
                        testJoinReply(peer, if (phase < 3) { Int16(14 + phase) } else { 0 })
                        if (phase >= 3) {
                            let (sync, _) = testRequest(peer, 1)
                            @Expect(sync.apiKey, 14)
                            let e = ByteEncoder()
                            e.int32(0)
                            e.int16(if (phase < 6) { Int16(11 + phase) } else { 0 })
                            e.bytes(Some(encodeAssignment([TopicPartition("t", 0)])))
                            testReply(peer, sync.correlationId, e.toArray(), 0)
                        }
                    }
                    let (leave, _) = testRequest(peer, 1)
                    @Expect(leave.apiKey, 13)
                    testReply(peer, leave.correlationId, [0, 0, 0, 0, 0, 0], 0)
                    @Expect(peer.read(Array<Byte>(1, repeat: 0)), 0)
                }
            }
            let consumer = KafkaConsumer(
                ConsumerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), groupId: Some("g"),
                    sessionTimeoutMs: 60000, heartbeatIntervalMs: 10000))
            try {
                consumer.subscribe(["t"])
                @Expect(consumer.ensureAssignment(), [TopicPartition("t", 0)])
                @Expect(consumer.generationId, 1)
            } finally {
                consumer.close()
            }
            broker.get()
        }
    }

    @TestCase
    func coordinatorRetriesRemainBounded(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    for (attempt in 0..20) {
                        if (attempt > 0) {
                            testBootstrap(server, port)
                        }
                        testCoordinatorReply(peer, port)
                        testJoinReply(peer, 16)
                    }
                    @Expect(peer.read(Array<Byte>(1, repeat: 0)), 0)
                }
            }
            let consumer = KafkaConsumer(
                ConsumerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), groupId: Some("g")))
            try {
                consumer.subscribe(["t"])
                var rejected = false
                try {
                    consumer.ensureAssignment()
                } catch (e: KafkaProtocolError) {
                    rejected = e.message.contains("did not stabilize")
                }
                @Expect(rejected)
            } finally {
                consumer.close()
            }
            broker.get()
        }
    }

    @TestCase
    func incompleteCommitResponseIsNotSuccessful(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                testBootstrap(server, port)
                testBootstrap(server, port)
                try (peer = server.accept(timeout: Duration.second * 5)) {
                    peer.readTimeout = Duration.second * 5
                    let (discovery, _) = testRequest(peer, 1)
                    @Expect(discovery.apiKey, 10)
                    let coordinator = ByteEncoder()
                    coordinator.int32(0)
                    coordinator.int16(0)
                    coordinator.nullableString(None)
                    coordinator.int32(1)
                    coordinator.string("127.0.0.1")
                    coordinator.int32(Int32(port))
                    testReply(peer, discovery.correlationId, coordinator.toArray(), 0)
                    let (commit, _) = testRequest(peer, 1)
                    @Expect(commit.apiKey, 8)
                    testReply(peer, commit.correlationId, [0, 0, 0, 0, 0, 0, 0, 0], 0)
                    @Expect(peer.read(Array<Byte>(1, repeat: 0)), 0)
                }
            }
            let consumer = KafkaConsumer(
                ConsumerConfig(ClientConfig([BrokerAddress("127.0.0.1", port)]), groupId: Some("g")))
            try {
                let target = TopicPartition("t", 0)
                consumer.assign([target])
                consumer.seek(target, 42)
                var rejected = false
                try {
                    consumer.commit()
                } catch (e: KafkaProtocolError) {
                    rejected = e.message.contains("Incomplete OffsetCommit response")
                }
                @Expect(rejected)
            } finally {
                consumer.close()
            }
            broker.get()
        }
    }
}
