package kafka4cj.client

import std.net.*
import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*

@Test
class ConsumerTransportTests {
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
