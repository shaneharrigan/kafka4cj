package kafka4cj.network

import std.net.*
import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.protocol.messages.*

func poolMetadata(server: TcpServerSocket, endpointPort: UInt16, partitionCount: Int64): Unit {
    try (peer = server.accept(timeout: Duration.second * 5)) {
        peer.readTimeout = Duration.second * 5
        let (api, _) = readRequest(peer)
        peer.write(responseFrame(api.correlationId, ApiVersionsResponse(0, [ApiVersion(3, 0, 12)]).encode(3), 0))
        let (request, _) = readRequest(peer)
        let partitions = Array<PartitionMetadata>(partitionCount, {i => PartitionMetadata(0, Int32(i), 1, 0, [1], [1])})
        let result = MetadataResponse([BrokerMetadata(1, "127.0.0.1", Int32(endpointPort))], Some("test"), 1,
            [TopicMetadata(0, Some("t"), partitions)])
        peer.write(responseFrame(request.correlationId, result.encode(12), 1))
    }
}

@Test
class PoolTests {
    @TestCase
    func refreshSurvivesBootstrapLoss(): Unit {
        try (bootstrap = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0)), discovered = TcpServerSocket(
            bindAt: IPSocketAddress("127.0.0.1", 0))) {
            bootstrap.bind()
            discovered.bind()
            let port = (bootstrap.localAddress as IPSocketAddress).getOrThrow().port
            let discoveredPort = (discovered.localAddress as IPSocketAddress).getOrThrow().port
            let initial = spawn {
                poolMetadata(bootstrap, discoveredPort, 1)
                bootstrap.close()
            }
            let pool = BrokerPool([("127.0.0.1", port)], timeout: Duration.second)
            try {
                pool.refresh()
                initial.get()
                let fallback = spawn {
                    poolMetadata(discovered, discoveredPort, 2)
                }
                @Expect(pool.refresh().topics[0].partitions.size, 2)
                fallback.get()
            } finally {
                pool.close()
            }
        }
    }

    @TestCase
    func expiresMetadataAndRetiresChangedEndpoints(): Unit {
        try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0)), oldEndpoint = TcpServerSocket(
            bindAt: IPSocketAddress("127.0.0.1", 0)), newEndpoint = TcpServerSocket(
            bindAt: IPSocketAddress("127.0.0.1", 0))) {
            server.bind()
            oldEndpoint.bind()
            newEndpoint.bind()
            let port = (server.localAddress as IPSocketAddress).getOrThrow().port
            let oldPort = (oldEndpoint.localAddress as IPSocketAddress).getOrThrow().port
            let newPort = (newEndpoint.localAddress as IPSocketAddress).getOrThrow().port
            let broker = spawn {
                poolMetadata(server, oldPort, 1)
                poolMetadata(server, newPort, 2)
            }
            let pool = BrokerPool([("127.0.0.1", port)], metadataMaxAgeMs: 20)
            try {
                pool.refresh()
                let old = pool.broker(1)
                try (oldPeer = oldEndpoint.accept(timeout: Duration.second * 5)) {
                    sleep(Duration.millisecond * 30)
                    @Expect(pool.topic("t").partitions.size, 2)
                    @Expect(old.isClosed)
                    let current = pool.broker(1)
                    try (newPeer = newEndpoint.accept(timeout: Duration.second * 5)) {
                        @Expect(!current.isClosed)
                    }
                }
            } finally {
                pool.close()
            }
            broker.get()
        }
    }
}
