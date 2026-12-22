package kafka4cj.security.tls

import std.net.*
import std.unittest.*
import std.unittest.testmacro.*

func testExact(peer: TcpSocket, count: Int64): Array<Byte> {
    let data = Array<Byte>(count, repeat: 0)
    var offset: Int64 = 0
    while (offset < count) {
        let n = peer.read(data[offset..])
        requireTls(n > 0, "Test connection closed")
        offset += n
    }
    return data
}

func rejectsServerFlight(flight: Array<Byte>, reason: String): Unit {
    try (server = TcpServerSocket(bindAt: IPSocketAddress("127.0.0.1", 0))) {
        server.bind()
        let port = (server.localAddress as IPSocketAddress).getOrThrow().port
        let worker = spawn {
            try (peer = server.accept(timeout: Duration.second * 5)) {
                peer.readTimeout = Duration.second * 5
                let header = testExact(peer, 5)
                testExact(peer, Int64(header[3]) * 256 + Int64(header[4]))
                peer.write(flight)
            }
        }
        var rejected = false
        try {
            TlsSocket("127.0.0.1", port, TlsConfig(Array<Byte>(32, repeat: 0), entropy: {n => Array<Byte>(n, repeat: 1)}))
        } catch (e: TlsException) {
            rejected = e.message == reason
        }
        @Expect(rejected)
        worker.get()
    }
}

@Test
class TlsFramingTests {
    @TestCase
    func rejectsMalformedServerFlights(): Unit {
        rejectsServerFlight([22, 3, 3, 0x40, 1], "TLS record overflow")
        rejectsServerFlight([22, 3, 1, 0, 0], "Invalid TLS record header")
        rejectsServerFlight([20, 3, 3, 0, 1, 1], "Expected TLS handshake record")
        rejectsServerFlight([22, 3, 3, 0, 4, 11, 0, 0, 0], "Unexpected or oversized TLS handshake message")
        rejectsServerFlight([22, 3, 3, 0, 4, 2, 0x08, 0, 1], "Unexpected or oversized TLS handshake message")
        let base = joined([[3, 3], Array<Byte>(32, repeat: 0), [0, 0, 0x9c, 0]])
        let duplicate = handshakeMessage(2, joined([base, vector(joined([extension(23, []), extension(23, [])]), 2)]))
        rejectsServerFlight(joined([[22, 3, 3], vector(duplicate, 2)]), "Duplicate TLS extension")
        let absent = handshakeMessage(2, joined([base, [0, 0]]))
        rejectsServerFlight(joined([[22, 3, 3], vector(absent, 2)]), "EMS and secure renegotiation are required")
        let wrongSuite = handshakeMessage(2, joined([[3, 3], Array<Byte>(32, repeat: 0), [0, 0, 0x2f, 0, 0, 0]]))
        rejectsServerFlight(joined([[22, 3, 3], vector(wrongSuite, 2)]), "Unsupported TLS cipher or compression")
    }
}
