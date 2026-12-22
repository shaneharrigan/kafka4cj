package kafka4cj.security.tls

import std.env.*
import std.fs.*
import std.unittest.*
import std.unittest.testmacro.*

class FixtureEntropy {
    let data: Array<Byte>
    var offset: Int64 = 0
    init(data: Array<Byte>) {
        this.data = data
    }
    func next(size: Int64): Array<Byte> {
        requireTls(size <= data.size - offset, "Test entropy exhausted")
        let bytes = data[offset..offset + size].clone()
        offset += size
        return bytes
    }
}

@Test
class TlsInteropTests {
    @TestCase
    @Configure[skip: getVariable("KAFKA4CJ_TLS_INTEROP").isNone()]
    func realTlsServer(): Unit {
        let directory = getVariable("KAFKA4CJ_TLS_INTEROP").getOrThrow()
        let entropy = FixtureEntropy(File.readFrom(directory + "\\entropy.bin"))
        let pin = sha256(File.readFrom(directory + "\\cert.der"))
        let config = TlsConfig(pin, entropy: {n => entropy.next(n)}, serverName: "localhost")
        let ports = Cursor(File.readFrom(directory + "\\ports.bin"))
        let good = UInt16(ports.number(2))
        let badPinPort = UInt16(ports.number(2))
        let corruptPort = UInt16(ports.number(2))
        let wrongFinishedPort = UInt16(ports.number(2))
        let truncationPort = UInt16(ports.number(2))
        let tls13Port = UInt16(ports.number(2))
        let socket = TlsSocket("127.0.0.1", good, config)
        try {
            let expected = Array<Byte>(70000, {i => UInt8(i % 251)})
            socket.write(expected)
            let received = Array<Byte>(expected.size, repeat: 0)
            var offset: Int64 = 0
            while (offset < received.size) {
                let n = socket.read(received[offset..min(received.size, offset + 997)])
                requireTls(n > 0, "Early TLS EOF in interoperability test")
                offset += n
            }
            @Expect(equalBytes(received,expected))
            @Expect(socket.read(Array<Byte>(1,repeat: 0)) == 0)
        } finally {
            socket.close()
        }
        let badPin = pin.clone()
        badPin[0] = badPin[0] ^ 1
        mustReject(
            {
                =>
                    TlsSocket("127.0.0.1", badPinPort, TlsConfig(badPin, entropy: {n => entropy.next(n)}));
                    ()
            }
        )
        mustReject(
            {
                =>
                TlsSocket("127.0.0.1", corruptPort, config);
                ()
            }
        )
        var finishedRejected = false
        try {
            TlsSocket("127.0.0.1", wrongFinishedPort, config)
        } catch (e: TlsException) {
            finishedRejected = e.message == "TLS Finished verification failed"
        }
        @Expect(finishedRejected)
        let truncated = TlsSocket("127.0.0.1", truncationPort, config)
        try {
            var failed = false
            try {
                truncated.read(Array<Byte>(1, repeat: 0))
            } catch (_: Exception) {
                failed = true
            }
            @Expect(failed)
        } finally {
            truncated.close()
        }
        var rejected = false
        try {
            TlsSocket("127.0.0.1", tls13Port, config)
        } catch (_: Exception) {
            rejected = true
        }
        @Expect(rejected)
    }
}
