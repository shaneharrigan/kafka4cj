package kafka4cj_stdx_tls

import std.unittest.*
import std.unittest.testmacro.*

@Test
class ConfigurationTests {
    @TestCase
    func secureNonceIsScramPrintable(): Unit {
        let nonce = secureScramNonce().toArray()
        @Expect(nonce.size == 44)
        for (byte in nonce) {
            @Expect(byte >= 0x21 && byte <= 0x7e && byte != 0x2c)
        }
    }

    @TestCase
    func rejectsEmptyTrustBundle(): Unit {
        var rejected = false
        try {
            stdxTlsProvider("")
        } catch (_: Exception) {
            rejected = true
        }
        @Expect(rejected)
    }

    @TestCase
    func rejectsMalformedTrustBundle(): Unit {
        var rejected = false
        try {
            stdxTlsProvider("-----BEGIN CERTIFICATE-----\ninvalid\n-----END CERTIFICATE-----")
        } catch (_: Exception) {
            rejected = true
        }
        @Expect(rejected)
    }
}
