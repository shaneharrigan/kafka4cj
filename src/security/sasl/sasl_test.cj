package kafka4cj.security.sasl

import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError

@Test
class SaslTests {
    @TestCase
    func hashAndHmacVectors(): Unit {
        @Expect(base64Encode(sha256("abc".toArray())), "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=")
        @Expect(base64Encode(hmacSha256("key".toArray(), "The quick brown fox jumps over the lazy dog".toArray())),
            "97yD9DBThCSxMpjmqm+xQ+9NWaFJRhdZl0edvC0aPNg=")
        @Expect(base64Encode(pbkdf2Sha256("password".toArray(), "salt".toArray(), 1)),
            "Eg+2z/z4syxD5yJSVsT4N6hlSMkszDVICAWYfLcL4Xs=")
    }
    @TestCase
    func rfc7677Exchange(): Unit {
        let config = SaslConfig("SCRAM-SHA-256", "user", "pencil", nonceProvider: Some({=> "rOprNGfwEbeRWgbNEkqO"}))
        let step = Array<Int64>(1, repeat: 0)
        performSasl(
            config,
            {
                data =>
                    step[0]++
                    if (step[0] == 1) {
                        @Expect(String.fromUtf8(data), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO")
                        return "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
                            .toArray()
                    }
                    @Expect(String.fromUtf8(data), "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
                    return "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=".toArray()
            }
        )
        @Expect(step[0], 2)
    }
    @TestCase
    func plaintextAndProofFailures(): Unit {
        var rejected = false
        try {
            performSasl(SaslConfig("PLAIN", "u", "p"), {_ => []})
        } catch (_: KafkaProtocolError) {
            rejected = true
        }
        @Expect(rejected)
        performSasl(
            SaslConfig("PLAIN", "u", "p"),
            {
                data =>
                    @Expect(data, [0u8, 117, 0, 112])
                    return []
            },
            secureChannel: true
        )
        let config = SaslConfig("SCRAM-SHA-256", "user", "pencil", nonceProvider: Some({=> "rOprNGfwEbeRWgbNEkqO"}))
        let calls = Array<Int64>(1, repeat: 0)
        rejected = false
        try {
            performSasl(
                config,
                {
                    _ =>
                        calls[0]++
                        if (calls[0] == 1) {
                            return "r=rOprNGfwEbeRWgbNEkqOmore,s=c2FsdA==,i=4096".toArray()
                        }
                        return "v=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".toArray()
                }
            )
        } catch (_: KafkaProtocolError) {
            rejected = true
        }
        @Expect(rejected)
    }
}
