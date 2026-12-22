package kafka4cj.security.tls

import std.unittest.*
import std.unittest.testmacro.*

func hex(s: String): Array<Byte> {
    let text = s.toArray()
    let result = Array<Byte>(text.size / 2, repeat: 0)
    for (i in 0..text.size) {
        let b = text[i]
        let digit = if (b >= 97) {
            b - 87
        } else {
            b - 48
        }
        result[i / 2] = result[i / 2] * 16 + digit
    }
    return result
}

func mustReject(f: () -> Unit): Unit {
    var failed = false
    try {
        f()
    } catch (_: TlsException) {
        failed = true
    }
    @Expect(failed)
}

@Test
class TlsCryptoTests {
    @TestCase
    func publishedVectors(): Unit {
        @Expect(equalBytes(sha256([]),hex("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")))
        @Expect(equalBytes(sha256("abc".toArray()),hex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")))
        @Expect(equalBytes(hmac256(Array<Byte>(20,repeat: 11),"Hi There".toArray()),
            hex("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7")))
        @Expect(equalBytes(hmac256(Array<Byte>(131,repeat: 0xaa),
            "Test Using Larger Than Block-Size Key - Hash Key First".toArray()),
            hex("60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54")))
        @Expect(equalBytes(tlsPrf(hex("9bbe436ba940f017b17652849a71db35"),"test label",
            hex("a0ba9f936cda311827a6f796ffd5198c"),100),
            hex("e3f229ba727be17b8d122620557cd453c2aab21d07c3d495329b52d4e61edb5a6b301791e90d35c9c9a46b4e14baf9af0fa022f7077def17abfd3797c0564bab4fbc91666e9def9b97fce34f796789baa48082d122ee42c5a72e5a5110fff70187347b66")))
        let aes = Aes128(hex("000102030405060708090a0b0c0d0e0f"))
        @Expect(equalBytes(aes.encrypt(hex("00112233445566778899aabbccddeeff")), // cjlint-ignore !G.OTH.02 Public FIPS 197 test plaintext, not a credential.
            hex("69c4e0d86a7b0430d8cdb78070b4c55a")))
        let gcm = Gcm128(Array<Byte>(16, repeat: 0))
        let nonce = Array<Byte>(12, repeat: 0)
        @Expect(equalBytes(gcm.seal(nonce,[],[]),hex("58e2fccefa7e3061367f1d57a4e7455a")))
        let plain = Array<Byte>(16, repeat: 0)
        let sealed = hex("0388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf")
        @Expect(equalBytes(gcm.seal(nonce,[],plain),sealed))
        @Expect(equalBytes(gcm.open(nonce,[],sealed),plain))
        let key = hex("feffe9928665731c6d6a8f9467308308")
        let iv = hex("cafebabefacedbaddecaf888")
        let aad = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2")
        let text = hex(
            "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a721c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39")
        let expected = hex(
            "42831ec2217774244b7221b784d0d49ce3aa212f2c02a4e035c17e2329aca12e21d514b25466931c7d8f6a5aac84aa051ba30b396a0aac973d58e0915bc94fbc3221a5db94fae95ae7121a47")
        @Expect(equalBytes(Gcm128(key).seal(iv,aad,text),expected))
    }

    @TestCase
    func rsaPublicReference(): Unit {
        let modulus = Array<Byte>(256, repeat: 255)
        modulus[255] = 0x61
        let encoded = Array<Byte>(256, repeat: 0)
        encoded[3] = 1
        encoded[252] = 7
        encoded[253] = 0x5b
        encoded[254] = 0xcd
        encoded[255] = 0x15
        let expected = hex(
            "c966433891d798542abbb548f6144468137fe641117bfc256084a095abe91bef6f630f6facd24bffbc9d4b580411783c5422b48ca1d7acc0b55f45a77c30300661a9fd9b625aea7d110969c0bb4fc69c755f44195893a9adde0f42c00eaade07f58aa91673853aff0d1b3530bad9574f144cce829798e3648e372de832da25c841ec8fedb15901944dd7434de292acdd9d82618752f285afb29af171c4bd9f6c592bd8d49dbfa5404f28d5c1f24adc95e146743c010b6c7a99384b046039a056e60e5598b7533d450488b412af1d752461a43e9b23f69560fd64cbe0236ba15cfad57b2c247354c49ae4d0e5106b63d314be237b899d81b021f4dc7b9bdca343")
        @Expect(equalBytes(RsaPublic(modulus).encrypt(encoded),expected))
    }

    @TestCase
    func rejectsForgeryAndInvalidInputs(): Unit {
        let key = Array<Byte>(16, repeat: 0)
        let nonce = Array<Byte>(12, repeat: 0)
        let gcm = Gcm128(key)
        let sealed = gcm.seal(nonce, [1, 2, 3], [4, 5, 6])
        for (i in 0..sealed.size) {
            let corrupt = sealed.clone()
            corrupt[i] = corrupt[i] ^ 1
            mustReject(
                {
                    =>
                    gcm.open(nonce, [1, 2, 3], corrupt);
                    ()
                }
            )
        }
        mustReject(
            {
                =>
                gcm.open(nonce, [1, 2, 4], sealed);
                ()
            }
        )
        mustReject(
            {
                =>
                gcm.open(nonce, [], []);
                ()
            }
        )
        mustReject(
            {
                =>
                Aes128([]);
                ()
            }
        )
        mustReject(
            {
                =>
                secureBytes({_ => []}, 32);
                ()
            }
        )
        mustReject(
            {
                =>
                    rsaPremaster(Array<Byte>(256, repeat: 255), Array<Byte>(48, repeat: 0),
                        {n => Array<Byte>(n, repeat: 0)});
                    ()
            }
        )
        mustReject(
            {
                =>
                TlsConfig([], entropy: {n => Array<Byte>(n, repeat: 1)});
                ()
            }
        )
        mustReject(
            {
                =>
                Cursor([0x30, 0x81, 1, 0]).der(0x30);
                ()
            }
        )
        mustReject(
            {
                =>
                Cursor([0x30, 2, 0]).der(0x30);
                ()
            }
        )
    }
}
