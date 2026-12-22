package kafka4cj.compression

import std.unittest.*
import std.unittest.testmacro.*

func hex(s: String): Array<Byte> {
    let text = s.toArray()
    let result = Array<Byte>(text.size / 2, repeat: 0)
    for (i in 0..result.size) {
        var value = 0u8
        for (j in 0..2) {
            let c = text[i * 2 + j]
            value = (value << 4) | if (c <= 57) {
                c - 48
            } else {
                c - 87
            }
        }
        result[i] = value
    }
    return result
}

func compressionRejects(action: () -> Unit): Bool {
    try {
        action()
    } catch (_: CompressionError) {
        return true
    }
    return false
}

func phrase(): Array<Byte> {
    let text = "Kafka compression: hello hello hello!\n".toArray()
    return Array<Byte>(text.size * 40, {i => text[i % text.size]})
}

let gzipVector = "1f8b08000000000002fff34e4ccb4e5448cecf2d284a2d2ececccfb352c848cdc9c9472615b9bc47558daa1a5535aa6a54d510570500ffb876f2f0050000"
let lz4Vector = "04224d187c40f0050000000000003a2d000000f8094b61666b6120636f6d7072657373696f6e3a2068656c6c6f06002f210a2600ffffffffffb7506c6c6f210a3dbc60e100000000e4e6ea7a"
let zstdVector = "28b52ffd64f004250100d04b61666b6120636f6d7072657373696f6e3a2068656c6c6f210a0200c725f563c295311ae37453"
let zstdHuffmanVector = "28b52ffd64e02dbd0700d6123b193045ec0193e26b03fdc7a1bda1e6b88026110e06060606c638330034003300025e4b65bf675babc5fc2966276c7408fb05dc466315abc1238102399a0f4d1ba625570961a458095c8664131fbb1a2cdb9082bd2f3eb1992400c629f06397186de9a4562b9111e01d67fcfd0c07df77cebb3b82bb3e80109a2db4f0fb90cf3d59753300f4e206c355ba39f70d9fe1095f1ee52cb36e7024dc7c964cf8deffb4e26d5600347f557c2e68d9f8e2ad7c4222693ad1a1aa5743f04b8162f132046d9cf2bc5d7e5768b0d51ed54e411923698a0c126a28c837ce17da44a097147af598ba856c4849ad77f0e8210101002db00d865f536be1330e"
let gzipDynamicVector = "1f8b08000000000002ffedd05ba245200005d0b1c9ab388553e984905762feff7714f76faf21ac84e455379cd4dcedd93d234fb641b54dd3e971278d23ea96eff87996bea96849ebd6ac897069ff9ac2cbf25e07a3b5197d647aa7436a4bffcdcf4977828bae77a1543b9b8af9132c4f2fefc6d1f9903763142b5b79f8d5ef36192595990ec287d86cfcf89245321276eff790d6da67ea6a2f49e6ae889b1bece0f687ca35d3513e3f7ada969218424c5937866a207d62e9617876efebb21e3117f6aaa6cce6b378d75ed08c909c35c693d6d3a95cc433cb2a8dd7199eac564bd26dd5521faabc26252acaea46bb404d101b3f5571d8966549822c64210b59c84216b290852c64210b59c84216b290852c64210b59c84216b290852c64210b59c84216b290852c64210b59c84216b290852c64210b59c8faafac3fabfbb436e02e0000"
let zstdMultiblockVector = "28b52ffda400650400ec0700d6123b193045ec0193e26b03fdc7a1bda1e6b88026110e06060606c638330034003300025e4b65bf675babc5fc2966276c7408fb05dc466315abc1238102399a0f4d1ba625570961a458095c8664131fbb1a2cdb9082bd2f3eb1992400c629f06397186de9a4562b9111e01d67fcfd0c07df77cebb3b82bb3e80109a2db4f0fb90cf3d59753300f4e206c355ba39f70d9fe1095f1ee52cb36e7024dc7c964cf8deffb4e26d5600347f557c2e68d9f8e2ad7c4222693ad1a1aa5743f04b8162f132046d9cf2bc5d7e5768b0d51ed54e411923698a0c126a28c837ce17da44a097147af598ba856c4849ad77f0e8210102001dd1e3ae72a005b6c1f0740a4c000008420100fcff39100245000008440100fce40e840fce37fc"
let zstdSequencesVector = "28b52ffd64cc048d080034036b61666b61410a42424344454646464748484848494a4b4c4d4e4f50515151515253535354555657575859595a41485757570a7aa8804d5a033002a828640f1130085180243248212a51292894cb01909d3138d2f12dafc376e11847701cbb7c2cb99826070d95f8193ba185fd627429fcf13f89b0cca116b263148e3476cb93763bb087e338472e3f922ed2265549483276420afbc57829fce33f8960d9a1366467141cb9697f1de0ecb866178e71048c3e2401c4206a3248862ed178400afbc5f82fe592a8c9853168434a8cce11e8ff0f12ebb119710cb13f66c260c698529f3096ef4526fd1abc209e452397ddf011b470e14822421b87e7b820c75af789b57c3537e9dc61fc00238e019145532b51d77c"

@Test
class CompressionTests {
    @TestCase
    func standardCompressedBlocks(): Unit {
        @Expect(decompress(1, hex(gzipVector)), phrase())
        @Expect(decompress(3, hex(lz4Vector)), phrase())
        @Expect(decompress(4, hex(zstdVector)), phrase())
        let expected = Array<Byte>(12000, {i => UInt8((i * i + i / 7) % 43 + 65)})
        @Expect(decompress(4, hex(zstdHuffmanVector)), expected)
        @Expect(decompress(1, hex(gzipDynamicVector)), expected)
        @Expect(decompress(4, hex(zstdMultiblockVector)), Array<Byte>(288000, {i => expected[i % expected.size]}))
    }

    @TestCase
    func zstdSequenceTables(): Unit {
        let expected = Output(Int64.Max)
        for (i in 0..100) {
            expected.raw("kafka".toArray())
            for (_ in 0..(i * i % 23) + 1) {
                expected.byte(65 + i % 26)
            }
            expected.byte(10)
        }
        @Expect(decompress(4, hex(zstdSequencesVector)), expected.array())
    }

    @TestCase
    func optionalHeadersAndRle(): Unit {
        let vector = hex(
            "1f8b081e0000000000ff030078797a6b61666b6100636f6d6d656e74008087f34e4ccb4e5448cecf2d284a2d2ececccfb352c848cdc9c9472615b9bc47558daa1a5535aa6a54d510570500ffb876f2f0050000")
        @Expect(decompress(1, vector), phrase())
        vector[30] = vector[30] ^ 1
        @Expect(compressionRejects({ => decompress(1, vector); () }), true)
        @Expect(decompress(4, hex("28b52ffd24031b0000615b3702e6")), "aaa".toArray())
        for (codec in [3i16, 4i16]) {
            let skip = hex("502a4d1803000000010203")
            @Expect(decompress(codec, skip), Array<Byte>())
            let joined = Output(Int64.Max)
            joined.raw(skip)
            joined.raw(compress(codec, phrase()))
            joined.raw(skip)
            @Expect(decompress(codec, joined.array()), phrase())
        }
    }

    @TestCase
    func frameRoundTrips(): Unit {
        for (size in [0i64, 1, 200, 65536, 140000, 260000]) {
            let input = Array<Byte>(size, {i => UInt8((i * 13 + i / 29) % 256)})
            for (codec in [0i16, 1i16, 3i16, 4i16]) {
                let encoded = compress(codec, input)
                @Expect(decompress(codec, encoded, maxOutputBytes: size), input)
                if (size > 0) {
                    @Expect(compressionRejects({ => decompress(codec, encoded, maxOutputBytes: size - 1); () }), true)
                }
            }
        }
    }

    @TestCase
    func corruptionAndTruncation(): Unit {
        for ((codec, vector) in [(1i16, gzipVector), (3i16, lz4Vector), (4i16, zstdVector), (4i16, zstdHuffmanVector)]) {
            let data = hex(vector)
            for (n in 0..data.size) {
                let truncated = data[0..n].clone()
                @Expect(compressionRejects({ => decompress(codec, truncated); () }), true)
            }

            let bad = data.clone()
            bad[bad.size - 1] = bad[bad.size - 1] ^ 1
            @Expect(compressionRejects({ => decompress(codec, bad); () }), true)
            let trailing = Output(Int64.Max)
            trailing.raw(data)
            trailing.byte(0)
            @Expect(compressionRejects({ => decompress(codec, trailing.array()); () }), true)
        }
        @Expect(compressionRejects({ => compress(2, []); () }), true)
        @Expect(compressionRejects({ => decompress(0, [], maxOutputBytes: -1); () }), true)
    }

    @TestCase
    func malformedCompressedBlocks(): Unit {
        for ((codec, vector) in [(1i16, gzipDynamicVector), (3i16, lz4Vector), (4i16, zstdHuffmanVector),
                (4i16, zstdSequencesVector)]) {
            let data = hex(vector)
            for (i in 0..data.size) {
                let mutated = data.clone()
                mutated[i] = mutated[i] ^ 128
                try {
                    let decoded = decompress(codec, mutated, maxOutputBytes: 20000)
                    @Expect(decoded, decompress(codec, data))
                } catch (_: CompressionError) {}
            }
        }
        @Expect(compressionRejects({ => DeflateTree([0,2]); () }), true)
        @Expect(compressionRejects({ => DeflateTree([1,1,1]); () }), true)
        @Expect(compressionRejects({ => decompress(4, hex("28b52ffd2003070000")); () }), true)
        @Expect(compressionRejects({ => decompress(4, hex("28b52ffd210100")); () }), true)
    }

    @TestCase
    func concatenatedFrames(): Unit {
        for (codec in [1i16, 3i16, 4i16]) {
            let joined = Output(Int64.Max)
            joined.raw(compress(codec, "one".toArray()))
            joined.raw(compress(codec, "two".toArray()))
            @Expect(decompress(codec, joined.array()), "onetwo".toArray())
            @Expect(compressionRejects({ => decompress(codec, joined.array(), maxOutputBytes: 5); () }), true)
        }
    }

    @TestCase
    func checksumVectors(): Unit {
        @Expect(crc32("123456789".toArray()), 0xcbf43926u32)
        @Expect(xxh32([]), 0x02cc5d05u32)
        @Expect(xxh64([]), 0xef46db3751d8e999u64)
        @Expect(xxh32("a".toArray()), 0x550d7456u32)
        @Expect(xxh64("a".toArray()), 0xd24ec4f1a98c6e5bu64)
        @Expect(xxh32("abc".toArray()), 0x32d153ffu32)
        @Expect(xxh64("abc".toArray()), 0x44bc2cf5ad770999u64)
        @Expect(xxh32(phrase()), 0x7aeae6e4u32)
        @Expect(xxh64(phrase()), 0xab2e57145374e31au64)
    }

    @TestCase
    func compressesRepetition(): Unit {
        for (codec in [1i16, 3i16, 4i16]) {
            @Expect(compress(codec, phrase()).size < phrase().size / 2, true)
        }
    }
}
