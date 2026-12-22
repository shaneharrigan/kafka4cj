package kafka4cj.protocol

import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError

func rejects(action: () -> Unit): Bool {
    try {
        action()
    } catch (_: KafkaProtocolError) {
        return true
    }
    return false
}

@Test
class CodecTests {
    @TestCase
    func fixedVectors(): Unit {
        let e = ByteEncoder()
        e.int8(-1)
        e.int16(-32768)
        e.int32(0x12345678)
        e.int64(-9223372036854775808)
        @Expect(e.toArray(), [255u8, 128, 0, 18, 52, 86, 120, 128, 0, 0, 0, 0, 0, 0, 0])
        let d = ByteDecoder(e.toArray())
        @Expect(d.int8(), -1)
        @Expect(d.int16(), -32768)
        @Expect(d.int32(), 0x12345678)
        @Expect(d.int64(), -9223372036854775808)
        d.finish()
    }

    @TestCase
    func variableVectors(): Unit {
        let e = ByteEncoder()
        let unsignedValues: Array<UInt32> = [0, 127, 128, 300, 4294967295]
        for (n in unsignedValues) {
            e.unsignedVarint(n)
        }
        @Expect(e.toArray(), [0u8, 127, 128, 1, 172, 2, 255, 255, 255, 255, 15])
        let d = ByteDecoder(e.toArray())
        for (n in unsignedValues) {
            @Expect(d.unsignedVarint(), n)
        }
        d.finish()
        let s = ByteEncoder()
        let signedValues: Array<Int32> = [0, -1, 1, -64, 64, -2147483648, 2147483647]
        for (n in signedValues) {
            s.varint(n)
        }
        @Expect(s.toArray(), [0u8, 1, 2, 127, 128, 1, 255, 255, 255, 255, 15, 254, 255, 255, 255, 15])
        let sd = ByteDecoder(s.toArray())
        for (n in signedValues) {
            @Expect(sd.varint(), n)
        }
        sd.finish()
        let l = ByteEncoder()
        for (n in [0i64, -1, 1, -9223372036854775808, 9223372036854775807]) {
            l.varlong(n)
        }
        @Expect(l.toArray(), [0u8, 1, 2, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1,
            254, 255, 255, 255, 255, 255, 255, 255, 255, 1])
        let ld = ByteDecoder(l.toArray())
        for (n in [0i64, -1, 1, -9223372036854775808, 9223372036854775807]) {
            @Expect(ld.varlong(), n)
        }
        ld.finish()
    }

    @TestCase
    func stringsBytesArraysAndTags(): Unit {
        let e = ByteEncoder()
        e.string("A")
        e.nullableString(None)
        e.nullableString(Some(""))
        e.bytes(Some([0u8, 255u8]))
        e.bytes(None)
        e.compactString("A")
        e.compactNullableString(None)
        e.compactNullableString(Some(""))
        e.compactBytes(Some([]))
        e.compactBytes(None)
        e.array<Int8>([1, 2], true, {n => e.int8(n)})
        e.taggedFields([TaggedField(2, [7, 8])])
        @Expect(e.toArray(), [0u8, 1, 65, 255, 255, 0, 0, 0, 0, 0, 2, 0, 255,
            255, 255, 255, 255, 2, 65, 0, 1, 1, 0, 3, 1, 2, 1, 2, 2, 7, 8])
        let d = ByteDecoder(e.toArray())
        @Expect(d.string(), "A")
        @Expect(d.nullableString(), None)
        @Expect(d.nullableString(), Some(""))
        @Expect(d.bytes().getOrThrow(), [0u8, 255])
        @Expect(d.bytes(), None)
        @Expect(d.compactString(), "A")
        @Expect(d.compactNullableString(), None)
        @Expect(d.compactNullableString(), Some(""))
        @Expect(d.compactBytes().getOrThrow().size, 0)
        @Expect(d.compactBytes(), None)
        @Expect(d.array<Int8>(true, {=> d.int8()}), [1i8, 2])
        let tags = d.taggedFields()
        @Expect(tags[0].tag, 2u32)
        @Expect(tags[0].data, [7u8, 8])
        d.finish()
    }

    @TestCase
    func checksumVectors(): Unit {
        @Expect(crc32c([]), 0u32)
        @Expect(crc32c("123456789".toArray()), 0xe3069283u32)
        @Expect(crc32c("The quick brown fox jumps over the lazy dog".toArray()), 0x22620404u32)
    }

    @TestCase
    func malformedInputs(): Unit {
        @Expect(rejects({=> ByteDecoder([0]).int32(); ()}))
        @Expect(rejects({=> ByteDecoder([128]).unsignedVarint(); ()}))
        @Expect(rejects({=> ByteDecoder([128, 0]).unsignedVarint(); ()}))
        @Expect(rejects({=> ByteDecoder([255, 255, 255, 255, 16]).unsignedVarint(); ()}))
        @Expect(rejects({=> ByteDecoder([255, 254]).nullableString(); ()}))
        @Expect(rejects({=> ByteDecoder([0]).compactString(); ()}))
        @Expect(rejects({=> ByteDecoder([0, 1, 255]).string(); ()}))
        @Expect(rejects({=> ByteDecoder([2]).boolean(); ()}))
        @Expect(rejects({=> ByteDecoder([255, 255, 255, 127]).arrayLength(false); ()}))
        @Expect(rejects({=> ByteDecoder([2, 1, 0, 1, 0]).taggedFields(); ()}))
        @Expect(rejects({=> ByteDecoder([1, 0, 2, 1]).taggedFields(); ()}))
        @Expect(rejects({=> ByteEncoder().taggedFields([TaggedField(1, []), TaggedField(1, [])]); ()}))
        @Expect(rejects({=> ByteDecoder([255, 255, 255, 255, 255, 255, 255, 255, 255, 2]).varlong(); ()}))
        @Expect(rejects({=> ByteDecoder([0, 0, 0, 2, 1]).bytes(); ()}))
        @Expect(rejects({=> ByteDecoder([255, 255, 255, 254]).bytes(); ()}))
        @Expect(rejects({=> ByteDecoder([3, 1]).compactBytes(); ()}))
        @Expect(rejects({=> ByteDecoder([1]).finish(); ()}))
    }

    @TestCase
    func emptyNullableAndUtf8Vectors(): Unit {
        let e = ByteEncoder()
        e.string("\u{00e9}")
        e.bytes(Some([]))
        e.compactBytes(Some([0u8, 255u8]))
        e.boolean(false)
        e.boolean(true)
        e.array<Int8>([3, 4], false, {n => e.int8(n)})
        e.arrayLength(-1, false)
        e.arrayLength(-1, true)
        e.taggedFields([])
        @Expect(e.toArray(), [0u8, 2, 195, 169, 0, 0, 0, 0, 3, 0, 255, 0, 1,
            0, 0, 0, 2, 3, 4, 255, 255, 255, 255, 0, 0])
        let d = ByteDecoder(e.toArray())
        @Expect(d.string(), "\u{00e9}")
        @Expect(d.bytes().getOrThrow().size, 0)
        @Expect(d.compactBytes().getOrThrow(), [0u8, 255])
        @Expect(d.boolean(), false)
        @Expect(d.boolean(), true)
        @Expect(d.array<Int8>(false, {=> d.int8()}), [3i8, 4])
        @Expect(d.arrayLength(false, nullable: true), -1)
        @Expect(d.arrayLength(true, nullable: true), -1)
        @Expect(d.taggedFields().size, 0)
        d.finish()
    }
}
