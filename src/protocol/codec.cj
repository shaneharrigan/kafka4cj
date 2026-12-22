package kafka4cj.protocol

import std.collection.*
import kafka4cj.KafkaProtocolError

public struct TaggedField {
    public let tag: UInt32
    public let data: Array<Byte>

    public init(tag: UInt32, data: Array<Byte>) {
        this.tag = tag
        this.data = data
    }
}

public class ByteEncoder {
    private let buffer = ArrayList<Byte>()
    public prop size: Int64 {
        get() {
            buffer.size
        }
    }

    public func toArray(): Array<Byte> {
        buffer.toArray()
    }
    public func raw(value: Array<Byte>): Unit {
        for (b in value) {
            buffer.add(b)
        }
    }

    @OverflowWrapping
    public func int8(value: Int8): Unit {
        buffer.add(UInt8(value))
    }

    @OverflowWrapping
    public func int16(value: Int16): Unit {
        fixed(UInt64(value), 2)
    }

    @OverflowWrapping
    public func int32(value: Int32): Unit {
        fixed(UInt64(value), 4)
    }

    @OverflowWrapping
    public func int64(value: Int64): Unit {
        fixed(UInt64(value), 8)
    }
    public func boolean(value: Bool): Unit {
        buffer.add(if (value) {
            1
        } else {
            0
        })
    }

    private func fixed(value: UInt64, width: Int64): Unit {
        for (i in 0..width) {
            buffer.add(UInt8((value >> UInt64((width - i - 1) * 8)) & 255))
        }
    }

    public func unsignedVarint(value: UInt32): Unit {
        variable(UInt64(value))
    }

    @OverflowWrapping
    public func varint(value: Int32): Unit {
        unsignedVarint((UInt32(value) << 1) ^ UInt32(value >> 31))
    }

    @OverflowWrapping
    public func varlong(value: Int64): Unit {
        variable((UInt64(value) << 1) ^ UInt64(value >> 63))
    }
    private func variable(value: UInt64): Unit {
        var n = value
        while (n >= 128) {
            buffer.add(UInt8(n & 127) | 128)
            n = n >> 7
        }
        buffer.add(UInt8(n))
    }

    public func string(value: String): Unit {
        let data = value.toArray()
        if (data.size > 32767) {
            throw KafkaProtocolError("STRING exceeds INT16 length")
        }
        int16(Int16(data.size))
        raw(data)
    }
    public func nullableString(value: Option<String>): Unit {
        if (let Some(s) <- value) {
            string(s)
        } else {
            int16(-1)
        }
    }
    public func bytes(value: Option<Array<Byte>>): Unit {
        if (let Some(data) <- value) {
            arrayLength(data.size, false)
            raw(data)
        } else {
            int32(-1)
        }
    }
    public func compactString(value: String): Unit {
        let data = value.toArray()
        arrayLength(data.size, true)
        raw(data)
    }
    public func compactNullableString(value: Option<String>): Unit {
        if (let Some(s) <- value) {
            compactString(s)
        } else {
            unsignedVarint(0)
        }
    }
    public func compactBytes(value: Option<Array<Byte>>): Unit {
        if (let Some(data) <- value) {
            arrayLength(data.size, true)
            raw(data)
        } else {
            unsignedVarint(0)
        }
    }
    public func arrayLength(size: Int64, compact: Bool): Unit {
        if (size < -1 || size > 2147483647) {
            throw KafkaProtocolError("Invalid array length")
        }
        if (compact) {
            unsignedVarint(UInt32(size + 1))
        } else {
            int32(Int32(size))
        }
    }
    public func array<T>(values: Array<T>, compact: Bool, encode: (T) -> Unit): Unit {
        arrayLength(values.size, compact)
        for (value in values) {
            encode(value)
        }
    }
    public func taggedFields(fields: Array<TaggedField>): Unit {
        arrayLengthGuard(fields.size)
        unsignedVarint(UInt32(fields.size))
        var previous: Int64 = -1
        for (field in fields) {
            if (Int64(field.tag) <= previous) {
                throw KafkaProtocolError("Tags must be unique and increasing")
            }
            previous = Int64(field.tag)
            unsignedVarint(field.tag)
            arrayLengthGuard(field.data.size)
            unsignedVarint(UInt32(field.data.size))
            raw(field.data)
        }
    }
    private func arrayLengthGuard(size: Int64): Unit {
        if (size > 2147483647) {
            throw KafkaProtocolError("Field too large")
        }
    }
}

public class ByteDecoder {
    private let buffer: Array<Byte>
    private var position: Int64 = 0
    public let maxCollectionElements: Int64

    public init(data: Array<Byte>, maxCollectionElements!: Int64 = 1000000) {
        if (maxCollectionElements < 0) {
            throw KafkaProtocolError("Invalid collection limit")
        }
        buffer = data
        this.maxCollectionElements = maxCollectionElements
    }
    public prop remaining: Int64 {
        get() {
            buffer.size - position
        }
    }
    public func finish(): Unit {
        if (remaining != 0) {
            throw KafkaProtocolError("Unexpected trailing bytes")
        }
    }
    public func raw(size: Int64): Array<Byte> {
        if (size < 0 || size > remaining) {
            throw KafkaProtocolError("Truncated field")
        }
        let data = buffer[position..position + size].clone()
        position += size
        return data
    }
    private func octet(): UInt8 {
        if (remaining == 0) {
            throw KafkaProtocolError("Truncated field")
        }
        let b = buffer[position]
        position++
        return b
    }
    private func fixed(width: Int64): UInt64 {
        var value: UInt64 = 0
        for (_ in 0..width) {
            value = (value << 8) | UInt64(octet())
        }
        return value
    }

    @OverflowWrapping
    public func int8(): Int8 {
        Int8(octet())
    }

    @OverflowWrapping
    public func int16(): Int16 {
        Int16(fixed(2))
    }

    @OverflowWrapping
    public func int32(): Int32 {
        Int32(fixed(4))
    }

    @OverflowWrapping
    public func int64(): Int64 {
        Int64(fixed(8))
    }
    public func boolean(): Bool {
        let b = octet()
        if (b > 1) {
            throw KafkaProtocolError("Invalid BOOLEAN")
        }
        return b == 1
    }
    private func variable(width: Int64): UInt64 {
        var value: UInt64 = 0
        for (i in 0..width) {
            let b = octet()
            if (i == width - 1 && (b > if (width == 5) {
                15
            } else {
                1
            })) {
                throw KafkaProtocolError("Varint overflow")
            }
            value = value | (UInt64(b & 127) << UInt64(i * 7))
            if ((b & 128) == 0) {
                if (i > 0 && b == 0) {
                    throw KafkaProtocolError("Noncanonical varint")
                }
                return value
            }
        }
        throw KafkaProtocolError("Unterminated varint")
    }
    public func unsignedVarint(): UInt32 {
        UInt32(variable(5))
    }
    public func varint(): Int32 {
        let value = unsignedVarint()
        return Int32(value >> 1) ^ -Int32(value & 1)
    }
    public func varlong(): Int64 {
        let value = variable(10)
        return Int64(value >> 1) ^ -Int64(value & 1)
    }
    public func string(): String {
        let size = Int64(int16())
        if (size < 0) {
            throw KafkaProtocolError("Null non-nullable STRING")
        }
        return utf8(size)
    }
    public func nullableString(): Option<String> {
        let size = Int64(int16())
        if (size == -1) {
            return None
        }
        return Some(utf8(size))
    }
    private func utf8(size: Int64): String {
        let data = raw(size)
        try {
            return String.fromUtf8(data)
        } catch (_: Exception) {
            throw KafkaProtocolError("Invalid UTF-8")
        }
    }
    public func bytes(): Option<Array<Byte>> {
        let size = Int64(int32())
        if (size == -1) {
            return None
        }
        return Some(raw(size))
    }
    public func compactString(): String {
        let size = Int64(unsignedVarint()) - 1
        if (size < 0) {
            throw KafkaProtocolError("Null non-nullable COMPACT_STRING")
        }
        return utf8(size)
    }
    public func compactNullableString(): Option<String> {
        let size = Int64(unsignedVarint()) - 1
        if (size == -1) {
            return None
        }
        return Some(utf8(size))
    }
    public func compactBytes(): Option<Array<Byte>> {
        let size = Int64(unsignedVarint()) - 1
        if (size == -1) {
            return None
        }
        return Some(raw(size))
    }
    public func arrayLength(compact: Bool, nullable!: Bool = false): Int64 {
        let size = if (compact) {
            Int64(unsignedVarint()) - 1
        } else {
            Int64(int32())
        }
        if (size == -1 && nullable) {
            return -1
        }
        if (size < 0 || size > maxCollectionElements || size > remaining) {
            throw KafkaProtocolError("Invalid or excessive array length")
        }
        return size
    }
    public func array<T>(compact: Bool, decode: () -> T): Array<T> {
        let count = arrayLength(compact)
        return Array<T>(count, {_ => decode()})
    }
    public func taggedFields(): Array<TaggedField> {
        let count = Int64(unsignedVarint())
        if (count > maxCollectionElements || count > remaining / 2) {
            throw KafkaProtocolError("Invalid tagged field count")
        }
        let fields = ArrayList<TaggedField>()
        var previous: Int64 = -1
        for (_ in 0..count) {
            let tag = unsignedVarint()
            if (Int64(tag) <= previous) {
                throw KafkaProtocolError("Tags must be unique and increasing")
            }
            previous = Int64(tag)
            let size = Int64(unsignedVarint())
            fields.add(TaggedField(tag, raw(size)))
        }
        return fields.toArray()
    }
}

public func crc32c(data: Array<Byte>): UInt32 {
    var crc: UInt32 = 0xffffffff
    for (b in data) {
        crc = crc ^ UInt32(b)
        for (_ in 0..8) {
            crc = if ((crc & 1) != 0) {
                (crc >> 1) ^ 0x82f63b78
            } else {
                crc >> 1
            }
        }
    }
    return crc ^ 0xffffffff
}
