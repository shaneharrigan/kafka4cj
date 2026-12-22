package kafka4cj.compression

import std.collection.*

public class CompressionError <: Exception {
    public init(message: String) {
        super(message)
    }
}

class Input {
    let data: Array<Byte>
    var pos: Int64 = 0
    init(data: Array<Byte>) {
        this.data = data
    }
    prop remaining: Int64 {
        get() {
            data.size - pos
        }
    }
    func byte(): Int64 {
        if (remaining < 1) {
            throw CompressionError("Truncated compressed data")
        }
        let b = Int64(data[pos])
        pos++
        return b
    }
    func le(n: Int64): UInt64 {
        var value = 0u64
        for (i in 0..n) {
            value = value | (UInt64(byte()) << UInt64(i * 8))
        }
        return value
    }
    func take(n: Int64): Array<Byte> {
        if (n < 0 || n > remaining) {
            throw CompressionError("Truncated compressed data")
        }
        let a = data[pos..pos + n].clone()
        pos += n
        return a
    }
}

class Output {
    let bytes = ArrayList<Byte>()
    let limit: Int64
    init(limit: Int64) {
        this.limit = limit
    }
    prop size: Int64 {
        get() {
            bytes.size
        }
    }
    func check(n: Int64): Unit {
        if (n < 0 || n > limit - size) {
            throw CompressionError("Decompressed output limit exceeded")
        }
    }
    func byte(b: Int64): Unit {
        check(1)
        bytes.add(UInt8(b & 255))
    }
    func raw(a: Array<Byte>): Unit {
        check(a.size)
        for (b in a) {
            bytes.add(b)
        }
    }
    func le(value: UInt64, n: Int64): Unit {
        for (i in 0..n) {
            byte(Int64((value >> UInt64(i * 8)) & 255))
        }
    }
    func copy(distance: Int64, length: Int64, start!: Int64 = 0): Unit {
        if (distance <= 0 || distance > size - start) {
            throw CompressionError("Invalid match distance")
        }
        check(length)
        for (_ in 0..length) {
            bytes.add(bytes[bytes.size - distance])
        }
    }
    func array(): Array<Byte> {
        bytes.toArray()
    }
}

class LittleBits {
    let output: Output
    var value = 0u64
    var count = 0i64
    init(output: Output) {
        this.output = output
    }
    func bits(bits: Int64, width: Int64): Unit {
        value = value | (UInt64(bits) << UInt64(count))
        count += width
        while (count >= 8) {
            output.byte(Int64(value & 255))
            value = value >> 8
            count -= 8
        }
    }
    func finish(): Unit {
        if (count > 0) {
            output.byte(Int64(value))
        }
        value = 0
        count = 0
    }
}

func matchHash(data: Array<Byte>, i: Int64): Int64 {
    ((Int64(data[i]) * 251 + Int64(data[i + 1])) * 251 + Int64(data[i + 2])) & 65535
}

func crc32(data: Array<Byte>): UInt32 {
    var crc = 0xffffffffu32
    for (b in data) {
        crc = crc ^ UInt32(b)
        for (_ in 0..8) {
            crc = if ((crc & 1) != 0) {
                (crc >> 1) ^ 0xedb88320
            } else {
                crc >> 1
            }
        }
    }
    return crc ^ 0xffffffff
}

func rot32(x: UInt32, n: UInt64): UInt32 {
    (x << n) | (x >> (32 - n))
}

func rot64(x: UInt64, n: UInt64): UInt64 {
    (x << n) | (x >> (64 - n))
}

@OverflowWrapping
func xxh32(data: Array<Byte>): UInt32 {
    let r = Input(data)
    var hash = 0u32
    if (r.remaining >= 16) {
        var a = 0x24234428u32
        var b = 0x85ebca77u32
        var c = 0u32
        var d = 0x61c8864fu32
        while (r.remaining >= 16) {
            a = rot32(a + UInt32(r.le(4)) * 0x85ebca77, 13) * 0x9e3779b1
            b = rot32(b + UInt32(r.le(4)) * 0x85ebca77, 13) * 0x9e3779b1
            c = rot32(c + UInt32(r.le(4)) * 0x85ebca77, 13) * 0x9e3779b1
            d = rot32(d + UInt32(r.le(4)) * 0x85ebca77, 13) * 0x9e3779b1
        }
        hash = rot32(a, 1) + rot32(b, 7) + rot32(c, 12) + rot32(d, 18)
    } else {
        hash = 0x165667b1
    }
    hash += UInt32(data.size)
    while (r.remaining >= 4) {
        hash = rot32(hash + UInt32(r.le(4)) * 0xc2b2ae3d, 17) * 0x27d4eb2f
    }
    while (r.remaining > 0) {
        hash = rot32(hash + UInt32(r.byte()) * 0x165667b1, 11) * 0x9e3779b1
    }
    hash = (hash ^ (hash >> 15)) * 0x85ebca77
    hash = (hash ^ (hash >> 13)) * 0xc2b2ae3d
    return hash ^ (hash >> 16)
}

@OverflowWrapping
func xxRound(acc: UInt64, value: UInt64): UInt64 {
    rot64(acc + value * 0xc2b2ae3d27d4eb4f, 31) * 0x9e3779b185ebca87
}

@OverflowWrapping
func xxh64(data: Array<Byte>): UInt64 {
    let r = Input(data)
    var hash = 0u64
    if (r.remaining >= 32) {
        var a = 0x60ea27eeadc0b5d6u64
        var b = 0xc2b2ae3d27d4eb4fu64
        var c = 0u64
        var d = 0x61c8864e7a143579u64
        while (r.remaining >= 32) {
            a = xxRound(a, r.le(8))
            b = xxRound(b, r.le(8))
            c = xxRound(c, r.le(8))
            d = xxRound(d, r.le(8))
        }
        hash = rot64(a, 1) + rot64(b, 7) + rot64(c, 12) + rot64(d, 18)
        for (v in [a, b, c, d]) {
            hash = (hash ^ xxRound(0, v)) * 0x9e3779b185ebca87 + 0x85ebca77c2b2ae63
        }
    } else {
        hash = 0x27d4eb2f165667c5
    }
    hash += UInt64(data.size)
    while (r.remaining >= 8) {
        hash = rot64(hash ^ xxRound(0, r.le(8)), 27) * 0x9e3779b185ebca87 + 0x85ebca77c2b2ae63
    }
    if (r.remaining >= 4) {
        hash = rot64(hash ^ (r.le(4) * 0x9e3779b185ebca87), 23) * 0xc2b2ae3d27d4eb4f + 0x165667b19e3779f9
    }
    while (r.remaining > 0) {
        hash = rot64(hash ^ (UInt64(r.byte()) * 0x27d4eb2f165667c5), 11) * 0x9e3779b185ebca87
    }
    hash = (hash ^ (hash >> 33)) * 0xc2b2ae3d27d4eb4f
    hash = (hash ^ (hash >> 29)) * 0x165667b19e3779f9
    return hash ^ (hash >> 32)
}
