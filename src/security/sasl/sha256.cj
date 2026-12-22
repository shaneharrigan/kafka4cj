package kafka4cj.security.sasl

import std.collection.ArrayList
import kafka4cj.KafkaProtocolError

func concatenate(parts: Array<Array<Byte>>): Array<Byte> {
    let result = ArrayList<Byte>()
    for (part in parts) {
        for (b in part) {
            result.add(b)
        }
    }
    return result.toArray()
}

func rotate(value: UInt32, bits: UInt32): UInt32 {
    (value >> bits) | (value << (32 - bits))
}

@OverflowWrapping
public func sha256(data: Array<Byte>): Array<Byte> {
    let constants: Array<UInt32> = [
        0x428a2f98,
        0x71374491,
        0xb5c0fbcf,
        0xe9b5dba5,
        0x3956c25b,
        0x59f111f1,
        0x923f82a4,
        0xab1c5ed5,
        0xd807aa98,
        0x12835b01,
        0x243185be,
        0x550c7dc3,
        0x72be5d74,
        0x80deb1fe,
        0x9bdc06a7,
        0xc19bf174,
        0xe49b69c1,
        0xefbe4786,
        0x0fc19dc6,
        0x240ca1cc,
        0x2de92c6f,
        0x4a7484aa,
        0x5cb0a9dc,
        0x76f988da,
        0x983e5152,
        0xa831c66d,
        0xb00327c8,
        0xbf597fc7,
        0xc6e00bf3,
        0xd5a79147,
        0x06ca6351,
        0x14292967,
        0x27b70a85,
        0x2e1b2138,
        0x4d2c6dfc,
        0x53380d13,
        0x650a7354,
        0x766a0abb,
        0x81c2c92e,
        0x92722c85,
        0xa2bfe8a1,
        0xa81a664b,
        0xc24b8b70,
        0xc76c51a3,
        0xd192e819,
        0xd6990624,
        0xf40e3585,
        0x106aa070,
        0x19a4c116,
        0x1e376c08,
        0x2748774c,
        0x34b0bcb5,
        0x391c0cb3,
        0x4ed8aa4a,
        0x5b9cca4f,
        0x682e6ff3,
        0x748f82ee,
        0x78a5636f,
        0x84c87814,
        0x8cc70208,
        0x90befffa,
        0xa4506ceb,
        0xbef9a3f7,
        0xc67178f2
    ]
    let h: Array<UInt32> = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19]
    let size = ((data.size + 9 + 63) / 64) * 64
    let padded = Array<Byte>(size, repeat: 0)
    for (i in 0..data.size) {
        padded[i] = data[i]
    }
    padded[data.size] = 128
    let bits = UInt64(data.size) * 8
    for (i in 0..8) {
        padded[size - 1 - i] = UInt8((bits >> UInt64(i * 8)) & 255)
    }
    let w = Array<UInt32>(64, repeat: 0)
    for (block in 0..size / 64) {
        for (i in 0..16) {
            let offset = block * 64 + i * 4
            w[i] = (UInt32(padded[offset]) << 24) | (UInt32(padded[offset + 1]) << 16) | (UInt32(padded[offset + 2]) << 8) |
                UInt32(padded[offset + 3])
        }
        for (i in 16..64) {
            let s0 = rotate(w[i - 15], 7) ^ rotate(w[i - 15], 18) ^ (w[i - 15] >> 3)
            let s1 = rotate(w[i - 2], 17) ^ rotate(w[i - 2], 19) ^ (w[i - 2] >> 10)
            w[i] = w[i - 16] + s0 + w[i - 7] + s1
        }
        var a = h[0];
        var b = h[1];
        var c = h[2];
        var d = h[3]
        var e = h[4];
        var f = h[5];
        var g = h[6];
        var z = h[7]
        for (i in 0..64) {
            let s1 = rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25)
            let choice = (e & f) ^ ((!e) & g)
            let t1 = z + s1 + choice + constants[i] + w[i]
            let s0 = rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22)
            let majority = (a & b) ^ (a & c) ^ (b & c)
            let t2 = s0 + majority
            z = g
            g = f
            f = e
            e = d + t1
            d = c
            c = b
            b = a
            a = t1 + t2
        }
        h[0] += a
        h[1] += b
        h[2] += c
        h[3] += d
        h[4] += e
        h[5] += f
        h[6] += g
        h[7] += z
    }
    return Array<Byte>(32, {i => UInt8((h[i / 4] >> UInt32((3 - i % 4) * 8)) & 255)})
}

public func hmacSha256(key: Array<Byte>, data: Array<Byte>): Array<Byte> {
    let normalized = if (key.size > 64) {
        sha256(key)
    } else {
        key
    }
    let inner = Array<Byte>(64, repeat: 0x36)
    let outer = Array<Byte>(64, repeat: 0x5c)
    for (i in 0..normalized.size) {
        inner[i] = inner[i] ^ normalized[i]
        outer[i] = outer[i] ^ normalized[i]
    }
    return sha256(concatenate([outer, sha256(concatenate([inner, data]))]))
}

public func pbkdf2Sha256(password: Array<Byte>, salt: Array<Byte>, iterations: Int64): Array<Byte> {
    if (iterations < 1 || iterations > 1000000) {
        throw KafkaProtocolError("Invalid PBKDF2 iteration count")
    }
    var u = hmacSha256(password, concatenate([salt, [0u8, 0u8, 0u8, 1u8]]))
    let result = u.clone()
    for (_ in 1..iterations) {
        u = hmacSha256(password, u)
        for (i in 0..32) {
            result[i] = result[i] ^ u[i]
        }
    }
    return result
}

public func constantTimeEqual(a: Array<Byte>, b: Array<Byte>): Bool {
    if (a.size != b.size) {
        return false
    }
    var difference: UInt8 = 0
    for (i in 0..a.size) {
        difference = difference | (a[i] ^ b[i])
    }
    return difference == 0
}
