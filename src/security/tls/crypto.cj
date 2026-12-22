package kafka4cj.security.tls

import std.collection.*

func requireTls(ok: Bool, message: String): Unit {
    if (!ok) {
        throw TlsException(message)
    }
}

public class TlsException <: Exception {
    public init(message: String) {
        super(message)
    }
}

func joined(parts: Array<Array<Byte>>): Array<Byte> {
    let result = ArrayList<Byte>()
    for (part in parts) {
        result.add(all: part)
    }
    return result.toArray()
}

func equalBytes(a: Array<Byte>, b: Array<Byte>): Bool {
    if (a.size != b.size) {
        return false
    }
    var difference: UInt8 = 0
    for (i in 0..a.size) {
        difference = difference | (a[i] ^ b[i])
    }
    return difference == 0
}

func be(value: UInt64, size: Int64): Array<Byte> {
    return Array<Byte>(size, {i => UInt8((value >> UInt64(8 * (size - i - 1))) & 255)})
}

func rotate(value: UInt32, bits: UInt32): UInt32 {
    return (value >> bits) | (value << (32 - bits))
}

@OverflowWrapping
func sha256(input: Array<Byte>): Array<Byte> {
    let constants: Array<UInt32> = [0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
        0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152,
        0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138,
        0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70,
        0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5,
        0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa,
        0xa4506ceb, 0xbef9a3f7, 0xc67178f2]
    let data = Array<Byte>(((input.size + 9 + 63) / 64) * 64, repeat: 0)
    for (i in 0..input.size) {
        data[i] = input[i]
    }
    data[input.size] = 128
    let length = be(UInt64(input.size) * 8, 8)
    for (i in 0..8) {
        data[data.size - 8 + i] = length[i]
    }
    let h: Array<UInt32> = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19]
    let w = Array<UInt32>(64, repeat: 0)
    for (block in 0..(data.size / 64)) {
        for (i in 0..16) {
            let p = block * 64 + i * 4
            w[i] = (UInt32(data[p]) << 24) | (UInt32(data[p + 1]) << 16) | (UInt32(data[p + 2]) << 8) | UInt32(data[p + 3])
        }
        for (i in 16..64) {
            let x = w[i - 15]
            let y = w[i - 2]
            w[i] = w[i - 16] + (rotate(x, 7) ^ rotate(x, 18) ^ (x >> 3)) + w[i - 7] + (rotate(y, 17) ^ rotate(y, 19) ^ (y >>
                10))
        }
        var a = h[0];
        var b = h[1];
        var c = h[2];
        var d = h[3]
        var e = h[4];
        var f = h[5];
        var g = h[6];
        var hh = h[7]
        for (i in 0..64) {
            let t1 = hh + (rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25)) + ((e & f) ^ ((!e) & g)) + constants[i] + w[i]
            let t2 = (rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))
            hh = g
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
        h[7] += hh
    }
    return joined(Array<Array<Byte>>(8, {i => be(UInt64(h[i]), 4)}))
}

func hmac256(key: Array<Byte>, data: Array<Byte>): Array<Byte> {
    let k = if (key.size > 64) {
        sha256(key)
    } else {
        key
    }
    let inner = Array<Byte>(64, repeat: 0x36)
    let outer = Array<Byte>(64, repeat: 0x5c)
    for (i in 0..k.size) {
        inner[i] = inner[i] ^ k[i]
        outer[i] = outer[i] ^ k[i]
    }
    return sha256(joined([outer, sha256(joined([inner, data]))]))
}

func tlsPrf(secret: Array<Byte>, label: String, seed: Array<Byte>, size: Int64): Array<Byte> {
    let s = joined([label.toArray(), seed])
    let result = ArrayList<Byte>()
    var a = hmac256(secret, s)
    while (result.size < size) {
        result.add(all: hmac256(secret, joined([a, s])))
        a = hmac256(secret, a)
    }
    return result.toArray()[..size].clone()
}

// Algebraic AES S-box: no secret-indexed lookup tables.
func gf8(a: UInt8, b: UInt8): UInt8 {
    var x = UInt16(a)
    var y = UInt16(b)
    var result: UInt16 = 0
    for (_ in 0..8) {
        result = result ^ (x * (y & 1))
        x = ((x << 1) ^ (0x11b * (x >> 7))) & 255
        y = y >> 1
    }
    return UInt8(result)
}

func sbox(x: UInt8): UInt8 {
    let x2 = gf8(x, x);
    let x4 = gf8(x2, x2);
    let x8 = gf8(x4, x4);
    let x16 = gf8(x8, x8)
    let x32 = gf8(x16, x16);
    let x64 = gf8(x32, x32);
    let x128 = gf8(x64, x64)
    let v = UInt16(gf8(gf8(gf8(x2, x4), gf8(x8, x16)), gf8(gf8(x32, x64), x128)))
    return UInt8((v ^ ((v << 1) | (v >> 7)) ^ ((v << 2) | (v >> 6)) ^ ((v << 3) | (v >> 5)) ^ ((v << 4) | (v >> 4)) ^
        0x63) & 255)
}

class Aes128 {
    let keys: Array<Byte>
    init(key: Array<Byte>) {
        requireTls(key.size == 16, "AES-128 key length")
        keys = Array<Byte>(176, repeat: 0)
        for (i in 0..16) {
            keys[i] = key[i]
        }
        var rc: UInt8 = 1
        for (word in 4..44) {
            let t = Array<Byte>(4, {i => keys[(word - 1) * 4 + i]})
            if (word % 4 == 0) {
                let first = t[0]
                t[0] = sbox(t[1]) ^ rc
                t[1] = sbox(t[2])
                t[2] = sbox(t[3])
                t[3] = sbox(first)
                rc = gf8(rc, 2)
            }
            for (i in 0..4) {
                keys[word * 4 + i] = keys[(word - 4) * 4 + i] ^ t[i]
            }
        }
    }
    func encrypt(block: Array<Byte>): Array<Byte> {
        requireTls(block.size == 16, "AES block length")
        var s = Array<Byte>(16, {i => block[i] ^ keys[i]})
        for (round in 1..11) {
            let previous = s
            s = Array<Byte>(16, {i => sbox(previous[((i / 4 + i % 4) % 4) * 4 + i % 4])})
            if (round < 10) {
                for (col in 0..4) {
                    let p = col * 4
                    let a = s[p];
                    let b = s[p + 1];
                    let c = s[p + 2];
                    let d = s[p + 3]
                    let all = a ^ b ^ c ^ d
                    s[p] = a ^ all ^ gf8(a ^ b, 2)
                    s[p + 1] = b ^ all ^ gf8(b ^ c, 2)
                    s[p + 2] = c ^ all ^ gf8(c ^ d, 2)
                    s[p + 3] = d ^ all ^ gf8(d ^ a, 2)
                }
            }
            for (i in 0..16) {
                s[i] = s[i] ^ keys[round * 16 + i]
            }
        }
        return s
    }
}

func gf128(x: Array<Byte>, y: Array<Byte>): Array<Byte> {
    let z = Array<Byte>(16, repeat: 0)
    let v = y.clone()
    for (bit in 0..128) {
        let select = UInt8((UInt16(x[bit / 8]) >> UInt16(7 - bit % 8)) & 1)
        for (i in 0..16) {
            z[i] = z[i] ^ (v[i] * select)
        }
        let low = v[15] & 1
        for (i in 0..16) {
            let j = 15 - i
            v[j] = (v[j] >> 1) | if (j > 0) {
                (v[j - 1] & 1) << 7
            } else {
                0
            }
        }
        v[0] = v[0] ^ (0xe1 * low)
    }
    return z
}

class Gcm128 {
    let aes: Aes128
    let h: Array<Byte>
    init(key: Array<Byte>) {
        aes = Aes128(key)
        h = aes.encrypt(Array<Byte>(16, repeat: 0))
    }
    func hash(aad: Array<Byte>, data: Array<Byte>): Array<Byte> {
        var s = Array<Byte>(16, repeat: 0)
        for (part in [aad, data, joined([be(UInt64(aad.size) * 8, 8), be(UInt64(data.size) * 8, 8)])]) {
            var pos: Int64 = 0
            while (pos < part.size) {
                for (i in 0..min(16, part.size - pos)) {
                    s[i] = s[i] ^ part[pos + i]
                }
                s = gf128(s, h)
                pos += 16
            }
        }
        return s
    }
    func crypt(nonce: Array<Byte>, data: Array<Byte>): Array<Byte> {
        requireTls(nonce.size == 12 && data.size <= 16384, "GCM input limit")
        let result = Array<Byte>(data.size, repeat: 0)
        var pos: Int64 = 0
        var counter: UInt64 = 2
        while (pos < data.size) {
            let pad = aes.encrypt(joined([nonce, be(counter, 4)]))
            for (i in 0..min(16, data.size - pos)) {
                result[pos + i] = data[pos + i] ^ pad[i]
            }
            pos += 16
            counter++
        }
        return result
    }
    func tag(nonce: Array<Byte>, aad: Array<Byte>, cipher: Array<Byte>): Array<Byte> {
        let mask = aes.encrypt(joined([nonce, [0, 0, 0, 1]]))
        let s = hash(aad, cipher)
        return Array<Byte>(16, {i => s[i] ^ mask[i]})
    }
    func seal(nonce: Array<Byte>, aad: Array<Byte>, plain: Array<Byte>): Array<Byte> {
        let cipher = crypt(nonce, plain)
        return joined([cipher, tag(nonce, aad, cipher)])
    }
    func open(nonce: Array<Byte>, aad: Array<Byte>, sealed: Array<Byte>): Array<Byte> {
        requireTls(sealed.size >= 16 && sealed.size <= 16400, "Invalid GCM length")
        let cipher = sealed[..sealed.size - 16]
        requireTls(equalBytes(tag(nonce, aad, cipher), sealed[sealed.size - 16..]), "TLS authentication failed")
        return crypt(nonce, cipher)
    }
}
