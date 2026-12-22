package kafka4cj.security.tls

class Cursor {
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
    func take(n: Int64): Array<Byte> {
        requireTls(n >= 0 && n <= remaining, "Truncated TLS encoding")
        let result = data[pos..pos + n]
        pos += n
        return result
    }
    func number(n: Int64): Int64 {
        var result: Int64 = 0
        for (b in take(n)) {
            result = result * 256 + Int64(b)
        }
        return result
    }
    func vector(n: Int64): Array<Byte> {
        take(number(n))
    }
    func end(): Unit {
        requireTls(remaining == 0, "Trailing TLS data")
    }
    func der(tag: UInt8): Array<Byte> {
        requireTls(number(1) == Int64(tag), "Unexpected DER tag")
        var length = number(1)
        if (length >= 128) {
            let count = length - 128
            requireTls(count >= 1 && count <= 3, "Unsupported DER length")
            let bytes = take(count)
            requireTls(bytes[0] != 0, "Non-minimal DER length")
            length = 0
            for (b in bytes) {
                length = length * 256 + Int64(b)
            }
            requireTls(length >= 128, "Non-minimal DER length")
        }
        return take(length)
    }
}

func rsaModulus(cert: Array<Byte>): Array<Byte> {
    let outer = Cursor(cert)
    let certificate = Cursor(outer.der(0x30))
    outer.end()
    let tbs = Cursor(certificate.der(0x30))
    certificate.der(0x30)
    let signature = certificate.der(0x03)
    requireTls(signature.size > 1 && signature[0] == 0, "Invalid certificate signature")
    certificate.end()
    if (tbs.remaining > 0 && tbs.data[0] == 0xa0) {
        let version = Cursor(tbs.der(0xa0))
        let v = version.der(0x02)
        requireTls(v.size == 1 && v[0] <= 2, "Invalid certificate version")
        version.end()
    }
    tbs.der(0x02) // serial
    tbs.der(0x30) // signature algorithm
    tbs.der(0x30) // issuer
    tbs.der(0x30) // validity: trust is exclusively the out-of-band exact-certificate pin.
    tbs.der(0x30) // subject
    let spki = Cursor(tbs.der(0x30))
    let algorithm = Cursor(spki.der(0x30))
    requireTls(equalBytes(algorithm.der(0x06), [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 1, 1, 1]),
        "Certificate is not rsaEncryption")
    requireTls(algorithm.der(0x05).isEmpty(), "Invalid RSA parameters")
    algorithm.end()
    let bits = spki.der(0x03)
    spki.end()
    requireTls(bits.size > 1 && bits[0] == 0, "Invalid RSA bit string")
    let bitCursor = Cursor(bits[1..])
    let key = Cursor(bitCursor.der(0x30))
    bitCursor.end()
    let modulus = key.der(0x02)
    requireTls(equalBytes(key.der(0x02), [1, 0, 1]), "Only RSA exponent 65537 is supported")
    key.end()
    requireTls(
        modulus.size >= 257 && modulus.size <= 1025 && modulus[0] == 0 && (modulus[1] & 128) != 0 &&
            (modulus[modulus.size - 1] & 1) == 1 && (modulus.size - 1) % 32 == 0,
        "RSA modulus must be 2048..8192 bits, in multiples of 256")
    return modulus[1..].clone()
}

// Fixed-width Montgomery arithmetic; all branches/loop bounds depend only on public parameters.
class RsaPublic {
    let modulus: Array<UInt64>
    let count: Int64
    let inverse: UInt64

    @OverflowWrapping
    init(bytes: Array<Byte>) {
        count = bytes.size / 2
        modulus = Array<UInt64>(count,
            {i => UInt64(bytes[bytes.size - 2 * i - 1]) | (UInt64(bytes[bytes.size - 2 * i - 2]) << 8)})
        var inv: UInt64 = 1
        for (_ in 0..4) {
            inv = (inv * (2 - modulus[0] * inv)) & 65535
        }
        inverse = (0 - inv) & 65535
    }
    func subtract(t: Array<UInt64>): Array<UInt64> {
        let difference = Array<UInt64>(count, repeat: 0)
        var borrow: UInt64 = 0
        for (j in 0..count) {
            let v = t[j] + 65536 - modulus[j] - borrow
            difference[j] = v & 65535
            borrow = 1 - (v >> 16)
        }
        let select = (t[count] + 2 - borrow) >> 1
        return Array<UInt64>(count, {i => difference[i] * select + t[i] * (1 - select)})
    }
    func doubleMod(a: Array<UInt64>): Array<UInt64> {
        let t = Array<UInt64>(count + 1, repeat: 0)
        var carry: UInt64 = 0
        for (j in 0..count) {
            let v = a[j] * 2 + carry
            t[j] = v & 65535
            carry = v >> 16
        }
        t[count] = carry
        return subtract(t)
    }
    func montgomery(a: Array<UInt64>, b: Array<UInt64>): Array<UInt64> {
        let t = Array<UInt64>(count + 1, repeat: 0)
        for (i in 0..count) {
            var carry: UInt64 = 0
            for (j in 0..count) {
                let v = t[j] + a[j] * b[i] + carry
                t[j] = v & 65535
                carry = v >> 16
            }
            t[count] += carry
            let m = (t[0] * inverse) & 65535
            carry = 0
            for (j in 0..count) {
                let v = t[j] + m * modulus[j] + carry
                if (j > 0) {
                    t[j - 1] = v & 65535
                }
                carry = v >> 16
            }
            let v = t[count] + carry
            t[count - 1] = v & 65535
            t[count] = v >> 16
        }
        return subtract(t)
    }
    func encrypt(encoded: Array<Byte>): Array<Byte> {
        requireTls(encoded.size == count * 2 && encoded[0] == 0, "Invalid RSA encoded message")
        var base = Array<UInt64>(count, {
            i => UInt64(encoded[encoded.size - 2 * i - 1]) | (UInt64(encoded[encoded.size - 2 * i - 2]) << 8)
        })
        for (_ in 0..count * 16) {
            base = doubleMod(base)
        }
        var result = base
        for (_ in 0..16) {
            result = montgomery(result, result)
        }
        result = montgomery(result, base)
        let one = Array<UInt64>(count, repeat: 0)
        one[0] = 1
        result = montgomery(result, one)
        let output = result
        return Array<Byte>(encoded.size, {i => UInt8((output[count - 1 - i / 2] >> UInt64(8 * (1 - i % 2))) & 255)})
    }
}

func secureBytes(entropy: (Int64) -> Array<Byte>, count: Int64): Array<Byte> {
    let bytes = entropy(count)
    requireTls(bytes.size == count, "Entropy callback returned incorrect length")
    return bytes.clone()
}

func rsaPremaster(modulus: Array<Byte>, premaster: Array<Byte>, entropy: (Int64) -> Array<Byte>): Array<Byte> {
    let size = modulus.size
    requireTls(premaster.size == 48, "Invalid premaster length")
    let encoded = Array<Byte>(size, repeat: 0)
    encoded[1] = 2
    var offset: Int64 = 2
    // Rejection sampling (RFC 8017); fail rather than loop forever with a broken entropy source.
    for (_ in 0..32) {
        if (offset >= size - 49) {
            break
        }
        for (b in secureBytes(entropy, size - 49 - offset)) {
            if (b != 0) {
                encoded[offset] = b
                offset++
            }
        }
    }
    requireTls(offset == size - 49, "Entropy source failed RSA padding generation")
    for (i in 0..48) {
        encoded[size - 48 + i] = premaster[i]
    }
    return RsaPublic(modulus).encrypt(encoded)
}
