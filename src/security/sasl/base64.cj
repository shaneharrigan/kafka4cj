package kafka4cj.security.sasl

import std.collection.ArrayList
import kafka4cj.KafkaProtocolError

public func base64Encode(data: Array<Byte>): String {
    let alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toArray()
    let result = ArrayList<Byte>()
    var i: Int64 = 0
    while (i < data.size) {
        let a = UInt32(data[i])
        let b: UInt32 = if (i + 1 < data.size) {
            UInt32(data[i + 1])
        } else {
            0
        }
        let c: UInt32 = if (i + 2 < data.size) {
            UInt32(data[i + 2])
        } else {
            0
        }
        let n = (a << 16) | (b << 8) | c
        result.add(alphabet[Int64((n >> 18) & 63)])
        result.add(alphabet[Int64((n >> 12) & 63)])
        result.add(if (i + 1 < data.size) {
            alphabet[Int64((n >> 6) & 63)]
        } else {
            61
        })
        result.add(if (i + 2 < data.size) {
            alphabet[Int64(n & 63)]
        } else {
            61
        })
        i += 3
    }
    return String.fromUtf8(result.toArray())
}

public func base64Decode(value: String): Array<Byte> {
    let data = value.toArray()
    if (data.size % 4 != 0 || data.size > 65536) {
        throw KafkaProtocolError("Invalid base64 length")
    }
    let alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/".toArray()
    let result = ArrayList<Byte>()
    var i: Int64 = 0
    while (i < data.size) {
        var n: UInt32 = 0
        var padding: Int64 = 0
        for (j in 0..4) {
            var digit: UInt32 = 0
            if (data[i + j] == 61) {
                if (j < 2 || i + 4 != data.size) {
                    throw KafkaProtocolError("Invalid base64 padding")
                }
                padding++
            } else {
                if (padding != 0) {
                    throw KafkaProtocolError("Invalid base64 padding")
                }
                var found = false
                for (k in 0..64) {
                    if (alphabet[k] == data[i + j]) {
                        digit = UInt32(k)
                        found = true
                        break
                    }
                }
                if (!found) {
                    throw KafkaProtocolError("Invalid base64 character")
                }
            }
            n = (n << 6) | digit
        }
        if ((padding == 1 && (n & 255) != 0) || (padding == 2 && (n & 65535) != 0)) {
            throw KafkaProtocolError("Noncanonical base64 padding bits")
        }
        result.add(UInt8((n >> 16) & 255))
        if (padding < 2) {
            result.add(UInt8((n >> 8) & 255))
        }
        if (padding == 0) {
            result.add(UInt8(n & 255))
        }
        i += 4
    }
    return result.toArray()
}
