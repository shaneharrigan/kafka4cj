package kafka4cj.compression

class DeflateBits {
    let input: Input
    var value = 0u64
    var count: Int64 = 0
    init(input: Input) {
        this.input = input
    }
    func bits(n: Int64): Int64 {
        while (count < n) {
            value = value | (UInt64(input.byte()) << UInt64(count))
            count += 8
        }
        let result = Int64(value & ((1u64 << UInt64(n)) - 1))
        value = value >> UInt64(n)
        count -= n
        return result
    }
    func align(): Unit {
        value = 0
        count = 0
    }
}

class DeflateTree {
    let counts = Array<Int64>(16, repeat: 0)
    let symbols: Array<Int64>
    init(lengths: Array<Int64>, allowEmpty!: Bool = false, complete!: Bool = false) {
        for (n in lengths) {
            if (n < 0 || n > 15) {
                throw CompressionError("Invalid Huffman code length")
            }
            counts[n]++
        }
        let used = lengths.size - counts[0]
        var left = 1i64
        for (i in 1..16) {
            left = left * 2 - counts[i]
            if (left < 0) {
                throw CompressionError("Oversubscribed Huffman tree")
            }
        }
        if (used == 0 && !allowEmpty) {
            throw CompressionError("Empty Huffman tree")
        }
        if (left > 0 && (complete || used > 1 || (used == 1 && counts[1] != 1))) {
            throw CompressionError("Incomplete Huffman tree")
        }
        let offsets = Array<Int64>(16, repeat: 0)
        for (i in 1..15) {
            offsets[i + 1] = offsets[i] + counts[i]
        }
        symbols = Array<Int64>(used, repeat: 0)
        for (i in 0..lengths.size) {
            let n = lengths[i]
            if (n != 0) {
                symbols[offsets[n]] = i
                offsets[n]++
            }
        }
    }
    func decode(bits: DeflateBits): Int64 {
        var code = 0i64
        var first = 0i64
        var index = 0i64
        for (length in 1..16) {
            code = (code << 1) | bits.bits(1)
            let count = counts[length]
            if (code >= first && code - first < count) {
                return symbols[index + code - first]
            }
            index += count
            first = (first + count) << 1
        }
        throw CompressionError("Invalid Huffman code")
    }
}

func inflate(bits: DeflateBits, out: Output, start: Int64): Unit {
    let lengthBase: Array<Int64> = [3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99,
        115, 131, 163, 195, 227, 258]
    let lengthBits: Array<Int64> = [0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5,
        0]
    let distBase: Array<Int64> = [1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769, 1025,
        1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577]
    let distBits: Array<Int64> = [0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11, 12,
        12, 13, 13]
    var last = false
    while (!last) {
        last = bits.bits(1) != 0
        let kind = bits.bits(2)
        if (kind == 0) {
            bits.align()
            let n = bits.input.le(2)
            if ((n ^ bits.input.le(2)) != 65535) {
                throw CompressionError("Invalid DEFLATE stored length")
            }
            out.raw(bits.input.take(Int64(n)))
            continue
        }
        if (kind == 3) {
            throw CompressionError("Reserved DEFLATE block type")
        }
        var literals = Array<Int64>(288, repeat: 0)
        var distances = Array<Int64>(32, repeat: 5)
        if (kind == 1) {
            for (i in 0..288) {
                literals[i] = if (i < 144) {
                    8
                } else if (i < 256) {
                    9
                } else if (i < 280) {
                    7
                } else {
                    8
                }
            }
        } else {
            let nl = bits.bits(5) + 257
            let nd = bits.bits(5) + 1
            let nc = bits.bits(4) + 4
            if (nl > 286) {
                throw CompressionError("Invalid DEFLATE literal count")
            }
            let permutation: Array<Int64> = [16, 17, 18, 0, 8, 7, 9, 6, 10, 5, 11, 4, 12, 3, 13, 2, 14, 1, 15]
            let codeLengths = Array<Int64>(19, repeat: 0)
            for (i in 0..nc) {
                codeLengths[permutation[i]] = bits.bits(3)
            }
            let tree = DeflateTree(codeLengths, complete: true)
            let lengths = Array<Int64>(nl + nd, repeat: 0)
            var i = 0i64
            while (i < lengths.size) {
                let c = tree.decode(bits)
                if (c <= 15) {
                    lengths[i] = c
                    i++;
                    continue
                }
                var n = 0i64
                var value = 0i64
                if (c == 16) {
                    if (i == 0) {
                        throw CompressionError("Invalid Huffman repeat")
                    }
                    n = 3 + bits.bits(2)
                    value = lengths[i - 1]
                } else if (c == 17) {
                    n = 3 + bits.bits(3)
                } else {
                    n = 11 + bits.bits(7)
                }
                if (n > lengths.size - i) {
                    throw CompressionError("Huffman repeat exceeds tree")
                }
                for (_ in 0..n) {
                    lengths[i] = value
                    i++
                }
            }
            literals = lengths[0..nl].clone()
            distances = lengths[nl..nl + nd].clone()
        }
        if (literals[256] == 0) {
            throw CompressionError("Missing DEFLATE end code")
        }
        let lt = DeflateTree(literals)
        let dt = DeflateTree(distances, allowEmpty: true)
        while (true) {
            let symbol = lt.decode(bits)
            if (symbol < 256) {
                out.byte(symbol);
                continue
            }
            if (symbol == 256) {
                break
            }
            if (symbol > 285) {
                throw CompressionError("Reserved DEFLATE length code")
            }
            let li = symbol - 257
            let length = lengthBase[li] + bits.bits(lengthBits[li])
            let di = dt.decode(bits)
            if (di >= 30) {
                throw CompressionError("Reserved DEFLATE distance code")
            }
            out.copy(distBase[di] + bits.bits(distBits[di]), length, start: start)
        }
    }
    bits.align()
}

func reverseCode(value: Int64, width: Int64): Int64 {
    var result = 0i64
    for (i in 0..width) {
        result = (result << 1) | ((value >> UInt64(i)) & 1)
    }
    return result
}

func fixedSymbol(bits: LittleBits, symbol: Int64): Unit {
    if (symbol < 144) {
        bits.bits(reverseCode(48 + symbol, 8), 8)
    } else if (symbol < 256) {
        bits.bits(reverseCode(400 + symbol - 144, 9), 9)
    } else if (symbol < 280) {
        bits.bits(reverseCode(symbol - 256, 7), 7)
    } else {
        bits.bits(reverseCode(192 + symbol - 280, 8), 8)
    }
}

func fixedDeflate(data: Array<Byte>): Array<Byte> {
    let out = Output(Int64.Max)
    let bits = LittleBits(out)
    bits.bits(3, 3)
    let heads = Array<Int64>(65536, repeat: -1)
    let lengthBase: Array<Int64> = [3, 4, 5, 6, 7, 8, 9, 10, 11, 13, 15, 17, 19, 23, 27, 31, 35, 43, 51, 59, 67, 83, 99,
        115, 131, 163, 195, 227, 258]
    let lengthExtra: Array<Int64> = [0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5,
        0]
    let distanceBase: Array<Int64> = [1, 2, 3, 4, 5, 7, 9, 13, 17, 25, 33, 49, 65, 97, 129, 193, 257, 385, 513, 769,
        1025, 1537, 2049, 3073, 4097, 6145, 8193, 12289, 16385, 24577]
    let distanceExtra: Array<Int64> = [0, 0, 0, 0, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 8, 8, 9, 9, 10, 10, 11, 11,
        12, 12, 13, 13]
    var pos = 0i64
    while (pos < data.size) {
        var length = 0i64
        var distance = 0i64
        if (pos + 2 < data.size) {
            let hash = matchHash(data, pos)
            let previous = heads[hash]
            heads[hash] = pos
            if (previous >= 0 && pos - previous <= 32768) {
                let maximum = if (data.size - pos > 258) {
                    258
                } else {
                    data.size - pos
                }
                while (length < maximum && data[previous + length] == data[pos + length]) {
                    length++
                }
                distance = pos - previous
            }
        }
        if (length < 3) {
            fixedSymbol(bits, Int64(data[pos]));
            pos++;
            continue
        }
        var lc = 0i64
        while (lc < 28 && lengthBase[lc + 1] <= length) {
            lc++
        }
        fixedSymbol(bits, lc + 257)
        bits.bits(length - lengthBase[lc], lengthExtra[lc])
        var dc = 0i64
        while (dc < 29 && distanceBase[dc + 1] <= distance) {
            dc++
        }
        bits.bits(reverseCode(dc, 5), 5)
        bits.bits(distance - distanceBase[dc], distanceExtra[dc])
        for (i in pos + 1..pos + length) {
            if (i + 2 < data.size) {
                heads[matchHash(data, i)] = i
            }
        }
        pos += length
    }
    fixedSymbol(bits, 256)
    bits.finish()
    return out.array()
}

func storedDeflate(data: Array<Byte>): Array<Byte> {
    let out = Output(Int64.Max)
    var pos = 0i64
    while (true) {
        let n = if (data.size - pos > 65535) {
            65535
        } else {
            data.size - pos
        }
        let last = pos + n == data.size
        out.byte(if (last) {
            1
        } else {
            0
        })
        out.le(UInt64(n), 2)
        out.le(UInt64(n ^ 65535), 2)
        out.raw(data[pos..pos + n].clone())
        pos += n
        if (last) {
            break
        }
    }
    return out.array()
}

func gzipCompress(data: Array<Byte>): Array<Byte> {
    let out = Output(Int64.Max)
    out.raw([31u8, 139, 8, 0, 0, 0, 0, 0, 0, 255])
    let fixed = fixedDeflate(data)
    let storedSize = data.size + 5 * (data.size / 65535 + 1)
    out.raw(if (fixed.size <= storedSize) {
        fixed
    } else {
        storedDeflate(data)
    })
    out.le(UInt64(crc32(data)), 4)
    out.le(UInt64(data.size) & 0xffffffff, 4)
    return out.array()
}

func gzipDecompress(data: Array<Byte>, limit: Int64): Array<Byte> {
    let r = Input(data)
    let out = Output(limit)
    if (r.remaining == 0) {
        throw CompressionError("Empty gzip input")
    }
    while (r.remaining > 0) {
        let headerStart = r.pos
        let magic = r.le(2)
        let method = r.byte()
        if (magic != 0x8b1f || method != 8) {
            throw CompressionError("Invalid gzip header")
        }
        let flags = r.byte()
        if ((flags & 224) != 0) {
            throw CompressionError("Reserved gzip flags")
        }
        r.take(6)
        if ((flags & 4) != 0) {
            r.take(Int64(r.le(2)))
        }
        if ((flags & 8) != 0) {
            while (r.byte() != 0) {}
        }
        if ((flags & 16) != 0) {
            while (r.byte() != 0) {}
        }
        if ((flags & 2) != 0) {
            let expected = UInt64(crc32(data[headerStart..r.pos].clone()) & 65535)
            if (r.le(2) != expected) {
                throw CompressionError("gzip header checksum mismatch")
            }
        }
        let start = out.size
        inflate(DeflateBits(r), out, start)
        let actual = crc32(out.array()[start..out.size].clone())
        if (r.le(4) != UInt64(actual)) {
            throw CompressionError("gzip data checksum mismatch")
        }
        if (r.le(4) != (UInt64(out.size - start) & 0xffffffff)) {
            throw CompressionError("gzip size mismatch")
        }
    }
    return out.array()
}
