package kafka4cj.compression

class ZstdState {
    var huffman: Option<ZstdHuffman> = None
    var literalTable: Option<FseTable> = None
    var offsetTable: Option<FseTable> = None
    var matchTable: Option<FseTable> = None
    let offsets: Array<Int64> = [1, 4, 8]
    let window: Int64
    let frameStart: Int64
    let maxBlock: Int64
    init(window: Int64, frameStart: Int64) {
        this.window = window
        this.frameStart = frameStart
        maxBlock = if (window < 131072) {
            window
        } else {
            131072
        }
    }

    func literals(r: Input, limit: Int64): Array<Byte> {
        let first = r.byte()
        let kind = first & 3
        let format = (first >> 2) & 3
        var regenerated = 0i64
        if (kind <= 1) {
            regenerated = if ((format & 1) == 0) {
                first >> 3
            } else if (format == 1) {
                (first >> 4) + (r.byte() << 4)
            } else {
                (first >> 4) + (Int64(r.le(2)) << 4)
            }
            if (regenerated > maxBlock || regenerated > limit) {
                throw CompressionError("Zstandard literals exceed output limit")
            }
            if (kind == 0) {
                return r.take(regenerated)
            }
            let value = UInt8(r.byte())
            return Array<Byte>(regenerated, repeat: value)
        }
        let sizeBits = if (format < 2) {
            10
        } else if (format == 2) {
            14
        } else {
            18
        }
        let headerSize = if (format < 2) {
            3
        } else if (format == 2) {
            4
        } else {
            5
        }
        let header = UInt64(first) | (r.le(headerSize - 1) << 8)
        regenerated = Int64((header >> 4) & ((1u64 << UInt64(sizeBits)) - 1))
        let compressed = Int64(header >> UInt64(4 + sizeBits))
        if (regenerated > maxBlock || regenerated > limit) {
            throw CompressionError("Zstandard literals exceed output limit")
        }
        let input = Input(r.take(compressed))
        if (kind == 2) {
            huffman = Some(ZstdHuffman(input))
        }
        let table = if (let Some(t) <- huffman) {
            t
        } else {
            throw CompressionError("Missing previous Zstandard Huffman table")
        }
        let out = Output(regenerated)
        if (format == 0) {
            table.decode(input.take(input.remaining), regenerated, out)
        } else {
            if (regenerated < 6) {
                throw CompressionError("Invalid four-stream Zstandard literal size")
            }
            let a = Int64(input.le(2))
            let b = Int64(input.le(2))
            let c = Int64(input.le(2))
            let d = input.remaining - a - b - c
            if (a == 0 || b == 0 || c == 0 || d <= 0) {
                throw CompressionError("Invalid Zstandard Huffman jump table")
            }
            let segment = (regenerated + 3) / 4
            table.decode(input.take(a), segment, out)
            table.decode(input.take(b), segment, out)
            table.decode(input.take(c), segment, out)
            table.decode(input.take(d), regenerated - 3 * segment, out)
        }
        return out.array()
    }

    func table(r: Input, mode: Int64, kind: Int64): FseTable {
        let maximum = if (kind == 0) {
            35
        } else if (kind == 1) {
            31
        } else {
            52
        }
        if (mode == 3) {
            let previous = if (kind == 0) {
                literalTable
            } else if (kind == 1) {
                offsetTable
            } else {
                matchTable
            }
            if (let Some(t) <- previous) {
                return t
            }
            throw CompressionError("Missing previous Zstandard FSE table")
        }
        if (mode == 1) {
            let symbol = r.byte()
            if (symbol > maximum) {
                throw CompressionError("Invalid Zstandard RLE sequence symbol")
            }
            return FseTable(symbol)
        }
        if (mode == 2) {
            return readFse(r, maximum, if (kind == 1) {
                8
            } else {
                9
            })
        }
        if (kind == 0) {
            return FseTable([4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1,
                1, -1, -1, -1, -1], 6)
        }
        if (kind == 1) {
            return FseTable([1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1],
                5)
        }
        return FseTable(
            [1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1], 6)
    }

    func block(data: Array<Byte>, out: Output): Unit {
        let start = out.size
        let r = Input(data)
        let literal = literals(r, out.limit - out.size)
        let first = r.byte()
        let count = if (first < 128) {
            first
        } else if (first < 255) {
            ((first - 128) << 8) + r.byte()
        } else {
            Int64(r.le(2)) + 0x7f00
        }
        if (count == 0) {
            if (r.remaining != 0) {
                throw CompressionError("Trailing Zstandard zero-sequence data")
            }
            out.raw(literal)
            return
        }
        if (count > maxBlock / 3) {
            throw CompressionError("Too many Zstandard sequences")
        }
        let modes = r.byte()
        if ((modes & 3) != 0) {
            throw CompressionError("Reserved Zstandard sequence mode bits")
        }
        let lt = table(r, modes >> 6, 0)
        let ot = table(r, (modes >> 4) & 3, 1)
        let mt = table(r, (modes >> 2) & 3, 2)
        literalTable = Some(lt)
        offsetTable = Some(ot)
        matchTable = Some(mt)
        let bits = ReverseBits(r.take(r.remaining))
        var ls = bits.bits(lt.log)
        var os = bits.bits(ot.log)
        var ms = bits.bits(mt.log)
        let lengthBase: Array<Int64> = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 20, 22, 24, 28, 32,
            40, 48, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536]
        let lengthExtra: Array<Int64> = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7,
            8, 9, 10, 11, 12, 13, 14, 15, 16]
        let matchBase: Array<Int64> = [3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
            25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027,
            2051, 4099, 8195, 16387, 32771, 65539]
        let matchExtra: Array<Int64> = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
        var lp = 0i64
        for (i in 0..count) {
            let lc = lt.symbols[ls]
            let oc = ot.symbols[os]
            let mc = mt.symbols[ms]
            let offsetValue = (1i64 << UInt64(oc)) + bits.bits(oc)
            let matchLength = matchBase[mc] + bits.bits(matchExtra[mc])
            let literalLength = lengthBase[lc] + bits.bits(lengthExtra[lc])
            if (literalLength > literal.size - lp) {
                throw CompressionError("Zstandard literal length exceeds literals")
            }
            if (literalLength + matchLength > maxBlock - (out.size - start)) {
                throw CompressionError("Zstandard decoded block exceeds maximum")
            }
            out.raw(literal[lp..lp + literalLength].clone())
            lp += literalLength
            var distance = 0i64
            if (offsetValue > 3) {
                distance = offsetValue - 3
                offsets[2] = offsets[1]
                offsets[1] = offsets[0]
                offsets[0] = distance
            } else {
                let index = offsetValue - 1 + if (literalLength == 0) {
                    1
                } else {
                    0
                }
                distance = if (index == 3) {
                    offsets[0] - 1
                } else {
                    offsets[index]
                }
                if (index > 1) {
                    offsets[2] = offsets[1]
                }
                if (index > 0) {
                    offsets[1] = offsets[0]
                    offsets[0] = distance
                }
            }
            if (distance > window) {
                throw CompressionError("Zstandard match exceeds window")
            }
            out.copy(distance, matchLength, start: frameStart)
            if (i + 1 < count) {
                ls = lt.bases[ls] + bits.bits(lt.widths[ls])
                ms = mt.bases[ms] + bits.bits(mt.widths[ms])
                os = ot.bases[os] + bits.bits(ot.widths[os])
            }
        }
        bits.finish()
        if (literal.size - lp > maxBlock - (out.size - start)) {
            throw CompressionError("Zstandard decoded block exceeds maximum")
        }
        out.raw(literal[lp..literal.size].clone())
    }
}

func zstdRawLiterals(out: Output, literal: Array<Byte>): Unit {
    let size = literal.size
    if (size < 32) {
        out.byte(size << 3)
    } else if (size < 4096) {
        out.le((UInt64(size) << 4) | 4, 2)
    } else {
        out.le((UInt64(size) << 4) | 12, 3)
    }
    out.raw(literal)
}

func zstdEncodeBlock(data: Array<Byte>): Array<Byte> {
    let heads = Array<Int64>(65536, repeat: -1)
    var matchStart = 0i64
    var matchLength = 0i64
    var distance = 0i64
    for (pos in 0..data.size - 2) {
        let hash = matchHash(data, pos)
        let previous = heads[hash]
        heads[hash] = pos
        if (previous < 0) {
            continue
        }
        var length = 0i64
        while (pos + length < data.size && data[previous + length] == data[pos + length]) {
            length++
        }
        if (length > matchLength) {
            matchStart = pos
            matchLength = length
            distance = pos - previous
        }
        if (length >= 64) {
            break
        }
    }
    if (matchLength < 12) {
        return data
    }
    let lengthBase: Array<Int64> = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 20, 22, 24, 28, 32, 40,
        48, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536]
    let lengthExtra: Array<Int64> = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8,
        9, 10, 11, 12, 13, 14, 15, 16]
    let matchBase: Array<Int64> = [3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25,
        26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027, 2051, 4099,
        8195, 16387, 32771, 65539]
    let matchExtra: Array<Int64> = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]
    var lc = 0i64
    while (lc < 35 && lengthBase[lc + 1] <= matchStart) {
        lc++
    }
    var mc = 0i64
    while (mc < 52 && matchBase[mc + 1] <= matchLength) {
        mc++
    }
    let offsetValue = distance + 3
    let oc = highBit(offsetValue)
    let out = Output(Int64.Max)
    let literal = Output(Int64.Max)
    literal.raw(data[0..matchStart].clone())
    literal.raw(data[matchStart + matchLength..data.size].clone())
    zstdRawLiterals(out, literal.array())
    out.byte(1)
    out.byte(0x54)
    out.byte(lc)
    out.byte(oc)
    out.byte(mc)
    let bits = LittleBits(out)
    bits.bits(matchStart - lengthBase[lc], lengthExtra[lc])
    bits.bits(matchLength - matchBase[mc], matchExtra[mc])
    bits.bits(offsetValue - (1i64 << UInt64(oc)), oc)
    bits.bits(1, 1)
    bits.finish()
    return out.array()
}

func zstdCompress(data: Array<Byte>): Array<Byte> {
    let out = Output(Int64.Max)
    out.le(0xfd2fb528, 4)
    let wide = data.size > 4294967295
    out.byte(if (wide) {
        0xe4
    } else {
        0xa4
    })
    out.le(UInt64(data.size), if (wide) {
        8
    } else {
        4
    })
    var pos = 0i64
    while (true) {
        let n = if (data.size - pos > 131072) {
            131072
        } else {
            data.size - pos
        }
        let last = pos + n == data.size
        let block = data[pos..pos + n].clone()
        let compressed = zstdEncodeBlock(block)
        let useCompressed = compressed.size < block.size
        let length = if (useCompressed) {
            compressed.size
        } else {
            n
        }
        let kind = if (useCompressed) {
            4u64
        } else {
            0u64
        }
        out.le((UInt64(length) << 3) | kind | if (last) {
            1u64
        } else {
            0u64
        }, 3)
        out.raw(if (useCompressed) {
            compressed
        } else {
            block
        })
        pos += n
        if (last) {
            break
        }
    }
    out.le(xxh64(data) & 0xffffffff, 4)
    return out.array()
}

func zstdDecompress(data: Array<Byte>, limit: Int64): Array<Byte> {
    let r = Input(data)
    let out = Output(limit)
    var frames = 0i64
    while (r.remaining > 0) {
        let magic = r.le(4)
        if (magic >= 0x184d2a50 && magic <= 0x184d2a5f) {
            r.take(Int64(r.le(4)));
            frames++;
            continue
        }
        if (magic != 0xfd2fb528) {
            throw CompressionError("Invalid Zstandard frame magic")
        }
        frames++
        let descriptor = r.byte()
        if ((descriptor & 8) != 0) {
            throw CompressionError("Reserved Zstandard frame descriptor bit")
        }
        let single = (descriptor & 32) != 0
        var window = 0u64
        if (!single) {
            let wd = r.byte()
            let base = 1u64 << UInt64(10 + (wd >> 3))
            window = base + (base >> 3) * UInt64(wd & 7)
        }
        let dictFlag = descriptor & 3
        let dictSize = if (dictFlag == 3) {
            4
        } else {
            dictFlag
        }
        if (r.le(dictSize) != 0) {
            throw CompressionError("Zstandard dictionaries are not supported")
        }
        let sizeFlag = descriptor >> 6
        let sizeBytes = if (sizeFlag == 0) {
            if (single) {
                1
            } else {
                0
            }
        } else {
            1i64 << UInt64(sizeFlag)
        }
        var contentSize = r.le(sizeBytes)
        if (sizeBytes == 2) {
            contentSize += 256
        }
        if (sizeBytes != 0 && contentSize > UInt64(limit - out.size)) {
            throw CompressionError("Zstandard content size exceeds output limit")
        }
        if (single) {
            window = contentSize
        }
        let start = out.size
        let state = ZstdState(Int64(window), start)
        var last = false
        while (!last) {
            let header = r.le(3)
            last = (header & 1) != 0
            let kind = (header >> 1) & 3
            let length = Int64(header >> 3)
            if (length > state.maxBlock) {
                throw CompressionError("Zstandard block length exceeds maximum")
            }
            if (kind == 0) {
                out.raw(r.take(length))
            } else if (kind == 1) {
                let b = r.byte()
                out.check(length)
                for (_ in 0..length) {
                    out.byte(b)
                }
            } else if (kind == 2) {
                state.block(r.take(length), out)
            } else {
                throw CompressionError("Reserved Zstandard block type")
            }
            if (sizeBytes != 0 && UInt64(out.size - start) > contentSize) {
                throw CompressionError("Zstandard content size mismatch")
            }
        }
        if (sizeBytes != 0 && UInt64(out.size - start) != contentSize) {
            throw CompressionError("Zstandard content size mismatch")
        }
        if ((descriptor & 4) != 0) {
            if (r.le(4) != (xxh64(out.array()[start..out.size].clone()) & 0xffffffff)) {
                throw CompressionError("Zstandard content checksum mismatch")
            }
        }
    }
    if (frames == 0) {
        throw CompressionError("Missing Zstandard frame")
    }
    return out.array()
}
