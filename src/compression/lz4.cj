package kafka4cj.compression

func lz4WriteLength(out: Output, length: Int64): Unit {
    var remaining = length
    while (remaining >= 255) {
        out.byte(255);
        remaining -= 255
    }
    out.byte(remaining)
}

func lz4EncodeBlock(data: Array<Byte>): Array<Byte> {
    let out = Output(Int64.Max)
    let heads = Array<Int64>(65536, repeat: -1)
    var pos = 0i64
    var anchor = 0i64
    while (pos + 12 <= data.size) {
        let hash = matchHash(data, pos)
        let previous = heads[hash]
        heads[hash] = pos
        var length = 0i64
        if (previous >= 0 && pos - previous <= 65535) {
            while (pos + length < data.size - 5 && data[previous + length] == data[pos + length]) {
                length++
            }
        }
        if (length < 4) {
            pos++;
            continue
        }
        let literals = pos - anchor
        let matchLength = length - 4
        out.byte((if (literals < 15) {
            literals
        } else {
            15
        }) * 16 + if (matchLength < 15) {
            matchLength
        } else {
            15
        })
        if (literals >= 15) {
            lz4WriteLength(out, literals - 15)
        }
        out.raw(data[anchor..pos].clone())
        out.le(UInt64(pos - previous), 2)
        if (matchLength >= 15) {
            lz4WriteLength(out, matchLength - 15)
        }
        pos += length
        anchor = pos
    }
    let tail = data.size - anchor
    out.byte((if (tail < 15) {
        tail
    } else {
        15
    }) * 16)
    if (tail >= 15) {
        lz4WriteLength(out, tail - 15)
    }
    out.raw(data[anchor..data.size].clone())
    return out.array()
}

func lz4Compress(data: Array<Byte>): Array<Byte> {
    let out = Output(Int64.Max)
    out.le(0x184d2204, 4)
    let descriptor = Output(Int64.Max)
    descriptor.byte(0x6c)
    descriptor.byte(0x40)
    descriptor.le(UInt64(data.size), 8)
    out.raw(descriptor.array())
    out.byte(Int64((xxh32(descriptor.array()) >> 8) & 255))
    var pos = 0i64
    while (pos < data.size) {
        let n = if (data.size - pos > 65536) {
            65536
        } else {
            data.size - pos
        }
        let block = data[pos..pos + n].clone()
        let compressed = lz4EncodeBlock(block)
        if (compressed.size < n) {
            out.le(UInt64(compressed.size), 4)
            out.raw(compressed)
        } else {
            out.le(UInt64(n) | 0x80000000, 4)
            out.raw(block)
        }
        pos += n
    }
    out.le(0, 4)
    out.le(UInt64(xxh32(data)), 4)
    return out.array()
}

func lz4Length(r: Input, base: Int64): Int64 {
    var length = base
    if (base == 15) {
        while (true) {
            let b = r.byte()
            if (length > Int64.Max - b) {
                throw CompressionError("LZ4 length overflow")
            }
            length += b
            if (b != 255) {
                break
            }
        }
    }
    return length
}

func lz4Block(data: Array<Byte>, out: Output, start: Int64, maxBlock: Int64): Unit {
    let r = Input(data)
    let blockStart = out.size
    while (r.remaining > 0) {
        let token = r.byte()
        let literalLength = lz4Length(r, token >> 4)
        if (literalLength > maxBlock - (out.size - blockStart)) {
            throw CompressionError("LZ4 block exceeds maximum size")
        }
        out.raw(r.take(literalLength))
        if (r.remaining == 0) {
            return
        }
        let distance = Int64(r.le(2))
        let length = lz4Length(r, token & 15) + 4
        if (length > maxBlock - (out.size - blockStart)) {
            throw CompressionError("LZ4 block exceeds maximum size")
        }
        out.copy(distance, length, start: start)
        if (r.remaining == 0) {
            throw CompressionError("LZ4 block missing final literals")
        }
    }
    throw CompressionError("Empty compressed LZ4 block")
}

func lz4Decompress(data: Array<Byte>, limit: Int64): Array<Byte> {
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
        if (magic != 0x184d2204) {
            throw CompressionError("Invalid LZ4 frame magic")
        }
        frames++
        let headerStart = r.pos
        let flags = r.byte()
        let bd = r.byte()
        if ((flags >> 6) != 1 || (flags & 2) != 0 || (bd & 143) != 0) {
            throw CompressionError("Invalid LZ4 frame descriptor")
        }
        let blockId = (bd >> 4) & 7
        if (blockId < 4 || blockId > 7) {
            throw CompressionError("Invalid LZ4 block maximum")
        }
        let maxBlock = 1i64 << UInt64(8 + blockId * 2)
        var contentSize = 0u64
        if ((flags & 8) != 0) {
            contentSize = r.le(8)
        }
        if ((flags & 1) != 0) {
            r.le(4)
            throw CompressionError("LZ4 dictionaries are not supported")
        }
        let check = (xxh32(data[headerStart..r.pos].clone()) >> 8) & 255
        if (r.byte() != Int64(check)) {
            throw CompressionError("LZ4 header checksum mismatch")
        }
        let frameStart = out.size
        if ((flags & 8) != 0 && contentSize > UInt64(limit - frameStart)) {
            throw CompressionError("Decompressed output limit exceeded")
        }
        while (true) {
            let blockHeader = r.le(4)
            if (blockHeader == 0) {
                break
            }
            let raw = (blockHeader & 0x80000000) != 0
            let length = Int64(blockHeader & 0x7fffffff)
            if (length == 0 || length > maxBlock) {
                throw CompressionError("Invalid LZ4 block length")
            }
            let block = r.take(length)
            if ((flags & 16) != 0) {
                if (r.le(4) != UInt64(xxh32(block))) {
                    throw CompressionError("LZ4 block checksum mismatch")
                }
            }
            if (raw) {
                out.raw(block)
            } else {
                lz4Block(block, out, if ((flags & 32) != 0) {
                    out.size
                } else {
                    frameStart
                }, maxBlock)
            }
        }
        if ((flags & 4) != 0) {
            if (r.le(4) != UInt64(xxh32(out.array()[frameStart..out.size].clone()))) {
                throw CompressionError("LZ4 content checksum mismatch")
            }
        }
        if ((flags & 8) != 0 && UInt64(out.size - frameStart) != contentSize) {
            throw CompressionError("LZ4 content size mismatch")
        }
    }
    if (frames == 0) {
        throw CompressionError("Missing LZ4 frame")
    }
    return out.array()
}
