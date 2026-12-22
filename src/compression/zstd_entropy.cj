package kafka4cj.compression

import std.collection.*

func highBit(value: Int64): Int64 {
    var n = value
    var log = -1i64
    while (n > 0) {
        n = n >> 1
        log++
    }
    return log
}

class ReverseBits {
    let data: Array<Byte>
    var remaining: Int64
    init(data: Array<Byte>) {
        this.data = data
        if (data.size == 0 || data[data.size - 1] == 0) {
            throw CompressionError("Missing Zstandard bitstream end marker")
        }
        remaining = (data.size - 1) * 8 + highBit(Int64(data[data.size - 1]))
    }
    func peek(n: Int64): Int64 {
        let available = if (n > remaining) {
            remaining
        } else {
            n
        }
        var result = 0i64
        var position = remaining - available
        var shift = 0i64
        var left = available
        while (left > 0) {
            let count = if (left < 8 - position % 8) {
                left
            } else {
                8 - position % 8
            }
            let part = (Int64(data[position / 8]) >> UInt64(position % 8)) & ((1i64 << UInt64(count)) - 1)
            result = result | (part << UInt64(shift))
            position += count
            shift += count
            left -= count
        }
        return result << UInt64(n - available)
    }
    func bits(n: Int64): Int64 {
        if (n < 0 || n > remaining) {
            throw CompressionError("Truncated Zstandard bitstream")
        }
        let value = peek(n)
        remaining -= n
        return value
    }
    func finish(): Unit {
        if (remaining != 0) {
            throw CompressionError("Trailing Zstandard bitstream data")
        }
    }
}

class ForwardBits {
    let r: Input
    var value = 0u64
    var count = 0i64
    init(r: Input) {
        this.r = r
    }
    func bits(n: Int64): Int64 {
        while (count < n) {
            value = value | (UInt64(r.byte()) << UInt64(count))
            count += 8
        }
        let result = Int64(value & ((1u64 << UInt64(n)) - 1))
        value = value >> UInt64(n)
        count -= n
        return result
    }
}

class FseTable {
    let log: Int64
    let symbols: Array<Int64>
    let widths: Array<Int64>
    let bases: Array<Int64>
    init(probabilities: Array<Int64>, log: Int64) {
        this.log = log
        let size = 1i64 << UInt64(log)
        symbols = Array<Int64>(size, repeat: 0)
        widths = Array<Int64>(size, repeat: 0)
        bases = Array<Int64>(size, repeat: 0)
        let next = Array<Int64>(probabilities.size, repeat: 0)
        var high = size - 1
        var total = 0i64
        for (s in 0..probabilities.size) {
            let p = probabilities[s]
            if (p < -1) {
                throw CompressionError("Invalid FSE probability")
            }
            total += if (p == -1) {
                1
            } else {
                p
            }
            if (total > size) {
                throw CompressionError("Invalid FSE distribution")
            }
            if (p == -1) {
                symbols[high] = s
                high--;
                next[s] = 1
            } else {
                next[s] = p
            }
        }
        if (total != size) {
            throw CompressionError("Invalid FSE distribution sum")
        }
        let step = (size >> 1) + (size >> 3) + 3
        var position = 0i64
        for (s in 0..probabilities.size) {
            for (_ in 0..probabilities[s]) {
                symbols[position] = s
                position = (position + step) & (size - 1)
                while (position > high) {
                    position = (position + step) & (size - 1)
                }
            }
        }
        if (position != 0) {
            throw CompressionError("Invalid FSE spread")
        }
        for (i in 0..size) {
            let s = symbols[i]
            let n = next[s]
            next[s]++
            let width = log - highBit(n)
            widths[i] = width
            bases[i] = (n << UInt64(width)) - size
        }
    }
    init(symbol: Int64) {
        log = 0
        symbols = [symbol]
        widths = [0]
        bases = [0]
    }
}

func readFse(r: Input, maxSymbol: Int64, maxLog: Int64): FseTable {
    let bits = ForwardBits(r)
    let log = bits.bits(4) + 5
    if (log > maxLog) {
        throw CompressionError("Zstandard FSE accuracy exceeds maximum")
    }
    let probabilities = Array<Int64>(maxSymbol + 1, repeat: 0)
    var points = 1i64 << UInt64(log)
    var symbol = 0i64
    var used = 0i64
    while (points > 0) {
        if (symbol > maxSymbol) {
            throw CompressionError("Zstandard FSE symbol exceeds maximum")
        }
        let width = highBit(points + 1) + 1
        let threshold = 1i64 << UInt64(width - 1)
        let cutoff = 2 * threshold - points - 2
        var value = bits.bits(width - 1)
        if (value >= cutoff) {
            value += bits.bits(1) << UInt64(width - 1)
            if (value >= threshold) {
                value -= cutoff
            }
        }
        let probability = value - 1
        let consumed = if (probability == -1) {
            1
        } else {
            probability
        }
        if (consumed > points) {
            throw CompressionError("Zstandard FSE probability exceeds total")
        }
        points -= consumed
        probabilities[symbol] = probability
        symbol++
        if (probability != 0) {
            used++
        } else {
            var repeat = 3i64
            while (repeat == 3) {
                repeat = bits.bits(2)
                symbol += repeat
                if (symbol > maxSymbol + 1) {
                    throw CompressionError("Zstandard FSE zero run exceeds table")
                }
            }
        }
    }
    if (used < 2) {
        throw CompressionError("Zstandard FSE requires at least two symbols")
    }
    return FseTable(probabilities, log)
}

func fseWeights(data: Array<Byte>): Array<Int64> {
    let r = Input(data)
    let table = readFse(r, 11, 6)
    let bits = ReverseBits(r.take(r.remaining))
    var s1 = bits.bits(table.log)
    var s2 = bits.bits(table.log)
    let weights = ArrayList<Int64>()
    var first = true
    while (true) {
        let state = if (first) {
            s1
        } else {
            s2
        }
        weights.add(table.symbols[state])
        if (weights.size > 255) {
            throw CompressionError("Too many Huffman weights")
        }
        let width = table.widths[state]
        if (width > bits.remaining) {
            // FSE's two terminal symbols do not carry state-update bits.
            weights.add(table.symbols[if (first) {
                    s2
                } else {
                    s1
                }])
            if (weights.size > 255) {
                throw CompressionError("Too many Huffman weights")
            }
            bits.bits(bits.remaining)
            break
        }
        let next = table.bases[state] + bits.bits(width)
        if (first) {
            s1 = next
        } else {
            s2 = next
        }
        first = !first
    }
    return weights.toArray()
}

class ZstdHuffman {
    let log: Int64
    let symbols: Array<Int64>
    let widths: Array<Int64>
    init(r: Input) {
        let header = r.byte()
        var supplied: Array<Int64> = []
        if (header >= 128) {
            let count = header - 127
            let packed = r.take((count + 1) / 2)
            supplied = Array<Int64>(count, {
                i => if (i % 2 == 0) {
                    Int64(packed[i / 2] >> 4)
                } else {
                    Int64(packed[i / 2] & 15)
                }
            })
        } else {
            supplied = fseWeights(r.take(header))
        }
        if (supplied.size == 0 || supplied.size > 255) {
            throw CompressionError("Invalid Huffman weight count")
        }
        var sum = 0i64
        for (w in supplied) {
            if (w < 0 || w > 11) {
                throw CompressionError("Invalid Zstandard Huffman weight")
            }
            if (w > 0) {
                sum += 1i64 << UInt64(w - 1)
            }
        }
        log = highBit(sum) + 1
        if (log < 1 || log > 11) {
            throw CompressionError("Invalid Zstandard Huffman depth")
        }
        let remaining = (1i64 << UInt64(log)) - sum
        if (remaining <= 0 || (remaining & (remaining - 1)) != 0) {
            throw CompressionError("Invalid final Huffman weight")
        }
        let weights = Array<Int64>(supplied.size + 1, repeat: 0)
        for (i in 0..supplied.size) {
            weights[i] = supplied[i]
        }
        weights[supplied.size] = highBit(remaining) + 1
        let counts = Array<Int64>(12, repeat: 0)
        for (w in weights) {
            counts[w]++
        }
        if (counts[1] < 2 || (counts[1] & 1) != 0) {
            throw CompressionError("Invalid Huffman rank one")
        }
        let starts = Array<Int64>(12, repeat: 0)
        var next = 0i64
        for (w in 1..12) {
            starts[w] = next
            next += counts[w] << UInt64(w - 1)
        }
        if (next != (1i64 << UInt64(log))) {
            throw CompressionError("Invalid Huffman table size")
        }
        symbols = Array<Int64>(next, repeat: 0)
        widths = Array<Int64>(next, repeat: 0)
        for (s in 0..weights.size) {
            let w = weights[s]
            if (w == 0) {
                continue
            }
            let n = 1i64 << UInt64(w - 1)
            for (i in starts[w]..starts[w] + n) {
                symbols[i] = s
                widths[i] = log + 1 - w
            }
            starts[w] += n
        }
    }
    func decode(data: Array<Byte>, count: Int64, out: Output): Unit {
        let bits = ReverseBits(data)
        for (_ in 0..count) {
            let index = bits.peek(log)
            bits.bits(widths[index])
            out.byte(symbols[index])
        }
        bits.finish()
    }
}
