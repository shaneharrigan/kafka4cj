package kafka4cj.compression

/**
 * Encodes Kafka codec IDs 0 (identity copy), 1 (gzip), 3 (LZ4 frame), or 4 (Zstandard).
 * Pure Cangjie encoders use fixed-Huffman LZ77, independent 64 KiB LZ4 blocks,
 * or single-match Zstandard blocks respectively, with raw-block fallback.
 * Throws CompressionError for unsupported codec IDs. External dictionaries are unsupported.
 */
public func compress(codec: Int16, data: Array<Byte>): Array<Byte> {
    match (codec) {
        case 0 => data.clone()
        case 1 => gzipCompress(data)
        case 3 => lz4Compress(data)
        case 4 => zstdCompress(data)
        case _ => throw CompressionError("Unsupported Kafka compression codec: ${codec}")
    }
}

/**
 * Decodes identity, gzip/DEFLATE, LZ4, or Zstandard, including standard compressed blocks.
 * Validates checksums, lengths, bounds, and trailing data; accepts concatenated frames.
 * maxOutputBytes is a cumulative output limit, including identity; negative limits are invalid.
 * Rejects LZ4 dictionary-bearing frames, nonzero Zstandard dictionary IDs, and Kafka-v0's
 * deliberately incorrect LZ4 header checksum. Failures throw CompressionError.
 */
public func decompress(codec: Int16, data: Array<Byte>, maxOutputBytes!: Int64 = 104857600): Array<Byte> {
    if (maxOutputBytes < 0) {
        throw CompressionError("Negative decompressed output limit")
    }
    match (codec) {
        case 0 =>
            if (data.size > maxOutputBytes) {
                throw CompressionError("Decompressed output limit exceeded")
            }
            data.clone()
        case 1 => gzipDecompress(data, maxOutputBytes)
        case 3 => lz4Decompress(data, maxOutputBytes)
        case 4 => zstdDecompress(data, maxOutputBytes)
        case _ => throw CompressionError("Unsupported Kafka compression codec: ${codec}")
    }
}
