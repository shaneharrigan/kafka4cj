package kafka4cj.protocol

import std.collection.ArrayList
import kafka4cj.KafkaProtocolError
import kafka4cj.compression.{compress, decompress}

@OverflowWrapping
private func checksumBits(value: UInt32): Int32 {
    Int32(value)
}

@OverflowWrapping
private func unsignedChecksum(value: Int32): UInt32 {
    UInt32(value)
}

public struct RecordHeader {
    public let key: String
    public let value: Option<Array<Byte>>
    public init(key: String, value: Option<Array<Byte>>) {
        this.key = key
        this.value = value
    }
}

public struct KafkaRecord {
    public let key: Option<Array<Byte>>
    public let value: Option<Array<Byte>>
    public let timestamp: Int64
    public let offset: Int64
    public let headers: Array<RecordHeader>
    public init(value: Option<Array<Byte>>, key!: Option<Array<Byte>> = None, timestamp!: Int64 = 0,
        offset!: Int64 = -1, headers!: Array<RecordHeader> = []) {
        this.key = key
        this.value = value
        this.timestamp = timestamp
        this.offset = offset
        this.headers = headers
    }
}

func recordBytes(e: ByteEncoder, value: Option<Array<Byte>>): Unit {
    if (let Some(data) <- value) {
        if (data.size > 2147483647) {
            throw KafkaProtocolError("Record field too large")
        }
        e.varint(Int32(data.size))
        e.raw(data)
    } else {
        e.varint(-1)
    }
}

func readRecordBytes(d: ByteDecoder): Option<Array<Byte>> {
    let size = d.varint()
    if (size == -1) {
        return None
    }
    return Some(d.raw(Int64(size)))
}

public struct RecordBatch {
    public let records: Array<KafkaRecord>
    public let baseOffset: Int64
    public let partitionLeaderEpoch: Int32
    public let attributes: Int16
    public let producerId: Int64
    public let producerEpoch: Int16
    public let baseSequence: Int32
    public let lastOffsetDelta: Int32
    public let firstTimestamp: Int64
    public let maxTimestamp: Int64

    public init(records: Array<KafkaRecord>, baseOffset!: Int64 = 0, partitionLeaderEpoch!: Int32 = -1,
        attributes!: Int16 = 0, producerId!: Int64 = -1, producerEpoch!: Int16 = -1, baseSequence!: Int32 = -1,
        lastOffsetDelta!: Option<Int32> = None, firstTimestamp!: Option<Int64> = None,
        maxTimestamp!: Option<Int64> = None) {
        this.records = records
        this.baseOffset = baseOffset
        this.partitionLeaderEpoch = partitionLeaderEpoch
        this.attributes = attributes
        this.producerId = producerId
        this.producerEpoch = producerEpoch
        this.baseSequence = baseSequence
        let first: Int64 = if (records.isEmpty()) {
            0
        } else {
            records[0].timestamp
        }
        var maximum = first
        for (record in records) {
            if (record.timestamp > maximum) {
                maximum = record.timestamp
            }
        }
        this.firstTimestamp = firstTimestamp ?? first
        this.maxTimestamp = maxTimestamp ?? maximum
        let last: Int64 = if (records.isEmpty()) {
            -1
        } else {
            let record = records[records.size - 1]
            if (record.offset >= 0) {
                record.offset - baseOffset
            } else {
                records.size - 1
            }
        }
        this.lastOffsetDelta = lastOffsetDelta ?? Int32(last)
    }

    public func encode(): Array<Byte> {
        if (records.size > 2147483647 || lastOffsetDelta < -1) {
            throw KafkaProtocolError("Invalid record count or offset")
        }
        let payload = ByteEncoder()
        payload.int16(attributes)
        payload.int32(lastOffsetDelta)
        payload.int64(firstTimestamp)
        payload.int64(maxTimestamp)
        payload.int64(producerId)
        payload.int16(producerEpoch)
        payload.int32(baseSequence)
        payload.int32(Int32(records.size))
        let encodedRecords = ByteEncoder()
        var previous: Int32 = -1
        for (index in 0..records.size) {
            let record = records[index]
            let e = ByteEncoder()
            e.int8(0)
            e.varlong(record.timestamp - firstTimestamp)
            let delta = if (record.offset >= 0) {
                Int32(record.offset - baseOffset)
            } else {
                Int32(index)
            }
            if (delta <= previous || delta > lastOffsetDelta) {
                throw KafkaProtocolError("Invalid record offset delta")
            }
            previous = delta
            e.varint(delta)
            recordBytes(e, record.key)
            recordBytes(e, record.value)
            e.varint(Int32(record.headers.size))
            for (header in record.headers) {
                let key = header.key.toArray()
                e.varint(Int32(key.size))
                e.raw(key)
                recordBytes(e, header.value)
            }
            let bytes = e.toArray()
            encodedRecords.varint(Int32(bytes.size))
            encodedRecords.raw(bytes)
        }
        payload.raw(compress(attributes & 7, encodedRecords.toArray()))
        let data = payload.toArray()
        let e = ByteEncoder()
        e.int64(baseOffset)
        e.int32(Int32(data.size + 9))
        e.int32(partitionLeaderEpoch)
        e.int8(2)
        e.int32(checksumBits(crc32c(data)))
        e.raw(data)
        return e.toArray()
    }

    public static func decode(data: Array<Byte>): RecordBatch {
        let d = ByteDecoder(data)
        let offset = d.int64()
        let length = d.int32()
        if (length < 49 || Int64(length) != d.remaining) {
            throw KafkaProtocolError("Invalid batch length")
        }
        let epoch = d.int32()
        if (d.int8() != 2) {
            throw KafkaProtocolError("Only RecordBatch magic 2 is supported")
        }
        let checksum = unsignedChecksum(d.int32())
        let payload = d.raw(d.remaining)
        if (crc32c(payload) != checksum) {
            throw KafkaProtocolError("RecordBatch CRC32C mismatch", code: 2)
        }
        let p = ByteDecoder(payload)
        let attrs = p.int16()
        let lastDelta = p.int32()
        if (lastDelta < -1) {
            throw KafkaProtocolError("Invalid last offset delta")
        }
        let firstTimestamp = p.int64()
        let maximumTimestamp = p.int64()
        let producer = p.int64()
        let producerEpoch = p.int16()
        let sequence = p.int32()
        let count = Int64(p.int32())
        let recordData = ByteDecoder(decompress(attrs & 7, p.raw(p.remaining)))
        if (count < 0 || count > 1000000 || count > recordData.remaining) {
            throw KafkaProtocolError("Invalid record count")
        }
        let records = ArrayList<KafkaRecord>()
        var previous: Int32 = -1
        for (_ in 0..count) {
            let record = ByteDecoder(recordData.raw(Int64(recordData.varint())))
            if (record.int8() != 0) {
                throw KafkaProtocolError("Invalid record attributes")
            }
            let timestampDelta = record.varlong()
            let timestamp = if ((attrs & 8) != 0) {
                maximumTimestamp
            } else {
                firstTimestamp + timestampDelta
            }
            let delta = record.varint()
            if (delta <= previous || delta > lastDelta) {
                throw KafkaProtocolError("Invalid record offset delta")
            }
            previous = delta
            let key = readRecordBytes(record)
            let value = readRecordBytes(record)
            let headerCount = Int64(record.varint())
            if (headerCount < 0 || headerCount > record.remaining / 2) {
                throw KafkaProtocolError("Invalid header count")
            }
            let headers = Array<RecordHeader>(
                headerCount,
                {
                    _ =>
                        let name = String.fromUtf8(record.raw(Int64(record.varint())))
                        RecordHeader(name, readRecordBytes(record))
                }
            )
            record.finish()
            records.add(KafkaRecord(value, key: key, timestamp: timestamp, offset: offset + Int64(delta),
                headers: headers))
        }
        recordData.finish()
        return RecordBatch(records.toArray(), baseOffset: offset, partitionLeaderEpoch: epoch, attributes: attrs,
            producerId: producer, producerEpoch: producerEpoch, baseSequence: sequence, lastOffsetDelta: Some(lastDelta),
            firstTimestamp: Some(firstTimestamp), maxTimestamp: Some(maximumTimestamp))
    }
}

public func decodeRecordBatches(data: Array<Byte>, allowTruncatedFinal!: Bool = false): Array<RecordBatch> {
    let batches = ArrayList<RecordBatch>()
    let d = ByteDecoder(data)
    while (d.remaining > 0) {
        if (d.remaining < 12) {
            if (allowTruncatedFinal) {
                break
            }
            throw KafkaProtocolError("Truncated record batch")
        }
        let prefix = d.raw(12)
        let length = Int64(ByteDecoder(prefix[8..12]).int32())
        if (length < 49) {
            throw KafkaProtocolError("Invalid batch length")
        }
        if (length > d.remaining) {
            if (allowTruncatedFinal) {
                break
            }
            throw KafkaProtocolError("Truncated record batch")
        }
        let e = ByteEncoder()
        e.raw(prefix)
        e.raw(d.raw(length))
        batches.add(RecordBatch.decode(e.toArray()))
    }
    return batches.toArray()
}
