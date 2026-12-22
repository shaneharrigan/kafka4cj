package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct FetchRequest {
    public let topics: Array<OffsetTopic>
    public let maxWaitMs: Int32
    public let maxBytes: Int32
    public init(topics: Array<OffsetTopic>, maxWaitMs!: Int32 = 500, maxBytes!: Int32 = 1048576) {
        this.topics = topics
        this.maxWaitMs = maxWaitMs
        this.maxBytes = maxBytes
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.int32(-1)
        e.int32(maxWaitMs)
        e.int32(1)
        e.int32(maxBytes)
        e.int8(0)
        e.int32(0)
        e.int32(-1)
        e.array<OffsetTopic>(
            topics,
            false,
            {
                topic =>
                    e.string(topic.name)
                    e.array<OffsetPartition>(
                        topic.partitions,
                        false,
                        {
                            p =>
                                e.int32(p.partitionIndex)
                                e.int32(-1)
                                e.int64(p.offset)
                                e.int64(-1)
                                e.int32(maxBytes)
                        }
                    )
            }
        )
        e.int32(0)
        e.string("")
        return e.toArray()
    }
}

public struct FetchPartitionResult {
    public let topic: String
    public let partitionIndex: Int32
    public let errorCode: Int16
    public let highWatermark: Int64
    public let lastStableOffset: Int64
    public let logStartOffset: Int64
    public let records: Option<Array<Byte>>
    public init(topic: String, partitionIndex: Int32, errorCode: Int16, highWatermark: Int64, lastStableOffset: Int64,
        logStartOffset: Int64, records: Option<Array<Byte>>) {
        this.topic = topic
        this.partitionIndex = partitionIndex
        this.errorCode = errorCode
        this.highWatermark = highWatermark
        this.lastStableOffset = lastStableOffset
        this.logStartOffset = logStartOffset
        this.records = records
    }
}

public struct FetchResponse {
    public let errorCode: Int16
    public let throttleTimeMs: Int32
    public let topics: Array<Array<FetchPartitionResult>>
    public init(errorCode: Int16, throttleTimeMs: Int32, topics: Array<Array<FetchPartitionResult>>) {
        this.errorCode = errorCode
        this.throttleTimeMs = throttleTimeMs
        this.topics = topics
    }
    public static func decode(data: Array<Byte>): FetchResponse {
        let d = ByteDecoder(data)
        let throttle = d.int32()
        let error = d.int16()
        d.int32()
        let topics = d.array<Array<FetchPartitionResult>>(
            false,
            {
                =>
                    let name = d.string()
                    d.array<FetchPartitionResult>(
                        false,
                        {
                            =>
                                let index = d.int32()
                                let partitionError = d.int16()
                                let highWatermark = d.int64()
                                let lastStable = d.int64()
                                let start = d.int64()
                                let aborted = d.arrayLength(false, nullable: true)
                                if (aborted > 0) {
                                    for (_ in 0..aborted) {
                                        d.int64();
                                        d.int64()
                                    }
                                }
                                d.int32()
                                FetchPartitionResult(name, index, partitionError, highWatermark, lastStable, start,
                                    d.bytes())
                        }
                    )
            }
        )
        d.finish()
        return FetchResponse(error, throttle, topics)
    }
}
