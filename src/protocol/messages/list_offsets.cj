package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct OffsetPartition {
    public let partitionIndex: Int32
    public let offset: Int64
    public init(partitionIndex: Int32, offset: Int64) {
        this.partitionIndex = partitionIndex
        this.offset = offset
    }
}

public struct OffsetTopic {
    public let name: String
    public let partitions: Array<OffsetPartition>
    public init(name: String, partitions: Array<OffsetPartition>) {
        this.name = name
        this.partitions = partitions
    }
}

public struct OffsetResult {
    public let topic: String
    public let partitionIndex: Int32
    public let errorCode: Int16
    public let offset: Int64
    public let timestamp: Int64
    public let leaderEpoch: Int32
    public init(topic: String, partitionIndex: Int32, errorCode: Int16, offset: Int64, timestamp!: Int64 = -1,
        leaderEpoch!: Int32 = -1) {
        this.topic = topic
        this.partitionIndex = partitionIndex
        this.errorCode = errorCode
        this.offset = offset
        this.timestamp = timestamp
        this.leaderEpoch = leaderEpoch
    }
}

public struct ListOffsetsRequest {
    public let topics: Array<OffsetTopic>
    public init(topics: Array<OffsetTopic>) {
        this.topics = topics
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.int32(-1)
        e.int8(0)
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
                        }
                    )
            }
        )
        return e.toArray()
    }
}

public struct ListOffsetsResponse {
    public let topics: Array<Array<OffsetResult>>
    public let throttleTimeMs: Int32
    public init(topics: Array<Array<OffsetResult>>, throttleTimeMs: Int32) {
        this.topics = topics
        this.throttleTimeMs = throttleTimeMs
    }
    public static func decode(data: Array<Byte>): ListOffsetsResponse {
        let d = ByteDecoder(data)
        let throttle = d.int32()
        let topics = d.array<Array<OffsetResult>>(
            false,
            {
                =>
                    let name = d.string()
                    d.array<OffsetResult>(
                        false,
                        {
                            =>
                                let index = d.int32()
                                let error = d.int16()
                                let timestamp = d.int64()
                                let offset = d.int64()
                                OffsetResult(name, index, error, offset, timestamp: timestamp, leaderEpoch: d.int32())
                        }
                    )
            }
        )
        d.finish()
        return ListOffsetsResponse(topics, throttle)
    }
}
