package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct ProducePartition {
    public let partitionIndex: Int32
    public let records: Array<Byte>
    public init(partitionIndex: Int32, records: Array<Byte>) {
        this.partitionIndex = partitionIndex
        this.records = records
    }
}

public struct ProduceTopic {
    public let name: String
    public let partitions: Array<ProducePartition>
    public init(name: String, partitions: Array<ProducePartition>) {
        this.name = name
        this.partitions = partitions
    }
}

public struct ProduceRequest {
    public let acks: Int16
    public let timeoutMs: Int32
    public let topics: Array<ProduceTopic>
    public init(topics: Array<ProduceTopic>, acks!: Int16 = -1, timeoutMs!: Int32 = 30000) {
        this.acks = acks
        this.timeoutMs = timeoutMs
        this.topics = topics
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.nullableString(None)
        e.int16(acks)
        e.int32(timeoutMs)
        e.array<ProduceTopic>(
            topics,
            false,
            {
                topic =>
                    e.string(topic.name)
                    e.array<ProducePartition>(
                        topic.partitions,
                        false,
                        {
                            p =>
                                e.int32(p.partitionIndex)
                                e.bytes(Some(p.records))
                        }
                    )
            }
        )
        return e.toArray()
    }
}

public struct ProduceResult {
    public let topic: String
    public let partitionIndex: Int32
    public let errorCode: Int16
    public let baseOffset: Int64
    public let logAppendTimeMs: Int64
    public let logStartOffset: Int64
    public init(topic: String, partitionIndex: Int32, errorCode: Int16, baseOffset: Int64, logAppendTimeMs: Int64,
        logStartOffset: Int64) {
        this.topic = topic
        this.partitionIndex = partitionIndex
        this.errorCode = errorCode
        this.baseOffset = baseOffset
        this.logAppendTimeMs = logAppendTimeMs
        this.logStartOffset = logStartOffset
    }
}

public struct ProduceResponse {
    public let topics: Array<Array<ProduceResult>>
    public let throttleTimeMs: Int32
    public init(topics: Array<Array<ProduceResult>>, throttleTimeMs: Int32) {
        this.topics = topics
        this.throttleTimeMs = throttleTimeMs
    }
    public static func decode(data: Array<Byte>): ProduceResponse {
        let d = ByteDecoder(data)
        let topics = d.array<Array<ProduceResult>>(
            false,
            {
                =>
                    let name = d.string()
                    d.array<ProduceResult>(
                        false,
                        {
                            =>
                                let index = d.int32()
                                let error = d.int16()
                                let offset = d.int64()
                                let timestamp = d.int64()
                                ProduceResult(name, index, error, offset, timestamp, d.int64())
                        }
                    )
            }
        )
        let throttle = d.int32()
        d.finish()
        return ProduceResponse(topics, throttle)
    }
}
