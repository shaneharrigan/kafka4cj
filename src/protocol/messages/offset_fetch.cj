package kafka4cj.protocol.messages

import kafka4cj.protocol.*
import kafka4cj.KafkaProtocolError

public struct OffsetFetchRequest {
    public let groupId: String
    public let topics: Array<OffsetTopic>
    public init(groupId: String, topics: Array<OffsetTopic>) {
        this.groupId = groupId
        this.topics = topics
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.array<OffsetTopic>(
            topics,
            false,
            {
                topic =>
                    e.string(topic.name)
                    e.array<OffsetPartition>(topic.partitions, false, {p => e.int32(p.partitionIndex)})
            }
        )
        return e.toArray()
    }
}

public func decodeOffsetFetchResponse(data: Array<Byte>): Array<Array<OffsetResult>> {
    let d = ByteDecoder(data)
    d.int32()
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
                            let offset = d.int64()
                            let epoch = d.int32()
                            d.nullableString()
                            OffsetResult(name, index, d.int16(), offset, leaderEpoch: epoch)
                    }
                )
        }
    )
    let error = d.int16()
    d.finish()
    if (error != 0) {
        throw KafkaProtocolError("OffsetFetch failed", code: error)
    }
    return topics
}
