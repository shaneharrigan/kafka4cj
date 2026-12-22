package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct OffsetCommitRequest {
    public let groupId: String
    public let generationId: Int32
    public let memberId: String
    public let topics: Array<OffsetTopic>
    public init(groupId: String, generationId: Int32, memberId: String, topics: Array<OffsetTopic>) {
        this.groupId = groupId
        this.generationId = generationId
        this.memberId = memberId
        this.topics = topics
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.int32(generationId)
        e.string(memberId)
        e.nullableString(None)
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
                                e.int64(p.offset)
                                e.int32(-1)
                                e.nullableString(None)
                        }
                    )
            }
        )
        return e.toArray()
    }
}

public func decodeOffsetCommitResponse(data: Array<Byte>): Array<Array<OffsetResult>> {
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
                            OffsetResult(name, index, d.int16(), -1)
                    }
                )
        }
    )
    d.finish()
    return topics
}
