package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct HeartbeatRequest {
    public let groupId: String
    public let generationId: Int32
    public let memberId: String
    public init(groupId: String, generationId: Int32, memberId: String) {
        this.groupId = groupId
        this.generationId = generationId
        this.memberId = memberId
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.int32(generationId)
        e.string(memberId)
        e.nullableString(None)
        return e.toArray()
    }
}

public func decodeGroupError(data: Array<Byte>): Int16 {
    let d = ByteDecoder(data)
    d.int32()
    let error = d.int16()
    d.finish()
    return error
}
