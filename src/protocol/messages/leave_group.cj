package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct LeaveGroupRequest {
    public let groupId: String
    public let memberId: String
    public init(groupId: String, memberId: String) {
        this.groupId = groupId
        this.memberId = memberId
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.string(memberId)
        return e.toArray()
    }
}
