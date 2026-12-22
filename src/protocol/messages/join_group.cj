package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct GroupMember {
    public let memberId: String
    public let metadata: Array<Byte>
    public init(memberId: String, metadata: Array<Byte>) {
        this.memberId = memberId
        this.metadata = metadata
    }
}

public struct JoinGroupRequest {
    public let groupId: String
    public let memberId: String
    public let sessionTimeoutMs: Int32
    public let rebalanceTimeoutMs: Int32
    public let subscription: Array<Byte>
    public init(groupId: String, memberId: String, sessionTimeoutMs: Int32, rebalanceTimeoutMs: Int32,
        subscription: Array<Byte>) {
        this.groupId = groupId
        this.memberId = memberId
        this.sessionTimeoutMs = sessionTimeoutMs
        this.rebalanceTimeoutMs = rebalanceTimeoutMs
        this.subscription = subscription
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.int32(sessionTimeoutMs)
        e.int32(rebalanceTimeoutMs)
        e.string(memberId)
        e.nullableString(None)
        e.string("consumer")
        e.int32(1)
        e.string("range")
        e.bytes(Some(subscription))
        return e.toArray()
    }
}

public struct JoinGroupResponse {
    public let errorCode: Int16
    public let generationId: Int32
    public let protocolName: String
    public let leader: String
    public let memberId: String
    public let members: Array<GroupMember>
    public init(errorCode: Int16, generationId: Int32, protocolName: String, leader: String, memberId: String,
        members: Array<GroupMember>) {
        this.errorCode = errorCode
        this.generationId = generationId
        this.protocolName = protocolName
        this.leader = leader
        this.memberId = memberId
        this.members = members
    }
    public static func decode(data: Array<Byte>): JoinGroupResponse {
        let d = ByteDecoder(data)
        d.int32()
        let error = d.int16()
        let generation = d.int32()
        let protocolName = d.string()
        let leader = d.string()
        let member = d.string()
        let members = d.array<GroupMember>(
            false,
            {
                =>
                    let id = d.string()
                    d.nullableString()
                    GroupMember(id, d.bytes().getOrThrow())
            }
        )
        d.finish()
        return JoinGroupResponse(error, generation, protocolName, leader, member, members)
    }
}
