package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct GroupAssignment {
    public let memberId: String
    public let assignment: Array<Byte>
    public init(memberId: String, assignment: Array<Byte>) {
        this.memberId = memberId
        this.assignment = assignment
    }
}

public struct SyncGroupRequest {
    public let groupId: String
    public let generationId: Int32
    public let memberId: String
    public let assignments: Array<GroupAssignment>
    public init(groupId: String, generationId: Int32, memberId: String, assignments: Array<GroupAssignment>) {
        this.groupId = groupId
        this.generationId = generationId
        this.memberId = memberId
        this.assignments = assignments
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.int32(generationId)
        e.string(memberId)
        e.nullableString(None)
        e.array<GroupAssignment>(
            assignments,
            false,
            {
                a =>
                    e.string(a.memberId)
                    e.bytes(Some(a.assignment))
            }
        )
        return e.toArray()
    }
}

public struct SyncGroupResponse {
    public let errorCode: Int16
    public let assignment: Array<Byte>
    public init(errorCode: Int16, assignment: Array<Byte>) {
        this.errorCode = errorCode
        this.assignment = assignment
    }
    public static func decode(data: Array<Byte>): SyncGroupResponse {
        let d = ByteDecoder(data)
        d.int32()
        let error = d.int16()
        let assignment = d.bytes().getOrThrow()
        d.finish()
        return SyncGroupResponse(error, assignment)
    }
}
