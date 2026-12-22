package kafka4cj.protocol.messages

import kafka4cj.protocol.*

public struct FindCoordinatorRequest {
    public let groupId: String
    public init(groupId: String) {
        this.groupId = groupId
    }
    public func encode(): Array<Byte> {
        let e = ByteEncoder()
        e.string(groupId)
        e.int8(0)
        return e.toArray()
    }
}

public struct FindCoordinatorResponse {
    public let errorCode: Int16
    public let errorMessage: Option<String>
    public let nodeId: Int32
    public let host: String
    public let port: Int32
    public init(errorCode: Int16, errorMessage: Option<String>, nodeId: Int32, host: String, port: Int32) {
        this.errorCode = errorCode
        this.errorMessage = errorMessage
        this.nodeId = nodeId
        this.host = host
        this.port = port
    }
    public static func decode(data: Array<Byte>): FindCoordinatorResponse {
        let d = ByteDecoder(data)
        d.int32()
        let error = d.int16()
        let message = d.nullableString()
        let id = d.int32()
        let host = d.string()
        let port = d.int32()
        d.finish()
        return FindCoordinatorResponse(error, message, id, host, port)
    }
}
