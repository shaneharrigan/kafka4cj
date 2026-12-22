package kafka4cj.protocol

import kafka4cj.KafkaProtocolError

public func checkVersion(version: Int16, minimum: Int16, maximum: Int16): Unit {
    if (version < minimum || version > maximum) {
        throw KafkaProtocolError("Unsupported API version ${version}", code: 35)
    }
}

public struct RequestHeader {
    public let apiKey: Int16
    public let apiVersion: Int16
    public let correlationId: Int32
    public let clientId: Option<String>
    public let tags: Array<TaggedField>

    public init(apiKey: Int16, apiVersion: Int16, correlationId: Int32, clientId!: Option<String> = Some("kafka4cj"),
        tags!: Array<TaggedField> = []) {
        this.apiKey = apiKey
        this.apiVersion = apiVersion
        this.correlationId = correlationId
        this.clientId = clientId
        this.tags = tags
    }
    public func encode(e: ByteEncoder, version: Int16): Unit {
        checkVersion(version, 0, 2)
        e.int16(apiKey)
        e.int16(apiVersion)
        e.int32(correlationId)
        // Even flexible request headers retain the ordinary NULLABLE_STRING.
        if (version >= 1) {
            e.nullableString(clientId)
        }
        if (version == 2) {
            e.taggedFields(tags)
        }
    }
    public static func decode(d: ByteDecoder, version: Int16): RequestHeader {
        checkVersion(version, 0, 2)
        let key = d.int16()
        let api = d.int16()
        let id = d.int32()
        let client: Option<String> = if (version >= 1) {
            d.nullableString()
        } else {
            None
        }
        let tags: Array<TaggedField> = if (version == 2) {
            d.taggedFields()
        } else {
            []
        }
        return RequestHeader(key, api, id, clientId: client, tags: tags)
    }
}

public struct ResponseHeader {
    public let correlationId: Int32
    public let tags: Array<TaggedField>

    public init(correlationId: Int32, tags!: Array<TaggedField> = []) {
        this.correlationId = correlationId
        this.tags = tags
    }
    public func encode(e: ByteEncoder, version: Int16): Unit {
        checkVersion(version, 0, 1)
        e.int32(correlationId)
        if (version == 1) {
            e.taggedFields(tags)
        }
    }
    public static func decode(d: ByteDecoder, version: Int16): ResponseHeader {
        checkVersion(version, 0, 1)
        let id = d.int32()
        let tags: Array<TaggedField> = if (version == 1) {
            d.taggedFields()
        } else {
            []
        }
        return ResponseHeader(id, tags: tags)
    }
}
