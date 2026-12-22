package kafka4cj.protocol.messages

import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*

public struct ApiVersionsRequest {
    public let softwareName: String
    public let softwareVersion: String
    public let tags: Array<TaggedField>

    public init(softwareName!: String = "kafka4cj", softwareVersion!: String = "1.0.0", tags!: Array<TaggedField> = []) {
        this.softwareName = softwareName
        this.softwareVersion = softwareVersion
        this.tags = tags
    }
    public func encode(version: Int16): Array<Byte> {
        checkVersion(version, 0, 3)
        let e = ByteEncoder()
        if (version == 3) {
            e.compactString(softwareName)
            e.compactString(softwareVersion)
            e.taggedFields(tags)
        }
        return e.toArray()
    }
    public static func decode(data: Array<Byte>, version: Int16): ApiVersionsRequest {
        checkVersion(version, 0, 3)
        let d = ByteDecoder(data)
        var result = ApiVersionsRequest()
        if (version == 3) {
            let name = d.compactString()
            let software = d.compactString()
            result = ApiVersionsRequest(softwareName: name, softwareVersion: software, tags: d.taggedFields())
        }
        d.finish()
        return result
    }
}

public struct ApiVersion {
    public let apiKey: Int16
    public let minVersion: Int16
    public let maxVersion: Int16
    public let tags: Array<TaggedField>

    public init(apiKey: Int16, minVersion: Int16, maxVersion: Int16, tags!: Array<TaggedField> = []) {
        if (minVersion < 0 || maxVersion < minVersion) {
            throw KafkaProtocolError("Invalid broker API version range")
        }
        this.apiKey = apiKey
        this.minVersion = minVersion
        this.maxVersion = maxVersion
        this.tags = tags
    }
}

public struct ApiVersionsResponse {
    public let errorCode: Int16
    public let apiKeys: Array<ApiVersion>
    public let throttleTimeMs: Int32
    public let tags: Array<TaggedField>

    public init(errorCode: Int16, apiKeys: Array<ApiVersion>, throttleTimeMs!: Int32 = 0, tags!: Array<TaggedField> = []) {
        this.errorCode = errorCode
        this.apiKeys = apiKeys
        this.throttleTimeMs = throttleTimeMs
        this.tags = tags
    }
    public func negotiate(apiKey: Int16, minimum: Int16, maximum: Int16): Int16 {
        if (errorCode != 0) {
            throw KafkaProtocolError("ApiVersions failed", code: errorCode)
        }
        for (api in apiKeys) {
            if (api.apiKey == apiKey) {
                let selected = if (api.maxVersion < maximum) {
                    api.maxVersion
                } else {
                    maximum
                }
                if (selected >= minimum && selected >= api.minVersion) {
                    return selected
                }
            }
        }
        throw KafkaProtocolError("No compatible version for API ${apiKey}", code: 35)
    }
    public func encode(version: Int16): Array<Byte> {
        checkVersion(version, 0, 3)
        let e = ByteEncoder()
        e.int16(errorCode)
        e.array<ApiVersion>(
            apiKeys,
            version == 3,
            {
                api =>
                    e.int16(api.apiKey)
                    e.int16(api.minVersion)
                    e.int16(api.maxVersion)
                    if (version == 3) {
                        e.taggedFields(api.tags)
                    }
            }
        )
        if (version >= 1) {
            e.int32(throttleTimeMs)
        }
        if (version == 3) {
            e.taggedFields(tags)
        }
        return e.toArray()
    }
    public static func decode(data: Array<Byte>, version: Int16): ApiVersionsResponse {
        checkVersion(version, 0, 3)
        let d = ByteDecoder(data)
        let error = d.int16()
        let keys = d.array<ApiVersion>(
            version == 3,
            {
                =>
                    let key = d.int16()
                    let minimum = d.int16()
                    let maximum = d.int16()
                    let tags: Array<TaggedField> = if (version == 3) {
                        d.taggedFields()
                    } else {
                        []
                    }
                    ApiVersion(key, minimum, maximum, tags: tags)
            }
        )
        let throttle: Int32 = if (version >= 1) {
            d.int32()
        } else {
            0
        }
        let tags: Array<TaggedField> = if (version == 3) {
            d.taggedFields()
        } else {
            []
        }
        d.finish()
        return ApiVersionsResponse(error, keys, throttleTimeMs: throttle, tags: tags)
    }
}
