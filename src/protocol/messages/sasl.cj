package kafka4cj.protocol.messages

import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*

public func encodeSaslHandshake(mechanism: String): Array<Byte> {
    let e = ByteEncoder()
    e.string(mechanism)
    return e.toArray()
}

public func decodeSaslHandshake(data: Array<Byte>): Array<String> {
    let d = ByteDecoder(data)
    let error = d.int16()
    let mechanisms = d.array<String>(false, {=> d.string()})
    d.finish()
    if (error != 0) {
        throw KafkaProtocolError("SASL handshake rejected", code: error)
    }
    return mechanisms
}

public func encodeSaslAuthenticate(data: Array<Byte>): Array<Byte> {
    let e = ByteEncoder()
    e.bytes(Some(data))
    return e.toArray()
}

public func decodeSaslAuthenticate(data: Array<Byte>): Array<Byte> {
    let d = ByteDecoder(data)
    let error = d.int16()
    d.nullableString()
    let response = d.bytes().getOrThrow()
    d.int64()
    d.finish()
    if (error != 0) {
        throw KafkaProtocolError("SASL authentication rejected", code: error)
    }
    return response
}
