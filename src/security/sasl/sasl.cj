package kafka4cj.security.sasl

import std.collection.*
import std.convert.*
import kafka4cj.KafkaProtocolError

public class SaslConfig {
    public let mechanism: String
    public let username: String
    public let password: String
    public let nonceProvider: Option<() -> String>
    public let allowPlaintext: Bool
    public init(mechanism: String, username: String, password: String, nonceProvider!: Option<() -> String> = None,
        allowPlaintext!: Bool = false) {
        if (mechanism != "PLAIN" && mechanism != "SCRAM-SHA-256") {
            throw KafkaProtocolError("Unsupported SASL mechanism")
        }
        if (username.contains("\u{0000}") || password.contains("\u{0000}")) {
            throw KafkaProtocolError("NUL in SASL credentials")
        }
        if (mechanism == "SCRAM-SHA-256" && (!username.isAscii() || !password.isAscii() || nonceProvider.isNone())) {
            throw KafkaProtocolError("SCRAM requires ASCII credentials and a cryptographically secure nonce provider")
        }
        this.mechanism = mechanism
        this.username = username
        this.password = password
        this.nonceProvider = nonceProvider
        this.allowPlaintext = allowPlaintext
    }
}

func attributes(message: String): HashMap<String, String> {
    if (!message.isAscii() || message.size > 65536) {
        throw KafkaProtocolError("Invalid SCRAM message")
    }
    for (b in message.toArray()) {
        if (b < 33 || b > 126) {
            throw KafkaProtocolError("Invalid SCRAM message character")
        }
    }
    let result = HashMap<String, String>()
    for (part in message.split(",")) {
        if (part.size < 3 || part.toArray()[1] != 61) {
            throw KafkaProtocolError("Invalid SCRAM attribute")
        }
        let key = String.fromUtf8(part.toArray()[0..1])
        let value = String.fromUtf8(part.toArray()[2..part.size])
        if (result.contains(key) || key == "m") {
            throw KafkaProtocolError("Duplicate or mandatory SCRAM extension")
        }
        result.add(key, value)
    }
    return result
}

public func performSasl(config: SaslConfig, exchange: (Array<Byte>) -> Array<Byte>, secureChannel!: Bool = false): Unit {
    if (config.mechanism == "PLAIN") {
        if (!secureChannel && !config.allowPlaintext) {
            throw KafkaProtocolError("SASL PLAIN requires TLS or explicit plaintext opt-in")
        }
        let payload = concatenate([[0u8], config.username.toArray(), [0u8], config.password.toArray()])
        if (!exchange(payload).isEmpty()) {
            throw KafkaProtocolError("Unexpected SASL PLAIN challenge")
        }
        return
    }
    let nonce = config.nonceProvider.getOrThrow()()
    if (nonce.size < 16 || nonce.size > 1024) {
        throw KafkaProtocolError("Invalid SCRAM client nonce")
    }
    for (b in nonce.toArray()) {
        if (b < 33 || b > 126 || b == 44) {
            throw KafkaProtocolError("Invalid SCRAM client nonce")
        }
    }
    let name = config.username.replace("=", "=3D").replace(",", "=2C")
    let first = "n=${name},r=${nonce}"
    let serverFirst = String.fromUtf8(exchange("n,,${first}".toArray()))
    let parsed = attributes(serverFirst)
    let serverNonce = parsed.get("r") ?? ""
    if (!serverNonce.startsWith(nonce) || serverNonce.size <= nonce.size) {
        throw KafkaProtocolError("Invalid SCRAM server nonce")
    }
    let salt = base64Decode(parsed.get("s") ?? "")
    let iterationText = parsed.get("i") ?? ""
    if (iterationText.isEmpty() || iterationText.size > 7 || salt.isEmpty()) {
        throw KafkaProtocolError("Invalid SCRAM parameters")
    }
    for (b in iterationText.toArray()) {
        if (b < 48 || b > 57) {
            throw KafkaProtocolError("Invalid SCRAM iteration count")
        }
    }
    let iterations = Int64.parse(iterationText)
    if (iterations < 4096 || iterations > 1000000) {
        throw KafkaProtocolError("SCRAM iteration count outside policy")
    }
    let salted = pbkdf2Sha256(config.password.toArray(), salt, iterations)
    let clientKey = hmacSha256(salted, "Client Key".toArray())
    let finalBare = "c=biws,r=${serverNonce}"
    let authMessage = "${first},${serverFirst},${finalBare}".toArray()
    let signature = hmacSha256(sha256(clientKey), authMessage)
    let proof = Array<Byte>(32, {i => clientKey[i] ^ signature[i]})
    let expected = hmacSha256(hmacSha256(salted, "Server Key".toArray()), authMessage)
    let final = attributes(String.fromUtf8(exchange("${finalBare},p=${base64Encode(proof)}".toArray())))
    if (final.contains("e")) {
        throw KafkaProtocolError("SCRAM authentication rejected", code: 58)
    }
    let verifier = base64Decode(final.get("v") ?? "")
    if (!constantTimeEqual(expected, verifier)) {
        throw KafkaProtocolError("SCRAM server signature mismatch", code: 58)
    }
}
