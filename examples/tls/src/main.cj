package tls_example

import std.env.*
import std.sync.*
import kafka4cj.network.*
import kafka4cj.security.sasl.*
import kafka4cj.security.tls.TlsConfig

class EntropyPool {
    let data: Array<Byte>
    let mutex = Mutex()
    var position: Int64 = 0
    init(data: Array<Byte>) {
        this.data = data
    }
    func take(count: Int64): Array<Byte> {
        synchronized(mutex) {
            if (count < 0 || count > data.size - position) {
                throw Exception("Test entropy pool exhausted")
            }
            let result = data[position..position + count].clone()
            position += count
            return result
        }
    }
}

main(): Int64 {
    let entropy = EntropyPool(base64Decode(getVariable("KAFKA_TLS_ENTROPY").getOrThrow()))
    let pin = base64Decode(getVariable("KAFKA_TLS_PIN").getOrThrow())
    let tls = TlsConfig(pin, entropy: {count => entropy.take(count)}, serverName: "localhost")
    let connection = BrokerConnection("127.0.0.1", 19095, tls: Some(tls), allowExperimentalTls: true)
    try {
        let metadata = connection.metadata(connection.apiVersions())
        if (metadata.brokers.isEmpty()) {
            return 1
        }
    } finally {
        connection.close()
    }
    println("Pure TLS Kafka handshake and metadata succeeded")
    let password = getVariable("KAFKA_TEST_PASSWORD").getOrThrow()
    let nonce = getVariable("KAFKA_TEST_NONCE").getOrThrow()
    for (mechanism in ["PLAIN", "SCRAM-SHA-256"]) {
        let authentication = SaslConfig(mechanism, "kafka4cj", password, nonceProvider: Some({=> nonce}))
        let authenticated = BrokerConnection("127.0.0.1", 19096, tls: Some(tls), sasl: Some(authentication),
            allowExperimentalTls: true)
        try {
            if (authenticated.metadata(authenticated.apiVersions()).brokers.isEmpty()) {
                return 1
            }
        } finally {
            authenticated.close()
        }
        println("${mechanism} over pure Cangjie TLS succeeded")
    }
    let wrong = TlsConfig(Array<Byte>(32, repeat: 0), entropy: {count => entropy.take(count)}, serverName: "localhost")
    var rejected = false
    try {
        let invalid = BrokerConnection("127.0.0.1", 19095, tls: Some(wrong), allowExperimentalTls: true)
        invalid.close()
    } catch (_: Exception) {
        rejected = true
    }
    if (!rejected) {
        throw Exception("Wrong TLS certificate pin was accepted")
    }
    println("Wrong certificate pin rejected")
    return 0
}
