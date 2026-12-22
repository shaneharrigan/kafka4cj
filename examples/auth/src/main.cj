package auth_example

import std.env.*
import kafka4cj.KafkaProtocolError
import kafka4cj.network.*
import kafka4cj.security.sasl.*

main(): Int64 {
    let password = getVariable("KAFKA_TEST_PASSWORD").getOrThrow()
    let nonce = getVariable("KAFKA_TEST_NONCE").getOrThrow()
    for (mechanism in ["PLAIN", "SCRAM-SHA-256"]) {
        let authentication = SaslConfig(mechanism, "kafka4cj", password, nonceProvider: Some({=> nonce}),
            allowPlaintext: true)
        let connection = BrokerConnection("127.0.0.1", 19094, sasl: Some(authentication))
        try {
            let versions = connection.apiVersions()
            let metadata = connection.metadata(versions)
            if (metadata.brokers.isEmpty()) {
                return 1
            }
        } finally {
            connection.close()
        }
        println("${mechanism} authentication and metadata succeeded")
    }
    let invalid = SaslConfig("PLAIN", "kafka4cj", password + "-invalid", allowPlaintext: true)
    var rejected = false
    try {
        let connection = BrokerConnection("127.0.0.1", 19094, sasl: Some(invalid))
        connection.close()
    } catch (e: KafkaProtocolError) {
        rejected = e.code == 58
    }
    if (!rejected) {
        throw Exception("Invalid SASL credentials were not rejected")
    }
    println("Invalid credentials rejected")
    return 0
}
