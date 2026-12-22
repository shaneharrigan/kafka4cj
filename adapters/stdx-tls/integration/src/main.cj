package stdx_tls_integration

import std.env.*
import std.convert.*
import std.fs.File
import std.sync.*
import std.time.MonoTime
import kafka4cj.client.*
import kafka4cj.network.*
import kafka4cj.security.sasl.SaslConfig
import kafka4cj_stdx_tls.*

func port(name: String): UInt16 {
    UInt16.parse(getVariable(name).getOrThrow())
}

func mustReject(provider: TransportProvider, host: String, destination: UInt16): Unit {
    var rejected = false
    try {
        let transport = provider.connect(host, destination, Duration.second * 5)
        transport.close()
    } catch (_: Exception) {
        rejected = true
    }
    if (!rejected) {
        throw Exception("Invalid TLS peer was accepted")
    }
}

main(): Int64 {
    let certificates = getVariable("STDX_CERT_DIR") ?? "fixture"
    let provider = stdxTlsProvider(String.fromUtf8(File.readFrom("${certificates}\\ca.pem")))
    let untrusted = stdxTlsProvider(String.fromUtf8(File.readFrom("${certificates}\\untrusted.pem")))
    for (name in ["STDX_TLS12_PORT", "STDX_TLS13_PORT"]) {
        let transport = provider.connect("localhost", port(name), Duration.second * 5)
        try {
            let tls = (transport as StdxTlsTransport).getOrThrow()
            let expected = if (name == "STDX_TLS12_PORT") { "TlsVersion.V1_2" } else { "TlsVersion.V1_3" }
            if (tls.negotiatedVersion != expected) {
                throw Exception("Unexpected TLS version ${tls.negotiatedVersion}")
            }
            if (name == "STDX_TLS12_PORT" &&
                (!tls.negotiatedCipherSuite.startsWith("ECDHE-") || !tls.negotiatedCipherSuite.contains("-GCM-"))) {
                throw Exception("TLS 1.2 did not negotiate forward-secret AEAD")
            }
            if (name == "STDX_TLS13_PORT" &&
                tls.negotiatedCipherSuite != "TLS_AES_128_GCM_SHA256" &&
                tls.negotiatedCipherSuite != "TLS_AES_256_GCM_SHA384" &&
                tls.negotiatedCipherSuite != "TLS_CHACHA20_POLY1305_SHA256") {
                throw Exception("Unexpected TLS 1.3 cipher suite")
            }
            println("${tls.negotiatedVersion} ${tls.negotiatedCipherSuite}")
            transport.write([1, 2, 3])
            let result = Array<Byte>(3, repeat: 0)
            var received = 0
            while (received < 3) {
                let count = transport.read(result[received..3])
                if (count == 0) { throw Exception("Unexpected echo EOF") }
                received += count
            }
            if (result != [1u8, 2u8, 3u8]) { throw Exception("TLS echo mismatch") }
        } finally {
            transport.close()
        }
    }
    mustReject(provider, "127.0.0.1", port("STDX_TLS12_PORT"))
    mustReject(untrusted, "localhost", port("STDX_TLS12_PORT"))
    mustReject(provider, "localhost", port("STDX_LEGACY_PORT"))
    println("Wrong hostname, untrusted CA, and TLS 1.1 rejected")

    let idle = provider.connect("localhost", port("STDX_TLS12_PORT"), Duration.second * 5)
    let started = AtomicBool(false)
    let reading = spawn {
        started.store(true)
        try { idle.read(Array<Byte>(1, repeat: 0)) } catch (_: Exception) { 0 }
    }
    while (!started.load()) { sleep(Duration.millisecond * 1) }
    sleep(Duration.millisecond * 100)
    idle.close()
    reading.get(Duration.second * 3)
    idle.close()
    println("Close interrupted blocking read; repeated close succeeded")

    if (getVariable("STDX_LOCAL_ONLY") == Some("1")) {
        println("Local-only maintained TLS security checks succeeded")
        return 0
    }

    let authentication = SaslConfig("PLAIN", "kafka4cj", getVariable("STDX_PASSWORD").getOrThrow())
    let connection = BrokerConnection("localhost", port("STDX_KAFKA_PORT"),
        sasl: Some(authentication), transport: Some(provider))
    try {
        let versions = connection.apiVersions()
        if (connection.metadata(versions).brokers.isEmpty()) {
            throw Exception("Kafka returned no brokers")
        }
        println("SASL PLAIN, ApiVersions and metadata over maintained stdx TLS succeeded")
    } finally {
        connection.close()
    }

    let client = ClientConfig([BrokerAddress("localhost", port("STDX_KAFKA_PORT"))],
        sasl: Some(authentication), transport: Some(provider))
    let topic = "kafka4cj-stdx-roundtrip"
    let payload = "producer-consumer over maintained stdx TLS".toArray()
    let key = "stdx-key".toArray()
    let producer = KafkaProducer(ProducerConfig(client))
    let delivery = try {
        producer.send(topic, Some(payload), key: Some(key))
    } finally {
        producer.close()
    }
    let result = delivery.get()
    if (result.partition != 0 || result.offset < 0) {
        throw Exception("Invalid TLS producer delivery metadata")
    }
    let consumer = KafkaConsumer(ConsumerConfig(client))
    var found = false
    try {
        consumer.assign([TopicPartition(topic, 0)])
        let deadline = MonoTime.now() + Duration.second * 30
        while (!found && MonoTime.now() < deadline) {
            for (value in consumer.poll(timeoutMs: 500)) {
                if (value.record.value != Some(payload) || value.record.key != Some(key)) {
                    throw Exception("TLS producer-consumer payload/key mismatch")
                }
                found = true
            }
        }
    } finally {
        consumer.close()
    }
    if (!found) {
        throw Exception("TLS producer-consumer roundtrip timed out")
    }
    println("ClientConfig transport -> producer/consumer BrokerPools: keyed record roundtrip succeeded")
    return 0
}
