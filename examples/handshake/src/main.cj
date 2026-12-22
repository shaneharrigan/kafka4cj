package handshake

import std.convert.*
import std.env.*
import kafka4cj.KafkaProtocolError
import kafka4cj.network.*

main(): Int64 {
    try {
        let host = getVariable("KAFKA_HOST") ?? "127.0.0.1"
        let port = UInt16.parse(getVariable("KAFKA_PORT") ?? "19092")
        let expectedTopic = getVariable("KAFKA_EXPECT_TOPIC")
        let connection = BrokerConnection(host, port)
        try {
            let versions = connection.apiVersions()
            let version = versions.negotiate(3, 9, 12)
            println("ApiVersions negotiated; Metadata v${version}")
            let metadata = connection.metadata(versions)
            if (metadata.brokers.isEmpty()) {
                throw KafkaProtocolError("No brokers in metadata")
            }
            println("Cluster: ${metadata.clusterId ?? "<unknown>"}; controller: ${metadata.controllerId}")
            for (broker in metadata.brokers) {
                println("Broker ${broker.nodeId}: ${broker.host}:${broker.port}")
            }
            var found = expectedTopic.isNone()
            for (topic in metadata.topics) {
                println(
                    "Topic ${topic.name ?? "<unnamed>"}: error=${topic.errorCode}, partitions=${topic.partitions.size}")
                if (topic.name == expectedTopic && expectedTopic.isSome()) {
                    if (topic.errorCode != 0 || topic.partitions.size != 3) {
                        throw KafkaProtocolError("Integration topic must have three healthy partitions")
                    }
                    found = true
                }
                for (partition in topic.partitions) {
                    println(
                        "  Partition ${partition.partitionIndex}: leader=${partition.leaderId}, error=${partition.errorCode}")
                    if (partition.errorCode != 0 || partition.leaderId < 0) {
                        throw KafkaProtocolError("Unhealthy partition metadata")
                    }
                }
            }
            if (!found) {
                throw KafkaProtocolError("Expected integration topic is missing")
            }
        } finally {
            connection.close()
        }
        return 0
    } catch (e: Exception) {
        eprintln("Handshake failed: ${e.message}")
        return 1
    }
}
