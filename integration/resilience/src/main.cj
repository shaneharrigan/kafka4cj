package resilience_test

import std.collection.*
import std.env.*
import std.fs.*
import std.time.*
import kafka4cj.KafkaProtocolError
import kafka4cj.client.*

func signal(name: String): Unit {
    File.create(Path(getVariable("KAFKA_RESILIENCE_${name}").getOrThrow())).close()
}

func awaitSignal(name: String): Unit {
    let path = Path(getVariable("KAFKA_RESILIENCE_${name}").getOrThrow())
    let deadline = MonoTime.now() + Duration.second * 150
    while (!exists(path)) {
        if (MonoTime.now() >= deadline) {
            throw Exception("Timed out waiting for resilience harness: ${name}")
        }
        sleep(Duration.millisecond * 50)
    }
}

func exercise(): Unit {
    let addresses = [
        BrokerAddress("127.0.0.1", 19201),
        BrokerAddress("127.0.0.1", 19202),
        BrokerAddress("127.0.0.1", 19203)
    ]
    let producer = KafkaProducer(
        ProducerConfig(ClientConfig(addresses, requestTimeoutMs: 10000), acks: -1, retries: 10, retryBackoffMs: 500))
    try {
        for (i in 0..100) {
            producer.send("resilience", Some("record-${i}".toArray()), partition: Some(0))
        }
        producer.flush()
        signal("READY")
        awaitSignal("CONTINUE")
        for (i in 100..200) {
            producer.send("resilience", Some("record-${i}".toArray()), partition: Some(0))
        }
        producer.flush()
    } finally {
        producer.close()
    }
    signal("PRODUCED")
    awaitSignal("RECOVERED")
    let standalone = KafkaConsumer(ConsumerConfig(ClientConfig(addresses)))
    let seen = HashSet<String>()
    try {
        standalone.assign([TopicPartition("resilience", 0)])
        standalone.seek(TopicPartition("resilience", 0), 0)
        let deadline = MonoTime.now() + Duration.second * 60
        while (seen.size < 200 && MonoTime.now() < deadline) {
            for (record in standalone.poll(timeoutMs: 200)) {
                let value = String.fromUtf8(record.record.value.getOrThrow())
                if (seen.contains(value)) {
                    throw Exception("Unexpected duplicate after leader failover")
                }
                seen.add(value)
            }
        }
        for (i in 0..200) {
            if (!seen.contains("record-${i}")) {
                throw Exception("Missing record after failover: ${i}")
            }
        }
    } finally {
        standalone.close()
    }
    println("Active leader failover preserved all 200 acknowledged records")
    let client = ClientConfig(addresses, requestTimeoutMs: 2000, metadataMaxAgeMs: 100)
    let stalled = KafkaConsumer(
        ConsumerConfig(client, groupId: Some("resilience-stall"), rebalanceTimeoutMs: 1000, heartbeatIntervalMs: 200,
            sessionTimeoutMs: 6000, maxPollIntervalMs: 3000))
    try {
        stalled.subscribe(["resilience"])
        stalled.ensureAssignment()
        stalled.poll(timeoutMs: 200)
        stalled.commit()
        sleep(Duration.millisecond * 4200)
        if (!stalled.assignment.isEmpty()) {
            throw Exception("Stalled consumer retained its assignment")
        }
        var fenced = false
        try {
            stalled.commit()
        } catch (e: KafkaProtocolError) {
            fenced = e.code == 27
        }
        if (!fenced) {
            throw Exception("Stalled consumer was allowed to commit")
        }
        stalled.poll(timeoutMs: 200)
        if (stalled.assignment.size != 1) {
            throw Exception("Stalled consumer did not rejoin")
        }
    } finally {
        stalled.close()
    }
    println("Max-poll expiry released the group, fenced commits and rejoined")
    let growing = KafkaConsumer(
        ConsumerConfig(client, groupId: Some("resilience-growth"), rebalanceTimeoutMs: 1000, heartbeatIntervalMs: 200,
            sessionTimeoutMs: 6000, maxPollIntervalMs: 60000))
    try {
        growing.subscribe(["resilience"])
        growing.ensureAssignment()
        if (growing.assignment.size != 1) {
            throw Exception("Expected one partition before expansion")
        }
        signal("EXPAND")
        awaitSignal("EXPANDED")
        let deadline = MonoTime.now() + Duration.second * 30
        while (growing.assignment.size != 2 && MonoTime.now() < deadline) {
            growing.poll(timeoutMs: 200)
        }
        if (growing.assignment.size != 2) {
            throw Exception("New partitions were not assigned after metadata refresh")
        }
    } finally {
        growing.close()
    }
    println("Partition expansion triggered a fresh group assignment")
}

main(): Unit {
    try {
        exercise()
    } catch (e: KafkaProtocolError) {
        println("Resilience Kafka error ${e.code}: ${e.message}")
        throw e
    }
}
