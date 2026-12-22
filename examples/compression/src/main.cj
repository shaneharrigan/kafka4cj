package compression_example

import std.collection.*
import std.convert.*
import std.env.*
import std.time.*
import kafka4cj.client.*

main(): Int64 {
    let codec = Int16.parse(getVariable("KAFKA_CODEC").getOrThrow())
    let topic = getVariable("KAFKA_COMPRESSION_TOPIC").getOrThrow()
    let prefix = getVariable("KAFKA_MESSAGE_PREFIX").getOrThrow()
    let expected = HashSet<String>()
    for (i in 0..200) {
        expected.add("${prefix}-${i}-repeat-repeat-repeat-repeat-repeat-repeat-repeat-repeat")
    }
    let client = ClientConfig([BrokerAddress("127.0.0.1", 19092)])
    if (getVariable("KAFKA_COMPRESSION_MODE") == Some("produce")) {
        let producer = KafkaProducer(ProducerConfig(client, compression: codec, lingerMs: 100, batchSize: 65536))
        let deliveries = ArrayList<Delivery>()
        try {
            for (value in expected) {
                deliveries.add(producer.send(topic, Some(value.toArray())))
            }
        } finally {
            producer.close()
        }
        for (delivery in deliveries) {
            delivery.get()
        }
        println("Cangjie produced 200 records with compression codec ${codec}")
    } else {
        let consumer = KafkaConsumer(ConsumerConfig(client, maxPollRecords: 1000))
        try {
            consumer.assign([TopicPartition(topic, 0)])
            let deadline = MonoTime.now() + Duration.second * 30
            while (!expected.isEmpty()) {
                for (value in consumer.poll(timeoutMs: 500)) {
                    let payload = String.fromUtf8(value.record.value.getOrThrow())
                    if (!expected.contains(payload)) {
                        throw Exception("Unexpected compressed payload")
                    }
                    expected.remove(payload)
                }
                if (MonoTime.now() >= deadline) {
                    throw Exception("Compressed consumption timed out: ${expected.size} missing")
                }
            }
        } finally {
            consumer.close()
        }
        println("Cangjie verified 200 Java-producer records with compression codec ${codec}")
    }
    return 0
}
