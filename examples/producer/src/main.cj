package producer_example

import std.collection.*
import kafka4cj.client.*

main(): Int64 {
    let producer = KafkaProducer(
        ProducerConfig(ClientConfig([BrokerAddress("127.0.0.1", 19092)]), lingerMs: 20, batchSize: 65536))
    let deliveries = ArrayList<Delivery>()
    try {
        for (i in 0..10000) {
            let key: Option<Array<Byte>> = if (i < 5000) {
                Some("key-${i % 31}".toArray())
            } else {
                None
            }
            deliveries.add(producer.send("kafka4cj-phase1", Some("kafka4cj-${i}".toArray()), key: key))
        }
    } finally {
        producer.close()
    }
    let counts = Array<Int64>(3, repeat: 0)
    for (delivery in deliveries) {
        let result = delivery.get()
        if (result.offset < 0 || result.partition < 0 || result.partition > 2) {
            return 1
        }
        counts[Int64(result.partition)]++
    }
    for (count in counts) {
        if (count == 0) {
            return 1
        }
    }
    println("Produced 10000 records; partition counts: ${counts}")
    return 0
}
