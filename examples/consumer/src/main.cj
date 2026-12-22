package consumer_example

import std.collection.*
import std.sync.*
import std.time.*
import kafka4cj.KafkaProtocolError
import kafka4cj.client.*

let mutex = Mutex()
let seen = HashSet<String>()
var consume = false

func record(values: Array<ConsumerRecord>): Unit {
    synchronized(mutex) {
        for (value in values) {
            let payload = String.fromUtf8(value.record.value.getOrThrow())
            if (seen.contains(payload)) {
                throw Exception("Duplicate consumption: ${payload}")
            }
            seen.add(payload)
        }
    }
}

func retryable(error: KafkaProtocolError): Bool {
    return error.code == 22 || error.code == 25 || error.code == 27
}

func initialConsume(consumer: KafkaConsumer): Unit {
    var count: Int64 = 0
    while (count < 1000) {
        try {
            consumer.ensureAssignment()
            var ready = false
            synchronized(mutex) {
                ready = consume
            }
            if (!ready) {
                sleep(Duration.millisecond * 50);
                continue
            }
            let values = consumer.poll(timeoutMs: 200)
            consumer.commit()
            record(values)
            count += values.size
        } catch (e: KafkaProtocolError) {
            if (!retryable(e)) {
                throw e
            }
        }
    }
}

main(): Int64 {
    let client = ClientConfig([BrokerAddress("127.0.0.1", 19092)])
    let config = ConsumerConfig(client, groupId: Some("kafka4cj-integration"), sessionTimeoutMs: 6000,
        heartbeatIntervalMs: 500, maxPollRecords: 250)
    let first = KafkaConsumer(config)
    let second = KafkaConsumer(config)
    first.subscribe(["kafka4cj-phase1"])
    second.subscribe(["kafka4cj-phase1"])
    let a = spawn {initialConsume(first)}
    let b = spawn {initialConsume(second)}
    try {
        let deadline = MonoTime.now() + Duration.second * 60
        while (true) {
            let one = first.assignment
            let two = second.assignment
            var overlap = false
            for (p in one) {
                for (q in two) {
                    if (p == q) {
                        overlap = true
                    }
                }
            }
            if (!one.isEmpty() && !two.isEmpty() && one.size + two.size == 3 && !overlap && first.generationId == second
                .generationId) {
                break
            }
            if (MonoTime.now() >= deadline) {
                throw Exception("Group did not split partitions")
            }
            sleep(Duration.millisecond * 50)
        }
        println("Two consumers split three partitions without overlap")
        synchronized(mutex) {
            consume = true
        }
        a.get()
        b.get()
        second.close()
        let deadlineAfterLeave = MonoTime.now() + Duration.second * 60
        while (true) {
            var count: Int64 = 0
            synchronized(mutex) {
                count = seen.size
            }
            if (count == 10000 && first.assignment.size == 3) {
                break
            }
            if (MonoTime.now() >= deadlineAfterLeave) {
                throw Exception("LeaveGroup rebalance or consumption timed out: ${count}")
            }
            try {
                let values = first.poll(timeoutMs: 200)
                first.commit()
                record(values)
            } catch (e: KafkaProtocolError) {
                if (!retryable(e)) {
                    throw e
                }
            }
        }
        println("Remaining consumer rebalanced to all partitions; consumed 10000 distinct records")
    } finally {
        second.close();
        first.close()
    }
    let resumed = KafkaConsumer(config)
    try {
        resumed.subscribe(["kafka4cj-phase1"])
        for (_ in 0..5) {
            if (!resumed.poll(timeoutMs: 200).isEmpty()) {
                throw Exception("Clean committed restart replayed records")
            }
        }
    } finally {
        resumed.close()
    }
    println("Clean committed restart produced no duplicate records")
    let standalone = KafkaConsumer(ConsumerConfig(client))
    try {
        standalone.assign([TopicPartition("kafka4cj-phase1", 0)])
        standalone.seek(TopicPartition("kafka4cj-phase1", 0), 0)
        if (standalone.poll(timeoutMs: 1000).isEmpty()) {
            throw Exception("Standalone consumer did not fetch")
        }
    } finally {
        standalone.close()
    }
    println("Standalone assignment, seek, ListOffsets and Fetch verified")
    return 0
}
