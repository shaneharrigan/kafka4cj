package kafka4cj.client

import std.collection.*
import std.sync.*
import std.time.*
import kafka4cj.KafkaProtocolError
import kafka4cj.network.*
import kafka4cj.protocol.*
import kafka4cj.protocol.messages.*

public func newCondition(mutex: Mutex): Condition {
    synchronized(mutex) {
        return mutex.condition()
    }
}

@OverflowWrapping
public func murmur2(data: Array<Byte>): UInt32 {
    let m: UInt32 = 0x5bd1e995
    var h = 0x9747b28cu32 ^ UInt32(data.size)
    var offset: Int64 = 0
    while (offset + 4 <= data.size) {
        var k = UInt32(data[offset]) | (UInt32(data[offset + 1]) << 8) | (UInt32(data[offset + 2]) << 16) | (UInt32(data[offset +
                3]) << 24)
        k *= m
        k = k ^ (k >> 24)
        k *= m
        h = (h * m) ^ k
        offset += 4
    }
    let remaining = data.size - offset
    if (remaining >= 3) {
        h = h ^ (UInt32(data[offset + 2]) << 16)
    }
    if (remaining >= 2) {
        h = h ^ (UInt32(data[offset + 1]) << 8)
    }
    if (remaining >= 1) {
        h = h ^ UInt32(data[offset])
        h *= m
    }
    h = h ^ (h >> 13)
    h *= m
    return h ^ (h >> 15)
}

public struct RecordMetadata {
    public let topic: String
    public let partition: Int32
    public let offset: Int64
    public init(topic: String, partition: Int32, offset: Int64) {
        this.topic = topic
        this.partition = partition
        this.offset = offset
    }
}

public class Delivery {
    private let mutex = Mutex()
    private let changed: Condition
    private var result: Option<RecordMetadata> = None
    private var error: Option<String> = None
    private var errorCode: Int16 = -1
    init() {
        changed = newCondition(mutex)
    }
    public func get(timeoutMs!: Int64 = -1): RecordMetadata {
        if (timeoutMs < -1) {
            throw KafkaProtocolError("Invalid delivery wait timeout")
        }
        synchronized(mutex) {
            if (timeoutMs < 0) {
                changed.waitUntil({=> result.isSome() || error.isSome()})
            } else {
                let ready = changed.waitUntil({=> result.isSome() || error.isSome()},
                    timeout: Duration.millisecond * timeoutMs)
                if (!ready) {
                    throw KafkaProtocolError("Delivery wait timed out; delivery remains pending")
                }
            }
            if (let Some(value) <- result) {
                return value
            }
            throw KafkaProtocolError(error.getOrThrow(), code: errorCode)
        }
    }
    func complete(value: RecordMetadata): Unit {
        synchronized(mutex) {
            result = Some(value)
            changed.notifyAll()
        }
    }
    func reject(reason: String, code!: Int16 = -1): Unit {
        synchronized(mutex) {
            error = Some(reason)
            errorCode = code
            changed.notifyAll()
        }
    }
}

class QueuedRecord {
    let target: TopicPartition
    let record: KafkaRecord
    let delivery: Delivery
    let size: Int64
    init(target: TopicPartition, record: KafkaRecord, delivery: Delivery) {
        this.target = target
        this.record = record
        this.delivery = delivery
        var count: Int64 = 64
        if (let Some(key) <- record.key) {
            count += key.size
        }
        if (let Some(value) <- record.value) {
            count += value.size
        }
        for (header in record.headers) {
            count += header.key.size + 10
            if (let Some(value) <- header.value) {
                count += value.size
            }
        }
        size = count
    }
}

public class KafkaProducer {
    private let config: ProducerConfig
    private let pool: BrokerPool
    private let mutex = Mutex()
    private let changed: Condition
    private let queue = ArrayList<QueuedRecord>()
    private var queuedBytes: Int64 = 0
    private var bufferedBytes: Int64 = 0
    private var bufferedRecords: Int64 = 0
    private var roundRobin: UInt64 = 0
    private var active = false
    private var closing = false
    private var flushRequested = false
    private var failure: Option<String> = None
    private var worker: Option<Future<Unit>> = None

    public init(config: ProducerConfig) {
        this.config = config
        changed = newCondition(mutex)
        pool = BrokerPool(
            Array<(String, UInt16)>(
                config.client.bootstrapServers.size,
                {
                    i =>
                        let address = config.client.bootstrapServers[i]
                        (address.host, address.port)
                }
            ),
            clientId: config.client.clientId,
            timeout: Duration.millisecond * Int64(config.client.requestTimeoutMs),
            sasl: config.client.sasl,
            tls: config.client.tls,
            transport: config.client.transport,
            allowExperimentalTls: config.client.allowExperimentalTls,
            metadataMaxAgeMs: config.client.metadataMaxAgeMs,
            maxFrameBytes: config.client.maxFrameBytes,
            maxInFlight: config.client.maxInFlight
        )
        try {
            pool.refresh()
            pool.apiVersion(0, 7, 7)
        } catch (e: Exception) {
            pool.close();
            throw e
        }
        worker = Some(spawn {run()})
    }

    public func send(topic: String, value: Option<Array<Byte>>, key!: Option<Array<Byte>> = None,
        partition!: Option<Int32> = None, headers!: Array<RecordHeader> = [],
        timestamp!: Int64 = (DateTime.now() - DateTime.UnixEpoch).toMilliseconds()): Delivery {
        if (topic.isEmpty() || topic.size > 249 || timestamp < 0) {
            throw KafkaProtocolError("Invalid record topic or timestamp")
        }
        let metadata = pool.topic(topic)
        if (metadata.partitions.isEmpty()) {
            throw KafkaProtocolError("Topic has no partitions")
        }
        var selected: Int32 = -1
        synchronized(mutex) {
            if (closing) {
                throw KafkaProtocolError("Producer closed")
            }
            if (let Some(reason) <- failure) {
                throw KafkaProtocolError(reason)
            }
            if (let Some(index) <- partition) {
                selected = index
            } else if (let Some(bytes) <- key) {
                selected = Int32(Int64(murmur2(bytes) & 0x7fffffff) % metadata.partitions.size)
            } else {
                selected = Int32(roundRobin % UInt64(metadata.partitions.size))
                roundRobin = if (roundRobin == 18446744073709551615) {
                    0
                } else {
                    roundRobin + 1
                }
            }
            var exists = false
            for (p in metadata.partitions) {
                if (p.partitionIndex == selected) {
                    exists = true
                }
            }
            if (!exists) {
                throw KafkaProtocolError("Invalid partition")
            }
            if (bufferedRecords >= config.maxBufferedRecords) {
                throw KafkaProtocolError("Producer buffer full")
            }
            let delivery = Delivery()
            let original = QueuedRecord(TopicPartition(topic, selected),
                KafkaRecord(value, key: key, timestamp: timestamp, headers: headers), delivery)
            if (original.size > config.maxRecordBytes) {
                throw KafkaProtocolError("Record exceeds maxRecordBytes")
            }
            if (original.size > config.maxBufferedBytes - bufferedBytes) {
                throw KafkaProtocolError("Producer byte buffer full")
            }
            let copiedHeaders = Array<RecordHeader>(headers.size, {
                i => RecordHeader(headers[i].key, copyBytes(headers[i].value))
            })
            let record = KafkaRecord(copyBytes(value), key: copyBytes(key), timestamp: timestamp, headers: copiedHeaders)
            let item = QueuedRecord(TopicPartition(topic, selected), record, delivery)
            queue.add(item)
            queuedBytes += item.size
            bufferedBytes += item.size
            bufferedRecords++
            changed.notifyAll()
            return delivery
        }
    }

    private func copyBytes(value: Option<Array<Byte>>): Option<Array<Byte>> {
        if (let Some(bytes) <- value) {
            return Some(bytes.clone())
        }
        return None
    }

    public func sendSync(topic: String, value: Option<Array<Byte>>, key!: Option<Array<Byte>> = None,
        partition!: Option<Int32> = None): RecordMetadata {
        return send(topic, value, key: key, partition: partition).get()
    }

    public func flush(): Unit {
        synchronized(mutex) {
            flushRequested = true
            changed.notifyAll()
            changed.waitUntil({=> queue.isEmpty() && !active})
            flushRequested = false
            if (let Some(reason) <- failure) {
                throw KafkaProtocolError(reason)
            }
        }
    }
    public func close(): Unit {
        synchronized(mutex) {
            closing = true
            changed.notifyAll()
        }
        try {
            if (let Some(task) <- worker) {
                task.get()
            }
        } finally {
            pool.close()
        }
        synchronized(mutex) {
            if (let Some(reason) <- failure) {
                throw KafkaProtocolError(reason)
            }
        }
    }

    private func takeBatch(): Array<QueuedRecord> {
        synchronized(mutex) {
            changed.waitUntil({=> !queue.isEmpty() || closing})
            if (queue.isEmpty()) {
                return []
            }
            if (!closing && !flushRequested && queuedBytes < config.batchSize && config.lingerMs > 0) {
                changed.waitUntil({=> closing || flushRequested || queuedBytes >= config.batchSize},
                    timeout: Duration.millisecond * config.lingerMs)
            }
            let batch = ArrayList<QueuedRecord>()
            let target = queue[0].target
            var size: Int64 = 0
            var index: Int64 = 0
            while (index < queue.size) {
                let item = queue[index]
                if (item.target == target && (batch.isEmpty() || size + item.size <= config.batchSize)) {
                    batch.add(item)
                    size += item.size
                    queuedBytes -= item.size
                    queue.remove(at: index)
                } else {
                    index++
                }
            }
            active = true
            return batch.toArray()
        }
    }

    private func run(): Unit {
        while (true) {
            let batch = takeBatch()
            if (batch.isEmpty()) {
                return
            }
            try {
                produce(batch)
            } catch (e: Exception) {
                synchronized(mutex) {
                    if (failure.isNone()) {
                        failure = Some(e.message)
                    }
                }
                var code: Int16 = -1
                if (let Some(protocolError) <- (e as KafkaProtocolError)) {
                    code = protocolError.code
                }
                for (item in batch) {
                    item.delivery.reject(e.message, code: code)
                }
            } finally {
                synchronized(mutex) {
                    for (item in batch) {
                        bufferedBytes -= item.size
                        bufferedRecords--
                    }
                    active = false
                    changed.notifyAll()
                }
            }
        }
    }

    private func produce(batch: Array<QueuedRecord>): Unit {
        let target = batch[0].target
        let records = Array<KafkaRecord>(batch.size, {i => batch[i].record})
        let request = ProduceRequest(
            [ProduceTopic(target.topic,
                [ProducePartition(target.partition, RecordBatch(records, attributes: config.compression).encode())])],
            acks: config.acks, timeoutMs: config.client.requestTimeoutMs).encode()
        var reason = "Produce failed"
        for (attempt in 0..config.retries + 1) {
            try {
                let connection = pool.leader(target.topic, target.partition)
                var offset: Int64 = -1
                if (config.acks == 0) {
                    connection.sendWithoutResponse(0, 7, request)
                } else {
                    let response = ProduceResponse.decode(
                        connection.request(0, 7, request, requestHeaderVersion: 1, responseHeaderVersion: 0))
                    if (response.topics.size != 1 || response.topics[0].size != 1) {
                        throw KafkaProtocolError("Unexpected Produce response shape")
                    }
                    let result = response.topics[0][0]
                    if (result.topic != target.topic || result.partitionIndex != target.partition) {
                        throw KafkaProtocolError("Produce response target mismatch")
                    }
                    if (result.errorCode != 0) {
                        throw KafkaProtocolError("Produce rejected", code: result.errorCode)
                    }
                    offset = result.baseOffset
                }
                for (i in 0..batch.size) {
                    batch[i].delivery.complete(RecordMetadata(target.topic, target.partition, if (offset < 0) {
                        -1
                    } else {
                        offset + i
                    }))
                }
                return
            } catch (e: KafkaProtocolError) {
                reason = e.message
                if (e.code != -1 && e.code != 3 && e.code != 5 && e.code != 6 && e.code != 7 && e.code != 19 &&
                    e.code != 20 && e.code != 56 && e.code != 74) {
                    throw e
                }
            } catch (e: Exception) {
                reason = e.message
            }
            if (attempt < config.retries) {
                sleep(Duration.millisecond * config.retryBackoffMs)
                try {
                    pool.refresh()
                } catch (e: Exception) {
                    reason = e.message
                }
            }
        }
        throw KafkaProtocolError("Produce retries exhausted: ${reason}")
    }
}
