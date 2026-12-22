package kafka4cj.client

import std.collection.*
import std.sync.*
import std.time.*
import kafka4cj.KafkaProtocolError
import kafka4cj.network.*
import kafka4cj.protocol.*
import kafka4cj.protocol.messages.*

public struct ConsumerRecord {
    public let topic: String
    public let partition: Int32
    public let record: KafkaRecord
    public init(topic: String, partition: Int32, record: KafkaRecord) {
        this.topic = topic
        this.partition = partition
        this.record = record
    }
}

public class KafkaConsumer {
    private let config: ConsumerConfig
    private let pool: BrokerPool
    private let operations = Mutex()
    private let state = Mutex()
    private let changed: Condition
    private var subscriptions: Array<String> = []
    private var assigned: Array<TopicPartition> = []
    private let positions = HashMap<TopicPartition, Int64>()
    private let partitionCounts = HashMap<String, Int64>()
    private var coordinatorConnection: Option<BrokerConnection> = None
    private var memberId = ""
    private var generation: Int32 = -1
    private var needsJoin = false
    private var joining = false
    private var closed = false
    private var fatal: Option<String> = None
    private var heartbeat: Option<Future<Unit>> = None
    private var nextPartition: Int64 = 0
    private var lastPoll = MonoTime.now()

    public init(config: ConsumerConfig) {
        this.config = config
        changed = newCondition(state)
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
            pool.apiVersion(1, 11, 11)
            pool.apiVersion(2, 5, 5)
        } catch (e: Exception) {
            pool.close();
            throw e
        }
        heartbeat = Some(spawn {heartbeatLoop()})
    }

    public prop assignment: Array<TopicPartition> {
        get() {
            synchronized(state) {
                return assigned.clone()
            }
        }
    }

    public prop generationId: Int32 {
        get() {
            synchronized(state) {
                return generation
            }
        }
    }

    public func ensureAssignment(): Array<TopicPartition> {
        synchronized(operations) {
            var rejoin = false
            synchronized(state) {
                ensureOpen();
                rejoin = needsJoin
            }
            if (rejoin) {
                join()
            }
            return assignment
        }
    }

    public func subscribe(topics: Array<String>): Unit {
        synchronized(operations) {
            if (config.groupId.isNone() || topics.isEmpty()) {
                throw KafkaProtocolError("subscribe requires a group and topics")
            }
            synchronized(state) {
                ensureOpen()
                subscriptions = topics.clone()
                needsJoin = true
                positions.clear()
            }
        }
    }

    public func assign(partitions: Array<TopicPartition>): Unit {
        synchronized(operations) {
            synchronized(state) {
                ensureOpen()
                if (!memberId.isEmpty()) {
                    throw KafkaProtocolError("Cannot manually assign while joined to a group")
                }
                subscriptions = []
                needsJoin = false
                assigned = partitions.clone()
                positions.clear()
            }
        }
    }

    public func seek(partition: TopicPartition, offset: Int64): Unit {
        synchronized(operations) {
            synchronized(state) {
                ensureOpen()
                if (offset < 0 || !contains(assigned, partition)) {
                    throw KafkaProtocolError("Invalid seek")
                }
                positions.add(partition, offset)
            }
        }
    }

    public func position(partition: TopicPartition): Int64 {
        synchronized(operations) {
            return ensurePosition(partition)
        }
    }

    public func poll(timeoutMs!: Int64 = 1000): Array<ConsumerRecord> {
        if (timeoutMs < 0) {
            throw KafkaProtocolError("Invalid poll timeout")
        }
        synchronized(operations) {
            synchronized(state) {
                ensureOpen()
                lastPoll = MonoTime.now()
            }
            checkSubscriptions()
            var rejoin = false
            synchronized(state) {
                rejoin = needsJoin
            }
            if (rejoin) {
                join()
            }
            if (config.enableAutoCommit && config.groupId.isSome()) {
                commitInternal()
            }
            let deadline = MonoTime.now() + Duration.millisecond * timeoutMs
            let result = ArrayList<ConsumerRecord>()
            let partitions = assignment
            if (partitions.isEmpty()) {
                return []
            }
            for (_ in 0..partitions.size) {
                let target = partitions[nextPartition % partitions.size]
                nextPartition = (nextPartition + 1) % partitions.size
                let remaining = (deadline - MonoTime.now()).toMilliseconds()
                let wait = if (remaining > 0) {
                    if (remaining < 500) {
                        remaining
                    } else {
                        500
                    }
                } else {
                    0
                }
                try {
                    let offset = ensurePosition(target)
                    let request = FetchRequest([OffsetTopic(target.topic, [OffsetPartition(target.partition, offset)])],
                        maxWaitMs: Int32(wait), maxBytes: config.fetchMaxBytes)
                    let response = FetchResponse.decode(
                        call(pool.leader(target.topic, target.partition), 1, 11, request.encode()))
                    checkError(response.errorCode)
                    if (response.topics.size != 1 || response.topics[0].size != 1) {
                        throw KafkaProtocolError("Unexpected Fetch response")
                    }
                    let data = response.topics[0][0]
                    if (data.topic != target.topic || data.partitionIndex != target.partition) {
                        throw KafkaProtocolError("Fetch response target mismatch")
                    }
                    if (data.errorCode == 1) {
                        resetOffset(target);
                        continue
                    }
                    checkError(data.errorCode)
                    if (let Some(bytes) <- data.records) {
                        let batches = decodeRecordBatches(bytes, allowTruncatedFinal: true)
                        var next = offset
                        for (batch in batches) {
                            var fullyRead = true
                            for (record in batch.records) {
                                if (record.offset < offset) {
                                    continue
                                }
                                if (result.size >= config.maxPollRecords) {
                                    fullyRead = false
                                    break
                                }
                                if ((batch.attributes & 32) == 0) {
                                    result.add(ConsumerRecord(target.topic, target.partition, record))
                                }
                                next = record.offset + 1
                            }
                            if (fullyRead) {
                                let afterBatch = batch.baseOffset + Int64(batch.lastOffsetDelta) + 1
                                if (afterBatch > next) {
                                    next = afterBatch
                                }
                            }
                            if (result.size >= config.maxPollRecords) {
                                break
                            }
                        }
                        synchronized(state) {
                            if (needsJoin || closed) {
                                return []
                            }
                            positions.add(target, next)
                        }
                    }
                } catch (e: KafkaProtocolError) {
                    if (e.code == 3 || e.code == 5 || e.code == 6 || e.code == 74) {
                        pool.refresh()
                    } else {
                        throw e
                    }
                }
                if (result.size >= config.maxPollRecords || MonoTime.now() >= deadline) {
                    break
                }
            }
            return result.toArray()
        }
    }

    private func checkSubscriptions(): Unit {
        var topics: Array<String> = []
        synchronized(state) {
            if (!needsJoin && generation >= 0) {
                topics = subscriptions.clone()
            }
        }
        for (topic in topics) {
            let count = pool.topic(topic).partitions.size
            synchronized(state) {
                if (let Some(previous) <- partitionCounts.get(topic)) {
                    if (previous != count) {
                        needsJoin = true
                    }
                }
            }
        }
    }

    public func commit(): Unit {
        synchronized(operations) {
            commitInternal()
        }
    }

    private func commitInternal(): Unit {
        if (config.groupId.isNone()) {
            throw KafkaProtocolError("Offset commits require a group ID")
        }
        let topics = ArrayList<OffsetTopic>()
        var id = ""
        var epoch: Int32 = -1
        synchronized(state) {
            ensureOpen()
            if (needsJoin || joining) {
                throw KafkaProtocolError("Cannot commit while rebalancing", code: 27)
            }
            id = memberId
            epoch = generation
            for ((target, offset) in positions) {
                topics.add(OffsetTopic(target.topic, [OffsetPartition(target.partition, offset)]))
            }
        }
        let group = config.groupId.getOrThrow()
        // A topic may occur only once in the wire array.
        let merged = mergeOffsets(topics.toArray())
        let expected = HashSet<TopicPartition>()
        for (topic in merged) {
            for (partition in topic.partitions) {
                expected.add(TopicPartition(topic.name, partition.partitionIndex))
            }
        }
        let request = OffsetCommitRequest(group, epoch, id, merged)
        let response = decodeOffsetCommitResponse(call(coordinator(), 8, 7, request.encode()))
        for (topic in response) {
            for (partition in topic) {
                let target = TopicPartition(partition.topic, partition.partitionIndex)
                if (!expected.contains(target)) {
                    throw KafkaProtocolError("Unexpected or duplicate OffsetCommit response target")
                }
                expected.remove(target)
                groupError(partition.errorCode)
            }
        }
        if (!expected.isEmpty()) {
            throw KafkaProtocolError("Incomplete OffsetCommit response")
        }
    }

    private func ensurePosition(target: TopicPartition): Int64 {
        synchronized(state) {
            ensureOpen()
            if (!contains(assigned, target)) {
                throw KafkaProtocolError("Partition is not assigned")
            }
            if (let Some(offset) <- positions.get(target)) {
                return offset
            }
        }
        if (let Some(group) <- config.groupId) {
            let request = OffsetFetchRequest(group, [OffsetTopic(target.topic, [OffsetPartition(target.partition, 0)])])
            let response = decodeOffsetFetchResponse(call(coordinator(), 9, 5, request.encode()))
            if (response.size != 1 || response[0].size != 1) {
                throw KafkaProtocolError("Unexpected OffsetFetch response")
            }
            let result = response[0][0]
            if (result.topic != target.topic || result.partitionIndex != target.partition) {
                throw KafkaProtocolError("OffsetFetch response target mismatch")
            }
            groupError(result.errorCode)
            if (result.offset >= 0) {
                synchronized(state) {
                    positions.add(target, result.offset)
                }
                return result.offset
            }
        }
        return resetOffset(target)
    }

    private func resetOffset(target: TopicPartition): Int64 {
        let timestamp: Int64 = if (config.autoOffsetReset == "earliest") {
            -2
        } else {
            -1
        }
        let request = ListOffsetsRequest([OffsetTopic(target.topic, [OffsetPartition(target.partition, timestamp)])])
        let response = ListOffsetsResponse.decode(call(pool.leader(target.topic, target.partition), 2, 5,
            request.encode()))
        if (response.topics.size != 1 || response.topics[0].size != 1) {
            throw KafkaProtocolError("Unexpected ListOffsets response")
        }
        let result = response.topics[0][0]
        if (result.topic != target.topic || result.partitionIndex != target.partition) {
            throw KafkaProtocolError("ListOffsets response target mismatch")
        }
        checkError(result.errorCode)
        if (result.offset < 0) {
            throw KafkaProtocolError("Invalid reset offset")
        }
        synchronized(state) {
            positions.add(target, result.offset)
        }
        return result.offset
    }

    private func coordinator(): BrokerConnection {
        synchronized(state) {
            if (let Some(connection) <- coordinatorConnection) {
                if (!connection.isClosed) {
                    return connection
                }
            }
        }
        let metadata = pool.refresh()
        if (metadata.brokers.isEmpty()) {
            throw KafkaProtocolError("No coordinator discovery broker")
        }
        let request = FindCoordinatorRequest(config.groupId.getOrThrow())
        for (_ in 0..20) {
            let response = FindCoordinatorResponse.decode(
                call(pool.broker(metadata.brokers[0].nodeId), 10, 2, request.encode()))
            if (response.errorCode == 14 || response.errorCode == 15 || response.errorCode == 16) {
                sleep(Duration.millisecond * 100)
                continue
            }
            checkError(response.errorCode)
            let connection = pool.endpoint(response.nodeId, response.host, response.port)
            synchronized(state) {
                coordinatorConnection = Some(connection)
            }
            return connection
        }
        throw KafkaProtocolError("Coordinator unavailable", code: 15)
    }

    private func retryCoordinator(code: Int16): Bool {
        if (code != 14 && code != 15 && code != 16) {
            return false
        }
        handleHeartbeat(code)
        sleep(Duration.millisecond * 100)
        return true
    }

    private func join(): Unit {
        synchronized(state) {
            joining = true
        }
        try {
            for (_ in 0..20) {
                var id = ""
                var subscribed: Array<String> = []
                synchronized(state) {
                    ensureOpen();
                    id = memberId
                    subscribed = subscriptions.clone()
                }
                let counts = HashMap<String, Int64>()
                for (topic in subscribed) {
                    counts.add(topic, pool.topic(topic).partitions.size)
                }
                let connection = coordinator()
                let request = JoinGroupRequest(config.groupId.getOrThrow(), id, config.sessionTimeoutMs,
                    config.rebalanceTimeoutMs, encodeSubscription(subscribed))
                let response = JoinGroupResponse.decode(call(connection, 11, 5, request.encode()))
                if (response.errorCode == 79) {
                    synchronized(state) {
                        memberId = response.memberId
                    }
                    continue
                }
                if (response.errorCode == 25) {
                    synchronized(state) {
                        memberId = ""
                    };
                    continue
                }
                if (response.errorCode == 27) {
                    continue
                }
                if (retryCoordinator(response.errorCode)) {
                    continue
                }
                groupError(response.errorCode)
                if (response.protocolName != "range") {
                    throw KafkaProtocolError("Unsupported group assignor")
                }
                synchronized(state) {
                    memberId = response.memberId
                    generation = response.generationId
                }
                var assignments: Array<GroupAssignment> = []
                if (response.leader == response.memberId) {
                    pool.refresh()
                    assignments = rangeAssign(
                        response.members,
                        {
                            topic =>
                                let metadata = pool.topic(topic)
                                Array<Int32>(metadata.partitions.size, {i => metadata.partitions[i].partitionIndex})
                        }
                    )
                }
                let sync = SyncGroupRequest(config.groupId.getOrThrow(), response.generationId, response.memberId,
                    assignments)
                let result = SyncGroupResponse.decode(call(connection, 14, 3, sync.encode()))
                if (result.errorCode == 27 || result.errorCode == 22 || result.errorCode == 25) {
                    if (result.errorCode == 25) {
                        synchronized(state) {
                            memberId = ""
                        }
                    }
                    continue
                }
                if (retryCoordinator(result.errorCode)) {
                    continue
                }
                groupError(result.errorCode)
                let partitions = decodeAssignment(result.assignment)
                synchronized(state) {
                    assigned = partitions
                    positions.clear()
                    partitionCounts.clear()
                    for ((topic, count) in counts) {
                        partitionCounts.add(topic, count)
                    }
                    needsJoin = false
                    lastPoll = MonoTime.now()
                }
                return
            }
            throw KafkaProtocolError("Consumer group did not stabilize")
        } finally {
            synchronized(state) {
                joining = false
                changed.notifyAll()
            }
        }
    }

    private func heartbeatLoop(): Unit {
        while (true) {
            var id = ""
            var epoch: Int32 = -1
            var connection: Option<BrokerConnection> = None
            var expired = false
            synchronized(state) {
                if (changed.waitUntil({=> closed}, timeout: Duration.millisecond * Int64(config.heartbeatIntervalMs))) {
                    return
                }
                if (!joining && !needsJoin && generation >= 0 && !subscriptions.isEmpty()) {
                    id = memberId
                    epoch = generation
                    connection = coordinatorConnection
                    let now = MonoTime.now()
                    if (now - lastPoll >= Duration.millisecond * config.maxPollIntervalMs) {
                        expired = true
                        needsJoin = true
                        memberId = ""
                        generation = -1
                        assigned = []
                        positions.clear()
                    }
                }
            }
            if (let Some(broker) <- connection) {
                if (expired) {
                    try {
                        let leaveRequest = LeaveGroupRequest(config.groupId.getOrThrow(), id)
                        call(broker, 13, 2, leaveRequest.encode())
                    } catch (_: Exception) {
                        // The broker's session timeout also evicts an unreachable member.
                    }
                    continue
                }
                try {
                    let request = HeartbeatRequest(config.groupId.getOrThrow(), epoch, id)
                    let error = decodeGroupError(call(broker, 12, 3, request.encode()))
                    handleHeartbeat(error, expectedMember: id, expectedGeneration: epoch)
                } catch (_: Exception) {
                    synchronized(state) {
                        if (memberId == id && generation == epoch && !joining) {
                            coordinatorConnection = None
                            needsJoin = true
                        }
                    }
                }
            }
        }
    }

    private func handleHeartbeat(error: Int16, expectedMember!: String = "", expectedGeneration!: Int32 = -1): Unit {
        synchronized(state) {
            if (expectedGeneration >= 0 && (joining || memberId != expectedMember || generation != expectedGeneration)) {
                return
            }
            if (error == 0) {
                return
            }
            needsJoin = !subscriptions.isEmpty()
            if (error == 25) {
                memberId = ""
            }
            if (error == 14 || error == 15 || error == 16) {
                coordinatorConnection = None
            }
            if (error != 22 && error != 25 && error != 27 && error != 14 && error != 15 && error != 16) {
                fatal = Some("Heartbeat failed with Kafka error ${error}")
            }
        }
    }

    private func groupError(code: Int16): Unit {
        if (code != 0) {
            handleHeartbeat(code);
            throw KafkaProtocolError("Group request failed", code: code)
        }
    }
    private func checkError(code: Int16): Unit {
        if (code != 0) {
            throw KafkaProtocolError("Kafka request failed", code: code)
        }
    }
    private func ensureOpen(): Unit {
        if (closed) {
            throw KafkaProtocolError("Consumer closed")
        }
        if (let Some(reason) <- fatal) {
            throw KafkaProtocolError(reason)
        }
    }
    private func call(connection: BrokerConnection, key: Int16, version: Int16, body: Array<Byte>): Array<Byte> {
        return connection.request(key, version, body, requestHeaderVersion: 1, responseHeaderVersion: 0)
    }
    private func contains(values: Array<TopicPartition>, target: TopicPartition): Bool {
        for (value in values) {
            if (value == target) {
                return true
            }
        }
        return false
    }

    public func close(): Unit {
        synchronized(state) {
            if (closed) {
                return
            }
            closed = true
            changed.notifyAll()
        }
        try {
            if (let Some(task) <- heartbeat) {
                task.get()
            }
            leave()
        } finally {
            pool.close()
        }
    }

    private func leave(): Unit {
        synchronized(operations) {
            var id = ""
            var connection: Option<BrokerConnection> = None
            synchronized(state) {
                id = memberId
                connection = coordinatorConnection
                memberId = ""
            }
            if (!id.isEmpty()) {
                if (let Some(broker) <- connection) {
                    let request = LeaveGroupRequest(config.groupId.getOrThrow(), id)
                    let error = decodeGroupError(call(broker, 13, 2, request.encode()))
                    if (error != 0 && error != 25 && error != 16) {
                        checkError(error)
                    }
                }
            }
        }
    }
}

func mergeOffsets(topics: Array<OffsetTopic>): Array<OffsetTopic> {
    let merged = HashMap<String, ArrayList<OffsetPartition>>()
    for (topic in topics) {
        if (!merged.contains(topic.name)) {
            merged.add(topic.name, ArrayList<OffsetPartition>())
        }
        let partitions = merged.get(topic.name).getOrThrow()
        for (partition in topic.partitions) {
            partitions.add(partition)
        }
    }
    let result = ArrayList<OffsetTopic>()
    for ((topic, partitions) in merged) {
        result.add(OffsetTopic(topic, partitions.toArray()))
    }
    return result.toArray()
}
