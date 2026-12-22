package kafka4cj.protocol.messages

import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*

public struct MetadataRequestTopic {
    public let name: Option<String>
    public let topicId: Array<Byte>
    public let tags: Array<TaggedField>

    public init(name: Option<String>, topicId!: Array<Byte> = Array<Byte>(16, repeat: 0), tags!: Array<TaggedField> = []) {
        if (topicId.size != 16) {
            throw KafkaProtocolError("Topic UUID must have 16 bytes")
        }
        this.name = name
        this.topicId = topicId
        this.tags = tags
    }
}

public struct MetadataRequest {
    public let topics: Option<Array<MetadataRequestTopic>>
    public let allowAutoTopicCreation: Bool
    public let includeClusterAuthorizedOperations: Bool
    public let includeTopicAuthorizedOperations: Bool
    public let tags: Array<TaggedField>

    public init(topics!: Option<Array<MetadataRequestTopic>> = None, allowAutoTopicCreation!: Bool = false,
        includeClusterAuthorizedOperations!: Bool = false, includeTopicAuthorizedOperations!: Bool = false,
        tags!: Array<TaggedField> = []) {
        this.topics = topics
        this.allowAutoTopicCreation = allowAutoTopicCreation
        this.includeClusterAuthorizedOperations = includeClusterAuthorizedOperations
        this.includeTopicAuthorizedOperations = includeTopicAuthorizedOperations
        this.tags = tags
    }
    public func encode(version: Int16): Array<Byte> {
        checkVersion(version, 9, 12)
        let e = ByteEncoder()
        if (let Some(values) <- topics) {
            e.array<MetadataRequestTopic>(
                values,
                true,
                {
                    topic =>
                        if (version < 12) {
                            if (topic.name.isNone()) {
                                throw KafkaProtocolError("Topic name required before v12")
                            }
                            for (b in topic.topicId) {
                                if (b != 0) {
                                    throw KafkaProtocolError("Topic ID queries require v12")
                                }
                            }
                        }
                        if (version >= 10) {
                            e.raw(topic.topicId)
                        }
                        if (version >= 10) {
                            e.compactNullableString(topic.name)
                        } else {
                            e.compactString(topic.name.getOrThrow())
                        }
                        e.taggedFields(topic.tags)
                }
            )
        } else {
            e.arrayLength(-1, true)
        }
        e.boolean(allowAutoTopicCreation)
        if (version <= 10) {
            e.boolean(includeClusterAuthorizedOperations)
        }
        e.boolean(includeTopicAuthorizedOperations)
        e.taggedFields(tags)
        return e.toArray()
    }
    public static func decode(data: Array<Byte>, version: Int16): MetadataRequest {
        checkVersion(version, 9, 12)
        let d = ByteDecoder(data)
        let count = d.arrayLength(true, nullable: true)
        var topics: Option<Array<MetadataRequestTopic>> = None
        if (count >= 0) {
            topics = Some(
                Array<MetadataRequestTopic>(
                    count,
                    {
                        _ =>
                            let id = if (version >= 10) {
                                d.raw(16)
                            } else {
                                Array<Byte>(16, repeat: 0)
                            }
                            let name = if (version >= 10) {
                                d.compactNullableString()
                            } else {
                                Some(d.compactString())
                            }
                            MetadataRequestTopic(name, topicId: id, tags: d.taggedFields())
                    }
                )
            )
        }
        let autoCreate = d.boolean()
        let clusterOps = if (version <= 10) {
            d.boolean()
        } else {
            false
        }
        let topicOps = d.boolean()
        let tags = d.taggedFields()
        d.finish()
        return MetadataRequest(topics: topics, allowAutoTopicCreation: autoCreate,
            includeClusterAuthorizedOperations: clusterOps, includeTopicAuthorizedOperations: topicOps, tags: tags)
    }
}

public struct BrokerMetadata {
    public let nodeId: Int32
    public let host: String
    public let port: Int32
    public let rack: Option<String>
    public let tags: Array<TaggedField>

    public init(nodeId: Int32, host: String, port: Int32, rack!: Option<String> = None, tags!: Array<TaggedField> = []) {
        this.nodeId = nodeId
        this.host = host
        this.port = port
        this.rack = rack
        this.tags = tags
    }
}

public struct PartitionMetadata {
    public let errorCode: Int16
    public let partitionIndex: Int32
    public let leaderId: Int32
    public let leaderEpoch: Int32
    public let replicaNodes: Array<Int32>
    public let isrNodes: Array<Int32>
    public let offlineReplicas: Array<Int32>
    public let tags: Array<TaggedField>

    public init(errorCode: Int16, partitionIndex: Int32, leaderId: Int32, leaderEpoch: Int32,
        replicaNodes: Array<Int32>, isrNodes: Array<Int32>, offlineReplicas!: Array<Int32> = [],
        tags!: Array<TaggedField> = []) {
        this.errorCode = errorCode
        this.partitionIndex = partitionIndex
        this.leaderId = leaderId
        this.leaderEpoch = leaderEpoch
        this.replicaNodes = replicaNodes
        this.isrNodes = isrNodes
        this.offlineReplicas = offlineReplicas
        this.tags = tags
    }
}

public struct TopicMetadata {
    public let errorCode: Int16
    public let name: Option<String>
    public let topicId: Array<Byte>
    public let isInternal: Bool
    public let partitions: Array<PartitionMetadata>
    public let authorizedOperations: Int32
    public let tags: Array<TaggedField>

    public init(errorCode: Int16, name: Option<String>, partitions: Array<PartitionMetadata>,
        topicId!: Array<Byte> = Array<Byte>(16, repeat: 0), isInternal!: Bool = false,
        authorizedOperations!: Int32 = -2147483648, tags!: Array<TaggedField> = []) {
        if (topicId.size != 16) {
            throw KafkaProtocolError("Topic UUID must have 16 bytes")
        }
        this.errorCode = errorCode
        this.name = name
        this.topicId = topicId
        this.isInternal = isInternal
        this.partitions = partitions
        this.authorizedOperations = authorizedOperations
        this.tags = tags
    }
}

public struct MetadataResponse {
    public let throttleTimeMs: Int32
    public let brokers: Array<BrokerMetadata>
    public let clusterId: Option<String>
    public let controllerId: Int32
    public let topics: Array<TopicMetadata>
    public let clusterAuthorizedOperations: Int32
    public let tags: Array<TaggedField>

    public init(brokers: Array<BrokerMetadata>, clusterId: Option<String>, controllerId: Int32,
        topics: Array<TopicMetadata>, throttleTimeMs!: Int32 = 0, clusterAuthorizedOperations!: Int32 = -2147483648,
        tags!: Array<TaggedField> = []) {
        this.throttleTimeMs = throttleTimeMs
        this.brokers = brokers
        this.clusterId = clusterId
        this.controllerId = controllerId
        this.topics = topics
        this.clusterAuthorizedOperations = clusterAuthorizedOperations
        this.tags = tags
    }
    public func encode(version: Int16): Array<Byte> {
        checkVersion(version, 9, 12)
        let e = ByteEncoder()
        e.int32(throttleTimeMs)
        e.array<BrokerMetadata>(
            brokers,
            true,
            {
                broker =>
                    e.int32(broker.nodeId)
                    e.compactString(broker.host)
                    e.int32(broker.port)
                    e.compactNullableString(broker.rack)
                    e.taggedFields(broker.tags)
            }
        )
        e.compactNullableString(clusterId)
        e.int32(controllerId)
        e.array<TopicMetadata>(
            topics,
            true,
            {
                topic =>
                    e.int16(topic.errorCode)
                    if (version >= 12) {
                        e.compactNullableString(topic.name)
                    } else {
                        e.compactString(topic.name.getOrThrow())
                    }
                    if (version >= 10) {
                        e.raw(topic.topicId)
                    }
                    e.boolean(topic.isInternal)
                    e.array<PartitionMetadata>(
                        topic.partitions,
                        true,
                        {
                            p =>
                                e.int16(p.errorCode)
                                e.int32(p.partitionIndex)
                                e.int32(p.leaderId)
                                e.int32(p.leaderEpoch)
                                e.array<Int32>(p.replicaNodes, true, {n => e.int32(n)})
                                e.array<Int32>(p.isrNodes, true, {n => e.int32(n)})
                                e.array<Int32>(p.offlineReplicas, true, {n => e.int32(n)})
                                e.taggedFields(p.tags)
                        }
                    )
                    e.int32(topic.authorizedOperations)
                    e.taggedFields(topic.tags)
            }
        )
        if (version <= 10) {
            e.int32(clusterAuthorizedOperations)
        }
        e.taggedFields(tags)
        return e.toArray()
    }
    public static func decode(data: Array<Byte>, version: Int16): MetadataResponse {
        checkVersion(version, 9, 12)
        let d = ByteDecoder(data)
        let throttle = d.int32()
        let brokers = d.array<BrokerMetadata>(
            true,
            {
                =>
                    let id = d.int32()
                    let host = d.compactString()
                    let port = d.int32()
                    let rack = d.compactNullableString()
                    BrokerMetadata(id, host, port, rack: rack, tags: d.taggedFields())
            }
        )
        let cluster = d.compactNullableString()
        let controller = d.int32()
        let topics = d.array<TopicMetadata>(
            true,
            {
                =>
                    let error = d.int16()
                    let name = if (version >= 12) {
                        d.compactNullableString()
                    } else {
                        Some(d.compactString())
                    }
                    let id = if (version >= 10) {
                        d.raw(16)
                    } else {
                        Array<Byte>(16, repeat: 0)
                    }
                    let internal = d.boolean()
                    let partitions = d.array<PartitionMetadata>(
                        true,
                        {
                            =>
                                let partitionError = d.int16()
                                let index = d.int32()
                                let leader = d.int32()
                                let epoch = d.int32()
                                let replicas = d.array<Int32>(true, {=> d.int32()})
                                let isr = d.array<Int32>(true, {=> d.int32()})
                                let offline = d.array<Int32>(true, {=> d.int32()})
                                PartitionMetadata(partitionError, index, leader, epoch, replicas, isr,
                                    offlineReplicas: offline, tags: d.taggedFields())
                        }
                    )
                    let operations = d.int32()
                    TopicMetadata(error, name, partitions, topicId: id, isInternal: internal,
                        authorizedOperations: operations, tags: d.taggedFields())
            }
        )
        let operations: Int32 = if (version <= 10) {
            d.int32()
        } else {
            -2147483648
        }
        let tags = d.taggedFields()
        d.finish()
        return MetadataResponse(brokers, cluster, controller, topics, throttleTimeMs: throttle,
            clusterAuthorizedOperations: operations, tags: tags)
    }
}
