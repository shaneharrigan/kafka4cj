package kafka4cj.client

import std.collection.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*
import kafka4cj.protocol.messages.*

public func encodeSubscription(topics: Array<String>): Array<Byte> {
    let e = ByteEncoder()
    e.int16(0)
    e.array<String>(topics, false, {topic => e.string(topic)})
    e.bytes(None)
    return e.toArray()
}

public func decodeSubscription(data: Array<Byte>): Array<String> {
    let d = ByteDecoder(data)
    let version = d.int16()
    checkVersion(version, 0, 3)
    let topics = d.array<String>(false, {=> d.string()})
    d.bytes()
    if (version >= 1) {
        let owned = d.arrayLength(false)
        for (_ in 0..owned) {
            d.string()
            d.array<Int32>(false, {=> d.int32()})
        }
    }
    if (version >= 2) {
        d.int32()
    }
    if (version >= 3) {
        d.nullableString()
    }
    d.finish()
    return topics
}

public func encodeAssignment(partitions: Array<TopicPartition>): Array<Byte> {
    let topics = HashMap<String, ArrayList<Int32>>()
    for (p in partitions) {
        if (!topics.contains(p.topic)) {
            topics.add(p.topic, ArrayList<Int32>())
        }
        topics.get(p.topic).getOrThrow().add(p.partition)
    }
    let e = ByteEncoder()
    e.int16(0)
    e.int32(Int32(topics.size))
    for ((topic, indices) in topics) {
        e.string(topic)
        e.array<Int32>(indices.toArray(), false, {index => e.int32(index)})
    }
    e.bytes(None)
    return e.toArray()
}

public func decodeAssignment(data: Array<Byte>): Array<TopicPartition> {
    let d = ByteDecoder(data)
    checkVersion(d.int16(), 0, 0)
    let count = d.arrayLength(false)
    let result = ArrayList<TopicPartition>()
    for (_ in 0..count) {
        let topic = d.string()
        for (partition in d.array<Int32>(false, {=> d.int32()})) {
            result.add(TopicPartition(topic, partition))
        }
    }
    d.bytes()
    d.finish()
    return result.toArray()
}

public func rangeAssign(members: Array<GroupMember>, partitions: (String) -> Array<Int32>): Array<GroupAssignment> {
    let subscriptions = HashMap<String, Array<String>>()
    let targets = HashMap<String, ArrayList<TopicPartition>>()
    let topics = HashSet<String>()
    for (member in members) {
        if (subscriptions.contains(member.memberId)) {
            throw KafkaProtocolError("Duplicate group member")
        }
        let subscribed = decodeSubscription(member.metadata)
        subscriptions.add(member.memberId, subscribed)
        targets.add(member.memberId, ArrayList<TopicPartition>())
        for (topic in subscribed) {
            topics.add(topic)
        }
    }
    for (topic in topics) {
        let eligible = ArrayList<String>()
        for ((member, subscribed) in subscriptions) {
            for (name in subscribed) {
                if (name == topic) {
                    eligible.add(member);
                    break
                }
            }
        }
        let ids = eligible.toArray()
        for (i in 0..ids.size) {
            for (j in i + 1..ids.size) {
                if (ids[j] < ids[i]) {
                    let tmp = ids[i];
                    ids[i] = ids[j]
                    ids[j] = tmp
                }
            }
        }
        let indices = partitions(topic)
        for (i in 0..indices.size) {
            for (j in i + 1..indices.size) {
                if (indices[j] < indices[i]) {
                    let tmp = indices[i];
                    indices[i] = indices[j]
                    indices[j] = tmp
                }
            }
        }
        var index: Int64 = 0
        for (i in 0..ids.size) {
            let count = indices.size / ids.size + if (i < indices.size % ids.size) {
                1
            } else {
                0
            }
            let assigned = targets.get(ids[i]).getOrThrow()
            for (_ in 0..count) {
                assigned.add(TopicPartition(topic, indices[index]));
                index++
            }
        }
    }
    return Array<GroupAssignment>(
        members.size,
        {
            i =>
                let id = members[i].memberId
                GroupAssignment(id, encodeAssignment(targets.get(id).getOrThrow().toArray()))
        }
    )
}
