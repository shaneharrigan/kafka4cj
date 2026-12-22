package kafka4cj.protocol.messages

import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError
import kafka4cj.protocol.*

@Test
class MessageTests {
    @TestCase
    func apiVersionsVectors(): Unit {
        let response = ApiVersionsResponse(0, [ApiVersion(3, 0, 12)], throttleTimeMs: 42)
        let vectors: Array<Array<Byte>> = [
            [0, 0, 0, 0, 0, 1, 0, 3, 0, 0, 0, 12],
            [0, 0, 0, 0, 0, 1, 0, 3, 0, 0, 0, 12, 0, 0, 0, 42],
            [0, 0, 0, 0, 0, 1, 0, 3, 0, 0, 0, 12, 0, 0, 0, 42],
            [0, 0, 2, 0, 3, 0, 0, 0, 12, 0, 0, 0, 0, 42, 0]
        ]
        for (i in 0..4) {
            @Expect(response.encode(Int16(i)), vectors[i])
            let decoded = ApiVersionsResponse.decode(vectors[i], Int16(i))
            @Expect(decoded.negotiate(3, 9, 12), 12)
            @Expect(decoded.encode(Int16(i)), vectors[i])
            let request = ApiVersionsRequest(softwareName: "A", softwareVersion: "B")
            let expected: Array<Byte> = if (i == 3) {
                [2, 65, 2, 66, 0]
            } else {
                []
            }
            @Expect(request.encode(Int16(i)), expected)
            @Expect(ApiVersionsRequest.decode(expected, Int16(i)).encode(Int16(i)), expected)
        }
    }

    @TestCase
    func metadataRequestVectors(): Unit {
        let topic = MetadataRequestTopic(Some("A"))
        let request = MetadataRequest(topics: Some([topic]))
        let vectors: Array<Array<Byte>> = [
            [2, 2, 65, 0, 0, 0, 0, 0],
            [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 65, 0, 0, 0, 0, 0],
            [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 65, 0, 0, 0, 0],
            [2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 65, 0, 0, 0, 0]
        ]
        for (i in 0..4) {
            let version = Int16(i + 9)
            @Expect(request.encode(version), vectors[i])
            @Expect(MetadataRequest.decode(vectors[i], version).encode(version), vectors[i])
        }
        @Expect(MetadataRequest().encode(9), [0u8, 0, 0, 0, 0])
        @Expect(MetadataRequest(topics: Some([])).encode(12), [1u8, 0, 0, 0])
    }

    @TestCase
    func metadataV9ResponseVector(): Unit {
        let wire: Array<Byte> = [
            0,
            0,
            0,
            0,
            2,
            0,
            0,
            0,
            1,
            2,
            104,
            0,
            0,
            35,
            132,
            0,
            0,
            2,
            99,
            0,
            0,
            0,
            1,
            2,
            0,
            0,
            2,
            116,
            0,
            2,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            1,
            0,
            0,
            0,
            2,
            2,
            0,
            0,
            0,
            1,
            2,
            0,
            0,
            0,
            1,
            1,
            0,
            128,
            0,
            0,
            0,
            0,
            128,
            0,
            0,
            0,
            0
        ]
        let response = MetadataResponse.decode(wire, 9)
        @Expect(response.brokers[0].host, "h")
        @Expect(response.brokers[0].port, 9092)
        @Expect(response.clusterId, Some("c"))
        @Expect(response.topics[0].name, Some("t"))
        @Expect(response.topics[0].partitions[0].leaderId, 1)
        @Expect(response.topics[0].partitions[0].leaderEpoch, 2)
        @Expect(response.encode(9), wire)
    }

    @TestCase
    func metadataNewVersionVectors(): Unit {
        let vectors: Array<Array<Byte>> = [
            [0, 0, 0, 0, 1, 0, 255, 255, 255, 255, 1, 128, 0, 0, 0, 0],
            [0, 0, 0, 0, 1, 0, 255, 255, 255, 255, 1, 0],
            [0, 0, 0, 0, 1, 0, 255, 255, 255, 255, 2, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 128,
                0, 0, 0, 0, 0]
        ]
        for (i in 0..3) {
            let version = Int16(i + 10)
            let response = MetadataResponse.decode(vectors[i], version)
            @Expect(response.encode(version), vectors[i])
            if (version == 12) {
                @Expect(response.topics[0].name, None)
                @Expect(response.topics[0].topicId[15], 1u8)
            }
        }
    }

    @TestCase
    func unknownTagsAndNegotiation(): Unit {
        let wire: Array<Byte> = [0, 0, 2, 0, 3, 0, 9, 0, 12, 1, 9, 1, 42, 0, 0, 0, 0, 1, 99, 2, 7, 8]
        let response = ApiVersionsResponse.decode(wire, 3)
        @Expect(response.apiKeys[0].tags[0].data, [42u8])
        @Expect(response.tags[0].tag, 99u32)
        @Expect(response.encode(3), wire)
        var rejected = false
        try {
            response.negotiate(3, 13, 14)
        } catch (e: KafkaProtocolError) {
            rejected = e.code == 35
        }
        @Expect(rejected)
    }
}
