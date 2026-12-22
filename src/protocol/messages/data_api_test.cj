package kafka4cj.protocol.messages

import std.unittest.*
import std.unittest.testmacro.*

@Test
class DataApiTests {
    @TestCase
    func produceVectors(): Unit {
        @Expect(ProduceRequest([ProduceTopic("t", [ProducePartition(0, [])])], timeoutMs: 30).encode(),
            [255u8, 255, 255, 255, 0, 0, 0, 30, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0])
        let response = ProduceResponse.decode(
            [0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42, 255, 255, 255, 255, 255, 255,
                255, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
        @Expect(response.topics[0][0].baseOffset, 42)
        @Expect(response.topics[0][0].logAppendTimeMs, -1)
    }

    @TestCase
    func listOffsetVectors(): Unit {
        @Expect(ListOffsetsRequest([OffsetTopic("t", [OffsetPartition(0, -2)])]).encode(),
            [255u8, 255, 255, 255, 0, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0,
                255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 254])
        let response = ListOffsetsResponse.decode(
            [0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0,
                0, 42, 0, 0, 0, 2])
        @Expect(response.topics[0][0].offset, 42)
        @Expect(response.topics[0][0].leaderEpoch, 2)
    }

    @TestCase
    func fetchVectors(): Unit {
        @Expect(FetchRequest([OffsetTopic("t", [OffsetPartition(0, 42)])], maxBytes: 1024).encode(),
            [255u8, 255, 255, 255, 0, 0, 1, 244, 0, 0, 0, 1, 0, 0, 4, 0, 0, 0, 0, 0, 0, 255,
                255, 255, 255, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 255, 255, 255, 255,
                0, 0, 0, 0, 0, 0, 0, 42, 255, 255, 255, 255, 255, 255, 255, 255, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0])
        let response = FetchResponse.decode(
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 43,
                0, 0, 0, 0, 0, 0, 0, 43, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
                255])
        @Expect(response.topics[0][0].highWatermark, 43)
        @Expect(response.topics[0][0].records, None)
    }
}
