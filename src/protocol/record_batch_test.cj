package kafka4cj.protocol

import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.KafkaProtocolError

@Test
class RecordBatchTests {
    @TestCase
    func compactedOffsetsAndEmptyBatches(): Unit {
        let sparse = RecordBatch(
            [
                KafkaRecord(Some("a".toArray()), timestamp: 10, offset: 100),
                KafkaRecord(Some("b".toArray()), timestamp: 20, offset: 105)
            ],
            baseOffset: 100,
            lastOffsetDelta: Some(8i32),
            firstTimestamp: Some(5i64),
            maxTimestamp: Some(30i64)
        )
        let decoded = RecordBatch.decode(sparse.encode())
        @Expect(decoded.records[1].offset, 105)
        @Expect(decoded.lastOffsetDelta, 8)
        @Expect(decoded.firstTimestamp, 5)
        @Expect(decoded.maxTimestamp, 30)
        @Expect(decoded.encode(), sparse.encode())
        let empty = RecordBatch([], baseOffset: 100, lastOffsetDelta: Some(9i32))
        let emptyDecoded = RecordBatch.decode(empty.encode())
        @Expect(emptyDecoded.records.size, 0)
        @Expect(emptyDecoded.lastOffsetDelta, 9)
    }

    @TestCase
    func kafkaBatchVector(): Unit {
        let wire: Array<Byte> = [
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            57,
            255,
            255,
            255,
            255,
            2,
            164,
            98,
            43,
            116,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            255,
            0,
            0,
            0,
            1,
            14,
            0,
            0,
            0,
            1,
            2,
            65,
            0
        ]
        let batch = RecordBatch([KafkaRecord(Some("A".toArray()))])
        @Expect(batch.encode(), wire)
        let decoded = RecordBatch.decode(wire)
        @Expect(decoded.records[0].value.getOrThrow(), [65u8])
        @Expect(decoded.records[0].offset, 0)
        @Expect(decoded.encode(), wire)
        let corrupt = wire.clone()
        corrupt[67] = 66
        var rejected = false
        try {
            RecordBatch.decode(corrupt)
        } catch (e: KafkaProtocolError) {
            rejected = e.code == 2
        }
        @Expect(rejected)
    }

    @TestCase
    func nullsHeadersAndTimestampDeltas(): Unit {
        let batch = RecordBatch(
            [
                KafkaRecord(None, key: Some("key".toArray()), timestamp: 1000, headers: [RecordHeader("h", None)]),
                KafkaRecord(Some([]), timestamp: 999, headers: [RecordHeader("", Some("value".toArray()))])
            ],
            baseOffset: 42,
            producerId: 7,
            producerEpoch: 1,
            baseSequence: 4
        )
        let decoded = RecordBatch.decode(batch.encode())
        @Expect(decoded.records[0].value, None)
        @Expect(decoded.records[1].value.getOrThrow().size, 0)
        @Expect(decoded.records[1].timestamp, 999)
        @Expect(decoded.records[1].offset, 43)
        @Expect(decoded.records[1].headers[0].value.getOrThrow(), "value".toArray())
        @Expect(decoded.producerId, 7)
        @Expect(decoded.encode(), batch.encode())
        let truncated = batch.encode()[0..20]
        @Expect(decodeRecordBatches(truncated, allowTruncatedFinal: true).size, 0)
    }
}
