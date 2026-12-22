package kafka4cj.protocol.messages

import std.unittest.*
import std.unittest.testmacro.*

@Test
class GroupApiTests {
    @TestCase
    func coordinatorAndJoinVectors(): Unit {
        @Expect(FindCoordinatorRequest("g").encode(), [0u8, 1, 103, 0])
        let coordinator = FindCoordinatorResponse.decode([0, 0, 0, 0, 0, 0, 255, 255, 0, 0, 0, 1, 0, 1, 104, 0, 0, 35,
            132])
        @Expect(coordinator.nodeId, 1)
        @Expect(coordinator.port, 9092)
        @Expect(JoinGroupRequest("g", "m", 6000, 10000, []).encode(),
            [0u8, 1, 103, 0, 0, 23, 112, 0, 0, 39, 16, 0, 1, 109, 255, 255, 0, 8, 99, 111, 110,
                115, 117, 109, 101, 114, 0, 0, 0, 1, 0, 5, 114, 97, 110, 103, 101, 0, 0, 0, 0])
        let joined = JoinGroupResponse.decode(
            [0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 5, 114, 97, 110, 103, 101, 0, 1, 109, 0, 1, 109, 0, 0, 0, 1, 0, 1, 109,
                255, 255, 0, 0, 0, 0])
        @Expect(joined.generationId, 1)
        @Expect(joined.members[0].memberId, "m")
    }
    @TestCase
    func syncHeartbeatAndLeaveVectors(): Unit {
        @Expect(SyncGroupRequest("g", 1, "m", [GroupAssignment("m", [])]).encode(),
            [0u8, 1, 103, 0, 0, 0, 1, 0, 1, 109, 255, 255, 0, 0, 0, 1, 0, 1, 109, 0, 0, 0, 0])
        @Expect(SyncGroupResponse.decode([0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).assignment.size, 0)
        @Expect(HeartbeatRequest("g", 1, "m").encode(), [0u8, 1, 103, 0, 0, 0, 1, 0, 1, 109, 255, 255])
        @Expect(decodeGroupError([0, 0, 0, 0, 0, 27]), 27)
        @Expect(LeaveGroupRequest("g", "m").encode(), [0u8, 1, 103, 0, 1, 109])
    }
    @TestCase
    func offsetVectors(): Unit {
        let topics = [OffsetTopic("t", [OffsetPartition(0, 42)])]
        @Expect(OffsetCommitRequest("g", 1, "m", topics).encode(),
            [0u8, 1, 103, 0, 0, 0, 1, 0, 1, 109, 255, 255, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0,
                1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42, 255, 255, 255, 255, 255, 255])
        @Expect(decodeOffsetCommitResponse([0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0])[0][0].errorCode, 0)
        @Expect(OffsetFetchRequest("g", topics).encode(), [0u8, 1, 103, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0])
        let result = decodeOffsetFetchResponse(
            [0, 0, 0, 0, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 42, 0, 0, 0, 2, 255, 255, 0,
                0, 0, 0])
        @Expect(result[0][0].offset, 42)
    }
    @TestCase
    func saslVectors(): Unit {
        @Expect(encodeSaslHandshake("PLAIN"), [0u8, 5, 80, 76, 65, 73, 78])
        @Expect(decodeSaslHandshake([0, 0, 0, 0, 0, 1, 0, 5, 80, 76, 65, 73, 78]), ["PLAIN"])
        @Expect(encodeSaslAuthenticate([1, 2]), [0u8, 0, 0, 2, 1, 2])
        @Expect(decodeSaslAuthenticate([0, 0, 255, 255, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]).size, 0)
    }
}
