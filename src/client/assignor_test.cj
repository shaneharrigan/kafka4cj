package kafka4cj.client

import std.collection.*
import std.unittest.*
import std.unittest.testmacro.*
import kafka4cj.protocol.messages.*

@Test
class AssignorTests {
    @TestCase
    func subscriptionAndAssignmentVectors(): Unit {
        @Expect(encodeSubscription(["t"]), [0u8, 0, 0, 0, 0, 1, 0, 1, 116, 255, 255, 255, 255])
        let wire: Array<Byte> = [0, 0, 0, 0, 0, 1, 0, 1, 116, 0, 0, 0, 1, 0, 0, 0, 2, 255, 255, 255, 255]
        @Expect(encodeAssignment([TopicPartition("t", 2)]), wire)
        @Expect(decodeAssignment(wire), [TopicPartition("t", 2)])
        @Expect(decodeSubscription(encodeSubscription(["a", "b"])), ["a", "b"])
    }
    @TestCase
    func rangeDistribution(): Unit {
        let result = rangeAssign(
            [
                GroupMember("b", encodeSubscription(["t"])),
                GroupMember("a", encodeSubscription(["t", "other"])),
                GroupMember("c", encodeSubscription(["t"]))
            ],
            {
                topic => if (topic == "t") {
                [4i32, 3i32, 2i32, 1i32, 0i32]
            } else {
                [0i32]
            }
            }
        )
        let assignments = HashMap<String, Array<TopicPartition>>()
        for (member in result) {
            assignments.add(member.memberId, decodeAssignment(member.assignment))
        }
        @Expect(assignments.get("b").getOrThrow(), [TopicPartition("t", 2), TopicPartition("t", 3)])
        @Expect(assignments.get("c").getOrThrow(), [TopicPartition("t", 4)])
        @Expect(assignments.get("a").getOrThrow().size, 3)
    }
}
