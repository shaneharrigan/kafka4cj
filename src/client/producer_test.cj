package kafka4cj.client

import std.unittest.*
import std.unittest.testmacro.*

@Test
class PartitionerTests {
    @TestCase
    func javaMurmur2Vectors(): Unit {
        @Expect(murmur2("".toArray()), 0x106e08d9u32)
        @Expect(murmur2("kafka".toArray()), 0xd067cf64u32)
        @Expect(murmur2("hello".toArray()), 0x7f1ddbbdu32)
    }
}
