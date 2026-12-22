package kafka4cj.protocol

import std.unittest.*
import std.unittest.testmacro.*

@Test
class HeaderTests {
    @TestCase
    func headerVectors(): Unit {
        let vectors: Array<Array<Byte>> = [
            [0, 18, 0, 3, 0, 0, 0, 7],
            [0, 18, 0, 3, 0, 0, 0, 7, 0, 1, 65],
            [0, 18, 0, 3, 0, 0, 0, 7, 0, 1, 65, 0]
        ]
        for (i in 0..3) {
            let e = ByteEncoder()
            RequestHeader(18, 3, 7, clientId: Some("A")).encode(e, Int16(i))
            @Expect(e.toArray(), vectors[i])
            let d = ByteDecoder(vectors[i])
            let header = RequestHeader.decode(d, Int16(i))
            @Expect(header.correlationId, 7)
            @Expect(header.apiVersion, 3)
            d.finish()
        }
        for (i in 0..2) {
            let e = ByteEncoder()
            ResponseHeader(7).encode(e, Int16(i))
            let expected: Array<Byte> = if (i == 0) {
                [0, 0, 0, 7]
            } else {
                [0, 0, 0, 7, 0]
            }
            @Expect(e.toArray(), expected)
            let d = ByteDecoder(expected)
            @Expect(ResponseHeader.decode(d, Int16(i)).correlationId, 7)
            d.finish()
        }
    }
}
