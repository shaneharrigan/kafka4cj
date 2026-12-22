package kafka4cj

public class KafkaProtocolError <: Exception {
    public let code: Int16

    public init(message: String, code!: Int16 = -1) {
        super(message)
        this.code = code
    }
}
