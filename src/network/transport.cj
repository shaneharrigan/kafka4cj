package kafka4cj.network

import std.net.TcpSocket
import kafka4cj.security.tls.{TlsConfig, TlsSocket}

public interface BrokerTransport {
    func read(buffer: Array<Byte>): Int64
    func write(data: Array<Byte>): Unit
    func close(): Unit
}

public class TransportProvider {
    public let secure: Bool
    public let connect: (String, UInt16, Duration) -> BrokerTransport

    public init(secure: Bool, connect: (String, UInt16, Duration) -> BrokerTransport) {
        this.secure = secure
        this.connect = connect
    }
}

class PlainTransport <: BrokerTransport {
    let socket: TcpSocket
    init(socket: TcpSocket) {
        this.socket = socket
    }
    public func read(buffer: Array<Byte>): Int64 {
        socket.read(buffer)
    }
    public func write(data: Array<Byte>): Unit {
        socket.write(data)
    }
    public func close(): Unit {
        socket.close()
    }
}

class SecureTransport <: BrokerTransport {
    let socket: TlsSocket
    init(socket: TlsSocket) {
        this.socket = socket
    }
    public func read(buffer: Array<Byte>): Int64 {
        socket.read(buffer)
    }
    public func write(data: Array<Byte>): Unit {
        socket.write(data)
    }
    public func close(): Unit {
        socket.close()
    }
}

func openTransport(host: String, port: UInt16, timeout: Duration, tls: Option<TlsConfig>,
    transport: Option<TransportProvider>): BrokerTransport {
    if (let Some(provider) <- transport) {
        return provider.connect(host, port, timeout)
    }
    if (let Some(config) <- tls) {
        return SecureTransport(TlsSocket(host, port, config, timeout: timeout))
    }
    let socket = TcpSocket(host, port)
    try {
        socket.writeTimeout = timeout
        socket.connect(timeout: timeout)
        return PlainTransport(socket)
    } catch (e: Exception) {
        socket.close();
        throw e
    }
}
