package kafka4cj_stdx_tls

import std.net.TcpSocket
import kafka4cj.network.{BrokerTransport, TransportProvider}
import stdx.crypto.x509.{X509Certificate, VerifyOption}
import stdx.net.tls.TlsSocket

/**
 * Creates a provider using an explicit PEM CA bundle. Broker names must exactly
 * match a DNS subjectAltName; wildcard and IP-only certificates are not accepted.
 */
public func stdxTlsProvider(caPem: String): TransportProvider {
    let roots = X509Certificate.decodeFromPem(caPem)
    if (roots.isEmpty()) {
        throw IllegalArgumentException("A nonempty PEM CA bundle is required")
    }
    return TransportProvider(true, {host, port, timeout => connectVerified(host, port, timeout, roots)})
}

public class StdxTlsTransport <: BrokerTransport {
    private let tls: TlsSocket
    private let tcp: TcpSocket

    init(tls: TlsSocket, tcp: TcpSocket) {
        this.tls = tls
        this.tcp = tcp
    }

    public prop negotiatedVersion: String {
        get() { tlsProtocol(tls) }
    }

    public prop negotiatedCipherSuite: String {
        get() { tlsCipher(tls) }
    }

    public func read(buffer: Array<Byte>): Int64 {
        if (buffer.isEmpty()) {
            return 0
        }
        return tls.read(buffer)
    }

    public func write(data: Array<Byte>): Unit {
        if (!data.isEmpty()) {
            tls.write(data)
        }
    }

    public func close(): Unit {
        // Abort the underlying blocking I/O before the TLS shutdown path.
        try {
            tcp.close()
        } finally {
            tls.close()
        }
    }
}

private func connectVerified(host: String, port: UInt16, timeout: Duration,
    roots: Array<X509Certificate>): BrokerTransport {
    if (host.isEmpty() || timeout <= Duration.Zero) {
        throw IllegalArgumentException("A broker DNS name and positive timeout are required")
    }
    let config = clientConfig(host, roots)
    let tcp = TcpSocket(host, port)
    var stream: Option<TlsSocket> = None
    try {
        tcp.writeTimeout = timeout
        tcp.connect(timeout: timeout)
        let tls = TlsSocket.client(tcp, clientConfig: config)
        stream = Some(tls)
        tls.handshake(timeout: timeout)
        let chain = peerChain(tls)
        if (chain.isEmpty()) {
            throw IllegalArgumentException("TLS peer supplied no certificate")
        }
        // stdx 1.0.6 supplies SNI but does not check the hostname in handshake.
        // Its maintained X509 verifier performs exact DNS SAN + chain validation.
        var verification = VerifyOption()
        verification.dnsName = host
        verification.roots = roots
        verification.intermediates = chain[1..chain.size]
        if (!chain[0].verify(verification)) {
            throw IllegalArgumentException("TLS peer certificate does not validate for broker DNS name")
        }
        return StdxTlsTransport(tls, tcp)
    } catch (e: Exception) {
        tcp.close()
        if (let Some(tls) <- stream) {
            tls.close()
        }
        throw e
    }
}
