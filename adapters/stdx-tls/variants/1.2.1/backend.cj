package kafka4cj_stdx_tls

import std.collection.HashMap
import stdx.crypto.common.Certificate
import stdx.crypto.x509.X509Certificate
import stdx.net.tls.{TlsClientConfig, TlsSocket}
import stdx.net.tls.common.{CertificateVerifyMode, TlsVersion}

func clientConfig(host: String, roots: Array<X509Certificate>): TlsClientConfig {
    var config = TlsClientConfig()
    config.verifyMode = CertificateVerifyMode.CustomCA(roots.map({cert => (cert as Certificate).getOrThrow()}))
    config.serverName = Some(host)
    config.supportedVersions = [TlsVersion.V1_2, TlsVersion.V1_3]
    let suites = HashMap<TlsVersion, Array<String>>()
    suites.add(TlsVersion.V1_2, [
        "ECDHE-ECDSA-AES128-GCM-SHA256", "ECDHE-RSA-AES128-GCM-SHA256",
        "ECDHE-ECDSA-AES256-GCM-SHA384", "ECDHE-RSA-AES256-GCM-SHA384"
    ])
    config.supportedCipherSuites = suites
    return config
}

func tlsProtocol(tls: TlsSocket): String { tls.handshakeResult.getOrThrow().version.toString() }
func tlsCipher(tls: TlsSocket): String { tls.handshakeResult.getOrThrow().cipherSuite }
func peerChain(tls: TlsSocket): Array<X509Certificate> {
    tls.handshakeResult.getOrThrow().peerCertificate.map({cert => (cert as X509Certificate).getOrThrow()})
}
