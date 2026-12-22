package kafka4cj_stdx_tls

import stdx.crypto.x509.X509Certificate
import stdx.net.tls.{CertificateVerifyMode, TlsClientConfig, TlsSocket, TlsVersion}

func clientConfig(host: String, roots: Array<X509Certificate>): TlsClientConfig {
    var config = TlsClientConfig()
    config.verifyMode = CertificateVerifyMode.CustomCA(roots)
    config.domain = Some(host)
    config.minVersion = TlsVersion.V1_2
    config.maxVersion = TlsVersion.V1_3
    config.cipherSuitesV1_2 = Some([
        "ECDHE-ECDSA-AES128-GCM-SHA256", "ECDHE-RSA-AES128-GCM-SHA256",
        "ECDHE-ECDSA-AES256-GCM-SHA384", "ECDHE-RSA-AES256-GCM-SHA384"
    ])
    return config
}

func tlsProtocol(tls: TlsSocket): String { tls.tlsVersion.toString() }
func tlsCipher(tls: TlsSocket): String { tls.cipherSuite.toString() }
func peerChain(tls: TlsSocket): Array<X509Certificate> { tls.serverCertificate }
