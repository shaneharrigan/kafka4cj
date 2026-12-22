# Optional maintained stdx TLS transport

This adapter is separate from the zero-dependency `kafka4cj` core. It uses the
official maintained `stdx.net.tls` backend, **not** the bundled experimental TLS
implementation. Production applications should use this adapter and leave
`allowExperimentalTls` disabled. It has not received an external security audit.

## Setup (Windows x64)

Use PowerShell 7.2 or newer. Activate the chosen Cangjie SDK's `envsetup.ps1`,
then from the repository root:

```powershell
& .\adapters\stdx-tls\setup.ps1 -SdkVersion 1.0.6
# Or -SdkVersion 1.2.1, after activating SDK 1.2.1.
$opensslBin = @(
    "$env:ProgramFiles\Git\ucrt64\bin",
    "$env:ProgramFiles\Git\mingw64\bin"
) | Where-Object {
    (Test-Path (Join-Path $_ 'libssl-3-x64.dll')) -and
    (Test-Path (Join-Path $_ 'libcrypto-3-x64.dll')) -and
    (Test-Path (Join-Path $_ 'openssl.exe'))
} | Select-Object -First 1
if (!$opensslBin) { throw 'Provision maintained native OpenSSL 3 x64 and set its DLL directory on PATH' }
$env:PATH = "$opensslBin;$env:PATH"
Push-Location .\adapters\stdx-tls
cjpm build
cjpm test
Pop-Location
& .\adapters\stdx-tls\integration\test-local.ps1
# Optional full Kafka integration (requires Docker):
& .\adapters\stdx-tls\integration\test.ps1
```

Provide maintained OpenSSL 3 x64 `libcrypto-3-x64.dll` and `libssl-3-x64.dll` on
`PATH`; the maintained Git for Windows distribution is one tested source.
Git installations may use `ucrt64\bin` or `mingw64\bin`; do not assume one layout
exists on hosted Windows runners. The example checks both native DLLs and the
CLI. Custom Git install locations and separately provisioned OpenSSL are also
valid: use their actual native DLL directory instead.

The integration harness first resolves `openssl` from PATH, then tries the
legacy Git `mingw64\bin` location; alternatively pass
`-OpenSsl C:\path\openssl.exe`. It adds that executable's directory to PATH only
for its own run. Unit tests invoking the RNG also need the native DLL directory
on PATH. Use a matching maintained x64 DLL pair from the same distribution;
MSYS DLLs such as `msys-crypto-3.dll` are not filename/ABI substitutes. Never
rename unrelated DLLs or substitute untrusted downloads.

Setup verifies the active compiler and the downloaded archive SHA-256, extracts
only beneath ignored `target-deps`, selects the matching API shim from `variants`
into ignored `src\backend.cj`, and clears adapter build artifacts. Rerun setup
when switching SDKs: stdx does **not** promise cross-version ABI/API compatibility.

| SDK | Official stdx binary | SHA-256 |
|---|---|---|
| 1.0.6 | `cangjie-stdx-windows-x64-1.0.6.1.zip` | `83b6548e4e6972266001657979085089f6ebc7da62a0e4fbc10e7c390858691e` |
| 1.2.1 | `cangjie-stdx-windows-x64-1.2.1.1.zip` | `36a91c5b588895944d2f317b1f0427f5f64f25290e5507c1655645a3343247b8` |

Archives and published hashes are from the
[official releases](https://gitcode.com/Cangjie/cangjie_stdx/releases), specifically
`v1.0.6.1` and `v1.2.1.1` (published 2026-11-25). `setup.ps1` pins the direct
HTTPS release URLs and independently verifies downloaded bytes.

## Application integration

The exact import is `kafka4cj_stdx_tls`, with these public entry points:

```cangjie
public func stdxTlsProvider(caPem: String): kafka4cj.network.TransportProvider
public func secureScramNonce(): String
```

`caPem` is required PEM **contents**, not a filename; there are no optional
factory parameters or defaults. The provider has `secure == true`; its
`connect(host: String, port: UInt16, timeout: Duration)` callback takes all three
arguments from the core. TLS versions/cipher restrictions and exact-DNS
verification cannot be relaxed through the factory.

Add a path dependency on this directory; run setup first. The final executable's
manifest also needs the stdx binary directory (adjust paths relative to it):

```toml
[dependencies]
kafka4cj = { path = "path/to/kafka4cj" }
kafka4cj_stdx_tls = { path = "path/to/kafka4cj/adapters/stdx-tls" }

[target.x86_64-w64-mingw32.bin-dependencies]
path-option = ["path/to/kafka4cj/adapters/stdx-tls/target-deps/stdx/windows_x86_64_cjnative/static/stdx"]
```

Add `-lcrypt32` to the final executable's `[package].compile-option` for Windows
static stdx. The integration executable is a working manifest example.

```cangjie
import std.fs.File
import kafka4cj.client.ClientConfig
import kafka4cj_stdx_tls.{stdxTlsProvider, secureScramNonce}
import kafka4cj.security.sasl.SaslConfig

let provider = stdxTlsProvider(String.fromUtf8(File.readFrom("trusted-ca.pem")))
let authentication = SaslConfig("SCRAM-SHA-256", "ascii-user", password,
    nonceProvider: Some({=> secureScramNonce()}))
let config = ClientConfig(bootstrapServers, transport: Some(provider), sasl: Some(authentication))
```

Supply a PEM CA bundle explicitly; there is no trust-all switch, system-store
fallback, protocol downgrade retry, or key logging. Empty/malformed bundles fail
closed. Every connection uses the actual broker host for SNI and verification,
including broker names learned from metadata; certificates and DNS must therefore
cover all advertised broker names.

**Intentional restriction:** broker hosts must exactly match a DNS SAN in the
certificate (case-sensitive). Wildcards, CN-only certificates, and IP-only SANs
are rejected, even where an upstream version might accept them. Use DNS names
and explicit SANs. In stdx 1.0.6.1, setting `domain` supplies SNI but does not check
hostnames during handshake. This adapter additionally calls the official
`X509Certificate.verify(VerifyOption)` with the broker DNS name, supplied roots,
and peer intermediates **before exposing the stream or sending Kafka/SASL data**.
The same strict verification is applied on SDK 1.2.1.

TLS is limited to 1.2/1.3. TLS 1.2 permits only ECDHE with AES-GCM; TLS 1.3 uses
the modern backend defaults. Static RSA, CBC, TLS 1.0/1.1 and anonymous suites
are not enabled. Connection/handshake/write deadlines use the supplied timeout;
reads remain blocking for the core reader, and close aborts the underlying TCP
socket before TLS cleanup so an idle read is interrupted.

`secureScramNonce()` uses official `stdx.crypto.crypto.SecureRandom.nextBytes(32)`
(OpenSSL `RAND_bytes`, OS-seeded CSPRNG), encodes with stdx Base64, and propagates
backend failures without fallback. Call it for **each** authentication attempt;
never cache the returned nonce. Core SCRAM still requires ASCII credentials.

`StdxTlsTransport.negotiatedVersion` and `.negotiatedCipherSuite` expose backend
negotiation diagnostics without secrets. Do not log passwords or authentication
payloads.

## Verified behavior

### Docker-free local TLS gate

`integration\test-local.ps1` uses Python 3.10+ standard-library TLS sockets and
ephemeral OpenSSL-generated certificates; Docker and Kafka are not required.
It calls the existing integration executable with explicit `STDX_LOCAL_ONLY=1`,
exiting only after actual TLS handshakes, encrypted echo, exact hostname/CA
negative cases, TLS 1.2 ECDHE-AEAD and TLS 1.3 negotiation, TLS 1.1 rejection,
and interruptible close checks. The Cangjie client uses the native OpenSSL runtime
selected on PATH; the Python server uses its own maintained bundled TLS runtime.

```powershell
& .\adapters\stdx-tls\integration\test-local.ps1 -OpenSsl $env:KAFKA4CJ_OPENSSL
```

`-OpenSsl` defaults to `openssl` resolved from PATH; `-Python` defaults to
`python`. Native runtime provisioning must put the matching OpenSSL 3 DLLs
alongside the chosen CLI/on PATH as above. Python binds only to `127.0.0.1`
on OS-assigned ephemeral ports; readiness includes TCP responsiveness checks.
The runner limits readiness to 15 seconds and the Cangjie build/run to 180 seconds
(`-TimeoutSeconds` accepts 30–600). On success, timeout or failure it stops only
its own process tree, removes its per-run `fixture-local-<PID>` keys/certificates,
and restores environment variables. CI should run this gate for both SDKs after
matching stdx setup; three offline unit cases alone do not exercise TLS.

### Full Kafka Docker gate

On Windows x64, both SDK **1.0.6 + stdx 1.0.6.1** and SDK **1.2.1 + stdx
1.2.1.1** have passed `cjpm test` and `integration\test.ps1` with OpenSSL 3.5.6:

- CA-signed certificate and exact DNS SAN succeed.
- Wrong hostname and untrusted CA fail before transport exposure.
- TLS 1.2 negotiates `ECDHE-RSA-AES256-GCM-SHA384`.
- TLS 1.3 negotiates `TLS_AES_256_GCM_SHA384`.
- TLS 1.1-only endpoint is rejected.
- Close interrupts a blocking read within three seconds; repeated close works.
- Kafka 3.9 SASL PLAIN succeeds without `allowPlaintext`, followed by ApiVersions
  and metadata requests over the maintained TLS backend.
- `ClientConfig(transport: Some(provider), sasl: Some(authentication))` supplies
  the transport to the producer and standalone consumer's independent
  `BrokerPool` connections. A keyed producer record is acknowledged and consumed
  back with its exact key/value over SASL PLAIN/TLS, using metadata-advertised
  broker addresses.

The harness uses Docker `apache/kafka:3.9.0` and `python:3.12-slim`, chooses fresh
loopback ports (not the core fixtures' ports), creates one-day ephemeral CA/server
keys and a random test password, and removes fixture files/containers afterward.
The internal plaintext Kafka health listener is not host-published. Docker images
are test dependencies only; pin image digests in deployments requiring immutable
fixture supply chains.

For CI, activate each SDK independently, run setup with the matching version,
place maintained OpenSSL 3 DLLs on PATH, then run `cjpm test` in this directory.
The Docker integration additionally needs a Linux-container Docker daemon and
OpenSSL CLI. Do not copy caches between SDK versions.

## Maintenance, licenses, and deployment

API sources verified against official tags:
[1.0.6.1](https://github.com/cangjielanguage/cangjie_stdx/tree/v1.0.6.1/src/stdx)
and [1.2.1.1](https://github.com/cangjielanguage/cangjie_stdx/tree/v1.2.1.1/src/stdx).
The small version shims account for 1.2's `common` enums, `serverName`,
`supportedVersions`/`supportedCipherSuites`, and `handshakeResult` APIs.

This adapter follows the repository's Apache-2.0 license. Official stdx is
Apache-2.0 with Runtime Library Exception; see the downloaded distribution's
`adapters\stdx-tls\target-deps\stdx\windows_x86_64_cjnative\LICENSE`
and adjacent `Open_Source_Software_Notice.docx`. OpenSSL 3 is Apache-2.0.
Redistributors must preserve applicable license/notice files for their exact
SDK, stdx, OpenSSL and any Git for Windows components they redistribute.
Dependencies are downloaded, not vendored in the source release.

Deploy the compiler-compatible Cangjie runtime and maintained OpenSSL 3 x64 DLLs,
protect CA files and DLL search paths, and update/revalidate dependency pins for
security fixes. Statically linking stdx does **not** remove its native OpenSSL
runtime requirement. No compiler backend or cryptographic primitive is
implemented here.

Current scope: Windows x64 only; Linux/macOS manifests and runtime deployment
have not been verified. Revocation/OCSP policy and mutual TLS configuration are
not exposed. This is a maintained-backend adapter with targeted verification,
not a blanket assurance or external audit.
