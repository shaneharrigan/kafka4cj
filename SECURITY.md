# Security policy

## Supported release policy

Security fixes target the latest stable 1.x release. Until a stable release
has been published, use a pinned, reviewed commit rather than a moving branch.
No independent security audit or compliance certification is claimed.

Report a suspected vulnerability privately using
[GitHub private vulnerability reporting](https://github.com/shaneharrigan/kafka4cj/security/advisories/new).
Do not put credentials, private keys, sensitive messages, or a working attack
against someone else's broker into a public issue. If private reporting is
unavailable, open a public issue requesting a private contact without
disclosing the vulnerability itself.

## Production transport

Use the optional `adapters/stdx-tls` transport on untrusted networks. It
delegates TLS to maintained Cangjie standard-library extensions and their
native TLS provider. Keep both updated. CA-chain and hostname validation must
remain enabled; a wrong hostname, untrusted certificate, or handshake error
must fail the connection. There is no plaintext fallback.

The `TransportProvider` API is a trust boundary. Its `secure` flag tells SASL
whether credentials are inside an authenticated confidential channel.
Only set it for a transport that actually provides those guarantees.
An application-provided transport must implement concurrent read/write and
must interrupt blocked reads on close. It must apply finite connect, handshake,
and write deadlines. Merely wrapping a TCP socket does not make it secure.

## Experimental bundled TLS

The dependency-free `kafka4cj.security.tls` implementation is **experimental
and not a supported production security backend**. Client/network entry points
reject it unless `allowExperimentalTls: true` is explicitly supplied.

It implements only pinned-certificate TLS 1.2
`TLS_RSA_WITH_AES_128_GCM_SHA256`, with Extended Master Secret. It does not
provide PKIX chain validation, revocation checking, forward secrecy or TLS 1.3.
It requires caller-supplied cryptographically secure entropy. Certificate pins
must be provisioned and rotated through an authenticated channel.
The low-level experimental API remains available for compatibility and
interoperability testing; its presence is not a production recommendation.

## Authentication and secrets

- PLAIN is rejected on an insecure transport unless the application explicitly
  sets `allowPlaintext: true`. That override is for a trusted, separately
  secured deployment or test fixture, not a security workaround.
- SCRAM-SHA-256 requires fresh cryptographically secure nonces. Do not use
  timestamps, counters, `std.random.Random`, or a fixed test vector as a nonce
  source. SCRAM authenticates but does not encrypt message traffic.
- SCRAM credentials are restricted to ASCII. Unicode SASLprep is not
  implemented and non-ASCII credentials are rejected.
- SCRAM iteration counts must be between 4,096 and 1,000,000. Server nonces,
  parameter encodings and server signatures are verified.
- Load credentials and private keys from a protected secret source. Never
  commit them or print configuration objects containing them. The managed
  runtime does not guarantee erasure of strings or all temporary copies.

## Defensive limits and delivery semantics

Treat brokers and record payloads as untrusted input. Keep frame, fetch,
decompression, producer-buffer and record limits appropriate to your workload;
also set container/process memory limits and broker quotas.

Retries and consumer rebalances may replay messages. Transactions,
idempotent production and read-committed isolation are not implemented.
Do not treat this client as providing exactly-once processing.

Production rollout should include staging tests with the actual Kafka version,
TLS policy, authentication provider, record sizes, concurrency and failure
conditions used by the deployment.
