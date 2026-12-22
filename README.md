# kafka4cj

A native Kafka binary-protocol client for Cangjie, with a dependency-free
protocol, producer, and consumer core. Production TLS is provided separately
through the optional [stdx TLS adapter](adapters/stdx-tls).

## Compatibility and scope

| Area | Support |
| --- | --- |
| Toolchains | Cangjie 1.0.6 LTS and 1.2.1 STS; source builds with `cjpm` |
| Maintained TLS adapter platform | Windows x64; matching stdx and OpenSSL 3 prerequisites |
| Kafka integration baseline | Apache Kafka 3.9.0, KRaft, classic consumer groups |
| Producer | Async/sync delivery, acks 0/1/all, batching, retries, Murmur2 keys, round-robin keyless records |
| Consumer | Standalone assignment/seek, range group assignment, heartbeats, explicit commits, LeaveGroup |
| Compression | Uncompressed, gzip, LZ4, Zstandard; RecordBatch magic 2 |
| Authentication | SASL PLAIN and SCRAM-SHA-256; SCRAM credentials must be ASCII |
| Production transport | Plain TCP on trusted networks, or the optional maintained stdx TLS adapter |
| Excluded | Transactions, idempotent production, exactly-once delivery, read-committed isolation, Snappy, ACL administration, Kafka Streams |

Other broker/toolchain versions are not certified by these results. The
library uses Produce v7, Fetch v11, ListOffsets v5, Metadata v9-v12 and the
classic JoinGroup/SyncGroup protocol. It does not implement Kafka's newer
consumer-group protocol.

## Install with cjpm

Add a source dependency to your application's `cjpm.toml`:

```toml
[dependencies]
kafka4cj = { git = "https://github.com/shaneharrigan/kafka4cj.git", tag = "v1.0.0" }
```

For a local checkout, a path dependency is also supported:

```toml
[dependencies]
kafka4cj = { path = "../kafka4cj" }
```

Use the SDK environment setup for the selected compiler, then run `cjpm build`.
Do not mix `.cjo` or static-library outputs from different SDK versions:
run `cjpm clean` when switching toolchains. See the adapter's documentation
for its separate stdx/native prerequisites; the core has no such dependency.
Also clean after updating a source dependency that changes its package/import
graph if an older cjpm cache reports missing packages or linker symbols.

## Produce

```cangjie
import kafka4cj.client.*

main(): Unit {
    let client = ClientConfig([BrokerAddress("localhost", 9092)])
    let producer = KafkaProducer(ProducerConfig(client, acks: -1))
    try {
        let delivery = producer.send("events", Some("hello".toArray()),
            key: Some("customer-42".toArray()))
        let result = delivery.get(timeoutMs: 30000)
        println("${result.topic}:${result.partition}@${result.offset}")
    } finally {
        producer.close()
    }
}
```

This example uses plaintext for a local broker. Use the stdx TLS adapter
for an untrusted network. A delivery wait timeout does **not** cancel the
send: keep the delivery handle and reconcile the outcome instead of blindly
resending. `acks: 0` confirms only the socket write and returns offset `-1`.
Retries can duplicate messages; there is no idempotent producer.

## Production TLS and SASL

The optional adapter has its own `cjpm.toml`; follow its
[setup instructions](adapters/stdx-tls/README.md) to add the adapter dependency
and install the stdx version matching your SDK. The core dependency remains
unchanged.

```cangjie
import std.env.*
import std.fs.*
import kafka4cj.client.*
import kafka4cj.security.sasl.SaslConfig
import kafka4cj_stdx_tls.{stdxTlsProvider, secureScramNonce}

func secureClient(): ClientConfig {
    let ca = String.fromUtf8(File.readFrom(Path(
        getVariable("KAFKA_CA_PEM_FILE").getOrThrow())))
    let authentication = SaslConfig("SCRAM-SHA-256",
        getVariable("KAFKA_USERNAME").getOrThrow(),
        getVariable("KAFKA_PASSWORD").getOrThrow(),
        nonceProvider: Some({=> secureScramNonce()}))
    return ClientConfig([BrokerAddress("kafka.example.com", 9093)],
        transport: Some(stdxTlsProvider(ca)), sasl: Some(authentication))
}
```

Provide the trusted CA PEM contents, not a certificate filename, to the
factory. The bootstrap and advertised broker hostnames must exactly match
DNS Subject Alternative Names in their certificates. The initial adapter
supports Windows x64, explicit CA roots, TLS 1.2 with forward-secret suites
and TLS 1.3. It does not configure mTLS or certificate revocation checking.

## Consume and commit

```cangjie
import kafka4cj.client.*

main(): Unit {
    let client = ClientConfig([BrokerAddress("localhost", 9092)])
    let consumer = KafkaConsumer(ConsumerConfig(client,
        groupId: Some("event-workers"), enableAutoCommit: false))
    try {
        consumer.subscribe(["events"])
        while (true) {
            let records = consumer.poll(timeoutMs: 1000)
            for (record in records) {
                println("${record.topic}:${record.partition}@${record.record.offset}")
            }
            consumer.commit()
        }
    } finally {
        consumer.close()
    }
}
```

Commit only after the whole returned batch has been processed successfully.
Group rebalance errors are surfaced as `KafkaProtocolError` with the Kafka
`code` (notably 22, 25 and 27); discard uncommitted in-memory work and poll
again to rejoin. Production applications need their own retry/shutdown loop,
deduplication where appropriate, and application-level processing safeguards.
`close()` leaves the group but does not implicitly commit.

## Operational contract

- Producer sends may be concurrent. Payload/key/header bytes are copied at
  enqueue time. A single worker preserves per-partition batch order.
- Producer backpressure is fail-fast. `maxBufferedRecords` and
  `maxBufferedBytes` include queued **and in-flight** records; `maxRecordBytes`
  uses a conservative record-size estimate including headers. Defaults are
  100,000 records, 32 MiB buffered bytes and 1 MiB per record.
- `close()` drains producer work and can throw if delivery failed. Always
  inspect delivery outcomes; a completed close is not an exactly-once promise.
  A producer with a delivery failure rejects subsequent sends; recreate it
  after handling the failure.
- Use one application processing loop per consumer. Public operations are
  serialized, but processing returned records and committing them must remain
  ordered by the application. Heartbeats run independently in the background.
  If polling stops for `maxPollIntervalMs` (default five minutes), the client
  releases its group membership and rejects commits until a subsequent poll
  rejoins. The interval must exceed `requestTimeoutMs`.
- `poll(timeoutMs:)` controls broker fetch waiting, not a hard end-to-end
  deadline. Discovery, group joins, offset initialization and network failure
  recovery can also consume `requestTimeoutMs`.
- Metadata is refreshed on leader errors and after `metadataMaxAgeMs`
  (default five minutes) when a topic is accessed. Connections to changed
  broker endpoints are retired. Group consumers detect partition-count changes
  during polling and rejoin to obtain a new assignment.
- Configure multiple bootstrap addresses and broker-advertised addresses
  reachable from the client. A refresh also tries previously discovered
  brokers if the original bootstrap endpoints are unavailable.
- Client frame size and in-flight limits default to 100 MiB and 1,024.
  Record decompression has separate defensive bounds. These limits do not
  replace application process-memory limits or broker quotas.
- Auto-commit is disabled by default. When enabled it commits previous poll
  positions before the next fetch; finish processing each batch before polling
  again. Consumption is read-uncommitted.

## Build and verification

```powershell
cjpm test --no-progress --timeout-each=60s
cjpm build --lint
.\integration\test.ps1 -Phase 3
.\integration\auth.ps1
.\integration\compression.ps1
.\integration\resilience.ps1
```

Broker tests require Docker with Linux containers. They provision ephemeral
KRaft brokers and clean their own Compose resources. CLI tools and optional
reference-codec tooling are used only by tests, never by the client runtime.
The [examples](examples) contain runnable applications.

Read [SECURITY.md](SECURITY.md) before deploying authentication or TLS.
Contribution and release requirements are in [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[Apache-2.0](LICENSE). See [NOTICE](NOTICE) for trademark and optional-dependency
notices.
