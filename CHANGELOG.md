# Changelog

## 1.0.0 - 2026-12-22

- Kafka binary codec, flexible headers, ApiVersions and cluster metadata.
- RecordBatch v2 with CRC32C and gzip/LZ4/Zstandard compression.
- Batched producer with standard Murmur2 partitioning, delivery tracking,
  leader refresh, retries, and graceful draining.
- Standalone and classic-group consumers with range assignment, background
  heartbeats, explicit offset commits, restart recovery and LeaveGroup.
- SASL PLAIN and SCRAM-SHA-256 authentication.
- Optional maintained TLS transport, with the original pinned TLS transport
  restricted to explicit experimental use.
- Configurable byte/record producer backpressure including in-flight records,
  bounded delivery waits, expiring metadata and endpoint retirement.
- Max-poll group eviction, commit fencing and partition-expansion rejoining.
- Apache-2.0 licensing, deployment/security documentation, CI and release
  packaging.
