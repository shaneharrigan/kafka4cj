# Contributing

Contributions are licensed under Apache-2.0, as described in LICENSE.
Keep protocol serialization independent of network I/O and client state.
The core must remain dependency-free; maintained transport integrations belong
in optional adapters.

## Required checks

Use both Cangjie 1.0.6 and 1.2.1. Clean build outputs when changing toolchains.
Run `cjpm test --no-progress --timeout-each=60s` and `cjpm build --lint`.
Format changed Cangjie sources with the SDK's `cjfmt`.

Add focused offline wire vectors for codec changes and regression tests for
behavior changes. Run the existing Docker integration scripts when transport,
authentication, batching, offsets or consumer-group behavior changes.
Do not substitute a library's own encoder/decoder round trip for independent
Kafka interoperability evidence.

Tests may use external reference tools, Docker and Kafka's command-line tools.
The core runtime must not use subprocesses, FFI or external codecs.
Never check in test credentials, private keys, SDKs or build artifacts.

## Release checklist

1. Review the public API, compatibility table, changelog, security policy and
   dependency licenses. Update the package version and dependency examples
   together. Keep the optional TLS adapter's SDK/stdx compatibility explicit.
2. Pass clean offline suites and mandatory lint on both supported SDKs.
   Run broker integration, group/restart scenarios, compression interoperability
   and maintained-TLS positive/negative checks.
3. Check that the source archive contains manifests, sources, tests,
   documentation and licenses, but no build outputs, local caches, SDK
   downloads, credentials or private keys. Verify its SHA-256 checksum.
4. Build a fresh external cjpm application against the release dependency.
   Confirm the repository's required CI checks pass for the exact release
   commit. Do not treat an unexecuted workflow file as a passing check.
5. Publish from that tested commit only. Release tags are immutable; use a new
   version for subsequent changes. Do not publish a stable release with an
   unresolved correctness or security blocker.

Report security issues privately as described in SECURITY.md.
