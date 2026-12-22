# CI and source releases

Use PowerShell 7.4+ on Windows x64 or the hosted Ubuntu 22.04 x64 runner.
Exact Windows commands, from the repository root (choose one SDK per shell):

```powershell
.\scripts\Install-Cangjie.ps1 -Version 1.2.1
.\scripts\Test-Offline.ps1 -OutputDirectory target-ci\offline-121
.\scripts\Enable-OpenSslRuntime.ps1
.\adapters\stdx-tls\setup.ps1 -SdkVersion 1.2.1
.\scripts\Test-Offline.ps1 -ProjectDirectory adapters\stdx-tls -OutputDirectory target-ci\stdx-tls-121
.\scripts\Test-Integration.ps1
.\adapters\stdx-tls\integration\test.ps1 -OpenSsl $env:KAFKA4CJ_OPENSSL
.\scripts\New-SourceRelease.ps1 -ExpectedTag v1.0.0 -OutputDirectory target-ci\release
```

For SDK 1.0.6, replace the SDK/version-specific output arguments accordingly.
The two integration commands require a running Docker Linux-container engine;
the adapter harness additionally needs Python 3. Do not run them on a shared
host with conflicting broker ports or unrelated workloads.
`Enable-OpenSslRuntime.ps1 [-GitRoot <directory>]` discovers Git's `ucrt64`,
`mingw64`, or another native runtime directory, requires matching native x64
`libssl-3-x64.dll`/`libcrypto-3-x64.dll` plus `openssl.exe`, checks OpenSSL 3,
and exports PATH and `KAFKA4CJ_OPENSSL` locally and to later Actions steps.
MSYS DLLs are not accepted. The maintained runtime is supplied by the runner's
Git for Windows installation, not an unverified third-party download.

`Install-Cangjie.ps1` verifies SHA256 **before extraction or SDK execution**,
activates the SDK in the calling PowerShell process, and exports its environment
to later GitHub Actions steps. It refuses to overwrite an existing installation.
Use `-Archive <local.zip>` for an already-downloaded official archive; the same
checksum is still mandatory. Defaults are under `target-ci`, never inside source
directories. Run different SDKs in separate shells.

## SDK provenance and platform qualification

The Windows ZIP and Linux x64 tarball URLs/SHA256 values in `sdk-lock.json` were transcribed from
the official download pages on 2026-12-22:

- <https://cangjie-lang.cn/en/download/1.0.6>
- <https://cangjie-lang.cn/en/download/1.2.1>

The pages' download metadata is published in
<https://csdnimg.cn/release/devpress-cangjie/public/js/chunk/organization/download/version.ffdfc1f5.js>.
Pins are committed inputs, not hashes fetched at runtime alongside the archive.
Change them only after checking official metadata and hashing the downloaded ZIP.
No mirror or unofficial SDK is used.

Official SDKs also exist for Linux x64/aarch64 and macOS aarch64. Their existence
does **not** qualify this library on those platforms. The official installation
guide describes Windows as MinGW-based and warns that platform feature
completeness varies:
<https://cj-docs.gitcode.com/zh/1.2.1/dev-guide/source_zh_cn/first_understanding/install.html>.
The configured targets are Windows x64 SDK 1.0.6/1.2.1 and Ubuntu 22.04 x64
SDK 1.2.1 core integration. Example dependency paths use portable `../..`.
The optional maintained TLS adapter remains Windows-qualified; its native
dependency setup is not asserted to support Linux. A configured Ubuntu job is
not evidence of a successful run: check its actual Actions result before
claiming Linux qualification.

`Install-CangjieLinux.ps1 [-Version 1.2.1] [-Destination <directory>]
[-Archive <local.tar.gz>]` verifies the official tarball before extraction,
uses its official `envsetup.sh`, and exports the activated SDK environment.
The hosted job installs `binutils`, `libc6-dev`, `libc++-dev`, `libgcc-11-dev`,
`gcc`, `g++`, and `libssl3`; these provide the compiler/linker/OpenSSL 3
requirements described in the official Linux installation appendix:
<https://cj-docs.gitcode.com/zh/1.2.1/dev-guide/source_zh_cn/Appendix/linux_toolchain_install.html>.
Once those packages, PowerShell, Docker and Compose v2 are available on Ubuntu,
the exact core commands in PowerShell are:

```powershell
.\scripts\Install-CangjieLinux.ps1 -Version 1.2.1
.\scripts\Test-Offline.ps1
.\scripts\Test-Integration.ps1
```

## Workflows and runners

- `ci.yml`: branch pushes, pull requests, manual runs, or reusable calls.
  Windows Server 2022 hosted runners run dependency-free core tests and
  `cjlint` on both SDKs; source packaging is a separate job. Suggestions are
  reported and uploaded, not silently discarded; ERROR-level lint findings,
  tool failures, missing reports, or failing tests block CI. SDK download/install
  needs internet; “offline tests” means tests need no Kafka or dependency fetch,
  not that the whole job has no network access.
  A separate optional-adapter matrix fetches its own checksum-pinned `stdx`
  dependency via `adapters\stdx-tls\setup.ps1`, then runs adapter unit tests and
  lint with the same gate policy.
  Its native OpenSSL 3 runtime comes from the maintained Git for Windows bundle
  discovered by the helper, including newer `ucrt64` layouts; the core stays
  dependency-free.
- `integration.yml`: branch pushes, PRs, manual runs, or reusable calls.
  Uses a fresh GitHub-hosted `ubuntu-22.04` runner, the pinned official Linux
  SDK 1.2.1, core offline tests/lint, and the existing `test.ps1 -Phase 3`,
  `auth.ps1`, `tls.ps1`, `compression.ps1`, and `resilience.ps1` harnesses.
  Ports 19092, 19094–19096 and 19201–19203 are checked before execution.
  It does not need self-hosted hardware, environments or secrets.
- `windows-integration.yml`: **manual only**, additionally requiring explicit
  `runner_ready: true`. It is never called by mandatory hosted/release jobs.
  Requires a dedicated/ephemeral self-hosted Windows x64 runner labeled
  `kafka4cj-linux-containers`, PowerShell 7.4+, Docker Compose v2 with
  `up --wait`, and a reachable **Linux-container** engine. GitHub-hosted Windows
  does not provide the required Linux-container setup. Docker Desktop with
  WSL2/Hyper-V on a suitable Windows host is one option; confirm licensing and
  that the runner service account can access its engine. Localhost port 19092
  and resilience ports 19201–19203 must be available; outbound official SDK,
  optional `stdx`, and Docker image access is needed.
  Run `test.ps1 -Phase 3`, `auth.ps1`, `tls.ps1`, and `compression.ps1`
  sequentially on each SDK, followed by `resilience.ps1` when present. A separate
  step runs the maintained TLS adapter harness. The adapter additionally needs
  Python 3 and Git for Windows' OpenSSL 3 executable/runtime DLLs
  (discovered from the installed Git root, including `ucrt64` and `mingw64`).
  Fixed ports require repository-wide serialization
  and a runner not shared with other workloads using those ports.
- `release.yml`: **workflow_dispatch only**, requiring `publish: true`.
  An **already existing** reviewed tag must match the root manifest version.
  Both Windows offline matrices and hosted Linux core integration must pass.
  Windows adapter Docker integration is a separate manual hardware/readiness
  check, not an automatically queued prerequisite. Release reviewers must
  review that evidence before approving the release environment. The validated
  commit is fixed across all jobs; the tag is rechecked before uploading.
  The final job creates a **draft** GitHub release containing the ZIP and SHA256
  sidecar using `--verify-tag`; it never creates tags or publishes the draft.
  A maintainer must separately review and publish that draft.

Configure `release` with required reviewers and appropriate tag/branch
restrictions before using the draft-release workflow. Configure `integration`
similarly only if enabling the optional Windows hardware workflow. Do not
register a runner on a shared machine just to satisfy an optional check.
In particular, do not approve arbitrary fork code on a persistent
self-hosted runner. Keep its credentials minimal and use a disposable runner
where possible. No secrets are required by the core integration harnesses;
their test credentials and certificates are generated by the existing harnesses.

After the first successful hosted run, required branch-protection check names
are `Core offline (SDK 1.0.6)`, `Core offline (SDK 1.2.1)`,
`stdx TLS offline (SDK 1.0.6)`, `stdx TLS offline (SDK 1.2.1)`,
`Source archive`, and `Linux Docker core (SDK 1.2.1)`.
Do not require `Windows stdx TLS integration (SDK 1.0.6)` or
`Windows stdx TLS integration (SDK 1.2.1)` on PRs or as automatic release jobs;
they require separately provisioned hardware and explicit manual dispatch.
Monthly Dependabot updates maintain pinned GitHub Actions references;
`.github\CODEOWNERS` assigns repository review ownership.

## Manual draft-release procedure

1. Push the reviewed commit and inspect the six hosted checks above. A workflow
   configuration or a local test log is not a successful remote CI result.
2. Resolve remaining readiness items and obtain maintainer approval, including
   review of Windows maintained-TLS integration evidence. Only then may a
   maintainer create/push a version tag matching `cjpm.toml` (currently
   `v1.0.0`). No script or workflow creates that tag.
3. Explicitly dispatch the draft workflow against the existing reviewed tag:

   ```powershell
   gh workflow run release.yml --repo shaneharrigan/kafka4cj --ref main -f tag=v1.0.0 -F publish=true
   gh run list --repo shaneharrigan/kafka4cj --workflow release.yml
   ```

   It validates the tag/version, pins its commit, reruns hosted Windows offline
   and Ubuntu Docker core gates, and waits for approval of the `release`
   environment. No Windows self-hosted job is queued by this procedure.
4. After those gates and approval, inspect the draft and attached ZIP/checksum:

   ```powershell
   gh release view v1.0.0 --repo shaneharrigan/kafka4cj
   ```

   Publication remains a separate explicit maintainer action in GitHub; the
   workflow only creates a draft.

The optional Windows hardware run is **not** needed to start hosted CI.
Dispatch it only when a suitable approved runner actually exists:

```powershell
gh workflow run windows-integration.yml --repo shaneharrigan/kafka4cj --ref main -F runner_ready=true
```

## Source archive policy

`New-SourceRelease.ps1` requires `LICENSE` and `README.md`, reads (never changes)
the root package version, and writes
`target-ci\release\kafka4cj-<version>-source.zip` plus `.zip.sha256`.
The archive uses an explicit root-file/directory/extension allowlist and fixed
ZIP timestamps. It includes core sources, examples, optional adapter sources,
integration harnesses, workflows, scripts, and documentation. It omits build
outputs, Git metadata, SDKs, binaries, certificate/key files and credential
directories, plus the optional adapter's generated `src\backend.cj` shim
(setup selects a shipped version-specific source).
Symlinks/junctions in selected source paths are rejected. Only
reviewed sources should be packaged: an extension allowlist is not a scanner
for secrets embedded in otherwise legitimate source files. A second invocation
will refuse to overwrite the same ZIP; use a clean output directory.

Packaging candidates is not publication or a release-readiness declaration.
No workflow bumps `cjpm.toml`, automatically tags a version, or runs publication
on tag push. Local script results are not evidence that GitHub Actions ran;
inspect actual workflow results and review remaining release gates.
