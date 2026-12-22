#requires -Version 7.2
[CmdletBinding()]
param()
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsWindows) { throw 'The existing integration harnesses are qualified on Windows only.' }
$engine = & docker info --format '{{.OSType}}'
if ($LASTEXITCODE -ne 0 -or "$engine".Trim() -ne 'linux') {
    throw 'A running Docker Linux-container engine reachable from this Windows runner is required.'
}
& docker compose version
if ($LASTEXITCODE -ne 0) { throw 'Docker Compose v2 is required' }
$resilience = Join-Path $PSScriptRoot '..\integration\resilience.ps1'
$ports = @(19092)
if (Test-Path -LiteralPath $resilience) { $ports += @(19201, 19202, 19203) }
foreach ($port in $ports) {
    if (Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue) {
        throw "Integration port $port is already in use"
    }
}
# Child processes isolate harness preference/exit state and fail independently.
& pwsh -NoLogo -NoProfile -File (Join-Path $PSScriptRoot '..\integration\test.ps1') -Phase 3
if ($LASTEXITCODE -ne 0) { throw 'Producer/consumer integration failed' }
foreach ($harness in @('auth', 'tls', 'compression')) {
    & pwsh -NoLogo -NoProfile -File (Join-Path $PSScriptRoot "..\integration\$harness.ps1")
    if ($LASTEXITCODE -ne 0) { throw "$harness integration failed" }
}
if (Test-Path -LiteralPath $resilience) {
    & pwsh -NoLogo -NoProfile -File $resilience
    if ($LASTEXITCODE -ne 0) { throw 'Multi-broker resilience integration failed' }
}
