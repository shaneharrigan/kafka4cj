#requires -Version 7.2
[CmdletBinding()]
param(
    [string]$OutputDirectory = (Join-Path $PSScriptRoot '..\target-ci\offline'),
    [string]$ProjectDirectory = (Join-Path $PSScriptRoot '..')
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$OutputDirectory = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputDirectory)
New-Item -ItemType Directory -Force $OutputDirectory | Out-Null
Push-Location $ProjectDirectory
try {
    & cjpm test --target-dir (Join-Path $OutputDirectory 'target') --no-color
    if ($LASTEXITCODE -ne 0) { throw 'Offline unit tests failed' }
    $report = Join-Path $OutputDirectory 'cjlint.json'
    if (Test-Path -LiteralPath $report) { Remove-Item -LiteralPath $report }
    & cjlint -f src -o $report -r json
    if ($LASTEXITCODE -ne 0) { throw 'cjlint failed' }
    if (-not (Test-Path -LiteralPath $report)) { throw 'cjlint did not produce its report' }
    $findings = @(Get-Content -LiteralPath $report -Raw | ConvertFrom-Json)
    $findings | Group-Object defectLevel | ForEach-Object { Write-Host "cjlint $($_.Name): $($_.Count)" }
    # SDK suggestions remain visible; only ERROR-level findings block the build.
    $errors = @($findings | Where-Object { $_.defectLevel -eq 'ERROR' })
    if ($errors.Count -gt 0) { throw "cjlint reported $($errors.Count) errors; see $report" }
} finally { Pop-Location }
