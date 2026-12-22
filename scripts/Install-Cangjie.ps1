#requires -Version 7.4
[CmdletBinding()]
param(
    [Parameter(Mandatory)][ValidateSet('1.0.6', '1.2.1')][string]$Version,
    [string]$Destination = (Join-Path $PSScriptRoot '..\target-ci\sdk'),
    [string]$Archive
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsWindows -or [Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne 'X64') {
    throw 'This installer supports Windows x64 only.'
}
$lock = Get-Content (Join-Path $PSScriptRoot 'sdk-lock.json') -Raw | ConvertFrom-Json -AsHashtable
$sdk = $lock[$Version]
$Destination = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Destination)
$install = Join-Path $Destination $Version
if (Test-Path -LiteralPath $install) { throw "Install destination already exists: $install" }
New-Item -ItemType Directory -Force $Destination | Out-Null
$downloaded = -not $Archive
try {
    if ($downloaded) {
        $Archive = Join-Path $Destination "cangjie-sdk-windows-x64-$Version.zip"
        & curl.exe --disable --fail --location --proto '=https' --proto-redir '=https' `
            --max-redirs 5 --retry 2 --connect-timeout 30 --max-time 900 `
            --speed-limit 1024 --speed-time 60 --silent --show-error --output $Archive $sdk.url
        if ($LASTEXITCODE -ne 0) { throw 'Official SDK download failed' }
    }
    $actual = (Get-FileHash -LiteralPath $Archive -Algorithm SHA256).Hash
    if ($actual -ne $sdk.sha256) { throw "SDK SHA256 mismatch: expected $($sdk.sha256), got $actual" }
    Write-Host "Verified Cangjie $Version SHA256: $actual"
    Expand-Archive -LiteralPath $Archive -DestinationPath $install
    $sdkHome = Join-Path $install 'cangjie'
    $setup = Join-Path $sdkHome 'envsetup.ps1'
    if (-not (Test-Path -LiteralPath $setup)) { throw 'SDK envsetup.ps1 not found' }
    . $setup
    $compiler = & (Join-Path $sdkHome 'bin\cjc.exe') -v 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0 -or $compiler -notmatch "(?<!\d)$([regex]::Escape($Version))(?!\d)") {
        throw "Unexpected compiler version: $compiler"
    }
    Write-Host $compiler.Trim()
    if ($env:GITHUB_ENV) {
        "CANGJIE_HOME=$sdkHome" | Out-File $env:GITHUB_ENV -Append -Encoding utf8
        foreach ($path in @('bin', 'tools\bin', 'tools\lib', 'lib\windows_x86_64_cjnative',
                'runtime\lib\windows_x86_64_cjnative')) {
            (Join-Path $sdkHome $path) | Out-File $env:GITHUB_PATH -Append -Encoding utf8
        }
    }
} catch {
    if (Test-Path -LiteralPath $install) { Remove-Item -LiteralPath $install -Recurse -Force }
    throw
} finally {
    if ($downloaded -and (Test-Path -LiteralPath $Archive)) { Remove-Item -LiteralPath $Archive -Force }
}
