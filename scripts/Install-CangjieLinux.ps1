#requires -Version 7.2
[CmdletBinding()]
param(
    [ValidateSet('1.2.1')][string]$Version = '1.2.1',
    [string]$Destination = (Join-Path $PSScriptRoot '..\target-ci\sdk-linux'),
    [string]$Archive
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsLinux -or [Runtime.InteropServices.RuntimeInformation]::OSArchitecture -ne 'X64') {
    throw 'This installer supports Linux x64 only.'
}
$lock = Get-Content (Join-Path $PSScriptRoot 'sdk-lock.json') -Raw | ConvertFrom-Json -AsHashtable
$sdk = $lock['linux-x64'][$Version]
$Destination = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Destination)
$install = Join-Path $Destination $Version
if (Test-Path -LiteralPath $install) { throw "Install destination already exists: $install" }
New-Item -ItemType Directory -Force $Destination | Out-Null
$downloaded = -not $Archive
try {
    if ($downloaded) {
        $Archive = Join-Path $Destination "cangjie-sdk-linux-x64-$Version.tar.gz"
        & curl --disable --fail --location --proto '=https' --proto-redir '=https' `
            --max-redirs 5 --retry 2 --connect-timeout 30 --max-time 900 `
            --speed-limit 1024 --speed-time 60 --silent --show-error --output $Archive $sdk.url
        if ($LASTEXITCODE -ne 0) { throw 'Official Linux SDK download failed' }
    }
    $actual = (Get-FileHash -LiteralPath $Archive -Algorithm SHA256).Hash
    if ($actual -ne $sdk.sha256) { throw "SDK SHA256 mismatch: expected $($sdk.sha256), got $actual" }
    Write-Host "Verified Cangjie Linux $Version SHA256: $actual"
    New-Item -ItemType Directory $install | Out-Null
    & tar --extract --gzip --file $Archive --directory $install
    if ($LASTEXITCODE -ne 0) { throw 'SDK extraction failed' }
    $sdkHome = Join-Path $install 'cangjie'
    $setup = Join-Path $sdkHome 'envsetup.sh'
    if (-not (Test-Path -LiteralPath $setup)) { throw 'SDK envsetup.sh not found' }
    $settings = & bash -c 'set -e; source "$1" >&2; printf "%s\n" "CANGJIE_HOME=$CANGJIE_HOME" "PATH=$PATH" "LD_LIBRARY_PATH=${LD_LIBRARY_PATH-}" "LIBRARY_PATH=${LIBRARY_PATH-}"' -- $setup
    if ($LASTEXITCODE -ne 0) { throw 'SDK activation failed' }
    foreach ($setting in $settings) {
        if ($setting -notmatch '^(CANGJIE_HOME|PATH|LD_LIBRARY_PATH|LIBRARY_PATH)=(.*)$') {
            throw 'Unexpected SDK activation output'
        }
        Set-Item -LiteralPath "Env:$($Matches[1])" -Value $Matches[2]
    }
    $compiler = & (Join-Path $sdkHome 'bin\cjc') -v 2>&1 | Out-String
    if ($LASTEXITCODE -ne 0 -or $compiler -notmatch "(?<!\d)$([regex]::Escape($Version))(?!\d)") {
        throw "Unexpected compiler version: $compiler"
    }
    Write-Host $compiler.Trim()
    if ($env:GITHUB_ENV) {
        foreach ($name in @('CANGJIE_HOME', 'LD_LIBRARY_PATH', 'LIBRARY_PATH')) {
            "$name=$([Environment]::GetEnvironmentVariable($name))" | Out-File $env:GITHUB_ENV -Append -Encoding utf8
        }
        foreach ($path in @('bin', 'tools\bin')) {
            (Join-Path $sdkHome $path) | Out-File $env:GITHUB_PATH -Append -Encoding utf8
        }
    }
} catch {
    if (Test-Path -LiteralPath $install) { Remove-Item -LiteralPath $install -Recurse -Force }
    throw
} finally {
    if ($downloaded -and (Test-Path -LiteralPath $Archive)) { Remove-Item -LiteralPath $Archive -Force }
}
