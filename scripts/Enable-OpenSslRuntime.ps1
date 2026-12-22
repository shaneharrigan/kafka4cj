#requires -Version 7.2
[CmdletBinding()]
param([Alias('GitRoot')][string]$RuntimeRoot)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
if (-not $IsWindows) { throw 'This runtime discovery script supports Windows only.' }
$roots = if ($RuntimeRoot) { @($RuntimeRoot) } else {
    $git = (Get-Command git.exe -ErrorAction Stop).Source
    @((Join-Path $env:ProgramFiles 'OpenSSL'),
        (Split-Path (Split-Path $git)), (Join-Path $env:ProgramFiles 'Git'),
        (Join-Path $env:LOCALAPPDATA 'Programs\Git')) | Select-Object -Unique
}
$directories = [Collections.Generic.List[string]]::new()
foreach ($root in $roots) {
    foreach ($relative in @('bin', 'ucrt64\bin', 'mingw64\bin', 'usr\bin')) {
        $directories.Add((Join-Path $root $relative))
    }
    if (Test-Path -LiteralPath $root -PathType Container) {
        foreach ($file in Get-ChildItem -LiteralPath $root -Filter libssl-3-x64.dll -File -Recurse) {
            $directories.Add($file.DirectoryName)
        }
    }
}
$selected = $null
foreach ($directory in ($directories | Select-Object -Unique)) {
    $ssl = Join-Path $directory 'libssl-3-x64.dll'
    $crypto = Join-Path $directory 'libcrypto-3-x64.dll'
    $openssl = Join-Path $directory 'openssl.exe'
    if (-not ((Test-Path -LiteralPath $ssl) -and (Test-Path -LiteralPath $crypto) -and
            (Test-Path -LiteralPath $openssl))) { continue }
    $sslVersion = [Diagnostics.FileVersionInfo]::GetVersionInfo($ssl)
    $cryptoVersion = [Diagnostics.FileVersionInfo]::GetVersionInfo($crypto)
    if (($sslVersion.FileMajorPart -gt 0 -and $sslVersion.FileMajorPart -ne 3) -or
        ($cryptoVersion.FileMajorPart -gt 0 -and $cryptoVersion.FileMajorPart -ne 3) -or
        ($sslVersion.FileVersion -and $cryptoVersion.FileVersion -and
            $sslVersion.FileVersion -ne $cryptoVersion.FileVersion)) { continue }
    foreach ($dll in @($ssl, $crypto)) {
        $stream = [IO.File]::OpenRead($dll)
        $reader = [IO.BinaryReader]::new($stream)
        try {
            $stream.Position = 0x3c
            $stream.Position = $reader.ReadInt32() + 4
            if ($reader.ReadUInt16() -ne 0x8664) { throw "OpenSSL DLL is not native x64: $dll" }
        } finally { $reader.Dispose() }
    }
    $selected = $directory
    break
}
if (-not $selected) {
    throw "Matching native OpenSSL 3 x64 DLLs and openssl.exe not found in runtime roots: $($roots -join ', '). MSYS DLLs are not substitutes."
}
$env:PATH = "$selected;$env:PATH"
$env:KAFKA4CJ_OPENSSL = Join-Path $selected 'openssl.exe'
$version = & $env:KAFKA4CJ_OPENSSL version
if ($LASTEXITCODE -ne 0 -or $version -notmatch '^OpenSSL 3\.') {
    throw "Selected runtime did not load OpenSSL 3: $version"
}
Write-Host "Selected maintained native runtime: $selected"
Write-Host $version
if ($env:GITHUB_PATH) { $selected | Out-File $env:GITHUB_PATH -Append -Encoding utf8 }
if ($env:GITHUB_ENV) {
    "KAFKA4CJ_OPENSSL=$env:KAFKA4CJ_OPENSSL" | Out-File $env:GITHUB_ENV -Append -Encoding utf8
}
