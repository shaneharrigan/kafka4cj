#requires -Version 7.2
[CmdletBinding()]
param(
    [string]$SourceDirectory = (Join-Path $PSScriptRoot '..'),
    [string]$OutputDirectory = (Join-Path $PSScriptRoot '..\target-ci\release'),
    [string]$ExpectedTag
)
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest
$SourceDirectory = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($SourceDirectory)
$OutputDirectory = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($OutputDirectory)
$manifest = Get-Content (Join-Path $SourceDirectory 'cjpm.toml') -Raw
$match = [regex]::Match($manifest, '(?m)^\s*version\s*=\s*"(\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?)"\s*$')
if (-not $match.Success) { throw 'No supported package version in cjpm.toml' }
$version = $match.Groups[1].Value
if ($ExpectedTag -and $ExpectedTag -cne "v$version") {
    throw "Tag $ExpectedTag does not match manifest version v$version"
}
foreach ($required in @('cjpm.toml', 'LICENSE', 'README.md')) {
    if (-not (Test-Path -LiteralPath (Join-Path $SourceDirectory $required) -PathType Leaf)) {
        throw "Release requires $required"
    }
}
$rootFiles = @('cjpm.toml', 'cjpm.lock', '.gitignore', '.gitattributes', 'LICENSE', 'NOTICE', 'README.md',
    'CHANGELOG.md', 'SECURITY.md', 'CONTRIBUTING.md', 'SUPPORT.md',
    '.github\CODEOWNERS', '.github\dependabot.yml')
$rules = [ordered]@{
    'src' = @('.cj', '.py')
    'examples' = @('.cj', '.toml', '.lock', '.md')
    'integration' = @('.ps1', '.yaml', '.yml', '.md', '.cj', '.toml', '.lock')
    'scripts' = @('.ps1', '.json', '.md')
    '.github\workflows' = @('.yaml', '.yml')
    'docs' = @('.md')
    'adapters' = @('.cj', '.toml', '.lock', '.md', '.ps1', '.yaml', '.yml', '.json', '.py')
}
$files = [Collections.Generic.List[IO.FileInfo]]::new()
foreach ($name in $rootFiles) {
    $path = Join-Path $SourceDirectory $name
    if (Test-Path -LiteralPath $path -PathType Leaf) { $files.Add((Get-Item -LiteralPath $path)) }
}
foreach ($directory in $rules.Keys) {
    $path = Join-Path $SourceDirectory $directory
    if (-not (Test-Path -LiteralPath $path)) { continue }
    foreach ($file in Get-ChildItem -LiteralPath $path -File -Recurse -Force) {
        $relative = [IO.Path]::GetRelativePath($SourceDirectory, $file.FullName)
        if ($relative.Replace('\', '/') -in @('adapters/stdx-tls/src/backend.cj',
            'adapters/stdx-tls/cjpm.lock', 'adapters/stdx-tls/integration/cjpm.lock')) { continue }
        if ($relative -match '(^|[\\/])(target[^\\/]*|\.git|\.cjpm|sdk|\.sdk|dist|credentials|secrets|certs)([\\/]|$)') { continue }
        if ($file.Extension -notin $rules[$directory] -and $file.Name -ne '.gitignore') { continue }
        if ($file.Name -match '(?i)(credential|secret|password|^\.env)' ) { continue }
        $files.Add($file)
    }
}
foreach ($file in $files) {
    $item = $file
    while ($null -ne $item -and $item.FullName -ne $SourceDirectory) {
        if ($item.Attributes -band [IO.FileAttributes]::ReparsePoint) {
            throw "Source archive cannot contain symlinks or junctions: $($item.FullName)"
        }
        $item = if ($item -is [IO.FileInfo]) { $item.Directory } else { $item.Parent }
    }
}
New-Item -ItemType Directory -Force $OutputDirectory | Out-Null
$archiveName = "kafka4cj-$version-source.zip"
$archivePath = Join-Path $OutputDirectory $archiveName
$prefix = "kafka4cj-$version"
$archive = [IO.Compression.ZipFile]::Open($archivePath, [IO.Compression.ZipArchiveMode]::Create)
try {
    foreach ($file in ($files | Sort-Object FullName)) {
        $relative = [IO.Path]::GetRelativePath($SourceDirectory, $file.FullName).Replace('\', '/')
        $entry = $archive.CreateEntry("$prefix/$relative", [IO.Compression.CompressionLevel]::Optimal)
        $entry.LastWriteTime = [DateTimeOffset]::new(2000, 1, 1, 0, 0, 0, [TimeSpan]::Zero)
        $inputStream = $file.OpenRead()
        $outputStream = $entry.Open()
        try { $inputStream.CopyTo($outputStream) } finally { $inputStream.Dispose(); $outputStream.Dispose() }
    }
} finally { $archive.Dispose() }
$check = [IO.Compression.ZipFile]::OpenRead($archivePath)
try {
    if ($check.Entries.Count -ne $files.Count) { throw 'Archive entry count mismatch' }
    foreach ($entry in $check.Entries) {
        if ($entry.FullName -match '(^|/)(target[^/]*|\.git|\.cjpm|sdk|\.sdk|credentials|secrets|certs)(/|$)' -or
            $entry.FullName -match '\.(exe|dll|zip|gz|pem|key|pfx|p12|der|jks)$') {
            throw "Forbidden archive entry: $($entry.FullName)"
        }
    }
} finally { $check.Dispose() }
$hash = (Get-FileHash -LiteralPath $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
"$hash  $archiveName" | Set-Content -LiteralPath "$archivePath.sha256" -Encoding utf8NoBOM
Write-Host "Created $archivePath ($($files.Count) source files)"
Write-Host "SHA256 $hash"
