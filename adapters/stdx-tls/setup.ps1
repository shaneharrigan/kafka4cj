#requires -Version 7.2
param(
    [ValidateSet('1.0.6', '1.2.1')]
    [string]$SdkVersion = '1.0.6'
)
$ErrorActionPreference = 'Stop'
$compiler = & cjc --version
if ($LASTEXITCODE -ne 0 -or ($compiler -join "`n") -notmatch "Compiler:\s+$([regex]::Escape($SdkVersion))\s") {
    throw "Activate Cangjie SDK $SdkVersion via its envsetup.ps1 before setup"
}
$releases = @{
    '1.0.6' = @('1.0.6.1', '83b6548e4e6972266001657979085089f6ebc7da62a0e4fbc10e7c390858691e')
    '1.2.1' = @('1.2.1.1', '36a91c5b588895944d2f317b1f0427f5f64f25290e5507c1655645a3343247b8')
}
$version, $hash = $releases[$SdkVersion]
$deps = Join-Path $PSScriptRoot 'target-deps'
New-Item -ItemType Directory -Force $deps | Out-Null
$archive = Join-Path $deps "cangjie-stdx-windows-x64-$version.zip"
if (!(Test-Path $archive)) {
    Invoke-WebRequest "https://gitcode.com/Cangjie/cangjie_stdx/releases/download/v$version/cangjie-stdx-windows-x64-$version.zip" -OutFile $archive
}
if ((Get-FileHash $archive -Algorithm SHA256).Hash -ne $hash) {
    throw "Official stdx $version archive SHA256 mismatch"
}
$destination = Join-Path $deps 'stdx'
if (Test-Path $destination) { Remove-Item $destination -Recurse -Force }
Expand-Archive $archive $destination
Copy-Item (Join-Path $PSScriptRoot "variants\$SdkVersion\backend.cj") (Join-Path $PSScriptRoot 'src\backend.cj') -Force
# Remove artifacts built against a different compiler/ABI.
foreach ($directory in @('target', 'integration\target')) {
    $target = Join-Path $PSScriptRoot $directory
    if (Test-Path $target) { Remove-Item $target -Recurse -Force }
}
Write-Host "Verified stdx $version for SDK $SdkVersion. Provide maintained OpenSSL 3 x64 DLLs on PATH."
