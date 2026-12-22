#requires -Version 7.2
param([string]$OpenSsl = 'openssl')
$ErrorActionPreference = 'Stop'
if (!(Get-Command $OpenSsl -ErrorAction SilentlyContinue)) {
    $OpenSsl = Join-Path $env:ProgramFiles 'Git\mingw64\bin\openssl.exe'
}
if (!(Test-Path $OpenSsl) -and !(Get-Command $OpenSsl -ErrorAction SilentlyContinue)) {
    throw 'Install maintained OpenSSL 3 and supply -OpenSsl <openssl.exe>'
}
$project = "kafka4cj-stdx-$PID"
$compose = @('compose', '-p', $project, '-f', (Join-Path $PSScriptRoot 'compose.yaml'))
$names = @('STDX_TLS12_PORT', 'STDX_TLS13_PORT', 'STDX_LEGACY_PORT', 'STDX_KAFKA_PORT', 'STDX_PASSWORD')
$saved = @{}
$reservations = @()
$oldPath = $env:PATH
function Invoke-OpenSsl([string[]]$Arguments) {
    & $OpenSsl @Arguments 2>$null
    if ($LASTEXITCODE -ne 0) { throw 'OpenSSL fixture generation failed' }
}
Push-Location $PSScriptRoot
try {
    $env:PATH = "$(Split-Path (Get-Command $OpenSsl).Source);$env:PATH"
    foreach ($name in $names) { $saved[$name] = [Environment]::GetEnvironmentVariable($name) }
    foreach ($name in $names[0..3]) {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
        $listener.Start()
        $reservations += $listener
        [Environment]::SetEnvironmentVariable($name, $listener.LocalEndpoint.Port.ToString())
    }
    $env:STDX_PASSWORD = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(24))
    New-Item -ItemType Directory -Force fixture | Out-Null
    Invoke-OpenSsl @('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
        '-subj', '/CN=kafka4cj integration CA', '-keyout', 'fixture\ca.key', '-out', 'fixture\ca.pem',
        '-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'keyUsage=critical,keyCertSign,cRLSign')
    Invoke-OpenSsl @('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
        '-subj', '/CN=untrusted integration CA', '-keyout', 'fixture\untrusted.key', '-out', 'fixture\untrusted.pem',
        '-addext', 'basicConstraints=critical,CA:TRUE')
    Invoke-OpenSsl @('req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
        '-keyout', 'fixture\server.key', '-out', 'fixture\server.csr')
    @('subjectAltName=DNS:localhost', 'basicConstraints=critical,CA:FALSE',
        'keyUsage=critical,digitalSignature,keyEncipherment', 'extendedKeyUsage=serverAuth') |
        Set-Content fixture\server.ext -Encoding ascii
    Invoke-OpenSsl @('x509', '-req', '-in', 'fixture\server.csr', '-CA', 'fixture\ca.pem',
        '-CAkey', 'fixture\ca.key', '-CAcreateserial', '-days', '1', '-extfile', 'fixture\server.ext',
        '-out', 'fixture\server.pem')
    Invoke-OpenSsl @('pkcs12', '-export', '-in', 'fixture\server.pem', '-inkey', 'fixture\server.key',
        '-certfile', 'fixture\ca.pem', '-out', 'fixture\server.p12', '-passout', 'env:STDX_PASSWORD')
    foreach ($listener in $reservations) { $listener.Stop() }
    & docker @compose up --wait --wait-timeout 180
    if ($LASTEXITCODE -ne 0) { throw 'TLS fixtures did not become healthy' }
    & docker @compose exec -T broker /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker:9092 --create --topic kafka4cj-stdx-roundtrip `
        --partitions 1 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw 'Could not create TLS producer-consumer fixture topic' }
    & cjpm run
    if ($LASTEXITCODE -ne 0) { throw 'Maintained stdx TLS integration failed' }
} finally {
    foreach ($listener in $reservations) { $listener.Stop() }
    & docker @compose down --volumes
    if (Test-Path fixture) { Remove-Item fixture -Recurse -Force }
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name]) }
    $env:PATH = $oldPath
    Pop-Location
}
