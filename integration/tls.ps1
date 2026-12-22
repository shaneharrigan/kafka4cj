$ErrorActionPreference = 'Stop'
$project = "kafka4cj-tls-$PID"
$composeArgs = @('compose', '-p', $project, '-f', (Join-Path $PSScriptRoot 'compose.yaml'),
    '-f', (Join-Path $PSScriptRoot 'auth.yaml'), '-f', (Join-Path $PSScriptRoot 'tls.yaml'))
$variables = @('KAFKA_TEST_PASSWORD', 'KAFKA_TEST_NONCE', 'KAFKA_TLS_PIN', 'KAFKA_TLS_ENTROPY')
$previous = @{}
foreach ($name in $variables) { $previous[$name] = [Environment]::GetEnvironmentVariable($name) }
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = [byte[]]::new(32)
$certificate = Join-Path ([System.IO.Path]::GetTempPath()) "kafka4cj-$PID.der"
try {
    $rng.GetBytes($bytes)
    $env:KAFKA_TEST_PASSWORD = [Convert]::ToHexString($bytes)
    $rng.GetBytes($bytes)
    $env:KAFKA_TEST_NONCE = [Convert]::ToBase64String($bytes)
    $random = [byte[]]::new(4096)
    $rng.GetBytes($random)
    $env:KAFKA_TLS_ENTROPY = [Convert]::ToBase64String($random)
    & docker @composeArgs up --wait --wait-timeout 180 broker
    if ($LASTEXITCODE -ne 0) { throw 'TLS broker did not become healthy' }
    & docker @composeArgs cp broker:/etc/kafka4cj/server.der $certificate
    if ($LASTEXITCODE -ne 0) { throw 'Could not read test certificate' }
    $env:KAFKA_TLS_PIN = [Convert]::ToBase64String(
        [System.Security.Cryptography.SHA256]::HashData([System.IO.File]::ReadAllBytes($certificate)))
    & docker @composeArgs exec -T broker /opt/kafka/bin/kafka-configs.sh `
        --bootstrap-server broker:19093 --alter --entity-type users --entity-name kafka4cj `
        --add-config "SCRAM-SHA-256=[iterations=4096,password=$env:KAFKA_TEST_PASSWORD]"
    if ($LASTEXITCODE -ne 0) { throw 'Could not provision SCRAM credentials' }
    Push-Location (Join-Path $PSScriptRoot '..\examples\tls')
    try {
        & cjpm clean
        if ($LASTEXITCODE -ne 0) { throw 'Could not clean experimental TLS build cache' }
        & cjpm run
        if ($LASTEXITCODE -ne 0) { throw 'Pure TLS integration failed' }
    } finally { Pop-Location }
} finally {
    & docker @composeArgs down --volumes
    foreach ($name in $variables) { [Environment]::SetEnvironmentVariable($name, $previous[$name]) }
    $rng.Dispose()
    [Array]::Clear($bytes)
    if ($null -ne $random) { [Array]::Clear($random) }
    if (Test-Path -LiteralPath $certificate) { Remove-Item -LiteralPath $certificate }
}
