$ErrorActionPreference = 'Stop'
$project = "kafka4cj-auth-$PID"
$composeArgs = @('compose', '-p', $project, '-f', (Join-Path $PSScriptRoot 'compose.yaml'),
    '-f', (Join-Path $PSScriptRoot 'auth.yaml'))
$oldPassword = $env:KAFKA_TEST_PASSWORD
$oldNonce = $env:KAFKA_TEST_NONCE
$rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
$bytes = [byte[]]::new(32)
try {
    $rng.GetBytes($bytes)
    $env:KAFKA_TEST_PASSWORD = [Convert]::ToHexString($bytes)
    $rng.GetBytes($bytes)
    $env:KAFKA_TEST_NONCE = [Convert]::ToBase64String($bytes)
    & docker @composeArgs up --wait --wait-timeout 180 broker
    if ($LASTEXITCODE -ne 0) { throw 'SASL broker did not become healthy' }
    & docker @composeArgs exec -T broker /opt/kafka/bin/kafka-configs.sh `
        --bootstrap-server broker:19093 --alter --entity-type users --entity-name kafka4cj `
        --add-config "SCRAM-SHA-256=[iterations=4096,password=$env:KAFKA_TEST_PASSWORD]"
    if ($LASTEXITCODE -ne 0) { throw 'Could not provision SCRAM credentials' }
    Push-Location (Join-Path $PSScriptRoot '..\examples\auth')
    try {
        & cjpm clean
        if ($LASTEXITCODE -ne 0) { throw 'Could not clean authentication build cache' }
        & cjpm run
        if ($LASTEXITCODE -ne 0) { throw 'SASL authentication integration failed' }
    } finally { Pop-Location }
} finally {
    & docker @composeArgs down --volumes
    $env:KAFKA_TEST_PASSWORD = $oldPassword
    $env:KAFKA_TEST_NONCE = $oldNonce
    $rng.Dispose()
    [Array]::Clear($bytes)
}
