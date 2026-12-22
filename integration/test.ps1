param([ValidateSet(1, 2, 3)][int]$Phase = 1)

$ErrorActionPreference = 'Stop'
$project = "kafka4cj-phase1-$PID"
$compose = Join-Path $PSScriptRoot 'compose.yaml'
$exampleName = if ($Phase -eq 1) { 'handshake' } else { 'producer' }
$example = Join-Path $PSScriptRoot "..\examples\$exampleName"
$oldHost = $env:KAFKA_HOST
$oldPort = $env:KAFKA_PORT
$oldTopic = $env:KAFKA_EXPECT_TOPIC

try {
    & docker compose -p $project -f $compose up --wait --wait-timeout 180 broker
    if ($LASTEXITCODE -ne 0) { throw 'Kafka broker did not become healthy' }
    & docker compose -p $project -f $compose run --rm create-topic
    if ($LASTEXITCODE -ne 0) { throw 'Could not provision integration topic' }
    $env:KAFKA_HOST = '127.0.0.1'
    $env:KAFKA_PORT = '19092'
    $env:KAFKA_EXPECT_TOPIC = 'kafka4cj-phase1'
    Push-Location $example
    try {
        & cjpm clean
        if ($LASTEXITCODE -ne 0) { throw 'Could not clean integration build cache' }
        & cjpm run
        if ($LASTEXITCODE -ne 0) { throw 'Cangjie Kafka handshake integration failed' }
    } finally { Pop-Location }
    if ($Phase -ge 2) {
        $messages = & docker compose -p $project -f $compose exec -T broker `
            /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker:19093 `
            --topic kafka4cj-phase1 --from-beginning --max-messages 10000 --timeout-ms 30000
        if ($LASTEXITCODE -ne 0) { throw 'Kafka console consumer failed' }
        $unique = [System.Collections.Generic.HashSet[string]]::new([string[]]$messages)
        if ($messages.Count -ne 10000 -or $unique.Count -ne 10000) {
            throw 'Expected exactly 10000 distinct messages'
        }
        foreach ($i in 0..9999) {
            if (-not $unique.Contains("kafka4cj-$i")) { throw "Missing record $i" }
        }
        Write-Output 'Kafka console consumer independently verified all 10000 records.'
    }
    if ($Phase -ge 3) {
        Push-Location (Join-Path $PSScriptRoot '..\examples\consumer')
        try {
            & cjpm clean
            if ($LASTEXITCODE -ne 0) { throw 'Could not clean consumer build cache' }
            & cjpm run
            if ($LASTEXITCODE -ne 0) { throw 'Consumer group integration failed' }
        } finally { Pop-Location }
    }
} finally {
    $env:KAFKA_HOST = $oldHost
    $env:KAFKA_PORT = $oldPort
    $env:KAFKA_EXPECT_TOPIC = $oldTopic
    & docker compose -p $project -f $compose down --volumes
    if ($LASTEXITCODE -ne 0) { Write-Warning "Cleanup failed for Compose project $project" }
}
