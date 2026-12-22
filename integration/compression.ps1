$ErrorActionPreference = 'Stop'
$project = "kafka4cj-compression-$PID"
$composeArgs = @('compose', '-p', $project, '-f', (Join-Path $PSScriptRoot 'compose.yaml'))
$variables = @('KAFKA_CODEC', 'KAFKA_COMPRESSION_TOPIC', 'KAFKA_MESSAGE_PREFIX', 'KAFKA_COMPRESSION_MODE')
$previous = @{}
foreach ($name in $variables) { $previous[$name] = [Environment]::GetEnvironmentVariable($name) }
try {
    & docker @composeArgs up --wait --wait-timeout 180 broker
    if ($LASTEXITCODE -ne 0) { throw 'Compression broker did not become healthy' }
    Push-Location (Join-Path $PSScriptRoot '..\examples\compression')
    try {
        & cjpm clean
        if ($LASTEXITCODE -ne 0) { throw 'Could not clean compression build cache' }
        foreach ($codec in @(@('gzip', 1), @('lz4', 3), @('zstd', 4))) {
            $name = $codec[0]
            $env:KAFKA_CODEC = [string]$codec[1]
            foreach ($producer in @('cj', 'java')) {
                $topic = "$producer-$name"
                & docker @composeArgs run --rm create-topic --bootstrap-server broker:19093 `
                    --create --topic $topic --partitions 1 --replication-factor 1
                if ($LASTEXITCODE -ne 0) { throw "Could not create topic $topic" }
            }
            $env:KAFKA_COMPRESSION_TOPIC = "cj-$name"
            $env:KAFKA_MESSAGE_PREFIX = "cj-$name"
            $env:KAFKA_COMPRESSION_MODE = 'produce'
            & cjpm run
            if ($LASTEXITCODE -ne 0) { throw "Cangjie $name producer failed" }
            $messages = & docker @composeArgs exec -T broker /opt/kafka/bin/kafka-console-consumer.sh `
                --bootstrap-server broker:19093 --topic "cj-$name" --from-beginning `
                --max-messages 200 --timeout-ms 30000
            if ($LASTEXITCODE -ne 0 -or $messages.Count -ne 200) { throw "Java $name consumer failed" }
            $unique = [System.Collections.Generic.HashSet[string]]::new([string[]]$messages)
            foreach ($i in 0..199) {
                if (-not $unique.Contains("cj-$name-$i-repeat-repeat-repeat-repeat-repeat-repeat-repeat-repeat")) {
                    throw "Missing $name payload $i"
                }
            }
            0..199 | ForEach-Object { "java-$name-$_-repeat-repeat-repeat-repeat-repeat-repeat-repeat-repeat" } |
                & docker @composeArgs exec -T broker /opt/kafka/bin/kafka-console-producer.sh `
                    --bootstrap-server broker:19093 --topic "java-$name" `
                    --producer-property "compression.type=$name" --producer-property linger.ms=100 `
                    --producer-property batch.size=65536
            if ($LASTEXITCODE -ne 0) { throw "Java $name producer failed" }
            $env:KAFKA_COMPRESSION_TOPIC = "java-$name"
            $env:KAFKA_MESSAGE_PREFIX = "java-$name"
            $env:KAFKA_COMPRESSION_MODE = 'consume'
            & cjpm run
            if ($LASTEXITCODE -ne 0) { throw "Cangjie $name consumer failed" }
        }
    } finally { Pop-Location }
} finally {
    & docker @composeArgs down --volumes
    foreach ($name in $variables) { [Environment]::SetEnvironmentVariable($name, $previous[$name]) }
}
