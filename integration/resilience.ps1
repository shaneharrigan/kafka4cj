$ErrorActionPreference = 'Stop'
$project = "kafka4cj-resilience-$PID"
$compose = Join-Path $PSScriptRoot 'resilience.yaml'
$package = Join-Path $PSScriptRoot 'resilience'
$work = Join-Path $package "target\work-$PID"
$process = $null
$names = 'READY', 'CONTINUE', 'PRODUCED', 'RECOVERED', 'EXPAND', 'EXPANDED'
$old = @{}

function Show-ClientLogs {
    foreach ($name in 'stdout.log', 'stderr.log') {
        $path = Join-Path $work $name
        if (Test-Path -LiteralPath $path) {
            Write-Output "--- resilience $name ---"
            Get-Content -LiteralPath $path -ErrorAction Continue
        }
    }
}

function Wait-Signal([string]$Name, [int]$Seconds = 180) {
    $path = Join-Path $work $Name
    $deadline = (Get-Date).AddSeconds($Seconds)
    while (-not (Test-Path -LiteralPath $path)) {
        if ($process.HasExited) { throw "Resilience application exited early ($($process.ExitCode))" }
        if ((Get-Date) -ge $deadline) { throw "Timed out waiting for $Name" }
        Start-Sleep -Milliseconds 100
    }
}

try {
    Push-Location $package
    try {
        & cjpm clean
        if ($LASTEXITCODE -ne 0) { throw 'Could not clean resilience build cache' }
        & cjpm build
        if ($LASTEXITCODE -ne 0) { throw 'Resilience application failed to build' }
    } finally { Pop-Location }
    New-Item -ItemType Directory -Force -Path $work | Out-Null
    foreach ($name in $names) {
        $key = "KAFKA_RESILIENCE_$name"
        $old[$key] = [Environment]::GetEnvironmentVariable($key)
        [Environment]::SetEnvironmentVariable($key, (Join-Path $work $name))
    }
    & docker compose -p $project -f $compose up --wait --wait-timeout 240
    if ($LASTEXITCODE -ne 0) { throw 'Resilience cluster failed to start' }
    & docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker1:19093 --create --topic resilience --partitions 1 --replication-factor 3
    if ($LASTEXITCODE -ne 0) { throw 'Could not create replicated topic' }
    $readyDeadline = (Get-Date).AddSeconds(90)
    while ($true) {
        $description = & docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh `
            --bootstrap-server broker1:19093 --describe --topic resilience 2>&1
        $succeeded = $LASTEXITCODE -eq 0
        $text = $description -join "`n"
        $isr = [regex]::Match($text, '\bIsr:\s+([0-9,]+)')
        if ($succeeded -and $text -match 'Partition:\s+0\s+Leader:\s+[1-3]\s' -and $isr.Success) {
            $replicas = @($isr.Groups[1].Value.Split(',') | Sort-Object -Unique)
            if (($replicas -join ',') -eq '1,2,3') { break }
        }
        if ((Get-Date) -ge $readyDeadline) { throw "Replicated topic did not become ready: $text" }
        Start-Sleep -Milliseconds 250
    }
    Write-Output 'Replicated topic has a leader and all three in-sync replicas'
    $binary = Join-Path $package 'target\release\bin\main.exe'
    if (-not (Test-Path -LiteralPath $binary)) {
        $binary = Join-Path $package 'target\release\bin\main'
    }
    if (-not (Test-Path -LiteralPath $binary)) { throw 'Resilience executable not found' }
    $process = Start-Process -FilePath $binary -WorkingDirectory $package -PassThru `
        -RedirectStandardOutput (Join-Path $work 'stdout.log') -RedirectStandardError (Join-Path $work 'stderr.log')
    Wait-Signal READY
    $description = & docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker1:19093 --describe --topic resilience
    if ($LASTEXITCODE -ne 0) { throw 'Could not discover topic leader' }
    $match = [regex]::Match(($description -join "`n"), 'Leader:\s+([1-3])')
    if (-not $match.Success) { throw 'Topic leader was not found' }
    $leader = "broker$($match.Groups[1].Value)"
    & docker compose -p $project -f $compose stop $leader
    if ($LASTEXITCODE -ne 0) { throw 'Could not stop active leader' }
    New-Item -ItemType File -Path (Join-Path $work 'CONTINUE') | Out-Null
    Wait-Signal PRODUCED
    & docker compose -p $project -f $compose up --wait --wait-timeout 180
    if ($LASTEXITCODE -ne 0) { throw 'Cluster did not recover after leader restart' }
    New-Item -ItemType File -Path (Join-Path $work 'RECOVERED') | Out-Null
    Wait-Signal EXPAND
    & docker compose -p $project -f $compose exec -T broker1 /opt/kafka/bin/kafka-topics.sh `
        --bootstrap-server broker1:19093 --alter --topic resilience --partitions 2
    if ($LASTEXITCODE -ne 0) { throw 'Could not expand topic partitions' }
    New-Item -ItemType File -Path (Join-Path $work 'EXPANDED') | Out-Null
    if (-not $process.WaitForExit(90000)) { throw 'Resilience application did not finish' }
    Get-Content -LiteralPath (Join-Path $work 'stdout.log')
    if ($process.ExitCode -ne 0) {
        Get-Content -LiteralPath (Join-Path $work 'stderr.log')
        throw "Resilience application failed ($($process.ExitCode))"
    }
} catch {
    Show-ClientLogs
    & docker compose -p $project -f $compose logs --no-color --tail 20
    throw
} finally {
    if ($null -ne $process -and -not $process.HasExited) { Stop-Process -Id $process.Id }
    foreach ($key in $old.Keys) { [Environment]::SetEnvironmentVariable($key, $old[$key]) }
    & docker compose -p $project -f $compose down --volumes
    if ($LASTEXITCODE -ne 0) { Write-Warning "Cleanup failed for Compose project $project" }
}
