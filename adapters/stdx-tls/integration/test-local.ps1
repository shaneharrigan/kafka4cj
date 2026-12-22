#requires -Version 7.2
param(
    [string]$OpenSsl = 'openssl',
    [string]$Python = 'python',
    [ValidateRange(30, 600)][int]$TimeoutSeconds = 180
)
$ErrorActionPreference = 'Stop'
$OpenSsl = (Get-Command $OpenSsl -ErrorAction Stop).Source
$Python = (Get-Command $Python -ErrorAction Stop).Source
& $OpenSsl version
if ($LASTEXITCODE -ne 0) { throw 'Maintained OpenSSL 3 CLI is required' }
$fixture = Join-Path $PSScriptRoot "fixture-local-$PID"
if (Test-Path $fixture) { throw "Fixture directory already exists: $fixture" }
$names = @('STDX_TLS12_PORT', 'STDX_TLS13_PORT', 'STDX_LEGACY_PORT', 'STDX_CERT_DIR', 'STDX_LOCAL_ONLY')
$saved = @{}
$oldPath = $env:PATH
$server = $null
$runner = $null

function Start-OwnedProcess([string]$Executable, [string[]]$Arguments) {
    $info = [Diagnostics.ProcessStartInfo]::new($Executable)
    $info.WorkingDirectory = $PSScriptRoot
    $info.UseShellExecute = $false
    $info.RedirectStandardOutput = $true
    $info.RedirectStandardError = $true
    foreach ($argument in $Arguments) { $info.ArgumentList.Add($argument) }
    $process = [Diagnostics.Process]::new()
    $process.StartInfo = $info
    [void]$process.Start()
    return $process
}

function Stop-OwnedProcess([Diagnostics.Process]$Process) {
    function Stop-Tree([int]$ProcessId) {
        foreach ($child in @(Get-CimInstance Win32_Process -Filter "ParentProcessId = $ProcessId")) {
            Stop-Tree $child.ProcessId
        }
        Stop-Process -Id $ProcessId -Force -ErrorAction SilentlyContinue
    }
    if ($null -ne $Process -and !$Process.HasExited) { Stop-Tree $Process.Id }
}

Push-Location $PSScriptRoot
try {
    foreach ($name in $names) { $saved[$name] = [Environment]::GetEnvironmentVariable($name) }
    $env:PATH = "$(Split-Path $OpenSsl);$env:PATH"
    . (Join-Path $PSScriptRoot 'certificates.ps1')
    New-TlsFixtureCertificates -Directory $fixture -OpenSsl $OpenSsl
    $ready = Join-Path $fixture 'ready.json'
    $server = Start-OwnedProcess $Python @(
        (Join-Path $PSScriptRoot 'server.py'), '--host', '127.0.0.1', '--cert-dir', $fixture,
        '--tls12-port', '0', '--tls13-port', '0', '--legacy-port', '0', '--ready-file', $ready)
    $serverOutput = $server.StandardOutput.ReadToEndAsync()
    $serverError = $server.StandardError.ReadToEndAsync()
    $deadline = [DateTime]::UtcNow.AddSeconds(15)
    $ports = $null
    while ($null -eq $ports) {
        if ($server.HasExited) { throw "Python TLS fixture exited: $($serverError.Result)" }
        if ([DateTime]::UtcNow -ge $deadline) { throw 'Python TLS fixture readiness timed out' }
        if (Test-Path $ready) {
            try { $ports = Get-Content $ready -Raw | ConvertFrom-Json -AsHashtable } catch {}
        }
        if ($null -eq $ports) { Start-Sleep -Milliseconds 50 }
    }
    foreach ($name in $names[0..2]) {
        $port = [int]$ports[$name]
        if ($port -lt 1 -or $port -gt 65535) { throw 'Invalid fixture listener port' }
        [Environment]::SetEnvironmentVariable($name, $port.ToString())
        $probe = [Net.Sockets.TcpClient]::new()
        try {
            if (!$probe.ConnectAsync('127.0.0.1', $port).Wait(2000)) { throw 'TLS listener is unresponsive' }
        } finally { $probe.Dispose() }
    }
    $env:STDX_CERT_DIR = $fixture
    $env:STDX_LOCAL_ONLY = '1'
    $runner = Start-OwnedProcess (Get-Command cjpm -ErrorAction Stop).Source @('run')
    $output = $runner.StandardOutput.ReadToEndAsync()
    $errors = $runner.StandardError.ReadToEndAsync()
    if (!$runner.WaitForExit($TimeoutSeconds * 1000)) {
        throw "Local TLS validation exceeded $TimeoutSeconds seconds"
    }
    Write-Host $output.Result
    if ($errors.Result) { Write-Host $errors.Result }
    if ($runner.ExitCode -ne 0) { throw "Local maintained TLS validation failed ($($runner.ExitCode))" }
} finally {
    Stop-OwnedProcess $runner
    Stop-OwnedProcess $server
    if ($null -ne $runner) { $runner.Dispose() }
    if ($null -ne $server) { $server.Dispose() }
    if (Test-Path $fixture) { Remove-Item $fixture -Recurse -Force }
    foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name]) }
    $env:PATH = $oldPath
    Pop-Location
}
