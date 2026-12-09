param(
    [int]$UnitMs = 20,
    [int]$Jobs = 15000,
    [int]$Warmup = 3000,
    [int]$Seed = 0
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Push-Location $Root

New-Item -ItemType Directory -Force -Path "bin", "results" | Out-Null

Write-Host "Building worker, proxy, and loadgen binaries..."
go build -o "bin\worker.exe" ".\cmd\worker"
go build -o "bin\proxy.exe" ".\cmd\proxy"
go build -o "bin\loadgen.exe" ".\cmd\loadgen"

$workerProc = $null
$proxyProc = $null

try {
    $rates = "0.2,0.2,0.2,1,1,1,1,1,1,1"
    $workerProc = Start-Process -FilePath "$Root\bin\worker.exe" `
        -ArgumentList "-n 10 -base-port 19000 -rates $rates -unit-ms $UnitMs" `
        -PassThru -NoNewWindow -RedirectStandardOutput "results\worker.log" -RedirectStandardError "results\worker.err"

    $workerReady = $false
    for ($i = 0; $i -lt 50; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri "http://127.0.0.1:19000/health" -UseBasicParsing -TimeoutSec 1
            if ($resp.StatusCode -eq 200) { $workerReady = $true; break }
        } catch {
            Start-Sleep -Milliseconds 100
        }
    }
    if (-not $workerReady) { throw "worker failed health check; see results\worker.err" }

    $proxyProc = Start-Process -FilePath "$Root\bin\proxy.exe" `
        -ArgumentList "-listen 127.0.0.1:18080 -n 10 -base-port 19000 -policy uniform -d 2 -unit-ms $UnitMs" `
        -PassThru -NoNewWindow -RedirectStandardOutput "results\proxy.log" -RedirectStandardError "results\proxy.err"

    $proxyReady = $false
    for ($i = 0; $i -lt 50; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri "http://127.0.0.1:18080/health" -UseBasicParsing -TimeoutSec 1
            if ($resp.StatusCode -eq 200) { $proxyReady = $true; break }
        } catch {
            Start-Sleep -Milliseconds 100
        }
    }
    if (-not $proxyReady) { throw "proxy failed health check; see results\proxy.err" }

    Write-Host "Running UniformP2C 5x-skew sanity calibration (jobs=$Jobs, warmup=$Warmup, unit_ms=$UnitMs, seed=$Seed)..."
    & "$Root\bin\loadgen.exe" -proxy "http://127.0.0.1:18080" -worker-base-port 19000 -n 10 -jobs $Jobs -warmup $Warmup -lambda 6.08 -unit-ms $UnitMs -seed $Seed -dist exp -out-csv "results\sanity_uniform.csv"
}
finally {
    if ($proxyProc -and -not $proxyProc.HasExited) { Stop-Process -Id $proxyProc.Id -Force }
    if ($workerProc -and -not $workerProc.HasExited) { Stop-Process -Id $workerProc.Id -Force }
    Pop-Location
}
