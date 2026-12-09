param(
    [ValidateSet("all", "skew5x", "skew10x", "nonstationary", "pareto15", "mixed")]
    [string]$Scenario = "all",
    [int]$Seeds = 3,
    [int]$UnitMs = 20,
    [string]$OutDir = "results\bench"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Push-Location $Root

New-Item -ItemType Directory -Force -Path "bin", $OutDir | Out-Null

Write-Host "Building worker, proxy, and loadgen..."
go build -o "bin\worker.exe" ".\cmd\worker"
go build -o "bin\proxy.exe" ".\cmd\proxy"
go build -o "bin\loadgen.exe" ".\cmd\loadgen"

function Wait-Health {
    param([string]$Url, [string]$Label)
    for ($i = 0; $i -lt 50; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri $Url -UseBasicParsing -TimeoutSec 1
            if ($resp.StatusCode -eq 200) { return }
        } catch {
            Start-Sleep -Milliseconds 100
        }
    }
    throw "$Label failed health check at $Url"
}

function Invoke-L7Run {
    param(
        [string]$Scen,
        [string]$Label,
        [int]$Seed,
        [string]$Rates,
        [string]$Lambda,
        [int]$Jobs,
        [int]$Warmup,
        [string]$Dist,
        [string]$ParetoAlpha,
        [string]$Shifts,
        [string]$ProxyArgs
    )

    $csvPath = Join-Path $OutDir "${Scen}_${Label}_seed${Seed}.csv"
    $txtPath = Join-Path $OutDir "${Scen}_${Label}_seed${Seed}.txt"
    $workerProc = $null
    $proxyProc = $null

    try {
        $workerProc = Start-Process -FilePath "$Root\bin\worker.exe" `
            -ArgumentList "-n 10 -base-port 19000 -rates $Rates -unit-ms $UnitMs" `
            -PassThru -NoNewWindow -RedirectStandardOutput "results\worker_run.log" -RedirectStandardError "results\worker_run.err"
        Wait-Health -Url "http://127.0.0.1:19000/health" -Label "worker"

        $proxyProc = Start-Process -FilePath "$Root\bin\proxy.exe" `
            -ArgumentList "-listen 127.0.0.1:18080 -n 10 -base-port 19000 -d 2 -unit-ms $UnitMs -upstream-timeout 30s $ProxyArgs" `
            -PassThru -NoNewWindow -RedirectStandardOutput "results\proxy_run.log" -RedirectStandardError "results\proxy_run.err"
        Wait-Health -Url "http://127.0.0.1:18080/health" -Label "proxy"

        $lgArgs = @(
            "-proxy", "http://127.0.0.1:18080",
            "-worker-base-port", "19000",
            "-n", "10",
            "-jobs", "$Jobs",
            "-warmup", "$Warmup",
            "-lambda", "$Lambda",
            "-unit-ms", "$UnitMs",
            "-seed", "$Seed",
            "-dist", "$Dist",
            "-pareto-alpha", "$ParetoAlpha",
            "-client-timeout", "35s",
            "-out-csv", "$csvPath"
        )
        if ($Shifts -ne "") {
            $lgArgs += @("-shifts", $Shifts)
        }

        Write-Host ("[{0}] {1} seed={2} ..." -f $Scen, $Label, $Seed)
        $output = & "$Root\bin\loadgen.exe" @lgArgs
        if ($LASTEXITCODE -ne 0) {
            throw "loadgen exited with code $LASTEXITCODE"
        }
        $output | Out-File -FilePath $txtPath -Encoding utf8
        ($output | Select-String "sojourn_units|pacer_jitter_ms|proxy_conn_reuse") | ForEach-Object { Write-Host "  $_" }
    }
    finally {
        if ($proxyProc -and -not $proxyProc.HasExited) { Stop-Process -Id $proxyProc.Id -Force }
        if ($workerProc -and -not $workerProc.HasExited) { Stop-Process -Id $workerProc.Id -Force }
        Start-Sleep -Milliseconds 250
    }
}

$skewRates = "0.2,0.2,0.2,1,1,1,1,1,1,1"
$skew10Rates = "0.1,0.1,0.1,1,1,1,1,1,1,1"
$homoRates = "1,1,1,1,1,1,1,1,1,1"

try {
    if ($Scenario -eq "all" -or $Scenario -eq "skew5x") {
        $policies = @(
            @{ Label = "uniform";         Args = "-policy uniform" },
            @{ Label = "peakewma";        Args = "-policy peakewma" },
            @{ Label = "bgp2c_ducb_regB"; Args = "-policy bgp2c-ducb -regime B" },
            @{ Label = "bgp2c_swucb_regB";Args = "-policy bgp2c-swucb -regime B" },
            @{ Label = "bgp2c_ducb_regA"; Args = "-policy bgp2c-ducb -regime A" }
        )
        for ($s = 0; $s -lt $Seeds; $s++) {
            foreach ($p in $policies) {
                Invoke-L7Run -Scen "skew5x" -Label $p.Label -Seed $s -Rates $skewRates -Lambda "6.08" `
                    -Jobs 6000 -Warmup 1000 -Dist "exp" -ParetoAlpha "2.1" -Shifts "" -ProxyArgs $p.Args
            }
        }
    }

    if ($Scenario -eq "all" -or $Scenario -eq "skew10x") {
        $policies = @(
            @{ Label = "uniform";         Args = "-policy uniform" },
            @{ Label = "peakewma";        Args = "-policy peakewma" },
            @{ Label = "bgp2c_ducb_regB"; Args = "-policy bgp2c-ducb -regime B" }
        )
        for ($s = 0; $s -lt $Seeds; $s++) {
            foreach ($p in $policies) {
                Invoke-L7Run -Scen "skew10x" -Label $p.Label -Seed $s -Rates $skew10Rates -Lambda "5.84" `
                    -Jobs 6000 -Warmup 1000 -Dist "exp" -ParetoAlpha "2.1" -Shifts "" -ProxyArgs $p.Args
            }
        }
    }

    if ($Scenario -eq "all" -or $Scenario -eq "nonstationary") {
        $policies = @(
            @{ Label = "uniform";           Args = "-policy uniform" },
            @{ Label = "peakewma";          Args = "-policy peakewma" },
            @{ Label = "bgp2c_dpoint_regB"; Args = "-policy bgp2c-dpoint -regime B" },
            @{ Label = "bgp2c_ducb_regB";   Args = "-policy bgp2c-ducb -regime B" },
            @{ Label = "bgp2c_swucb_regB";  Args = "-policy bgp2c-swucb -regime B" }
        )
        $shifts = "350:0.2,0.2,0.2,1,1,1,1,1,1,1;850:1,1,1,1,1,1,1,1,1,1"
        for ($s = 0; $s -lt $Seeds; $s++) {
            foreach ($p in $policies) {
                Invoke-L7Run -Scen "nonstationary" -Label $p.Label -Seed $s -Rates $homoRates -Lambda "6.0" `
                    -Jobs 9000 -Warmup 600 -Dist "exp" -ParetoAlpha "2.1" -Shifts $shifts -ProxyArgs $p.Args
            }
        }
    }

    if ($Scenario -eq "all" -or $Scenario -eq "pareto15") {
        $policies = @(
            @{ Label = "uniform";          Args = "-policy uniform" },
            @{ Label = "peakewma";         Args = "-policy peakewma" },
            @{ Label = "bgp2c_ducb_regB";  Args = "-policy bgp2c-ducb -regime B" },
            @{ Label = "bgp2c_swucb_regB"; Args = "-policy bgp2c-swucb -regime B" }
        )
        for ($s = 0; $s -lt $Seeds; $s++) {
            foreach ($p in $policies) {
                Invoke-L7Run -Scen "pareto15" -Label $p.Label -Seed $s -Rates $skewRates -Lambda "6.08" `
                    -Jobs 6000 -Warmup 1000 -Dist "pareto" -ParetoAlpha "1.5" -Shifts "" -ProxyArgs $p.Args
            }
        }
    }

    if ($Scenario -eq "all" -or $Scenario -eq "mixed") {
        $policies = @(
            @{ Label = "uniform";           Args = "-policy uniform" },
            @{ Label = "peakewma";          Args = "-policy peakewma" },
            @{ Label = "bgp2c_ducb_global"; Args = "-policy bgp2c-ducb -regime B" },
            @{ Label = "bgp2c_ducb_route";  Args = "-policy bgp2c-ducb -regime B -route-aware" },
            @{ Label = "bgp2c_swucb_route"; Args = "-policy bgp2c-swucb -regime B -route-aware" }
        )
        for ($s = 0; $s -lt $Seeds; $s++) {
            foreach ($p in $policies) {
                Invoke-L7Run -Scen "mixed" -Label $p.Label -Seed $s -Rates $skewRates -Lambda "6.08" `
                    -Jobs 6000 -Warmup 1000 -Dist "mixed" -ParetoAlpha "2.1" -Shifts "" -ProxyArgs $p.Args
            }
        }
    }
}
finally {
    Pop-Location
}
