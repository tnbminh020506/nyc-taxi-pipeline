$ErrorActionPreference = "Continue"

$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot

try {
    $ts = Get-Date -Format "yyyyMMdd-HHmmss"
    $logFile = "output\overnight-$ts.log"
    New-Item -ItemType Directory -Force -Path "output" | Out-Null

    $results = @()
    function Run-Step($name, [scriptblock]$cmd) {
        $start = Get-Date
        $header = "================ [$name] START ($($start.ToString('HH:mm:ss'))) ================"
        Write-Host "`n$header" -ForegroundColor Cyan
        $header | Add-Content -Path $logFile
        & $cmd 2>&1 | Tee-Object -FilePath $logFile -Append
        $code = $LASTEXITCODE
        $mins = [math]::Round(((Get-Date) - $start).TotalMinutes, 1)
        $status = if ($code -eq 0) { "PASS" } else { "FAIL (exit $code)" }
        $script:results += [pscustomobject]@{ Step = $name; Status = $status; Minutes = $mins }
        $footer = "================ [$name] $status (${mins}m) ================"
        Write-Host $footer -ForegroundColor $(if ($code -eq 0) { "Green" } else { "Red" })
        $footer | Add-Content -Path $logFile
    }

    # 0. Khởi động hạ tầng nền
    Run-Step "docker-up" { docker compose up -d }

    # 1. Chạy toàn bộ 9 workload Benchmark (7 fixture + 2 HDFS TLC thật)
    $workloads = @("W1", "W2", "W3", "W4", "W5", "W6", "multiday", "tlc-15m", "tlc-90m")
    foreach ($w in $workloads) {
        Run-Step "benchmark-$w" { .\.venv\Scripts\python.exe benchmark/run.py --workload $w }
    }

    # 2. Chạy E2E dữ liệu TLC thật (2 giờ nghiệp vụ / 8 cửa sổ) & xuất báo cáo
    Run-Step "e2e-tlc" { docker compose run --rm e2e }
    Run-Step "e2e-report" { docker compose run --rm report }
    Run-Step "e2e-reconcile" { docker compose run --rm report reconcile }
    Run-Step "e2e-performance" { docker compose run --rm report performance }

    # Tổng kết
    Write-Host "`n================ OVERNIGHT SUMMARY ================" -ForegroundColor Yellow
    "`n================ OVERNIGHT SUMMARY ================" | Add-Content -Path $logFile
    $results | Format-Table -AutoSize | Out-String | Tee-Object -FilePath $logFile -Append
    Write-Host "Log chi tiết: $repoRoot\$logFile"
    Write-Host "Kết quả benchmark: $repoRoot\benchmark\results\"
}
finally {
    Pop-Location
}
