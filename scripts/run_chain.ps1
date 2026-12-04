# Chạy lần lượt các suite E4 -> E3 -> E5, tự bật lại Docker và thử lại khi lỗi.
# Dùng: powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_chain.ps1
$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$logDir = Join-Path $root 'data\logs'

function Enable-Docker {
    for ($i = 0; $i -lt 60; $i++) {
        $v = docker info --format '{{.ServerVersion}}' 2>$null
        if ($v) {
            docker compose up -d | Out-Null
            return $true
        }
        if ($i -eq 2) {
            Start-Process 'C:\Users\ADMIN\AppData\Local\Programs\DockerDesktop\Docker Desktop.exe' -ErrorAction SilentlyContinue
        }
        Start-Sleep -Seconds 10
    }
    return $false
}

$jobs = @(
    @('--suite', 'e4', '--reps', '2'),
    @('--suite', 'e3', '--reps', '1'),
    @('--suite', 'e5', '--reps', '2')
)

foreach ($job in $jobs) {
    $ok = $false
    for ($attempt = 1; $attempt -le 3 -and -not $ok; $attempt++) {
        if (-not (Enable-Docker)) { Start-Sleep -Seconds 60; continue }
        "CHAIN: $($job -join ' ') attempt=$attempt" | Add-Content -Encoding UTF8 (Join-Path $logDir 'chain_log.txt')
        & powershell.exe -NoProfile -ExecutionPolicy Bypass -File (Join-Path $root 'scripts\run_bench.ps1') @job
        $ok = ($LASTEXITCODE -eq 0)
        if (-not $ok) { Start-Sleep -Seconds 30 }
    }
    if (-not $ok) {
        "CHAIN_FAILED: $($job -join ' ')" | Add-Content -Encoding UTF8 (Join-Path $logDir 'chain_log.txt')
    }
}

'CHAIN_DONE' | Set-Content -Encoding UTF8 (Join-Path $logDir 'chain_status.txt')
