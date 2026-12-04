# Chạy benchmark ở chế độ tách rời (không phụ thuộc shell của agent).
# Dùng: powershell -NoProfile -ExecutionPolicy Bypass -File scripts\run_bench.ps1 --suite e1e2 --reps 2
param([Parameter(ValueFromRemainingArguments = $true)][string[]]$BenchArgs)

$ErrorActionPreference = 'Continue'
$env:PYTHONUTF8 = '1'
$env:PYTHONIOENCODING = 'utf-8'
try { [Console]::OutputEncoding = [Text.Encoding]::UTF8 } catch {}

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$stamp = Get-Date -Format 'yyyyMMdd_HHmmss'
$label = ($BenchArgs -join '_') -replace '[^\w\-]', ''
$log = Join-Path $root "data\logs\bench_${label}_$stamp.log"
$status = Join-Path $root "data\logs\bench_status.txt"

"RUNNING $stamp $($BenchArgs -join ' ')" | Set-Content -Encoding UTF8 $status
& uv run python -m hw4.bench @BenchArgs *> $log
$code = $LASTEXITCODE
"DONE $stamp exit=$code log=$log" | Set-Content -Encoding UTF8 $status
exit $code
