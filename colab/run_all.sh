#!/usr/bin/env bash
# Chạy toàn bộ benchmark trên Colab (không Docker), lưu kết quả vào Google Drive.
# Dùng: nohup bash colab/run_all.sh > colab_run.out 2>&1 &
set -uo pipefail

cd "$(dirname "$0")/.." || exit 1
# shellcheck disable=SC1091
source colab/env.sh

# Đảm bảo jar JDBC nằm trên classpath của Spark (native, không có Docker mount)
cp -n spark/jars/*.jar "$SPARK_HOME/jars/" 2>/dev/null || true

mkdir -p data/logs metrics report
DRIVE=/content/drive/MyDrive/hw4_results
mkdir -p "$DRIVE" 2>/dev/null || true

# --- dọn số liệu của máy laptop (nếu có) để không trộn hai máy ---
if [ -f metrics/runs.csv ]; then
  mkdir -p metrics/old_laptop
  mv metrics/runs.csv metrics/samples_*.csv metrics/freshness_*.csv \
     metrics/batches_*.csv metrics/chart*.png metrics/old_laptop/ 2>/dev/null || true
fi

echo "=== [1/4] Chuẩn hoá dữ liệu TLC ==="
uv run hw4 collect || { echo "COLLECT_FAILED"; exit 1; }

# --- chọn suite (E5 cần >= 4 vCPU) ---
SUITES=(e1e2 e4 e3)
if [ "$(nproc)" -ge 4 ]; then
  SUITES+=(e5)
else
  echo "CẢNH BÁO: máy chỉ có $(nproc) vCPU (<4) -> bỏ qua E5."
  echo "Muốn chạy E5: đổi sang runtime High-RAM (8 vCPU) rồi: bash colab/run_all.sh e5"
fi
if [ "$#" -gt 0 ]; then SUITES=("$@"); fi

for suite in "${SUITES[@]}"; do
  reps=2
  [ "$suite" = "e3" ] && reps=1
  echo "RUNNING $suite reps=$reps $(date -Iseconds)" | tee data/logs/bench_status.txt
  uv run python -m hw4.bench --suite "$suite" --reps "$reps" 2>&1 | tee -a data/logs/colab_run.log
  code=${PIPESTATUS[0]}
  echo "DONE $suite exit=$code $(date -Iseconds)" | tee data/logs/bench_status.txt
  # sao lưu sang Drive sau mỗi suite
  cp -r metrics/* "$DRIVE"/ 2>/dev/null || true
  cp -r data/runs "$DRIVE"/ 2>/dev/null || true
done

echo "=== [2/4] Biểu đồ ==="
uv run hw4 charts | tee -a data/logs/colab_run.log

echo "=== [3/4] Báo cáo PDF ==="
uv run hw4 report | tee -a data/logs/colab_run.log

echo "=== [4/4] Đồng bộ kết quả lên Drive ==="
cp -r metrics/* "$DRIVE"/ 2>/dev/null || true
cp -r report "$DRIVE"/ 2>/dev/null || true
cp -r data/logs "$DRIVE"/ 2>/dev/null || true
cp -r data/runs "$DRIVE"/ 2>/dev/null || true
echo "CHAIN_DONE $(date -Iseconds)" | tee "$DRIVE/chain_status.txt"
echo "Kết quả: $DRIVE"
