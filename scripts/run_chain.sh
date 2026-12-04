#!/usr/bin/env bash
# Chạy benchmark trên Linux/cloud: E1 E2 E4 E3 E5, có retry + tự chờ Docker.
# Dùng: bash scripts/run_chain.sh            (toàn bộ, ~1.5 giờ)
#       bash scripts/run_chain.sh e4 e3      (chỉ một số suite)
set -u

cd "$(dirname "$0")/.." || exit 1
mkdir -p data/logs metrics

if [ "$#" -gt 0 ]; then
  SUITES=("$@")
else
  SUITES=(e1e2 e4 e3 e5)
fi

wait_docker() {
  for _ in $(seq 1 60); do
    if docker info --format '{{.ServerVersion}}' >/dev/null 2>&1; then
      docker compose up -d >/dev/null 2>&1
      return 0
    fi
    sleep 5
  done
  return 1
}

run_suite() {
  local suite="$1"
  local reps=2
  [ "$suite" = "e3" ] && reps=1
  local log="data/logs/bench_${suite}_$(date +%Y%m%d_%H%M%S).log"
  echo "RUNNING $suite reps=$reps $(date -Iseconds)" | tee data/logs/bench_status.txt
  uv run python -m hw4.bench --suite "$suite" --reps "$reps" >"$log" 2>&1
  local code=$?
  echo "DONE $suite exit=$code log=$log" | tee data/logs/bench_status.txt
  return $code
}

for suite in "${SUITES[@]}"; do
  ok=0
  for attempt in 1 2 3; do
    if ! wait_docker; then
      echo "CHAIN: docker chưa sẵn sàng (attempt $attempt)" | tee -a data/logs/chain_log.txt
      sleep 60
      continue
    fi
    echo "CHAIN: $suite attempt=$attempt $(date -Iseconds)" | tee -a data/logs/chain_log.txt
    if run_suite "$suite"; then ok=1; break; fi
    sleep 30
  done
  [ "$ok" -eq 0 ] && echo "CHAIN_FAILED: $suite" | tee -a data/logs/chain_log.txt
done

echo "CHAIN_DONE $(date -Iseconds)" | tee data/logs/chain_status.txt
