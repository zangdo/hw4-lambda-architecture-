"""Điều phối benchmark E1-E5: chạy một lượt (A/B), đo, kiểm chứng và ghi metrics/.

Ví dụ:
    uv run python -m hw4.bench --case E1 --mode lambda --reps 2
    uv run python -m hw4.bench --suite e1e2
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from . import config, consumer, metrics, producer, serving, sparkctl

UTC = timezone.utc
KAFKA_CONTAINER = "hw4-kafka"
KAFKA_BIN = "/opt/kafka/bin/kafka-topics.sh"


def _kafka_tools() -> list[str]:
    """Lệnh kafka-topics: trong Docker dùng docker exec, native dùng binary trên PATH."""
    if sparkctl.NATIVE:
        exe = shutil.which("kafka-topics.sh") or os.path.join(
            os.environ.get("KAFKA_HOME", os.path.expanduser("~/kafka")), "bin", "kafka-topics.sh")
        return [exe, "--bootstrap-server", config.KAFKA_BOOTSTRAP]
    return ["docker", "exec", KAFKA_CONTAINER, KAFKA_BIN,
            "--bootstrap-server", "localhost:9092"]


# ---------------------------------------------------------------------------
# Dọn trạng thái giữa các lượt
# ---------------------------------------------------------------------------
def recreate_topic() -> None:
    """Xoá rồi tạo lại topic; phải chờ topic biến mất hẳn để tránh giữ dữ liệu lượt trước."""
    base = _kafka_tools()
    subprocess.run(base + ["--delete", "--topic", config.TOPIC], capture_output=True, timeout=120)

    deadline = time.time() + 60
    while time.time() < deadline:
        out = subprocess.run(base + ["--list"], capture_output=True, text=True, timeout=60)
        if config.TOPIC not in (out.stdout or "").split():
            break
        time.sleep(0.5)

    for _ in range(10):
        res = subprocess.run(base + ["--create", "--topic", config.TOPIC, "--partitions", "1",
                                     "--replication-factor", "1"], capture_output=True, timeout=120)
        if res.returncode == 0:
            return
        time.sleep(1)
    raise RuntimeError(f"Không tạo lại được topic {config.TOPIC}: "
                       f"{(res.stderr or b'').decode(errors='replace')[:300]}")


def clear_dir(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path, ignore_errors=True)
    path.mkdir(parents=True, exist_ok=True)


def ensure_services(timeout: float = 300) -> None:
    """Kiểm tra hạ tầng; dừng ngay với lỗi rõ ràng nếu môi trường hỏng."""
    if sparkctl.NATIVE:
        serving.wait_ready(timeout=120)
        out = subprocess.run(_kafka_tools() + ["--list"], capture_output=True, text=True, timeout=60)
        if out.returncode != 0:
            raise RuntimeError(f"Kafka không phản hồi tại {config.KAFKA_BOOTSTRAP}: "
                               f"{(out.stderr or '').strip()[:200]}")
        return

    probe = subprocess.run(["docker", "info", "--format", "{{.ServerVersion}}"],
                           capture_output=True, text=True, timeout=60)
    if probe.returncode != 0 or not probe.stdout.strip():
        raise RuntimeError("Docker daemon không chạy. Bật Docker Desktop rồi chạy lại. "
                           f"Chi tiết: {(probe.stderr or '').strip()[:200]}")
    up = subprocess.run(["docker", "compose", "up", "-d"], capture_output=True, text=True,
                        timeout=timeout, cwd=str(config.ROOT))
    if up.returncode != 0:
        raise RuntimeError(f"docker compose up -d thất bại: {(up.stderr or up.stdout).strip()[:400]}")


def reset_state() -> None:
    # dọn job còn sót từ lượt trước (nếu lượt trước bị dừng giữa chừng)
    try:
        sparkctl.stop_speed(timeout=20)
    except Exception:  # noqa: BLE001
        pass
    serving.reset()
    clear_dir(config.RAW_DIR)
    clear_dir(config.CHECKPOINT_DIR)
    recreate_topic()


# ---------------------------------------------------------------------------
# Chuẩn bị danh sách sự kiện sẽ phát (để chọn mẫu freshness)
# ---------------------------------------------------------------------------
def planned_events(limit: int) -> list[dict]:
    table = pq.read_table(config.EVENTS_PATH, columns=["event_id", "seq"])
    rows = table.to_pylist()[:limit]
    return rows


def _speed_input_rows(tag: str) -> int:
    """Số dòng speed layer đã xử lý (từ progress JSONL) - dùng để phát hiện lượt hỏng.

    Không đếm speed_events trong DB vì batch cuối đã prune các seq <= H.
    """
    path = config.LOG_DIR / f"speed_progress_{tag}.jsonl"
    if not path.exists():
        return 0
    total = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            total += int(json.loads(line).get("num_input_rows", 0))
        except (json.JSONDecodeError, TypeError, ValueError):
            continue
    return total


def pick_freshness_samples(rows: list[dict], n: int = 50) -> dict[str, int]:
    if not rows:
        return {}
    step = max(1, len(rows) // n)
    picked = rows[::step][:n]
    return {r["event_id"]: r["seq"] for r in picked}


# ---------------------------------------------------------------------------
# Một lượt chạy
# ---------------------------------------------------------------------------
@dataclass
class RunSpec:
    case: str
    mode: str                    # "batch" | "lambda"
    rate: float = 20.0
    duration: float = 120.0
    schedule: str | None = None
    cores: int = 2
    memory: str = "2g"
    rep: int = 1
    batch_every: float = 30.0
    warmup_s: float = 20.0
    improve: bool = False
    note: str = ""
    tag: str = ""

    def __post_init__(self):
        if not self.tag:
            stamp = datetime.now(UTC).strftime("%H%M%S")
            self.tag = f"{self.case}_{self.mode}_r{self.rep}_{stamp}"

    @property
    def planned_count(self) -> int:
        if self.schedule:
            total = 0.0
            for part in self.schedule.split(","):
                r, s = part.split(":")
                total += float(r) * float(s)
            return int(total)
        return int(self.rate * self.duration)


def _improvement_env(spec: RunSpec) -> dict[str, str]:
    """Spark conf bổ sung của cải tiến E4 (hiện chỉ đổi script speed layer)."""
    return {}


def run_once(spec: RunSpec) -> dict:
    print(f"\n=== {spec.case} | {spec.mode} | rep {spec.rep} | {spec.tag} ===", flush=True)
    ensure_services()
    reset_state()

    planned = planned_events(spec.planned_count)
    samples = pick_freshness_samples(planned)

    collector = metrics.MetricsCollector(spec.tag)
    collector.register_freshness_samples(samples)

    consumer_result: dict = {}
    consumer_done = threading.Event()

    def run_consumer():
        try:
            consumer_result.update(consumer.run(tag=spec.tag, max_records=2000, flush_seconds=1.0,
                                                idle_timeout=25.0, group=f"hw4-{spec.tag}"))
        except Exception as exc:  # noqa: BLE001
            consumer_result["error"] = str(exc)
        finally:
            consumer_done.set()

    consumer_thread = threading.Thread(target=run_consumer, name="consumer", daemon=True)
    consumer_thread.start()

    speed_info = None
    extra_conf = _improvement_env(spec)
    if spec.mode == "lambda":
        speed_info = sparkctl.start_speed(tag=spec.tag, cores=spec.cores, memory=spec.memory,
                                          trigger="1 second",
                                          mode="fast" if spec.improve else "baseline")
        time.sleep(6)  # để Spark khởi động xong trước khi có dữ liệu

    batches: list[dict] = []
    stop_batch = threading.Event()

    def batch_loop():
        while True:
            t0 = time.time()
            res = sparkctl.batch(cores=spec.cores, memory=spec.memory, extra_conf=extra_conf)
            parsed = sparkctl.parse_json_line(res["out"]) or {}
            batches.append({
                "tag": spec.tag,
                "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
                "elapsed_s": round(time.time() - t0, 2),
                "h": parsed.get("h"),
                "rows": parsed.get("rows"),
                "duration_ms": parsed.get("duration_ms"),
                "status": parsed.get("status", "error"),
                "exit_code": res["code"],
            })
            if stop_batch.wait(max(1.0, spec.batch_every - (time.time() - t0))):
                break

    batch_thread = threading.Thread(target=batch_loop, name="batch", daemon=True)
    batch_thread.start()

    collector.start()
    freshness_thread = collector.start_freshness_poller(timeout_s=spec.duration + 300)

    started_at = datetime.now(UTC)
    t0 = time.monotonic()

    def on_progress(n: int) -> None:
        with collector.state.lock:
            collector.state.produced = n

    replay_result = producer.replay(
        rate=spec.rate, duration=spec.duration, schedule=spec.schedule,
        limit=spec.planned_count, tag=spec.tag, on_progress=on_progress,
    )
    load_elapsed = time.monotonic() - t0

    # --- drain: chờ consumer ghi hết, batch cuối bao phủ toàn bộ -------------
    time.sleep(5)
    stop_batch.set()
    batch_thread.join(timeout=spec.batch_every + 180)
    # batch cuối sau khi consumer đã publish hết
    if not consumer_done.wait(timeout=60):
        print("[bench] consumer chưa dừng, tiếp tục", flush=True)
    final_batch = sparkctl.batch(cores=spec.cores, memory=spec.memory, extra_conf=extra_conf)
    batches.append({
        "tag": spec.tag,
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "elapsed_s": final_batch["elapsed_s"],
        "h": (sparkctl.parse_json_line(final_batch["out"]) or {}).get("h"),
        "rows": (sparkctl.parse_json_line(final_batch["out"]) or {}).get("rows"),
        "status": (sparkctl.parse_json_line(final_batch["out"]) or {}).get("status", "error"),
        "exit_code": final_batch["code"],
    })

    # chờ serving bắt kịp
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        produced, visible = collector.state.snapshot()
        if visible >= produced and produced > 0:
            break
        time.sleep(1)

    freshness_thread.join(timeout=spec.duration + 60)
    speed_alive = None
    if spec.mode == "lambda":
        speed_alive = sparkctl.speed_running()
        sparkctl.stop_speed()
    collector.stop()
    speed_rows = _speed_input_rows(spec.tag) if spec.mode == "lambda" else None

    # --- đối chiếu ground truth ---------------------------------------------
    producer_log = config.LOG_DIR / f"producer_{spec.tag}.jsonl"
    produced_rows = [json.loads(line) for line in producer_log.read_text(encoding="utf-8").splitlines()]
    produced_ids = [r["event_id"] for r in produced_rows]
    produced_at = {r["event_id"]: r["produced_at"] for r in produced_rows}

    gt_table = pq.read_table(config.EVENTS_PATH, columns=["event_id", "category", "amount_cents"])
    gt = gt_table.to_pylist()
    gt_rows = [r for r in gt if r["event_id"] in set(produced_ids)]
    gt_by_cat: dict[str, list[int]] = {}
    for r in gt_rows:
        entry = gt_by_cat.setdefault(r["category"], [0, 0])
        entry[0] += 1
        entry[1] += int(r["amount_cents"])

    q1 = {row["category"]: row for row in serving.query("q1")}
    count_err = sum(abs(q1.get(c, {}).get("cnt", 0) - v[0]) for c, v in gt_by_cat.items())
    count_err += sum(abs(row["cnt"]) for c, row in q1.items() if c not in gt_by_cat)
    sum_err = sum(abs(q1.get(c, {}).get("sum_cents", 0) - v[1]) for c, v in gt_by_cat.items())

    # --- latency Q1/Q2 ------------------------------------------------------
    import psycopg

    def latency_p95(sql: str, n: int = 20) -> float:
        times = []
        with psycopg.connect(config.PG_DSN, autocommit=True) as conn:
            for _ in range(n):
                t = time.perf_counter()
                conn.execute(sql).fetchall()
                times.append((time.perf_counter() - t) * 1000)
        return round(metrics.percentile(times, 95) or 0, 2)

    q1_p95 = latency_p95("SELECT * FROM serving_q1")
    q2_p95 = latency_p95("SELECT * FROM serving_q2")

    freshness_rows = collector.freshness_records(produced_at)
    # Warm-up: bỏ N giây đầu khi tính freshness/throughput (đề cho phép với E1/E2).
    warm_cut = (started_at.timestamp() + spec.warmup_s) if spec.warmup_s else 0.0
    fvals = [r["freshness_ms"] for r in freshness_rows
             if datetime.fromisoformat(r["produced_at"]).timestamp() >= warm_cut]
    res = collector.resource_summary()

    samples = collector.state.rows
    steady = [row for row in samples
              if spec.warmup_s <= row["t"] <= load_elapsed and row.get("visible") is not None]
    backlog_vals = [row["backlog"] for row in samples if row.get("backlog") is not None]

    # Throughput = (visible cuối - visible đầu) / khoảng thời gian, trên đoạn ổn định
    if len(steady) >= 2 and steady[-1]["t"] > steady[0]["t"]:
        throughput = round((steady[-1]["visible"] - steady[0]["visible"]) / (steady[-1]["t"] - steady[0]["t"]), 2)
    else:
        throughput = None

    summary = {
        "case": spec.case,
        "mode": spec.mode,
        "rep": spec.rep,
        "rate": spec.rate if not spec.schedule else "burst:" + spec.schedule,
        "duration_s": round(load_elapsed, 1),
        "warmup_s": spec.warmup_s,
        "cores": spec.cores,
        "memory": spec.memory,
        "tag": spec.tag,
        "events_produced": replay_result["sent"],
        "events_visible": collector.state.snapshot()[1],
        "freshness_p50_ms": metrics.percentile(fvals, 50),
        "freshness_p95_ms": metrics.percentile(fvals, 95),
        "freshness_max_ms": max(fvals) if fvals else None,
        "throughput_avg": throughput,
        "backlog_max": max(backlog_vals) if backlog_vals else None,
        "cpu_avg_pct": res["cpu_avg_pct"],
        "cpu_max_pct": res["cpu_max_pct"],
        "mem_avg_mb": res["mem_avg_mb"],
        "mem_max_mb": res["mem_max_mb"],
        "batch_count": len([b for b in batches if b["status"] == "ok"]),
        "batch_avg_s": round(sum(b["elapsed_s"] for b in batches) / len(batches), 2) if batches else None,
        "batch_max_s": max((b["elapsed_s"] for b in batches), default=None),
        "q1_latency_p95_ms": q1_p95,
        "q2_latency_p95_ms": q2_p95,
        "speed_rows": speed_rows,
        "speed_alive": speed_alive,
        "count_err": count_err,
        "sum_err": sum_err,
        "note": spec.note,
        "started_at": started_at.isoformat(timespec="seconds"),
    }

    if spec.mode == "lambda" and (speed_alive is False or speed_rows == 0):
        warning = "CẢNH BÁO: speed layer không chạy/không ghi dòng nào -> số liệu lượt này KHÔNG hợp lệ"
        summary["note"] = (spec.note + " | " + warning).strip(" |")
        print("\n" + "!" * 78 + f"\n{warning}\n" + "!" * 78 + "\n", flush=True)

    metrics.append_run_row(summary)
    _write_csv(collector.batches_path, batches)
    (config.RUNS_DIR / f"run_{spec.tag}.json").write_text(
        json.dumps({"summary": summary,
                    "consumer": consumer_result,
                    "speed": speed_info,
                    "batches": batches,
                    "producer": replay_result,
                    "samples_count": len(samples),
                    "throughput_all_avg": throughput},
                   ensure_ascii=False, indent=2), encoding="utf-8")

    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
    return summary


def _write_csv(path: Path, rows: list[dict]) -> None:
    if not rows:
        return
    import csv

    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)


def run_spec_safe(spec: RunSpec, attempts: int = 2) -> dict | None:
    """Chạy một lượt, tự thử lại nếu lỗi hạ tầng (Docker/Kafka chập chờn)."""
    for i in range(1, attempts + 1):
        try:
            return run_once(spec)
        except Exception as exc:  # noqa: BLE001
            print(f"[bench] lượt {spec.tag} lỗi (lần {i}/{attempts}): {exc}", flush=True)
            if i < attempts:
                time.sleep(20)
    print(f"[bench] BỎ QUA lượt {spec.tag} sau {attempts} lần thử", flush=True)
    return None


# ---------------------------------------------------------------------------
# Suites
# ---------------------------------------------------------------------------
def suite_e1e2(reps: int = 2) -> list[dict]:
    out = []
    for case, rate in (("E1", 20.0), ("E2", 100.0)):
        for mode in ("batch", "lambda"):
            for rep in range(1, reps + 1):
                res = run_spec_safe(RunSpec(case=case, mode=mode, rate=rate, duration=120.0, rep=rep))
                if res:
                    out.append(res)
    return out


def suite_e3(reps: int = 1) -> list[dict]:
    schedule = "20:40,150:40,20:40"
    out = []
    for r in range(1, reps + 1):
        res = run_spec_safe(RunSpec(case="E3", mode="lambda", schedule=schedule, duration=120.0,
                                    note="burst 20->150->20 (40s mỗi pha)", rep=r))
        if res:
            out.append(res)
    return out


def suite_e4(reps: int = 2) -> list[dict]:
    out = []
    for r in range(1, reps + 1):
        res = run_spec_safe(RunSpec(case="E4", mode="lambda", rate=100.0, duration=120.0,
                                    improve=True, note="sau cải tiến", rep=r))
        if res:
            out.append(res)
    return out


def suite_e5(reps: int = 2) -> list[dict]:
    """E5 đo trên Lambda **sau** cải tiến E4 (baseline nghẽn ở 100 ev/s nên C1/C2
    sẽ cho cùng một kết quả nghẽn, không đo được speedup)."""
    out = []
    for rep in range(1, reps + 1):
        for cores, memory, label in ((2, "2g", "C1: 2 cores / 2GB (speed layer sau E4)"),
                                     (4, "4g", "C2: 4 cores / 4GB (speed layer sau E4)")):
            res = run_spec_safe(RunSpec(case="E5", mode="lambda", rate=100.0, duration=120.0,
                                        cores=cores, memory=memory, improve=True,
                                        note=label, rep=rep))
            if res:
                out.append(res)
    return out


def recompute_throughput() -> int:
    """Tính lại throughput_avg cho các lượt đã chạy, chỉ dùng đoạn tải [warmup, duration]."""
    runs = metrics.read_runs()
    if not runs:
        print("Chưa có metrics/runs.csv")
        return 1
    updated = 0
    for row in runs:
        path = config.METRICS_DIR / f"samples_{row['tag']}.csv"
        if not path.exists():
            continue
        warmup = float(row.get("warmup_s") or 0)
        duration = float(row.get("duration_s") or 0)
        samples = []
        for line in path.read_text(encoding="utf-8").splitlines()[1:]:
            parts = line.split(",")
            if len(parts) < 4 or not parts[3]:
                continue
            try:
                samples.append((float(parts[0]), int(float(parts[2])), int(float(parts[3]))))
            except ValueError:
                continue
        window = [(t, v) for t, v, _ in samples if warmup <= t <= duration]
        if len(window) >= 2 and window[-1][0] > window[0][0]:
            tp = (window[-1][1] - window[0][1]) / (window[-1][0] - window[0][0])
            new = f"{tp:.2f}"
            if row.get("throughput_avg") != new:
                row["throughput_avg"] = new
                updated += 1
    _write_csv(config.METRICS_DIR / "runs.csv", runs)
    print(f"đã cập nhật throughput cho {updated} lượt")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="hw4.bench")
    parser.add_argument("--case", default="E1")
    parser.add_argument("--mode", default="lambda", choices=["batch", "lambda"])
    parser.add_argument("--rate", type=float, default=20.0)
    parser.add_argument("--duration", type=float, default=120.0)
    parser.add_argument("--schedule", default=None)
    parser.add_argument("--cores", type=int, default=2)
    parser.add_argument("--memory", default="2g")
    parser.add_argument("--reps", type=int, default=1)
    parser.add_argument("--warmup", type=float, default=20.0)
    parser.add_argument("--improve", action="store_true")
    parser.add_argument("--note", default="")
    parser.add_argument("--suite", default=None, choices=["e1e2", "e3", "e4", "e5"])
    parser.add_argument("--recompute", action="store_true", help="chỉ tính lại throughput từ samples CSV")
    args = parser.parse_args(argv)

    if args.recompute:
        return recompute_throughput()

    sparkctl.fetch_jars()
    if args.suite == "e1e2":
        suite_e1e2(args.reps)
    elif args.suite == "e3":
        suite_e3(args.reps)
    elif args.suite == "e4":
        suite_e4(args.reps)
    elif args.suite == "e5":
        suite_e5(args.reps)
    else:
        for rep in range(1, args.reps + 1):
            run_spec_safe(RunSpec(case=args.case, mode=args.mode, rate=args.rate,
                                  duration=args.duration, schedule=args.schedule, cores=args.cores,
                                  memory=args.memory, warmup_s=args.warmup,
                                  improve=args.improve, note=args.note, rep=rep))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
