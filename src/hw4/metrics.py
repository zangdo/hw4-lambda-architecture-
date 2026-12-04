"""Thu thập số đo trong lúc chạy benchmark.

Mỗi lượt chạy ghi:
  * metrics/samples_<tag>.csv   - chuỗi thời gian: visible, backlog, throughput, CPU/RAM
  * metrics/freshness_<tag>.csv - freshness của từng sự kiện mẫu
  * metrics/batches_<tag>.csv   - từng lượt batch (thời gian, H, số dòng)
  * metrics/runs.csv            - bảng tổng hợp mỗi lượt (dùng để vẽ biểu đồ)
"""

from __future__ import annotations

import csv
import json
import statistics
import subprocess
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from . import config

UTC = timezone.utc
HOST_RUNS_COLUMNS = [
    "case", "mode", "rep", "rate", "duration_s", "warmup_s", "cores", "memory", "tag",
    "events_produced", "events_visible", "freshness_p50_ms", "freshness_p95_ms",
    "freshness_max_ms", "throughput_avg", "backlog_max", "cpu_avg_pct", "cpu_max_pct",
    "mem_avg_mb", "mem_max_mb", "batch_count", "batch_avg_s", "batch_max_s",
    "q1_latency_p95_ms", "q2_latency_p95_ms", "speed_rows", "speed_alive",
    "count_err", "sum_err", "note", "started_at",
]


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    k = (len(ordered) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def docker_stats(containers: list[str]) -> dict[str, dict]:
    """CPU%/RAM hiện tại của các container (một lần gọi docker stats)."""
    cmd = ["docker", "stats", "--no-stream", "--format", "{{json .}}"] + containers
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    except Exception:  # noqa: BLE001
        return {}
    out = {}
    for line in (p.stdout or "").splitlines():
        try:
            row = json.loads(line)
        except json.JSONDecodeError:
            continue
        name = row.get("Name", "")
        cpu = float(str(row.get("CPUPerc", "0%")).strip("%") or 0)
        mem_used = str(row.get("MemUsage", "0B / 0B")).split("/")[0].strip()
        out[name] = {"cpu_pct": cpu, "mem_mb": parse_size_mb(mem_used)}
    return out


def parse_size_mb(text: str) -> float:
    text = text.strip()
    units = {"B": 1 / 1024 / 1024, "KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "kB": 1 / 1000, "MB": 1, "GB": 1000}
    for unit in sorted(units, key=len, reverse=True):
        if text.endswith(unit):
            try:
                return float(text[: -len(unit)]) * units[unit]
            except ValueError:
                return 0.0
    return 0.0


@dataclass
class SamplerState:
    produced: int = 0
    visible: int = 0
    running: bool = True
    rows: list[dict] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def snapshot(self) -> tuple[int, int]:
        with self.lock:
            return self.produced, self.visible


class MetricsCollector:
    """Chạy các luồng lấy mẫu trong suốt một lượt benchmark."""

    def __init__(self, tag: str, containers: list[str] | None = None, interval: float = 1.0):
        self.tag = tag
        self.interval = interval
        self.containers = containers or ["hw4-spark", "hw4-postgres", "hw4-kafka"]
        self.state = SamplerState()
        self.samples_path = config.METRICS_DIR / f"samples_{tag}.csv"
        self.freshness_path = config.METRICS_DIR / f"freshness_{tag}.csv"
        self.batches_path = config.METRICS_DIR / f"batches_{tag}.csv"
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._t0 = time.monotonic()
        self._stats: dict[str, dict] = {}
        self._fresh_pending: dict[str, int] = {}
        self._fresh_detect: dict[str, float] = {}
        self._fresh_lock = threading.Lock()

    # --- luồng lấy mẫu ---------------------------------------------------
    def start(self) -> None:
        self.samples_path.parent.mkdir(parents=True, exist_ok=True)
        self._threads = [
            threading.Thread(target=self._sample_loop, name="metrics-sample", daemon=True),
            threading.Thread(target=self._docker_loop, name="metrics-docker", daemon=True),
        ]
        for t in self._threads:
            t.start()

    def stop(self) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=10)
        self._write_csv(self.samples_path, self.state.rows)

    def register_freshness_samples(self, pairs: dict[str, int]) -> None:
        """pairs: event_id -> seq của các sự kiện mẫu cần đo freshness."""
        with self._fresh_lock:
            self._fresh_pending.update(pairs)

    def start_freshness_poller(self, timeout_s: float) -> threading.Thread:
        t = threading.Thread(target=self._freshness_loop, args=(timeout_s,),
                             name="metrics-freshness", daemon=True)
        t.start()
        return t

    # --- vòng lặp --------------------------------------------------------
    def _connect(self):
        return psycopg.connect(config.PG_DSN, connect_timeout=5, autocommit=True)

    def _visible_count(self, conn) -> int | None:
        sql = """
        SELECT (SELECT COALESCE(sum(cnt), 0) FROM batch_agg)
             + (SELECT count(*) FROM speed_events
                WHERE seq > (SELECT h FROM system_state WHERE id))
        """
        try:
            return int(conn.execute(sql).fetchone()[0])
        except Exception:  # noqa: BLE001
            return None

    def _sample_loop(self) -> None:
        conn = None
        prev_t: float | None = None
        prev_visible: int | None = None
        while not self._stop.is_set():
            t = time.monotonic() - self._t0
            if conn is None:
                try:
                    conn = self._connect()
                except Exception:  # noqa: BLE001
                    self._stop.wait(1)
                    continue
            visible = self._visible_count(conn)
            if visible is None:  # kết nối hỏng -> mở lại
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = None
            produced, _ = self.state.snapshot()
            with self.state.lock:
                if visible is not None:
                    self.state.visible = visible
                row = {"t": round(t, 2), "produced": produced, "visible": visible,
                       "backlog": None if visible is None else produced - visible}
                if prev_t is not None and visible is not None and prev_visible is not None:
                    dt = t - prev_t
                    row["throughput"] = round((visible - prev_visible) / dt, 2) if dt > 0 else 0.0
                else:
                    row["throughput"] = None
                self.state.rows.append(row)
            if visible is not None:
                prev_t, prev_visible = t, visible
            self._stop.wait(self.interval)
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    def _docker_loop(self) -> None:
        try:
            import psutil  # native mode: không có docker stats
        except ImportError:  # pragma: no cover
            psutil = None
        while not self._stop.is_set():
            stats = docker_stats(self.containers)
            if not stats and psutil is not None:
                try:
                    stats = {"system": {"cpu_pct": psutil.cpu_percent(interval=None),
                                        "mem_mb": psutil.virtual_memory().used / (1024 * 1024)}}
                except Exception:  # noqa: BLE001
                    stats = {}
            with self.state.lock:
                for name, row in stats.items():
                    entry = self._stats.setdefault(name, {"cpu": [], "mem": []})
                    entry["cpu"].append(row["cpu_pct"])
                    entry["mem"].append(row["mem_mb"])
            self._stop.wait(max(2.0, self.interval))

    def _freshness_loop(self, timeout_s: float) -> None:
        deadline = time.monotonic() + timeout_s
        conn = None
        while self._fresh_pending and time.monotonic() < deadline and not self._stop.is_set():
            with self._fresh_lock:
                pending = dict(self._fresh_pending)
            if conn is None:
                try:
                    conn = self._connect()
                except Exception:  # noqa: BLE001
                    time.sleep(0.5)
                    continue
            try:
                h = int(conn.execute("SELECT h FROM system_state WHERE id").fetchone()[0])
                ids = [eid for eid, seq in pending.items() if seq > h]
                found: set[str] = set()
                if ids:
                    rows = conn.execute(
                        "SELECT event_id FROM speed_events WHERE event_id = ANY(%s)", (ids,)
                    ).fetchall()
                    found = {r[0] for r in rows}
            except Exception:  # noqa: BLE001
                try:
                    conn.close()
                except Exception:  # noqa: BLE001
                    pass
                conn = None
                time.sleep(0.2)
                continue
            now = time.time()
            with self._fresh_lock:
                for eid, seq in pending.items():
                    if seq <= h or eid in found:
                        self._fresh_detect.setdefault(eid, now)
                        self._fresh_pending.pop(eid, None)
            time.sleep(0.1)
        if conn is not None:
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass

    # --- kết quả ---------------------------------------------------------
    def freshness_records(self, produced_at: dict[str, str]) -> list[dict]:
        """Ghép thời điểm visible với produced_at để ra độ trễ đầu-cuối (ms)."""
        rows = []
        with self._fresh_lock:
            detect = dict(self._fresh_detect)
        for eid, ts in produced_at.items():
            if eid not in detect:
                continue
            p = datetime.fromisoformat(ts).timestamp()
            rows.append({"event_id": eid, "produced_at": ts,
                         "freshness_ms": round((detect[eid] - p) * 1000, 1)})
        self._write_csv(self.freshness_path, rows)
        return rows

    def resource_summary(self) -> dict:
        with self.state.lock:
            cpu = [v for entry in self._stats.values() for v in entry["cpu"]]
            mem = [v for entry in self._stats.values() for v in entry["mem"]]
        return {
            "cpu_avg_pct": round(statistics.fmean(cpu), 2) if cpu else None,
            "cpu_max_pct": round(max(cpu), 2) if cpu else None,
            "mem_avg_mb": round(statistics.fmean(mem), 1) if mem else None,
            "mem_max_mb": round(max(mem), 1) if mem else None,
        }

    def _write_csv(self, path: Path, rows: list[dict]) -> None:
        if not rows:
            return
        with path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
            writer.writeheader()
            writer.writerows(rows)


def append_run_row(row: dict) -> None:
    """Ghi một dòng vào metrics/runs.csv (tạo header nếu chưa có)."""
    path = config.METRICS_DIR / "runs.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    exists = path.exists()
    with path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=HOST_RUNS_COLUMNS)
        if not exists:
            writer.writeheader()
        writer.writerow({k: row.get(k) for k in HOST_RUNS_COLUMNS})


def read_runs() -> list[dict]:
    path = config.METRICS_DIR / "runs.csv"
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))
