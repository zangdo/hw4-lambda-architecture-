"""Serving layer (PostgreSQL): schema, truy vấn Q1/Q2 và kiểm tra nhất quán."""

from __future__ import annotations

import time
from pathlib import Path

import psycopg

from . import config

SCHEMA_SQL = config.ROOT / "sql" / "01_schema.sql"

DROP_SQL = """
DROP VIEW IF EXISTS serving_q2;
DROP VIEW IF EXISTS serving_q1;
DROP TABLE IF EXISTS batch_agg;
DROP TABLE IF EXISTS speed_events;
DROP TABLE IF EXISTS speed_agg;
DROP TABLE IF EXISTS system_state;
DROP TABLE IF EXISTS batch_runs;
"""


def connect(dsn: str | None = None, autocommit: bool = True) -> psycopg.Connection:
    return psycopg.connect(dsn or config.PG_DSN, autocommit=autocommit,
                           connect_timeout=10, application_name="hw4")


def wait_ready(timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with connect() as conn:
                conn.execute("SELECT 1")
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(1)
    raise RuntimeError(f"PostgreSQL chưa sẵn sàng sau {timeout}s: {last}")


def init_schema(sql_path: Path | None = None) -> None:
    sql = (sql_path or SCHEMA_SQL).read_text(encoding="utf-8")
    with connect() as conn:
        conn.execute(sql)


def reset(sql_path: Path | None = None) -> None:
    """Xoá sạch dữ liệu + tạo lại schema (dùng giữa các lượt benchmark)."""
    with connect() as conn:
        conn.execute(DROP_SQL)
    init_schema(sql_path)


def query(which: str = "q1") -> list[dict]:
    stmt = "SELECT * FROM serving_q1 ORDER BY category" if which == "q1" else "SELECT * FROM serving_q2"
    with connect() as conn:
        cur = conn.execute(stmt)
        cols = [d.name for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def current_h() -> int:
    with connect() as conn:
        row = conn.execute("SELECT h FROM system_state WHERE id").fetchone()
    return int(row[0]) if row else 0


def event_visible(event_id: str, seq: int) -> bool:
    """Truy vấn kiểm chứng: sự kiện đã được phản ánh trong serving chưa.

    Sự kiện hiển thị khi (a) nó đã nằm trong speed layer, hoặc (b) batch đã
    bao phủ mốc seq của nó (H >= seq).
    """
    with connect() as conn:
        row = conn.execute(
            """
            SELECT EXISTS (SELECT 1 FROM speed_events WHERE event_id = %s)
                OR (SELECT h FROM system_state WHERE id) >= %s
            """,
            (event_id, seq),
        ).fetchone()
    return bool(row[0]) if row else False


def verify() -> dict:
    """Kiểm tra nhất quán nội bộ giữa hai nhánh serving."""
    with connect() as conn:
        h = conn.execute("SELECT h FROM system_state WHERE id").fetchone()[0]
        n_speed = conn.execute("SELECT count(*) FROM speed_events").fetchone()[0]
        n_future = conn.execute("SELECT count(*) FROM speed_events WHERE seq > %s", (h,)).fetchone()[0]
        n_stale = conn.execute("SELECT count(*) FROM speed_events WHERE seq <= %s", (h,)).fetchone()[0]
        q2 = conn.execute("SELECT cnt, sum_cents FROM serving_q2").fetchone()
        q1_rows = conn.execute("SELECT count(*) FROM serving_q1").fetchone()[0]
        batch_rows = conn.execute("SELECT count(*) FROM batch_agg").fetchone()[0]
        sum_q1 = conn.execute("SELECT COALESCE(sum(cnt),0), COALESCE(sum(sum_cents),0) FROM serving_q1").fetchone()
        dupes = conn.execute("""
            SELECT count(*) FROM (
                SELECT category FROM serving_q1 GROUP BY category HAVING count(*) > 1
            ) t
        """).fetchone()[0]
    return {
        "h": int(h),
        "speed_events_rows": int(n_speed),
        "speed_events_seq_gt_h": int(n_future),
        "speed_events_stale": int(n_stale),
        "batch_categories": int(batch_rows),
        "q1_categories": int(q1_rows),
        "q1_duplicate_categories": int(dupes),
        "q2": {"cnt": int(q2[0]), "sum_cents": int(q2[1])},
        "q1_sums": {"cnt": int(sum_q1[0]), "sum_cents": int(sum_q1[1])},
        "q1_q2_match": int(q2[0]) == int(sum_q1[0]) and int(q2[1]) == int(sum_q1[1]),
    }
