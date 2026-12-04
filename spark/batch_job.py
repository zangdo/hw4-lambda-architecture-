"""Batch layer: snapshot Parquet -> batch_agg (seq <= H) -> serving PostgreSQL.

Chạy trong container Spark:
    spark-submit --master local[2] /opt/jobs/batch_job.py
"""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_DIR = os.environ.get("HW4_RAW", "/data/raw")
JDBC_URL = os.environ.get("HW4_JDBC", "jdbc:postgresql://postgres:5432/hw4")
JDBC_PROPS = {"user": os.environ.get("HW4_PG_USER", "hw4"),
              "password": os.environ.get("HW4_PG_PASSWORD", "hw4"),
              "driver": "org.postgresql.Driver"}


def log(msg: str) -> None:
    print(f"[batch] {msg}", flush=True)


def jdbc_exec(stmt: str) -> None:
    spark = SparkSession.getActiveSession()
    jvm = spark._jvm
    conn = jvm.java.sql.DriverManager.getConnection(JDBC_URL, JDBC_PROPS["user"], JDBC_PROPS["password"])
    try:
        cur = conn.createStatement()
        cur.execute(stmt)
        cur.close()
    finally:
        conn.close()


def main() -> int:
    t0 = time.time()
    spark = (SparkSession.builder.appName("hw4-batch").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    try:
        raw = spark.read.parquet(RAW_DIR)
    except Exception as exc:  # noqa: BLE001 - chưa có snapshot nào
        log(f"không đọc được snapshot raw ({exc.__class__.__name__}), bỏ qua lượt này")
        print(json.dumps({"status": "empty", "rows": 0}))
        return 0

    events = raw.select("event_id", "seq", "category", "amount_cents").dropDuplicates(["event_id"])

    rows = events.count()
    if rows == 0:
        log("snapshot rỗng")
        print(json.dumps({"status": "empty", "rows": 0}))
        return 0

    h = int(events.agg(F.max("seq")).first()[0])
    agg = (events.where(F.col("seq") <= h)
           .groupBy("category")
           .agg(F.count("*").alias("cnt"), F.sum("amount_cents").alias("sum_cents"))
           .withColumn("h_covered", F.lit(h)))

    # Ghi vào bảng staging rồi merge trong một transaction duy nhất.
    agg.select("category", "cnt", "sum_cents", "h_covered").write.mode("overwrite") \
        .option("truncate", "true").jdbc(JDBC_URL, "staging_batch", properties=JDBC_PROPS)

    run_started = datetime.now(timezone.utc)
    run_id = uuid.uuid4().hex
    merge_sql = f"""
    BEGIN;
    INSERT INTO batch_agg (category, cnt, sum_cents, h_covered, updated_at)
      SELECT category, cnt, sum_cents, h_covered, now() FROM staging_batch
      ON CONFLICT (category) DO UPDATE
        SET cnt = excluded.cnt, sum_cents = excluded.sum_cents,
            h_covered = excluded.h_covered, updated_at = now();
    DELETE FROM batch_agg b
      WHERE NOT EXISTS (SELECT 1 FROM staging_batch s WHERE s.category = b.category);
    UPDATE system_state SET h = {h}, updated_at = now() WHERE id;
    DELETE FROM speed_events WHERE seq <= {h};
    DELETE FROM speed_agg;
    INSERT INTO speed_agg (category, cnt, sum_cents, updated_at)
      SELECT category, count(*), sum(amount_cents), now() FROM speed_events GROUP BY category;
    INSERT INTO batch_runs (started_at, finished_at, duration_ms, h, rows_loaded, note)
      VALUES (now(), now(), 0, {h}, {rows}, 'run {run_id}');
    COMMIT;
    """
    jdbc_exec(merge_sql)

    duration_ms = int((time.time() - t0) * 1000)
    jdbc_exec(f"UPDATE batch_runs SET duration_ms = {duration_ms}, started_at = "
              f"'{run_started.strftime('%Y-%m-%d %H:%M:%S')}+00' "
              f"WHERE run_id = (SELECT max(run_id) FROM batch_runs)")

    result = {"status": "ok", "rows": rows, "h": h, "duration_ms": duration_ms,
              "categories": agg.count()}
    log(json.dumps(result))
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
