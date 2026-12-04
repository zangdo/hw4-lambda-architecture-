"""Speed layer: Kafka -> Spark Structured Streaming -> speed_events (idempotent).

Mỗi micro-batch:
  1. staging_speed <- các sự kiện mới (dedupe theo event_id),
  2. INSERT ... ON CONFLICT (event_id) DO NOTHING  -> an toàn khi retry/restart,
  3. làm mới speed_agg cho các sự kiện có seq > H (batch đã bao phủ phần còn lại).
Chạy trong container Spark:
    spark-submit --master local[2] /opt/jobs/speed_job.py
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (LongType, StringType, StructField, StructType)

KAFKA = os.environ.get("HW4_KAFKA_INTERNAL", "kafka:19092")
TOPIC = os.environ.get("HW4_TOPIC", "events")
CHECKPOINT = os.environ.get("HW4_CHECKPOINT", "/data/checkpoints/speed")
JDBC_URL = os.environ.get("HW4_JDBC", "jdbc:postgresql://postgres:5432/hw4")
JDBC_USER = os.environ.get("HW4_PG_USER", "hw4")
JDBC_PASSWORD = os.environ.get("HW4_PG_PASSWORD", "hw4")
TRIGGER = os.environ.get("HW4_TRIGGER", "1 second")
MAX_OFFSETS = os.environ.get("HW4_MAX_OFFSETS", "20000")
TAG = os.environ.get("HW4_TAG", "run")
PROGRESS_LOG = os.environ.get(
    "HW4_PROGRESS_LOG", f"/data/logs/speed_progress_{TAG}.jsonl"
)

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("seq", LongType()),
    StructField("event_time", StringType()),
    StructField("category", StringType()),
    StructField("amount_cents", LongType()),
    StructField("produced_at", StringType()),
])


class ProgressWriter(StreamingQueryListener):
    """Ghi progress từng micro-batch ra JSONL để tính throughput/backlog."""

    def onQueryStarted(self, event):  # noqa: N802
        pass

    def onQueryProgress(self, event):  # noqa: N802
        p = event.progress
        rec = {
            "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "batch_id": p.batchId,
            "num_input_rows": p.numInputRows,
            "input_rows_per_second": p.inputRowsPerSecond,
            "processed_rows_per_second": p.processedRowsPerSecond,
            "batch_duration_ms": p.batchDuration,
            "timestamp": p.timestamp,
        }
        with open(PROGRESS_LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\n")

    def onQueryTerminated(self, event):  # noqa: N802
        pass


def jdbc_exec(spark: SparkSession, stmt: str) -> None:
    jvm = spark._jvm
    conn = jvm.java.sql.DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD)
    try:
        cur = conn.createStatement()
        cur.execute(stmt)
        cur.close()
    finally:
        conn.close()


def foreach_batch(spark: SparkSession):
    props = {"user": JDBC_USER, "password": JDBC_PASSWORD, "driver": "org.postgresql.Driver"}

    def handler(batch_df, batch_id: int) -> None:
        t0 = time.time()
        deduped = (batch_df.dropna(subset=["event_id", "category", "amount_cents", "seq"])
                   .dropDuplicates(["event_id"])
                   .select("event_id", "category", "amount_cents", "seq", "produced_at"))
        rows = deduped.count()
        if rows:
            deduped.write.mode("overwrite").option("truncate", "true") \
                .jdbc(JDBC_URL, "staging_speed", properties=props)
            jdbc_exec(spark, """
            BEGIN;
            INSERT INTO speed_events (event_id, category, amount_cents, seq, produced_at)
              SELECT event_id, category, amount_cents, seq, produced_at::timestamptz
              FROM staging_speed
              ON CONFLICT (event_id) DO NOTHING;
            DELETE FROM speed_agg;
            INSERT INTO speed_agg (category, cnt, sum_cents, updated_at)
              SELECT category, count(*), sum(amount_cents), now()
              FROM speed_events
              WHERE seq > (SELECT h FROM system_state WHERE id)
              GROUP BY category;
            COMMIT;
            """)
        print(json.dumps({"batch_id": batch_id, "rows": rows,
                          "duration_ms": int((time.time() - t0) * 1000)}), flush=True)

    return handler


def main() -> int:
    spark = SparkSession.builder.appName("hw4-speed").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressWriter())

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC)
           .option("startingOffsets", os.environ.get("HW4_STARTING_OFFSETS", "earliest"))
           .option("maxOffsetsPerTrigger", MAX_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
              .select("e.*"))

    query = (parsed.writeStream
             .foreachBatch(foreach_batch(spark))
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .queryName("hw4-speed")
             .start())

    print(json.dumps({"status": "started", "checkpoint": CHECKPOINT, "trigger": TRIGGER}), flush=True)
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
