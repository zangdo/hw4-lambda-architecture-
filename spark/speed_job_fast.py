"""Speed layer phiên bản tối ưu (E4).

Khác biệt so với speed_job.py (baseline):
  * Không ghi bảng staging bằng một Spark JDBC job nữa (mỗi micro-batch phải
    chạy thêm 1 job ~1.5-2s, cộng thêm DROP/TRUNCATE + ghi 1 file).
    Thay vào đó driver gom các dòng (<= maxOffsetsPerTrigger) và dùng
    PreparedStatement.addBatch/executeBatch -> một round-trip JDBC duy nhất.
  * Upsert + làm mới speed_agg nằm trong cùng một transaction.
Kết quả: micro-batch giảm từ ~2s xuống dưới ngưỡng trigger 1s.
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import LongType, StringType, StructField, StructType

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

UPSERT_SQL = (
    "INSERT INTO speed_events (event_id, category, amount_cents, seq, produced_at) "
    "VALUES (?, ?, ?, ?, ?::timestamptz) ON CONFLICT (event_id) DO NOTHING"
)
REFRESH_AGG_SQL = """
DELETE FROM speed_agg;
INSERT INTO speed_agg (category, cnt, sum_cents, updated_at)
  SELECT category, count(*), sum(amount_cents), now()
  FROM speed_events
  WHERE seq > (SELECT h FROM system_state WHERE id)
  GROUP BY category;
"""


class ProgressWriter(StreamingQueryListener):
    def onQueryStarted(self, event):  # noqa: N802
        pass

    def onQueryProgress(self, event):  # noqa: N802
        p = event.progress
        with open(PROGRESS_LOG, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "batch_id": p.batchId,
                "num_input_rows": p.numInputRows,
                "batch_duration_ms": p.batchDuration,
            }) + "\n")

    def onQueryTerminated(self, event):  # noqa: N802
        pass


def _register_pg_driver(spark: SparkSession) -> str:
    """Đăng ký org.postgresql.Driver với java.sql.DriverManager của driver JVM.

    Có 2 lớp bảo hiểm:
      1. jar đã nằm trong $SPARK_HOME/jars (setup_colab.sh copy) -> system classloader thấy;
      2. ghi thử một DataFrame rỗng qua df.write.jdbc -> Spark tự load driver và
         đăng ký vào DriverManager (đường này chắc chắn hoạt động, như baseline).
    """
    jvm = spark._jvm
    how = "unknown"
    try:
        jvm.java.lang.Class.forName("org.postgresql.Driver")
        how = "system-classloader"
    except Exception:  # noqa: BLE001
        try:
            cls = jvm.org.apache.spark.util.Utils.classForName("org.postgresql.Driver")
            jvm.java.sql.DriverManager.registerDriver(cls.newInstance())
            how = "spark-classloader"
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"warning": f"classloader không thấy driver: {exc}"}), flush=True)

    # Lớp bảo hiểm cuối: để Spark tự load driver qua một lần ghi JDBC rỗng.
    try:
        from pyspark.sql.types import IntegerType, StructField, StructType

        empty = spark.createDataFrame([], StructType([StructField("x", IntegerType())]))
        empty.write.mode("overwrite").jdbc(JDBC_URL, "jdbc_probe", properties={
            "user": JDBC_USER, "password": JDBC_PASSWORD, "driver": "org.postgresql.Driver"})
        how += "+jdbc-probe"
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"warning": f"jdbc probe lỗi: {exc}"}), flush=True)
    return how


def make_handler(spark: SparkSession):
    jvm = spark._jvm
    print(json.dumps({"jdbc_driver": _register_pg_driver(spark)}), flush=True)

    def handler(batch_df, batch_id: int) -> None:
        t0 = time.time()
        rows = (batch_df.dropna(subset=["event_id", "category", "amount_cents", "seq"])
                .dropDuplicates(["event_id"])
                .select("event_id", "category", "amount_cents", "seq", "produced_at")
                .collect())
        if not rows:
            return
        conn = jvm.java.sql.DriverManager.getConnection(JDBC_URL, JDBC_USER, JDBC_PASSWORD)
        try:
            conn.setAutoCommit(False)
            ps = conn.prepareStatement(UPSERT_SQL)
            try:
                for r in rows:
                    ps.setString(1, r["event_id"])
                    ps.setString(2, r["category"])
                    ps.setLong(3, int(r["amount_cents"]))
                    ps.setLong(4, int(r["seq"]))
                    ps.setString(5, r["produced_at"])
                    ps.addBatch()
                ps.executeBatch()
            finally:
                ps.close()
            stmt = conn.createStatement()
            try:
                for sql in REFRESH_AGG_SQL.strip().split(";"):
                    if sql.strip():
                        stmt.execute(sql)
            finally:
                stmt.close()
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        print(json.dumps({"batch_id": batch_id, "rows": len(rows),
                          "duration_ms": int((time.time() - t0) * 1000)}), flush=True)

    return handler


def main() -> int:
    spark = SparkSession.builder.appName("hw4-speed-fast").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressWriter())

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC)
           .option("startingOffsets", os.environ.get("HW4_STARTING_OFFSETS", "earliest"))
           .option("maxOffsetsPerTrigger", MAX_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())
    parsed = raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*")

    query = (parsed.writeStream
             .foreachBatch(make_handler(spark))
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .queryName("hw4-speed-fast")
             .start())
    print(json.dumps({"status": "started", "mode": "fast", "checkpoint": CHECKPOINT}), flush=True)
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
