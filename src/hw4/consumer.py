"""Consumer: Kafka -> file Parquet bất biến (raw landing zone).

Mỗi file chỉ xuất hiện trong RAW_DIR sau khi ghi xong (write .tmp -> os.replace),
nên batch layer không bao giờ đọc file đang ghi dở.
Cam kết at-least-once: offset chỉ commit sau khi file đã được publish;
bản ghi trùng (nếu restart) được batch dedupe theo event_id.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

from . import config

UTC = timezone.utc

SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("seq", pa.int64()),
    ("event_time", pa.string()),
    ("category", pa.string()),
    ("amount_cents", pa.int64()),
    ("produced_at", pa.string()),
    ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()),
    ("consumed_at", pa.string()),
])


def _write_atomic(rows: list[dict], raw_dir: Path) -> Path:
    raw_dir.mkdir(parents=True, exist_ok=True)
    tmp_dir = raw_dir / "_tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    name = f"part-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}.parquet"
    tmp = tmp_dir / name
    pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), tmp, compression="zstd")
    final = raw_dir / name
    os.replace(tmp, final)  # publish nguyên tử
    return final


def run(tag: str = "run", max_records: int = 2000, flush_seconds: float = 1.0,
        idle_timeout: float = 15.0, group: str | None = None) -> dict:
    group_id = group or f"hw4-consumer-{tag}"
    consumer = Consumer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "partition.assignment.strategy": "range",
        "session.timeout.ms": 10000,
        "fetch.max.bytes": 5_000_000,
    })
    consumer.subscribe([config.TOPIC])

    buffer: list[dict] = []
    files: list[str] = []
    total = 0
    last_flush = time.monotonic()
    last_msg = time.monotonic()

    def flush() -> None:
        nonlocal buffer, total, last_flush
        if not buffer:
            return
        path = _write_atomic(buffer, config.RAW_DIR)
        files.append(path.name)
        try:
            consumer.commit(asynchronous=False)
        except Exception as exc:  # noqa: BLE001 - offset có thể đã commit ở lần trước
            print(f"[consumer] commit warning: {exc}", flush=True)
        total += len(buffer)
        print(f"[consumer] published {path.name} ({len(buffer)} rows, total={total})", flush=True)
        buffer = []
        last_flush = time.monotonic()

    try:
        while True:
            msg = consumer.poll(0.5)
            if msg is None:
                if buffer and time.monotonic() - last_flush >= flush_seconds:
                    flush()
                if time.monotonic() - last_msg >= idle_timeout:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(msg.error())

            last_msg = time.monotonic()
            payload = json.loads(msg.value())
            payload["kafka_partition"] = msg.partition()
            payload["kafka_offset"] = msg.offset()
            payload["consumed_at"] = datetime.now(UTC).isoformat(timespec="milliseconds")
            buffer.append(payload)
            if len(buffer) >= max_records or time.monotonic() - last_flush >= flush_seconds:
                flush()
    finally:
        flush()
        consumer.close()

    summary = {
        "tag": tag,
        "group": group_id,
        "records": total,
        "files": files,
        "files_count": len(files),
        "raw_dir": str(config.RAW_DIR),
    }
    config.RUNS_DIR.mkdir(parents=True, exist_ok=True)
    (config.RUNS_DIR / f"consumer_{tag}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    print(json.dumps(run(tag=f"manual{uuid.uuid4().hex[:4]}"), indent=2))
