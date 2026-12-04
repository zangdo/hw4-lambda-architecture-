"""Producer: replay dataset lên Kafka theo tốc độ cấu hình được.

Thời điểm phát (produced_at) luôn là giờ thực của producer, KHÔNG dùng event_time,
để freshness đo được đúng độ trễ đầu-cuối.
"""

from __future__ import annotations

import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import pyarrow.parquet as pq
from confluent_kafka import Producer

from . import config

UTC = timezone.utc


def _load_events(limit: int | None) -> list[dict]:
    table = pq.read_table(
        config.EVENTS_PATH,
        columns=["event_id", "seq", "event_time", "category", "amount_cents"],
    )
    events = table.to_pylist()
    if limit is not None:
        events = events[:limit]
    return events


def _parse_schedule(schedule: str) -> list[tuple[float, float]]:
    """'20:40,150:40' -> [(20.0, 40.0), (150.0, 40.0)] (events/s, giây)."""
    phases: list[tuple[float, float]] = []
    for part in schedule.split(","):
        rate, secs = part.split(":")
        phases.append((float(rate), float(secs)))
    return phases


def replay(rate: float = 20.0, duration: float = 120.0, schedule: str | None = None,
           limit: int | None = None, tag: str = "run",
           on_progress: "Callable[[int], None] | None" = None) -> dict:
    """Phát sự kiện lên Kafka; trả về summary và ghi log JSONL."""
    phases = _parse_schedule(schedule) if schedule else [(rate, duration)]
    capacity = sum(r * s for r, s in phases)
    events = _load_events(limit if limit is not None else int(capacity))

    # Lịch phát: mốc thời gian tương đối của từng sự kiện
    offsets: list[float] = []
    t = 0.0
    for r, secs in phases:
        n = int(r * secs)
        offsets.extend(t + (i + 1) / r for i in range(n))
        t += secs
    offsets = offsets[: len(events)]

    log_path = config.LOG_DIR / f"producer_{tag}.jsonl"
    producer = Producer({
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "enable.idempotence": True,
        "linger.ms": 5,
        "compression.type": "lz4",
        "client.id": f"hw4-producer-{tag}",
    })

    delivery_errors: list[str] = []

    def on_delivery(err, msg):
        if err is not None:
            delivery_errors.append(f"{err}: {msg.topic() if msg else '?'}")

    sent = 0
    started = time.monotonic()
    started_wall = datetime.now(UTC)
    with log_path.open("w", encoding="utf-8") as log:
        for event, offset in zip(events, offsets):
            delay = offset - (time.monotonic() - started)
            if delay > 0:
                time.sleep(delay)
            payload = {
                "event_id": event["event_id"],
                "seq": event["seq"],
                "event_time": event["event_time"],
                "category": event["category"],
                "amount_cents": event["amount_cents"],
                "produced_at": datetime.now(UTC).isoformat(timespec="milliseconds"),
            }
            producer.produce(
                config.TOPIC,
                key=payload["event_id"].encode(),
                value=json.dumps(payload, separators=(",", ":")).encode(),
                on_delivery=on_delivery,
            )
            log.write(json.dumps({"event_id": payload["event_id"], "seq": payload["seq"],
                                  "produced_at": payload["produced_at"]}) + "\n")
            sent += 1
            if on_progress is not None:
                on_progress(sent)
            if sent % 500 == 0:
                producer.poll(0)
        producer.flush(30)

    if delivery_errors:
        raise RuntimeError(f"{len(delivery_errors)} lỗi gửi Kafka, ví dụ: {delivery_errors[:3]}")

    elapsed = time.monotonic() - started
    summary = {
        "tag": tag,
        "sent": sent,
        "elapsed_s": round(elapsed, 2),
        "achieved_rate": round(sent / elapsed, 2) if elapsed else None,
        "phases": phases,
        "started_at": started_wall.isoformat(timespec="seconds"),
        "log": str(log_path),
    }
    config.RUNS_DIR.mkdir(parents=True, exist_ok=True)
    (config.RUNS_DIR / f"producer_{tag}.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


if __name__ == "__main__":
    print(json.dumps(replay(tag=uuid.uuid4().hex[:6]), indent=2))
