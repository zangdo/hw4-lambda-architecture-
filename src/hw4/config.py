"""Cấu hình chung cho pipeline HW4.

Mọi đường dẫn mặc định trỏ về thư mục gốc của repo; trong container Spark
(./data mount tại /data) chỉ cần override qua biến môi trường HW4_DATA.
"""

from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

# --- Đường dẫn ---------------------------------------------------------------
DATA_DIR = Path(os.environ.get("HW4_DATA", ROOT / "data"))
RAW_DIR = Path(os.environ.get("HW4_RAW", DATA_DIR / "raw"))          # Parquet snapshot do consumer công bố
EVENTS_DIR = DATA_DIR / "events"                                     # Dataset chuẩn hoá
LOG_DIR = DATA_DIR / "logs"
CHECKPOINT_DIR = DATA_DIR / "checkpoints"
RUNS_DIR = DATA_DIR / "runs"
METRICS_DIR = Path(os.environ.get("HW4_METRICS", ROOT / "metrics"))

EVENTS_PATH = EVENTS_DIR / "events.parquet"
MANIFEST_PATH = EVENTS_DIR / "manifest.json"

# --- Kafka -------------------------------------------------------------------
KAFKA_BOOTSTRAP = os.environ.get("HW4_KAFKA", "localhost:9092")
TOPIC = os.environ.get("HW4_TOPIC", "events")

# --- PostgreSQL --------------------------------------------------------------
PG_DSN = os.environ.get("HW4_PG", "postgresql://hw4:hw4@localhost:5433/hw4")

# --- Dataset -----------------------------------------------------------------
# Tháng dữ liệu TLC dùng làm nguồn; đổi được qua --month của `hw4 collect`.
TLC_MONTH = os.environ.get("HW4_TLC_MONTH", "2024-01")
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONE_LOOKUP_URL = f"{TLC_BASE_URL}/misc/taxi_zone_lookup.csv"
DATASET_SIZE = int(os.environ.get("HW4_DATASET_SIZE", "60000"))
DATASET_SEED = int(os.environ.get("HW4_SEED", "42"))

# --- Serving / đo lường ------------------------------------------------------
POLL_INTERVAL_S = 0.05   # chu kỳ polling khi đo freshness

for _d in (DATA_DIR, RAW_DIR, EVENTS_DIR, LOG_DIR, CHECKPOINT_DIR, RUNS_DIR, METRICS_DIR):
    _d.mkdir(parents=True, exist_ok=True)


def tlc_parquet_url(month: str) -> str:
    """URL file parquet Yellow Taxi của một tháng, dạng YYYY-MM."""
    return f"{TLC_BASE_URL}/trip-data/yellow_tripdata_{month}.parquet"
