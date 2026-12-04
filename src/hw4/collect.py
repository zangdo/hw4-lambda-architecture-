"""Thu thập + chuẩn hoá dữ liệu NYC TLC Yellow Taxi thành dataset sự kiện.

Quy tắc làm sạch (ghi lại trong manifest):
  * tpep_pickup_datetime / dropoff nằm trong tháng dữ liệu (giờ New York),
  * fare_amount > 0 (amount_cents = round(fare * 100)),
  * dropoff > pickup,
  * PULocationID tồn tại trong taxi_zone_lookup.csv  -> category = Borough.
Sau đó lấy mẫu ngẫu nhiên có seed cố định (mặc định 60.000 bản ghi, yêu cầu >= 20.000),
sắp theo event_time và đánh seq 1..N.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from . import config

NY = ZoneInfo("America/New_York")
UTC = timezone.utc

COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "fare_amount",
    "total_amount",
    "passenger_count",
]


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _download(url: str, dest: Path) -> dict:
    """Tải file (bỏ qua nếu đã có), trả về metadata cho manifest."""
    if dest.exists() and dest.stat().st_size > 0:
        return {"url": url, "file": dest.name, "bytes": dest.stat().st_size,
                "sha256": _sha256(dest), "downloaded_at": None, "cached": True}

    dest.parent.mkdir(parents=True, exist_ok=True)
    with requests.get(url, stream=True, timeout=120) as resp:
        resp.raise_for_status()
        tmp = dest.with_suffix(dest.suffix + ".part")
        with tmp.open("wb") as fh:
            for chunk in resp.iter_content(1 << 20):
                fh.write(chunk)
        tmp.replace(dest)
    return {
        "url": url,
        "file": dest.name,
        "bytes": dest.stat().st_size,
        "sha256": _sha256(dest),
        "downloaded_at": datetime.now(UTC).isoformat(),
        "cached": False,
    }


def _normalize_borough(name: str) -> str:
    """Gộp các zone không xác định về một nhãn duy nhất."""
    return "Unknown" if name in ("Unknown", "N/A") else name


def _load_zones(path: Path) -> dict[int, str]:
    import pyarrow.csv as pacsv

    table = pacsv.read_csv(path, convert_options=pacsv.ConvertOptions(
        include_columns=["LocationID", "Borough"]))
    ids = table.column("LocationID").to_pylist()
    boroughs = table.column("Borough").to_pylist()
    return {int(i): str(b) for i, b in zip(ids, boroughs) if i is not None}


def build_dataset(month: str = config.TLC_MONTH, size: int = config.DATASET_SIZE,
                  seed: int = config.DATASET_SEED) -> dict:
    """Tạo data/events/events.parquet + manifest.json. Trả về manifest."""
    year, mon = (int(x) for x in month.split("-"))
    month_start = datetime(year, mon, 1, tzinfo=NY)
    month_end = datetime(year + (mon == 12), mon % 12 + 1, 1, tzinfo=NY)

    source_dir = config.EVENTS_DIR / "source"
    parquet_meta = _download(config.tlc_parquet_url(month), source_dir / f"yellow_tripdata_{month}.parquet")
    zone_meta = _download(config.ZONE_LOOKUP_URL, source_dir / "taxi_zone_lookup.csv")

    zones = _load_zones(source_dir / "taxi_zone_lookup.csv")
    table = pq.read_table(source_dir / f"yellow_tripdata_{month}.parquet", columns=COLUMNS)
    rows_raw = table.num_rows

    # --- lọc bằng pyarrow.compute --------------------------------------------
    pickup = table.column("tpep_pickup_datetime")
    dropoff = table.column("tpep_dropoff_datetime")
    fare = table.column("fare_amount")
    pu_loc = table.column("PULocationID")

    mask = pc.and_(pc.greater(fare, 0), pc.greater(dropoff, pickup))
    mask = pc.and_(mask, pc.invert(pc.is_null(pickup)))
    mask = pc.and_(mask, pc.is_in(pu_loc, value_set=pa.array(sorted(zones))))
    table = table.filter(mask)
    rows_valid = table.num_rows

    # --- chuyển sang bản ghi sự kiện -----------------------------------------
    pickups = table.column("tpep_pickup_datetime").to_pylist()
    fares = table.column("fare_amount").to_pylist()
    locations = table.column("PULocationID").to_pylist()

    records: list[dict] = []
    for i, (ts, amount, loc) in enumerate(zip(pickups, fares, locations)):
        local = ts.replace(tzinfo=NY)  # TLC lưu giờ địa phương New York, không kèm offset
        if not (month_start <= local < month_end):
            continue
        records.append({
            "event_id": f"tlc-{month}-{i:08d}",
            "event_time": local.astimezone(UTC).isoformat(timespec="milliseconds"),
            "category": _normalize_borough(zones[int(loc)]),
            "amount_cents": int(round(amount * 100)),
            "pickup_location_id": int(loc),
        })
    rows_in_month = len(records)
    if rows_in_month < size:
        raise SystemExit(f"Chỉ có {rows_in_month} bản ghi hợp lệ trong tháng {month}, cần >= {size}")

    # --- lấy mẫu có seed, sắp theo thời gian, đánh seq -----------------------
    import random

    rng = random.Random(seed)
    sampled = rng.sample(records, size)
    sampled.sort(key=lambda r: (r["event_time"], r["event_id"]))
    for seq, rec in enumerate(sampled, start=1):
        rec["seq"] = seq

    events = [{k: rec[k] for k in ("event_id", "seq", "event_time", "category", "amount_cents",
                                   "pickup_location_id")} for rec in sampled]
    table_out = pa.Table.from_pylist(events, schema=pa.schema([
        ("event_id", pa.string()),
        ("seq", pa.int64()),
        ("event_time", pa.string()),
        ("category", pa.string()),
        ("amount_cents", pa.int64()),
        ("pickup_location_id", pa.int32()),
    ]))
    config.EVENTS_PATH.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table_out, config.EVENTS_PATH, compression="zstd")

    categories: dict[str, int] = {}
    for rec in events:
        categories[rec["category"]] = categories.get(rec["category"], 0) + 1

    manifest = {
        "generated_at": datetime.now(UTC).isoformat(),
        "dataset": {
            "file": config.EVENTS_PATH.name,
            "bytes": config.EVENTS_PATH.stat().st_size,
            "sha256": _sha256(config.EVENTS_PATH),
            "rows": len(events),
        },
        "source": {"month": month, "parquet": parquet_meta, "zone_lookup": zone_meta},
        "cleaning": {
            "rules": [
                "tpep_pickup_datetime thuộc tháng dữ liệu (America/New_York)",
                "fare_amount > 0",
                "tpep_dropoff_datetime > tpep_pickup_datetime",
                "PULocationID có trong taxi_zone_lookup.csv",
            ],
            "rows_raw": rows_raw,
            "rows_after_filter": rows_valid,
            "rows_in_month": rows_in_month,
            "rows_sampled": len(events),
            "sampling": {"method": "random.sample", "seed": seed},
            "category_column": "Borough của PULocationID",
            "amount_cents": "round(fare_amount * 100)",
        },
        "categories": dict(sorted(categories.items(), key=lambda kv: -kv[1])),
        "event_time_range": {"min": events[0]["event_time"], "max": events[-1]["event_time"]},
    }
    config.MANIFEST_PATH.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifest


if __name__ == "__main__":
    m = build_dataset()
    print(json.dumps({k: m[k] for k in ("dataset", "categories")}, ensure_ascii=False, indent=2))
