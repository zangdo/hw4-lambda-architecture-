"""CLI cho toàn bộ pipeline: `uv run hw4 <lệnh>`."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys


def _print(obj) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def _utf8_stdio() -> None:
    """Console Windows mặc định là cp1252 -> không in được tiếng Việt."""
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8")
        except Exception:  # pragma: no cover - stream không hỗ trợ reconfigure
            pass


def main(argv: list[str] | None = None) -> int:
    _utf8_stdio()
    parser = argparse.ArgumentParser(prog="hw4", description="HW4 Lambda Architecture benchmark")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_collect = sub.add_parser("collect", help="tải + chuẩn hoá dữ liệu TLC thành dataset sự kiện")
    p_collect.add_argument("--month", default=None, help="YYYY-MM (mặc định 2024-01)")
    p_collect.add_argument("--size", type=int, default=None, help="số bản ghi lấy mẫu (>= 20000)")
    p_collect.add_argument("--seed", type=int, default=None)

    p_replay = sub.add_parser("replay", help="producer replay dataset lên Kafka")
    p_replay.add_argument("--rate", type=float, default=20.0, help="sự kiện/giây")
    p_replay.add_argument("--duration", type=float, default=120.0, help="giây")
    p_replay.add_argument("--schedule", default=None, help="vd '20:40,150:40,20:40' (bỏ qua rate/duration)")
    p_replay.add_argument("--limit", type=int, default=None)
    p_replay.add_argument("--tag", default="run")

    p_consume = sub.add_parser("consume", help="consumer Kafka -> Parquet raw")
    p_consume.add_argument("--tag", default="run")
    p_consume.add_argument("--max-records", type=int, default=2000)
    p_consume.add_argument("--flush-seconds", type=float, default=1.0)
    p_consume.add_argument("--idle-timeout", type=float, default=15.0)
    p_consume.add_argument("--group", default=None)

    p_db = sub.add_parser("db", help="quản lý schema PostgreSQL")
    p_db.add_argument("action", choices=["init", "reset", "query", "verify"])
    p_db.add_argument("--q", choices=["q1", "q2"], default="q1")

    p_env = sub.add_parser("env", help="kiểm tra môi trường (kafka/postgres/spark container)")
    p_env.add_argument("--skip", default="", help="bỏ qua thành phần nào đó (csv)")

    p_bench = sub.add_parser("bench", help="chạy benchmark (E1-E5)")
    p_bench.add_argument("args", nargs=argparse.REMAINDER,
                         help="tham số chuyển tiếp cho hw4.bench, vd: --case E1 --mode lambda --reps 2")

    p_charts = sub.add_parser("charts", help="vẽ biểu đồ từ metrics/")

    p_report = sub.add_parser("report", help="sinh báo cáo PDF 4-5 trang")

    args = parser.parse_args(argv)

    if args.cmd == "collect":
        from . import config, collect

        manifest = collect.build_dataset(
            month=args.month or config.TLC_MONTH,
            size=args.size or config.DATASET_SIZE,
            seed=config.DATASET_SEED if args.seed is None else args.seed,
        )
        _print({"dataset": manifest["dataset"], "categories": manifest["categories"]})
        return 0

    if args.cmd == "replay":
        from .producer import replay

        _print(replay(rate=args.rate, duration=args.duration, schedule=args.schedule,
                      limit=args.limit, tag=args.tag))
        return 0

    if args.cmd == "consume":
        from .consumer import run

        _print(run(tag=args.tag, max_records=args.max_records, flush_seconds=args.flush_seconds,
                   idle_timeout=args.idle_timeout, group=args.group))
        return 0

    if args.cmd == "db":
        from . import serving

        if args.action == "init":
            serving.init_schema()
            print("schema ready")
        elif args.action == "reset":
            serving.reset()
            print("schema reset")
        elif args.action == "query":
            _print(serving.query(args.q))
        elif args.action == "verify":
            _print(serving.verify())
        return 0

    if args.cmd == "env":
        from . import envcheck

        _print(envcheck.run(skip=set(filter(None, args.skip.split(",")))))
        return 0

    if args.cmd == "bench":
        from .bench import main as bench_main

        return bench_main(args.args)

    if args.cmd == "charts":
        from .charts import main as charts_main

        return charts_main()

    if args.cmd == "report":
        from .report import main as report_main

        return report_main()

    return 1


if __name__ == "__main__":
    sys.exit(main())
