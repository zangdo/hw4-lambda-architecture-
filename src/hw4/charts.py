"""Vẽ 4 biểu đồ bắt buộc + bảng tổng hợp từ metrics/.

    uv run python -m hw4.charts
"""

from __future__ import annotations

import csv
import statistics
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from . import config, metrics  # noqa: E402

OUT = config.METRICS_DIR
BATCH_COLOR = "#94a3b8"
LAMBDA_COLOR = "#2563eb"
C1_COLOR = "#f59e0b"
C2_COLOR = "#10b981"


def _num(value, default=0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _mean(rows: list[dict], key: str) -> float:
    vals = [_num(r.get(key)) for r in rows if r.get(key) not in (None, "")]
    return statistics.fmean(vals) if vals else 0.0


def _by(rows: list[dict], **filters) -> list[dict]:
    out = []
    for r in rows:
        if all(str(r.get(k)) == str(v) for k, v in filters.items()):
            out.append(r)
    return out


def summary_table(runs: list[dict]) -> list[dict]:
    """Gộp các lần lặp theo (case, mode, cấu hình)."""
    groups: dict[tuple, list[dict]] = {}
    for r in runs:
        key = (r["case"], r["mode"], r.get("cores"), r.get("memory"))
        groups.setdefault(key, []).append(r)
    rows = []
    for (case, mode, cores, memory), items in sorted(groups.items()):
        rows.append({
            "case": case,
            "mode": mode,
            "cores": cores,
            "memory": memory,
            "reps": len(items),
            "rate": items[0]["rate"],
            "freshness_p50_ms": round(_mean(items, "freshness_p50_ms"), 1),
            "freshness_p95_ms": round(_mean(items, "freshness_p95_ms"), 1),
            "throughput_avg": round(_mean(items, "throughput_avg"), 1),
            "backlog_max": round(_mean(items, "backlog_max"), 1),
            "cpu_avg_pct": round(_mean(items, "cpu_avg_pct"), 1),
            "mem_max_mb": round(_mean(items, "mem_max_mb"), 1),
            "batch_avg_s": round(_mean(items, "batch_avg_s"), 2),
            "q1_latency_p95_ms": round(_mean(items, "q1_latency_p95_ms"), 2),
            "q2_latency_p95_ms": round(_mean(items, "q2_latency_p95_ms"), 2),
            "count_err": round(_mean(items, "count_err"), 1),
            "sum_err": round(_mean(items, "sum_err"), 1),
        })
    path = OUT / "summary.csv"
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)
    return rows


def chart_freshness_by_load(runs: list[dict]) -> Path:
    """Biểu đồ 1: p95 freshness theo mức tải, batch-only vs Lambda."""
    cases = [c for c in ("E1", "E2") if _by(runs, case=c)]
    fig, ax = plt.subplots(figsize=(7, 4.2))
    width = 0.36
    for i, mode in enumerate(("batch", "lambda")):
        vals, errs, labels = [], [], []
        for case in cases:
            items = _by(runs, case=case, mode=mode)
            p95 = _mean(items, "freshness_p95_ms") / 1000
            p50 = _mean(items, "freshness_p50_ms") / 1000
            vals.append(p95)
            errs.append(max(0.0, p95 - p50))
            labels.append(f"{case}\n({items[0]['rate'] if items else '?'} ev/s)")
        bars = ax.bar([x + (i - 0.5) * width for x in range(len(cases))], vals, width,
                      yerr=errs, capsize=4,
                      color=BATCH_COLOR if mode == "batch" else LAMBDA_COLOR,
                      label="Batch-only" if mode == "batch" else "Lambda")
        for bar, v in zip(bars, vals):
            ax.annotate(f"{v:.1f}s", (bar.get_x() + bar.get_width() / 2, v),
                        ha="center", va="bottom", fontsize=9)
    ax.set_xticks(range(len(cases)))
    ax.set_xticklabels(labels)
    ax.set_ylabel("p95 freshness (giây, thấp hơn = tốt hơn)")
    ax.set_title("Biểu đồ 1 - p95 freshness theo mức tải (E1/E2)\n"
                 "cột = p95, thanh lỗi = p95 - p50, trung bình các lần lặp")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    path = OUT / "chart1_freshness_by_load.png"
    fig.savefig(path, dpi=200)
    plt.close(fig)
    return path


def _pick_samples(runs: list[dict], case: str, mode: str) -> Path | None:
    for r in runs:
        if r["case"] == case and r["mode"] == mode:
            p = OUT / f"samples_{r['tag']}.csv"
            if p.exists():
                return p
    return None


def chart_throughput_backlog(runs: list[dict]) -> Path:
    """Biểu đồ 2: throughput và backlog theo thời gian, ưu tiên E3 (burst) để thấy
    giai đoạn quá tải/khôi phục; nếu chưa có E3 thì dùng E2."""
    case, mode = ("E3", "lambda") if _by(runs, case="E3") else ("E2", "lambda")
    path = _pick_samples(runs, case, mode) or _pick_samples(runs, "E2", "lambda")
    fig, ax1 = plt.subplots(figsize=(8, 4.4))
    ax2 = ax1.twinx()
    if path and path.exists():
        with path.open(newline="", encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        t2 = [_num(r["t"]) for r in rows if r.get("backlog") not in (None, "")]
        bl = [_num(r["backlog"]) for r in rows if r.get("backlog") not in (None, "")]
        # làm mượt throughput 5 điểm để đọc được (serving nhảy theo micro-batch)
        tp_t, tp_raw = [], []
        for r in rows:
            if r.get("throughput") in (None, ""):
                continue
            tp_t.append(_num(r["t"]))
            tp_raw.append(_num(r["throughput"]))
        tp = []
        for i in range(len(tp_raw)):
            window = tp_raw[max(0, i - 4):i + 1]
            tp.append(sum(window) / len(window))
        ax1.plot(tp_t, tp, color=LAMBDA_COLOR, linewidth=1.3,
                 label="Throughput (trung bình trượt 5 s)")
        ax2.plot(t2, bl, color="#dc2626", linewidth=1.2, alpha=0.85, label="Backlog (sự kiện)")
        ax1.set_xlabel("Thời gian (giây)")
        ax1.set_ylabel("Throughput (sự kiện/s)", color=LAMBDA_COLOR)
        ax2.set_ylabel("Backlog (sự kiện)", color="#dc2626")
        if case == "E3":
            for x0, x1, label in ((0, 40, "20 ev/s"), (40, 80, "150 ev/s (quá tải)"), (80, 120, "20 ev/s")):
                ax1.axvspan(x0, x1, color="#fee2e2" if x0 == 40 else "#f1f5f9", alpha=0.55, zorder=0)
                ax1.text((x0 + x1) / 2, 3, label, ha="center", va="bottom", fontsize=7.5,
                         color="#475569")
            ax1.set_xlim(0, 145)
        else:
            ax1.set_xlim(0, 130)
        title = (f"Biểu đồ 2 - Throughput & backlog theo thời gian "
                 f"({case}/{mode}, {path.stem.replace('samples_', '')})")
    else:
        title = "Biểu đồ 2 - Chưa có dữ liệu samples"
    ax1.set_title(title + "\n(backlog = đã phát - đã hiển thị tại serving; "
                          "thời điểm backlog giảm nhanh = hồi phục)")
    ax1.grid(alpha=0.3)
    fig.tight_layout()
    out = OUT / "chart2_throughput_backlog.png"
    fig.savefig(out, dpi=200)
    plt.close(fig)
    return out


def chart_improvement(runs: list[dict]) -> Path:
    """Biểu đồ 3: trước - sau cải tiến (E2 gốc vs E4)."""
    before = _by(runs, case="E2", mode="lambda")
    after = _by(runs, case="E4")
    fig, axes = plt.subplots(1, 3, figsize=(11, 4))
    specs = [
        ("freshness_p95_ms", "p95 freshness (ms)", "Thấp hơn = tốt hơn"),
        ("throughput_avg", "Throughput ổn định (sự kiện/s)", "Cao hơn = tốt hơn"),
        ("backlog_max", "Backlog lớn nhất (sự kiện)", "Thấp hơn = tốt hơn"),
    ]
    for ax, (key, label, hint) in zip(axes, specs):
        vals = [_mean(before, key), _mean(after, key)]
        bars = ax.bar(["Trước\n(E2)", "Sau\n(E4)"], vals, color=[BATCH_COLOR, C2_COLOR], width=0.55)
        for bar, v in zip(bars, vals):
            ax.annotate(f"{v:,.1f}", (bar.get_x() + bar.get_width() / 2, v),
                        ha="center", va="bottom", fontsize=9)
        ax.set_title(label, fontsize=10)
        ax.set_xlabel(hint, fontsize=8)
        ax.grid(axis="y", alpha=0.3)
    fig.suptitle("Biểu đồ 3 - Kết quả trước/sau cải tiến (cùng tài nguyên, cùng workload E2)")
    fig.tight_layout()
    out = OUT / "chart3_improvement.png"
    fig.savefig(out, dpi=200)
    plt.close(fig)
    return out


def chart_scaling(runs: list[dict]) -> Path:
    """Biểu đồ 4: E5 - C1 (2 cores/2GB) vs C2 (4 cores/4GB)."""
    e5 = _by(runs, case="E5")
    fig, axes = plt.subplots(1, 2, figsize=(9, 4))
    if e5:
        groups = {}
        for r in e5:
            groups.setdefault(r.get("memory", "?"), []).append(r)
        names = sorted(groups)
        tp = [_mean(groups[n], "throughput_avg") for n in names]
        fr = [_mean(groups[n], "freshness_p95_ms") / 1000 for n in names]
        for ax, vals, title in (
            (axes[0], tp, "Throughput ổn định (sự kiện/s)"),
            (axes[1], fr, "p95 freshness (giây)"),
        ):
            bars = ax.bar([f"{n}\n({groups[n][0].get('cores')} cores)" for n in names], vals,
                          color=[C1_COLOR, C2_COLOR][: len(names)], width=0.5)
            for bar, v in zip(bars, vals):
                ax.annotate(f"{v:.2f}", (bar.get_x() + bar.get_width() / 2, v),
                            ha="center", va="bottom", fontsize=9)
            ax.set_title(title, fontsize=10)
            ax.grid(axis="y", alpha=0.3)
        if len(tp) == 2 and tp[0] > 0:
            speedup = tp[1] / tp[0]
            eff = speedup / 2 * 100
            fig.suptitle(f"Biểu đồ 4 - E5 scale-up: C1 2 cores/2GB vs C2 4 cores/4GB\n"
                         f"Speedup S = {speedup:.2f}x, Scaling efficiency = {eff:.0f}%")
        else:
            fig.suptitle("Biểu đồ 4 - E5 scale-up")
    else:
        fig.suptitle("Biểu đồ 4 - Chưa có dữ liệu E5")
    fig.tight_layout()
    out = OUT / "chart4_scaling.png"
    fig.savefig(out, dpi=200)
    plt.close(fig)
    return out


def chart_architecture() -> Path:
    """Sơ đồ kiến trúc (dùng cho báo cáo PDF)."""
    from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

    fig, ax = plt.subplots(figsize=(10, 4.6))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 46)
    ax.axis("off")

    def box(x, y, w, h, text, color, fontsize=8.5):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.6,rounding_size=1.2",
                                    linewidth=1.1, edgecolor="#334155", facecolor=color))
        ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fontsize,
                color="#0f172a", linespacing=1.35)

    def arrow(x1, y1, x2, y2, text="", color="#475569"):
        ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=12,
                                     linewidth=1.2, color=color, shrinkA=2, shrinkB=2))
        if text:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 1.4, text, ha="center", fontsize=7, color="#475569")

    box(1, 30, 17, 10, "Dataset TLC\n60.000 sự kiện\n(events.parquet)", "#e2e8f0")
    box(22, 30, 16, 10, "Python producer\nreplay theo tốc độ\nlog produced_at", "#dbeafe")
    box(42, 30, 16, 10, "Kafka\ntopic: events\n1 partition", "#fef3c7")
    box(62, 37, 16, 7, "Consumer\nat-least-once", "#dcfce7")
    box(62, 22, 16, 7, "Spark Structured\nStreaming + checkpoint", "#dcfce7")
    box(82, 30, 16, 10, "PostgreSQL\nbatch_agg + speed_agg\nserving_q1 / serving_q2", "#fae8ff")
    box(62, 8, 16, 8, "data/raw\nParquet bất biến", "#e0f2fe")
    box(40, 8, 18, 8, "Spark batch\nchu kỳ 30 giây", "#e0f2fe")
    box(20, 14, 16, 8, "Ground truth\n(log producer +\nevents.parquet)", "#f1f5f9")

    arrow(18.5, 35, 21.5, 35)
    arrow(38.5, 35, 41.5, 35, "JSON")
    arrow(58.5, 36.5, 61.5, 39.5)
    arrow(58.5, 33.5, 61.5, 26.5)
    arrow(70, 37, 70, 29.5)
    arrow(78.5, 40.5, 81.5, 37)
    arrow(78.5, 25.5, 81.5, 32.5)
    arrow(78.5, 24.5, 81.5, 31.0, "SEQ > H")
    arrow(70, 21.5, 70, 16.3, "Parquet")
    arrow(62, 12, 58.5, 12)
    arrow(40, 12, 39.0, 12)
    arrow(49, 16.5, 49, 21.5, "SEQ ≤ H")
    arrow(36.5, 14.5, 61.5, 11.0)

    ax.text(50, 44.5, "Kiến trúc Lambda chạy trên một máy (Spark local[N], Kafka 1 partition)",
            ha="center", fontsize=11, fontweight="bold")
    ax.text(50, 3.0, "Serving = BatchAgg(seq ≤ H) + SpeedEvents(seq > H); "
                     "mỗi event_id chỉ được tính đúng một lần",
            ha="center", fontsize=8, color="#334155")
    fig.tight_layout()
    path = OUT / "chart0_architecture.png"
    fig.savefig(path, dpi=200)
    plt.close(fig)
    return path


def main() -> int:
    runs = metrics.read_runs()
    if not runs:
        print("Chưa có metrics/runs.csv - chạy benchmark trước.")
        return 1
    table = summary_table(runs)
    paths = [
        chart_architecture(),
        chart_freshness_by_load(runs),
        chart_throughput_backlog(runs),
        chart_improvement(runs),
        chart_scaling(runs),
    ]
    for p in paths:
        print(p)
    print(f"{OUT / 'summary.csv'} ({len(table)} nhóm)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
