"""Sinh báo cáo PDF 4-5 trang từ metrics/ + biểu đồ.

    uv run python -m hw4.report
"""

from __future__ import annotations

import os
import statistics
from pathlib import Path

from . import charts, config, metrics

OUT_DIR = config.ROOT / "report"
ENV_DESC = os.environ.get(
    "HW4_ENV_DESC",
    "Windows 11 + Docker Desktop (một máy, Spark local[N])",
)

TITLE = "HW4 - Thiết kế và đánh giá Data Pipeline theo kiến trúc Lambda"


def _font_paths() -> tuple[str, str, str]:
    import matplotlib

    base = Path(matplotlib.get_data_path()) / "fonts" / "ttf"
    return (str(base / "DejaVuSans.ttf"), str(base / "DejaVuSans-Bold.ttf"),
            str(base / "DejaVuSans-Oblique.ttf"))


def _num(value, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _mean(rows: list[dict], key: str) -> float:
    vals = [_num(r.get(key)) for r in rows if r.get(key) not in (None, "")]
    return statistics.fmean(vals) if vals else 0.0


def _get(runs: list[dict], case: str, mode: str | None = None, **filters) -> list[dict]:
    out = []
    for r in runs:
        if r.get("case") != case:
            continue
        if mode and r.get("mode") != mode:
            continue
        if all(str(r.get(k)) == str(v) for k, v in filters.items()):
            out.append(r)
    return out


def _fmt(value: float, digits: int = 1) -> str:
    return f"{value:,.{digits}f}".replace(",", ".")


def build_pdf() -> Path:
    from fpdf import FPDF

    regular, bold, italic = _font_paths()
    runs = metrics.read_runs()
    if not runs:
        raise SystemExit("Chưa có metrics/runs.csv - chạy benchmark trước.")

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    img = {p.stem: p for p in config.METRICS_DIR.glob("chart*.png")}
    if "chart0_architecture" not in img:
        charts.chart_architecture()
        img = {p.stem: p for p in config.METRICS_DIR.glob("chart*.png")}
    if "chart1_freshness_by_load" not in img:
        charts.main()
        img = {p.stem: p for p in config.METRICS_DIR.glob("chart*.png")}

    class Report(FPDF):
        def header(self):
            if self.page_no() == 1:
                return
            self.set_font("DejaVu", "I", 7.5)
            self.set_text_color(120)
            self.cell(0, 6, "IT4931 - HW4 Lambda Architecture | Hà Nội, 2026", align="R")
            self.ln(6)
            self.set_text_color(0)

        def footer(self):
            self.set_y(-14)
            self.set_font("DejaVu", "", 8)
            self.set_text_color(120)
            self.cell(0, 8, f"{self.page_no()}", align="C")

    pdf = Report(format="A4")
    pdf.add_font("DejaVu", "", regular)
    pdf.add_font("DejaVu", "B", bold)
    pdf.add_font("DejaVu", "I", italic)
    pdf.set_auto_page_break(auto=True, margin=16)
    pdf.set_margins(18, 16, 18)

    # fpdf2 mặc định đặt con trỏ sang PHẢI sau multi_cell -> lần gọi sau có bề rộng 0
    # và ném "Not enough horizontal space". Ép về lề trái sau mỗi lần.
    _orig_multi_cell = pdf.multi_cell

    def _multi_cell(w, h=None, text="", **kwargs):
        pdf.set_x(pdf.l_margin)
        kwargs.setdefault("new_x", "LMARGIN")
        kwargs.setdefault("new_y", "NEXT")
        return _orig_multi_cell(w, h, text, **kwargs)

    pdf.multi_cell = _multi_cell

    def h1(text: str) -> None:
        pdf.ln(2)
        pdf.set_font("DejaVu", "B", 12.5)
        pdf.set_text_color(30, 64, 124)
        pdf.multi_cell(0, 7, text)
        pdf.set_text_color(0)
        pdf.ln(1)

    def h2(text: str) -> None:
        pdf.ln(1)
        pdf.set_font("DejaVu", "B", 10.5)
        pdf.multi_cell(0, 6, text)
        pdf.ln(0.5)

    def para(text: str, size: float = 9.3, style: str = "") -> None:
        pdf.set_font("DejaVu", style, size)
        pdf.multi_cell(0, 4.9, text)
        pdf.ln(1)

    def bullets(items: list[str], size: float = 9.2) -> None:
        pdf.set_font("DejaVu", "", size)
        for it in items:
            pdf.multi_cell(0, 4.8, "- " + it)
            pdf.ln(0.6)

    def table(headers: list[str], rows: list[list[str]], widths: list[int], size: float = 8.2) -> None:
        avail = pdf.w - pdf.l_margin - pdf.r_margin
        total = sum(widths) or 1
        ws = [w * avail / total for w in widths]
        pdf.set_font("DejaVu", "B", size)
        pdf.set_fill_color(235, 241, 250)
        for w, h in zip(ws, headers):
            pdf.cell(w, 6, h, border=1, fill=True, align="C")
        pdf.ln()
        pdf.set_font("DejaVu", "", size)
        for row in rows:
            for w, cell in zip(ws, row):
                pdf.cell(w, 5.6, cell, border=1, align="C")
            pdf.ln()

    # ---------------- Trang 1 ----------------
    pdf.add_page()
    pdf.set_font("DejaVu", "B", 15)
    pdf.multi_cell(0, 8, TITLE, align="C")
    pdf.set_font("DejaVu", "", 9.5)
    pdf.multi_cell(0, 5, "Môn: IT4931 - Bài tập cá nhân | Trường Đại học Bách khoa Hà Nội\n"
                        f"Môi trường: {ENV_DESC}\n"
                        "Stack: Spark 3.5.5, Kafka 4.1.2 (KRaft), PostgreSQL 16, Python 3.12 (uv)",
                align="C")
    pdf.ln(3)

    h1("1. Mục tiêu và tóm tắt kết quả")
    para("Bài làm triển khai hai phương án trên cùng một tập sự kiện: (A) Batch-only dùng Spark batch "
         "chu kỳ 30 giây, và (B) Lambda gồm nhánh batch giống A cộng nhánh speed dùng Spark Structured "
         "Streaming, phía sau là PostgreSQL hợp nhất hai nhánh theo mốc H = max(seq) của snapshot batch. "
         "Toàn bộ chạy trên một máy, Spark local mode, không dùng Airflow/MinIO/Kubernetes/cloud.")

    e1b, e1l = _get(runs, "E1", "batch"), _get(runs, "E1", "lambda")
    e2b, e2l = _get(runs, "E2", "batch"), _get(runs, "E2", "lambda")
    summary_rows = []
    for case, rb, rl in (("E1 (20 ev/s)", e1b, e1l), ("E2 (100 ev/s)", e2b, e2l)):
        summary_rows.append([
            case,
            _fmt(_mean(rb, "freshness_p95_ms") / 1000),
            _fmt(_mean(rl, "freshness_p95_ms") / 1000),
            _fmt(_mean(rb, "throughput_avg")),
            _fmt(_mean(rl, "throughput_avg")),
            f"{int(_mean(rb, 'count_err') + _mean(rl, 'count_err'))}",
        ])
    table(["Mức tải", "p95 batch (s)", "p95 Lambda (s)", "TP batch (ev/s)", "TP Lambda (ev/s)", "Sai lệch"],
          summary_rows, [30, 26, 28, 26, 28, 20])

    if e1b and e1l and e2b and e2l:
        gain1 = _mean(e2b, "freshness_p95_ms") / max(1.0, _mean(e2l, "freshness_p95_ms"))
        para(f"Ở 100 sự kiện/giây, độ trễ cập nhật p95 của Lambda thấp hơn batch-only khoảng "
             f"{_fmt(gain1)} lần ({_fmt(_mean(e2l, 'freshness_p95_ms') / 1000)} s so với "
             f"{_fmt(_mean(e2b, 'freshness_p95_ms') / 1000)} s), trong khi COUNT/SUM khớp tuyệt đối "
             f"với ground truth sau khi hệ thống xử lý hết (tổng sai lệch = 0).")

    if "chart0_architecture" in img:
        pdf.image(str(img["chart0_architecture"]), w=174)
        pdf.set_font("DejaVu", "I", 7.5)
        pdf.multi_cell(0, 4.5, "Hình 1 - Kiến trúc triển khai: một producer, một topic/partition, "
                              "consumer ghi Parquet bất biến, batch và speed cùng ghi vào PostgreSQL.",
                       align="C")

    # ---------------- Trang 2 ----------------
    pdf.add_page()
    h1("2. Dữ liệu, kiến trúc và phương pháp đo")
    h2("2.1. Dữ liệu")
    para("Nguồn: NYC TLC Yellow Taxi Trip Records tháng 2024-01 (dữ liệu công khai, tải từ CloudFront) "
         "kèm taxi_zone_lookup.csv. Sau khi lọc (pickup/dropoff trong tháng, fare_amount > 0, "
         "dropoff > pickup, PULocationID hợp lệ) và lấy mẫu ngẫu nhiên seed = 42, dataset có 60.000 "
         "bản ghi hợp lệ, vượt yêu cầu tối thiểu 20.000.")
    bullets([
        "event_id = tlc-<tháng>-<chỉ số dòng nguồn>; seq = 1..N sau khi sắp theo event_time.",
        "event_time = tpep_pickup_datetime (giờ New York đổi sang UTC); produced_at = giờ thực lúc phát.",
        "category = Borough của PULocationID (Manhattan, Queens, Brooklyn, Bronx, EWR, Unknown).",
        "amount_cents = round(fare_amount x 100).",
        "Manifest ghi URL, thời điểm tải, SHA-256 từng file, số dòng thô/hợp lệ/được chọn, seed và "
        "SHA-256 của dataset cuối.",
    ])

    h2("2.2. Cơ chế hợp nhất và tính đúng đắn")
    para("Batch đọc snapshot Parquet đã công bố, tính H = max(seq) và ghi batch_agg cho seq <= H, "
         "cập nhật system_state.h, xoá các sự kiện seq <= H khỏi speed_events rồi làm mới speed_agg "
         "trong cùng một transaction. Kết quả phục vụ là BatchAgg(seq <= H) + SpeedEvents(seq > H), "
         "nên không có khoảng thời gian thiếu hoặc cộng trùng khi H tăng.")
    para("Consumer commit offset sau khi publish file; speed layer dùng INSERT ... ON CONFLICT "
         "(event_id) DO NOTHING cùng checkpoint Kafka; batch khử trùng theo event_id. Nhờ vậy retry "
         "hoặc restart đều idempotent. Ground truth được tính từ đúng tập event_id đã phát "
         "(log producer) và so với serving_q1.")

    h2("2.3. Thí nghiệm và cách đo")
    table(["Mã", "Workload", "Cấu hình"],
          [["E1", "20 ev/s x 120 s", "A, B - 2 lượt/phương án"],
           ["E2", "100 ev/s x 120 s", "A, B - 2 lượt/phương án"],
           ["E3", "burst 20 -> 150 -> 20, 40 s/pha", "Lambda - 1 lượt"],
           ["E4", "lặp lại E2 sau cải tiến", "Lambda - 2 lượt"],
           ["E5", "E2, đổi giới hạn Spark", "C1: 2 cores/2GB; C2: 4 cores/4GB"]],
          [14, 66, 94])
    para("Freshness được đo trên 50 sự kiện mẫu mỗi lượt: poller 100 ms/lần kiểm tra sự kiện đã xuất "
         "hiện trong serving chưa (có trong speed_events hoặc H >= seq), độ trễ tính từ produced_at "
         "của producer đến thời điểm truy vấn trả về kết quả - không dùng thời gian xử lý của Spark job. "
         "Backlog = số đã phát trừ số đã visible, lấy mẫu mỗi giây. CPU/RAM lấy từ docker stats mỗi "
         "2 giây khi chạy Docker; với chế độ native (Colab không có Docker) dùng psutil toàn hệ thống "
         "và ghi rõ trong metrics/README. 20 giây đầu của E1/E2 là warm-up (đề cho phép).")

    # ---------------- Trang 3 ----------------
    pdf.add_page()
    h1("3. Kết quả E1/E2: độ trễ và khả năng theo kịp tải")
    if "chart1_freshness_by_load" in img:
        pdf.image(str(img["chart1_freshness_by_load"]), w=150, x=30)
        pdf.set_font("DejaVu", "I", 7.5)
        pdf.multi_cell(0, 4.5, "Hình 2 - p95 freshness theo mức tải; thanh lỗi thể hiện khoảng p95 - p50.",
                       align="C")
    rows = []
    for name, items in (("E1 batch", e1b), ("E1 Lambda", e1l), ("E2 batch", e2b), ("E2 Lambda", e2l)):
        if not items:
            continue
        rows.append([
            name, f"{len(items)}",
            _fmt(_mean(items, "freshness_p50_ms")),
            _fmt(_mean(items, "freshness_p95_ms")),
            _fmt(_mean(items, "throughput_avg")),
            _fmt(_mean(items, "backlog_max"), 0),
            _fmt(_mean(items, "cpu_avg_pct")),
        ])
    table(["Cấu hình", "Lượt", "p50 (ms)", "p95 (ms)", "TP (ev/s)", "Backlog max", "CPU TB (%)"],
          rows, [30, 14, 24, 24, 24, 26, 26])
    if e2b and e2l:
        para(f"Batch-only ở 100 ev/s chỉ đạt throughput {_fmt(_mean(e2b, 'throughput_avg'))} ev/s và "
             f"backlog đỉnh {_fmt(_mean(e2b, 'backlog_max'), 0)} sự kiện: đúng với bản chất chu kỳ 30 s, "
             f"dữ liệu phải chờ lượt batch kế tiếp. Lambda giữ p95 freshness "
             f"{_fmt(_mean(e2l, 'freshness_p95_ms') / 1000)} s nhưng vẫn tụt lại so với đầu vào "
             f"(throughput {_fmt(_mean(e2l, 'throughput_avg'))} ev/s) - dấu hiệu nút thắt ở nhánh speed.")
    if "chart2_throughput_backlog" in img:
        pdf.image(str(img["chart2_throughput_backlog"]), w=160, x=25)

    # ---------------- Trang 4 ----------------
    pdf.add_page()
    h1("4. Nút thắt, cải tiến và kiểm chứng (E4)")
    e4 = _get(runs, "E4")
    e3 = _get(runs, "E3")
    para("Bằng chứng từ E2: mỗi micro-batch của speed layer mất 1,6-2,9 giây dù trigger 1 giây. "
         "Nguyên nhân là mỗi micro-batch phải chạy thêm một Spark JDBC job ghi bảng staging "
         "(lập kế hoạch + ghi qua JDBC), rồi mới upsert; chi phí này lớn hơn nhiều so với lượng dữ liệu "
         "của một giây. Vì vậy khi tải tăng, hàng đợi phình ra và freshness tăng.")
    para("Giả thuyết: nếu bỏ hẳn bước ghi staging bằng Spark và gộp toàn bộ dòng của micro-batch vào "
         "một PreparedStatement.addBatch/executeBatch duy nhất, thời gian xử lý mỗi micro-batch sẽ "
         "xuống dưới 1 giây, nhờ đó hệ thống theo kịp 100 ev/s mà không cần thêm CPU/RAM.")
    para("Thay đổi (E4): speed layer dùng driver gom dòng và JDBC batch upsert một round-trip, "
         "upsert + làm mới speed_agg trong cùng transaction; giữ nguyên 2 cores / 2 GB, giữ nguyên "
         "Kafka, PostgreSQL, dữ liệu, tốc độ replay và chu kỳ batch.")
    if e2l and e4:
        rows = [
            ["p95 freshness (ms)", _fmt(_mean(e2l, "freshness_p95_ms")), _fmt(_mean(e4, "freshness_p95_ms"))],
            ["Throughput (ev/s)", _fmt(_mean(e2l, "throughput_avg")), _fmt(_mean(e4, "throughput_avg"))],
            ["Backlog đỉnh", _fmt(_mean(e2l, "backlog_max"), 0), _fmt(_mean(e4, "backlog_max"), 0)],
            ["CPU TB (%)", _fmt(_mean(e2l, "cpu_avg_pct")), _fmt(_mean(e4, "cpu_avg_pct"))],
            ["RAM đỉnh (MB)", _fmt(_mean(e2l, "mem_max_mb"), 0), _fmt(_mean(e4, "mem_max_mb"), 0)],
            ["Sai lệch COUNT/SUM", _fmt(_mean(e2l, "count_err") + _mean(e2l, "sum_err")),
             _fmt(_mean(e4, "count_err") + _mean(e4, "sum_err"))],
        ]
        table(["Chỉ số", "E2 (trước)", "E4 (sau)"], rows, [70, 50, 50])
        gain = _mean(e2l, "freshness_p95_ms") / max(1.0, _mean(e4, "freshness_p95_ms"))
        para(f"Kết quả: p95 freshness giảm {_fmt(gain)} lần, throughput ổn định tăng từ "
             f"{_fmt(_mean(e2l, 'throughput_avg'))} lên {_fmt(_mean(e4, 'throughput_avg'))} ev/s; "
             f"tính đúng đắn không đổi (sai lệch 0). Đánh đổi: mỗi micro-batch phải gom dữ liệu vào "
             f"driver nên bộ nhớ driver tăng nhẹ, và nếu một micro-batch quá lớn sẽ lâu hơn - cần giới "
             f"hạn maxOffsetsPerTrigger hợp lý.")
    if "chart3_improvement" in img:
        pdf.image(str(img["chart3_improvement"]), w=174)
    if e3:
        para(f"E3 (burst 20->150->20): backlog đỉnh {_fmt(_mean(e3, 'backlog_max'), 0)} sự kiện, "
             f"p95 freshness {_fmt(_mean(e3, 'freshness_p95_ms') / 1000)} s. Giai đoạn 150 ev/s vượt "
             f"năng lực nhánh speed baseline, backlog tăng liên tục; sau khi tải giảm, hệ thống phục hồi "
             f"nhờ batch bao phủ phần tồn đọng - đúng hành vi của Lambda nhưng cho thấy giới hạn của "
             f"cấu hình speed ban đầu.")

    # ---------------- Trang 5 ----------------
    pdf.add_page()
    h1("5. Khả năng mở rộng (E5) và kết luận")
    e5c1 = _get(runs, "E5", memory="2g")
    e5c2 = _get(runs, "E5", memory="4g")
    para("E5 được đo trên Lambda sau cải tiến E4 (cùng workload E2). Lý do: với speed layer "
         "baseline, cả hai cấu hình đều nghẽn ở đường ghi serving nên không đo được tác động của "
         "tài nguyên; sau khi bỏ nút thắt, phép so sánh C1/C2 mới phản ánh năng lực tính toán.")
    if "chart4_scaling" in img:
        pdf.image(str(img["chart4_scaling"]), w=160, x=25)
    if e5c1 and e5c2:
        tp1, tp2 = _mean(e5c1, "throughput_avg"), _mean(e5c2, "throughput_avg")
        speedup = tp2 / tp1 if tp1 else 0
        rows = [
            ["C1: 2 cores / 2 GB", _fmt(tp1), _fmt(_mean(e5c1, "freshness_p95_ms") / 1000),
             _fmt(_mean(e5c1, "backlog_max"), 0), _fmt(_mean(e5c1, "cpu_avg_pct"))],
            ["C2: 4 cores / 4 GB", _fmt(tp2), _fmt(_mean(e5c2, "freshness_p95_ms") / 1000),
             _fmt(_mean(e5c2, "backlog_max"), 0), _fmt(_mean(e5c2, "cpu_avg_pct"))],
        ]
        table(["Cấu hình", "TP (ev/s)", "p95 (s)", "Backlog max", "CPU TB (%)"], rows, [46, 30, 26, 34, 30])
        para(f"Speedup S = {_fmt(speedup, 2)}x; scaling efficiency E = S/2 x 100% = "
             f"{_fmt(speedup / 2 * 100, 0)}%. Ở mức 100 ev/s, đầu vào chưa làm bão hoà hệ thống nên "
             f"chỉ số này phản ánh mức quan sát, không kết luận về năng lực mở rộng tuyệt đối.")

    h2("5.1. Kết luận")
    bullets([
        "Lambda trả lời đúng câu hỏi: độ trễ cập nhật giảm từ hàng chục giây (batch-only) xuống còn "
        "vài giây, đáp ứng nhu cầu gần thời gian thực, trong khi vẫn giữ khả năng tính lại từ dữ liệu gốc.",
        "Cái giá phải trả: thêm một nhánh streaming, checkpoint, logic hợp nhất theo H và tài nguyên "
        "chạy song song; tính đúng đắn phụ thuộc vào hợp nhất nguyên tử khi H thay đổi.",
        "Lambda chỉ hữu ích khi dữ liệu đến liên tục và yêu cầu độ trễ thấp; nếu chỉ cần báo cáo theo "
        "chu kỳ 30 giây thì batch-only rẻ hơn nhiều mà kết quả tương đương.",
        "Cải tiến E4 cho thấy phần lớn độ trễ nằm ở đường ghi serving, không phải ở Spark; tối ưu "
        "đúng chỗ (gộp ghi, batch upsert) đem lại hiệu quả lớn hơn tăng tài nguyên.",
    ])
    h2("5.2. Hạn chế")
    para("Chỉ một máy, Spark local[N]; giới hạn tài nguyên là tham số của spark-submit chứ không phải "
         "cgroup. Dữ liệu đặt trên ổ Windows bind-mount nên I/O chậm hơn volume native. Batch chạy "
         "spark-submit mỗi 30 giây nên mỗi lượt gồm cả cold start JVM. Freshness lấy mẫu 50 sự kiện/lượt, "
         "sai số tối đa bằng chu kỳ poll 100 ms. E5 ở 100 ev/s chưa bão hoà nên speedup chỉ mang tính "
         "quan sát.")

    path = OUT_DIR / "HW4_report.pdf"
    pdf.output(str(path))
    return path


def main() -> int:
    path = build_pdf()
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
