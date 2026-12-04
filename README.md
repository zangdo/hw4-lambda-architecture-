# HW4 – Data Pipeline theo kiến trúc Lambda

Bài tập cá nhân môn **IT4931**. So sánh thực nghiệm hai phương án trên **cùng một tập sự kiện**:
**(A) Batch-only** và **(B) Lambda** (batch + speed + serving hợp nhất), đo freshness, throughput,
backlog, CPU/RAM, độ đúng và khả năng mở rộng.

Toàn bộ chạy trên **một máy** (Spark `local[N]`), không cần Airflow / MinIO / Kubernetes / cloud.

---

## Mục lục

- [1. Kiến trúc](#1-kiến-trúc)
- [2. Dữ liệu](#2-dữ-liệu)
- [3. Cài đặt & chạy](#3-cài-đặt--chạy)
- [4. Tính đúng đắn](#4-tính-đúng-đắn)
- [5. Thí nghiệm](#5-thí-nghiệm)
- [6. Chỉ số & cách đo](#6-chỉ-số--cách-đo)
- [7. Kết quả](#7-kết-quả)
- [8. Nút thắt & cải tiến](#8-nút-thắt--cải-tiến)
- [9. Hạn chế](#9-hạn-chế)
- [10. Cấu trúc repo](#10-cấu-trúc-repo)

---

## 1. Kiến trúc

```mermaid
flowchart LR
    DS[(data/events/events.parquet<br/>NYC TLC · 60.000 sự kiện)]
    P[Python producer<br/>replay theo tốc độ]
    K[(Kafka<br/>topic: events · 1 partition)]
    C[Consumer<br/>at-least-once]
    RAW[(data/raw<br/>Parquet bất biến)]
    B[Spark batch<br/>chu kỳ 30 s]
    S[Spark Structured Streaming<br/>checkpoint]
    PG[(PostgreSQL<br/>batch_agg + speed_agg)]
    Q1[Q1: COUNT/SUM theo category]
    Q2[Q2: COUNT/SUM toàn hệ thống]

    DS --> P --> K
    K --> C --> RAW --> B
    K --> S
    B -->|seq ≤ H| PG
    S -->|seq > H| PG
    PG --> Q1
    PG --> Q2
```

| Thành phần | Cài đặt |
|---|---|
| Ingestion | `confluent-kafka` producer, topic `events` 1 partition, log `produced_at` từng sự kiện |
| Raw storage | consumer Python; file Parquet chỉ xuất hiện sau khi ghi xong (`.tmp` → `os.replace`) |
| Batch layer | `spark/batch_job.py`, đọc snapshot đã công bố, `COUNT`/`SUM(amount_cents)` theo category |
| Speed layer | `spark/speed_job.py` (baseline) và `spark/speed_job_fast.py` (bản tối ưu cho E4) |
| Serving layer | PostgreSQL 16; view `serving_q1`, `serving_q2` |
| Đo lường | `src/hw4/metrics.py`, `src/hw4/bench.py`, `src/hw4/charts.py` |

Stack: Python 3.12 (uv), Spark 3.5.5, Kafka 4.1.2 (KRaft), PostgreSQL 16, Docker Compose.

## 2. Dữ liệu

Nguồn công khai: **NYC TLC Yellow Taxi Trip Records 2024-01**
(<https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>) + `taxi_zone_lookup.csv`.

| Trường đề bài | Nguồn |
|---|---|
| `event_id` | `tlc-<tháng>-<row_index>` (ổn định theo file nguồn, dùng khử trùng) |
| `seq` | 1..N sau khi sắp theo `event_time` (1 producer, 1 partition) |
| `event_time` | `tpep_pickup_datetime` (giờ New York → UTC) |
| `produced_at` | giờ thực lúc producer phát (UTC) — **không** dùng `event_time` |
| `category` | Borough của `PULocationID` (Manhattan, Queens, Brooklyn, Bronx, EWR, Unknown) |
| `amount_cents` | `round(fare_amount × 100)` |

Làm sạch: pickup/dropoff trong tháng, `fare_amount > 0`, `dropoff > pickup`,
`PULocationID` có trong zone lookup; lấy mẫu `random.sample(seed=42)` → **60.000 bản ghi**
(yêu cầu ≥ 20.000). Manifest `data/events/manifest.json` ghi URL, thời điểm tải, SHA-256 từng
file nguồn, số dòng thô/hợp lệ/được chọn, seed và SHA-256 của dataset cuối.

## 3. Cài đặt & chạy

Yêu cầu: Docker Desktop (hoặc Docker Engine) đang chạy, [uv](https://astral.sh/uv).

```bash
docker compose up -d      # kafka:9092, postgres:5433, spark
uv sync
uv run hw4 collect        # tải ~48 MB, tạo 60.000 sự kiện
uv run hw4 env            # kiểm tra container, topic, schema, dataset
```

Chạy một lượt thủ công:

```bash
uv run hw4 replay --rate 20 --duration 120 --tag manual
uv run hw4 consume --tag manual --idle-timeout 20
```

Chạy benchmark tự động (tự reset DB/raw/topic/checkpoint mỗi lượt):

```bash
uv run hw4 bench --case E1 --mode lambda --reps 2
uv run hw4 bench --suite e1e2          # E1 + E2, 2 lượt mỗi cấu hình
uv run hw4 charts                      # 4 biểu đồ + metrics/summary.csv
uv run hw4 report                      # report/HW4_report.pdf
```

> **Port 5433**: Postgres của dự án map ra 5433 để tránh xung đột với PostgreSQL cài sẵn
> trên máy. Override bằng biến môi trường (`HW4_PG`, `HW4_KAFKA`, `HW4_DATA`, `HW4_METRICS`).

### Chạy không cần Docker (native / Google Colab)

Repo có sẵn chế độ native (`HW4_NATIVE=1`): `sparkctl` gọi `spark-submit` trực tiếp thay vì
`docker exec`; Kafka/Postgres chạy như process thường.

- `colab/setup_colab.sh` – cài Java 17, Spark 3.5.5, Kafka 3.9 (KRaft), PostgreSQL, jar connector.
- `colab/run_all.sh` – chạy E1→E5, vẽ biểu đồ, xuất PDF, sao lưu kết quả sau mỗi suite.
- `colab/HW4_Colab.ipynb` – notebook hướng dẫn từng bước.

## 4. Tính đúng đắn

Mỗi lượt batch đọc snapshot Parquet đã công bố, tính `H = max(seq)` rồi **trong một transaction**:

1. upsert `batch_agg` cho `seq ≤ H`,
2. cập nhật `system_state.h`,
3. xoá `speed_events` với `seq ≤ H`,
4. làm mới `speed_agg` từ phần `seq > H`.

```
Kết quả(seq) = BatchAgg(seq ≤ H) + SpeedEvents(seq > H)
serving_q1    = batch_agg FULL OUTER JOIN speed_agg
```

- **Không đếm trùng / không thiếu** khi H tăng: nhánh batch và speed chia nhau đúng theo H trong
  cùng transaction.
- **Idempotent khi retry/restart**: consumer commit offset sau khi publish file;
  speed layer dùng `INSERT … ON CONFLICT (event_id) DO NOTHING` + checkpoint Kafka;
  batch `dropDuplicates("event_id")` rồi upsert theo category.
- **Batch không đọc dữ liệu chưa qua Kafka**: batch chỉ đọc `data/raw`.
- **Đối chiếu ground truth**: tính COUNT/SUM từ đúng tập `event_id` đã phát (log producer) và so
  với `serving_q1`; mọi lượt nộp bài đều có `count_err = sum_err = 0`.

## 5. Thí nghiệm

| Mã | Workload | Cấu hình |
|---|---|---|
| E1 | 20 ev/s × 120 s | A và B, 2 lượt mỗi phương án |
| E2 | 100 ev/s × 120 s | A và B, 2 lượt mỗi phương án |
| E3 | burst 20 → 150 → 20 ev/s, 40 s/pha | Lambda, 1 lượt |
| E4 | lặp lại E2 sau cải tiến | Lambda, 2 lượt, giữ nguyên tài nguyên E2 |
| E5 | E2, đổi giới hạn Spark | C1: `local[2]` + 2 GB; C2: `local[4]` + 4 GB; 2 lượt mỗi cấu hình |

Mỗi lượt: reset DB/raw/topic/checkpoint → khởi động consumer (+ speed job nếu Lambda) và batch
scheduler 30 s → producer replay đúng tốc độ → drain → batch cuối → đối chiếu ground truth.
20 giây đầu của E1/E2 là warm-up (đề cho phép).

## 6. Chỉ số & cách đo

| Chỉ số | Cách đo |
|---|---|
| Freshness p50/p95 | 50 sự kiện mẫu/lượt; poller 100 ms kiểm tra sự kiện đã visible chưa (có trong `speed_events` hoặc `H ≥ seq`); độ trễ tính từ `produced_at` |
| Throughput | `(visible_cuối − visible_đầu)/thời gian` trên đoạn ổn định; chuỗi 1 s/lần trong `samples_*.csv` |
| Backlog | `đã phát − đã visible` theo từng giây; lấy đỉnh |
| CPU/RAM | `docker stats` 2 s/lần (Docker); `psutil` toàn hệ thống ở chế độ native |
| Correctness | Sai lệch COUNT/SUM so với ground truth sau khi xử lý hết |
| Batch / SQL cost | Wall-clock mỗi lần `spark-submit` batch (gồm cold start); p95 latency Q1/Q2 |
| Scalability (E5) | `S = TP_C2 / TP_C1`; `E = S / (4/2) × 100%` |

## 7. Kết quả

Bộ số liệu nộp bài: 15 lượt (E1/E2/E4/E5 ×2, E3 ×1), tất cả `count_err = sum_err = 0`.
Nguồn: `metrics/summary.csv`; chi tiết từng lượt trong `metrics/runs.csv`, từng sự kiện mẫu trong
`metrics/freshness_*.csv`.

| Cấu hình | p50 (s) | p95 (s) | TP (ev/s) | Backlog max | CPU TB (%) | RAM đỉnh (MB) |
|---|---|---|---|---|---|---|
| E1 batch (20 ev/s) | 27,3 | 41,5 | 19,2 | 894 | 119,7 | 963 |
| E1 Lambda | 6,7 | 9,7 | 21,4 | 503 | 171,3 | 2.629 |
| E2 batch (100 ev/s) | 28,8 | 42,1 | 94,9 | 4.613 | 132,4 | 1.126 |
| E2 Lambda | 12,9 | 19,5 | 97,4 | 3.133 | 169,2 | 2.591 |
| E3 burst 20→150→20 | 11,3 | 15,5 | 73,9 | 2.455 | 172,4 | 2.473 |
| E4 Lambda (sau cải tiến) | 6,5 | 12,7 | 106,8 | 2.643 | 161,3 | 2.407 |
| E5 C1 (2 cores / 2 GB) | 5,1 | 8,7 | 107,0 | 2.002 | 176,0 | 2.377 |
| E5 C2 (4 cores / 4 GB) | 3,0 | 7,1 | 112,2 | 2.134 | 187,9 | 3.253 |

**Đọc kết quả**

- Lambda giảm p95 freshness **~4,3× ở 20 ev/s** và **~2,2× ở 100 ev/s** so với batch-only, trong khi
  throughput giữ đúng mức đầu vào và độ đúng tuyệt đối.
- Batch-only bị chặn bởi chu kỳ 30 s: p95 ≈ 42 s ở cả hai mức tải (batch job trên máy này chạy
  lâu hơn 30 s, xem phần hạn chế).
- E4 cải thiện p95 từ 19,5 s → **12,7 s** và throughput 97,4 → **106,8 ev/s** ở cùng tài nguyên.
- E5: `S = 1,05×`, `E = 52%` — ở 100 ev/s đầu vào chưa bão hoà nên đây là **quan sát**, không phải
  năng lực scale-up tuyệt đối (đề cho phép).

Biểu đồ: `metrics/chart1_freshness_by_load.png` (p95 theo tải), `chart2_throughput_backlog.png`
(quá tải/hồi phục), `chart3_improvement.png` (trước/sau E4), `chart4_scaling.png` (E5).

## 8. Nút thắt & cải tiến

**Bằng chứng (E1/E2):** mỗi micro-batch của speed layer phải chạy thêm một Spark JDBC job ghi bảng
staging (lập kế hoạch + ghi + DROP/TRUNCATE) trước khi upsert; chi phí này lớn hơn nhiều so với
lượng dữ liệu của một giây nên khi tải tăng, backlog phình và freshness tăng.

**Giả thuyết:** bỏ bước ghi staging bằng Spark, gom toàn bộ dòng của micro-batch vào một
`PreparedStatement.addBatch/executeBatch` duy nhất (một round-trip JDBC), upsert và làm mới
`speed_agg` trong cùng transaction → micro-batch xuống dưới ngưỡng trigger 1 s.

**Thay đổi (E4):** `spark/speed_job_fast.py`, giữ nguyên 2 cores / 2 GB, cùng Kafka, PostgreSQL,
dữ liệu, tốc độ replay và chu kỳ batch.

**Kết quả:** p95 19,5 → 12,7 s; throughput 97,4 → 106,8 ev/s; độ đúng không đổi.
**Đánh đổi:** driver phải gom dữ liệu mỗi micro-batch (tăng nhẹ RAM driver), và nếu một batch quá
lớn sẽ lâu hơn — cần giới hạn `maxOffsetsPerTrigger` hợp lý.

## 9. Hạn chế

- Một máy, Spark `local[N]`; giới hạn tài nguyên qua tham số `spark-submit`, không dùng cgroup.
- Batch chạy `spark-submit` mỗi 30 s nên mỗi lượt gồm cả cold start JVM; trên máy thử nghiệm,
  một lượt batch đôi khi lâu hơn 30 s, khiến batch-only bị “trễ nhịp” và p95 tăng.
- Freshness lấy mẫu 50 sự kiện/lượt, poll 100 ms ⇒ sai số ≤ 100 ms.
- QoS Kafka là at-least-once ở consumer; tính đúng đắn dựa trên khoá `event_id`.
- E5 ở 100 ev/s chưa bão hoà ⇒ speedup/efficiency chỉ mang tính quan sát; chênh lệch backlog giữa
  C1/C2 nhỏ, coi là nhiễu.
- Chế độ native (Colab) đo CPU/RAM toàn hệ thống bằng `psutil`, không so sánh trực tiếp được với
  số đo theo container của Docker.

## 10. Cấu trúc repo

```
docker-compose.yml        Kafka + PostgreSQL + Spark (một máy)
sql/01_schema.sql         schema serving + view Q1/Q2
queries/q1_q2.sql         truy vấn kiểm thử cho giảng viên
src/hw4/
  collect.py              tải & chuẩn hoá TLC -> events.parquet + manifest
  producer.py             replay lên Kafka, log produced_at
  consumer.py             Kafka -> Parquet bất biến
  serving.py              init/reset/query/verify PostgreSQL
  sparkctl.py             submit batch/speed job (Docker hoặc native)
  metrics.py              sampler, freshness poller, CSV
  bench.py                điều phối E1–E5
  charts.py               4 biểu đồ + summary.csv
  report.py               xuất report/HW4_report.pdf
spark/
  batch_job.py            batch layer
  speed_job.py            speed layer baseline
  speed_job_fast.py       speed layer tối ưu (E4)
  jars/                   connector Kafka + JDBC driver
colab/                    setup + runner cho môi trường không Docker
metrics/                  runs.csv, summary.csv, samples/freshness/batches, chart*.png
report/                   HW4_report.pdf
data/                     dataset, raw parquet, checkpoint, log (không commit phần sinh ra)
```

---

Nguồn dữ liệu: NYC TLC (public domain). Mã nguồn phục vụ mục đích học tập môn IT4931.
