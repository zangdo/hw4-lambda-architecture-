# metrics/ – giải thích các file số liệu

Mỗi lượt benchmark sinh ra một bộ file, `<tag>` có dạng `<case>_<mode>_r<rep>_<HHMMSS>`
(ví dụ `E2_lambda_r1_193045`).

| File | Nội dung |
|---|---|
| `runs.csv` | Bảng tổng hợp, **mỗi dòng một lượt chạy**: freshness p50/p95/max, throughput, backlog, CPU/RAM, số lượt batch + thời gian, p95 Q1/Q2, sai lệch COUNT/SUM so với ground truth. Đây là nguồn để vẽ cả 4 biểu đồ. |
| `summary.csv` | Trung bình theo `(case, mode, cores, memory)` – do `hw4 charts` sinh ra. |
| `samples_<tag>.csv` | Chuỗi thời gian 1 giây/lần: `t` (giây từ lúc bắt đầu), `produced`, `visible`, `backlog`, `throughput`. |
| `freshness_<tag>.csv` | Từng sự kiện mẫu (50/lượt): `event_id`, `produced_at`, `freshness_ms` (từ `produced_at` đến lúc serving trả về kết quả). |
| `batches_<tag>.csv` | Từng lượt Spark batch: thời điểm, thời gian wall-clock (gồm cold start), `H`, số dòng, exit code. |
| `chart1..4_*.png` | 4 biểu đồ bắt buộc. |

## Định nghĩa nhanh

* `throughput_avg` = (visible cuối − visible đầu) / thời gian, tính trên đoạn sau warm-up.
* `backlog_max` = max(đã phát − đã visible) trong lượt.
* `cpu_avg_pct` / `mem_avg_mb` = trung bình cộng của các container `hw4-spark`, `hw4-postgres`,
  `hw4-kafka` (lấy mẫu 2 giây/lần bằng `docker stats`). Ở chế độ **native (Colab, không Docker)**,
  số đo là **toàn hệ thống** qua `psutil` (CPU% tổng, RAM đã dùng) — vì vậy cột này không so sánh
  trực tiếp được giữa hai chế độ chạy. `mem_max_mb` là đỉnh của tổng RAM các container.
* `speed_rows` = tổng `num_input_rows` mà speed layer đã xử lý (đọc từ
  `data/logs/speed_progress_<tag>.jsonl`). `speed_rows = 0` ở lượt Lambda nghĩa là nhánh speed
  không xử lý được gì ⇒ lượt đó không hợp lệ (vì sau batch cuối, `speed_events` đã bị prune nên
  không thể kiểm tra bằng cách đếm bảng). `speed_alive` cho biết process speed còn sống lúc kết thúc.
* `freshness_ms` dùng mốc `produced_at` của producer, **không** dùng `event_time` của dữ liệu.
* `count_err`/`sum_err` = tổng sai lệch tuyệt đối giữa `serving_q1` và ground truth tính từ
  đúng tập `event_id` đã phát; 0 nghĩa là khớp tuyệt đối.
