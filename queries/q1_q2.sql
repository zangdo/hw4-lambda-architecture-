-- Truy vấn kiểm thử cho giảng viên (chạy: psql -h localhost -p 5433 -U hw4 -d hw4 -f queries/q1_q2.sql)
-- Hoặc: uv run hw4 db query --q q1 | q2

-- Q1: COUNT/SUM theo category (batch cho seq <= H, speed cho seq > H)
SELECT category, cnt, sum_cents
FROM serving_q1
ORDER BY category;

-- Q2: tổng COUNT/SUM toàn hệ thống
SELECT cnt, sum_cents
FROM serving_q2;

-- Kiểm tra nội bộ: H hiện tại, số sự kiện trong nhánh speed, có sự kiện "cũ" sót lại không
SELECT
    (SELECT h FROM system_state WHERE id)                                        AS h,
    (SELECT count(*) FROM speed_events)                                          AS speed_rows,
    (SELECT count(*) FROM speed_events WHERE seq > (SELECT h FROM system_state)) AS speed_rows_future,
    (SELECT count(*) FROM speed_events WHERE seq <= (SELECT h FROM system_state)) AS speed_rows_stale,
    (SELECT COALESCE(sum(cnt), 0) FROM serving_q1)                               AS q1_cnt,
    (SELECT cnt FROM serving_q2)                                                 AS q2_cnt;

-- Q1/Q2 phải khớp nhau (0 = nhất quán)
SELECT
    (SELECT cnt FROM serving_q2) - (SELECT COALESCE(sum(cnt), 0) FROM serving_q1) AS cnt_diff,
    (SELECT sum_cents FROM serving_q2) - (SELECT COALESCE(sum(sum_cents), 0) FROM serving_q1) AS sum_diff;

-- Ground truth theo category có thể tính trực tiếp từ Parquet nguồn bằng Spark:
--   spark-submit /opt/jobs/batch_job.py     (batch tự đối chiếu qua metrics count_err/sum_err)
-- hoặc đọc data/events/events.parquet và lọc theo danh sách event_id đã phát
-- (data/logs/producer_<tag>.jsonl).
