# Chạy bài trên cloud (khi laptop có vấn đề ổ đĩa)

Mục tiêu: có bộ số liệu **đầy đủ và nhất quán** (E1→E2→E4→E3→E5 trên **cùng một máy**),
tránh lỗi I/O cục bộ.

## 1. Chọn máy

| Yêu cầu | Giá trị |
|---|---|
| Kiến trúc | **x86_64** (image `apache/spark` chính thức chỉ có amd64) |
| vCPU | 4 (E5 C2 cần 4 core) |
| RAM | 8 GB tối thiểu, **16 GB** khuyến nghị |
| Disk | 50 GB |
| OS | Ubuntu 22.04/24.04 |
| Port | chỉ cần SSH (benchmark chạy nội bộ) |

Chi phí tham khảo 2 giờ: Hetzner CX32 ~0,02 €/h; DigitalOcean 4vCPU/8GB ~0,07 $/h;
AWS `c6i.2xlarge` ~0,34 $/h. Tổng < 1 USD.

## 2. Cài đặt

```bash
sudo apt update
sudo apt install -y docker.io docker-compose-v2 git unzip
sudo usermod -aG docker "$USER" && newgrp docker

curl -LsSf https://astral.sh/uv/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
```

## 3. Đưa code lên

Cách nhanh nhất: nén thư mục dự án trên laptop (bỏ `.venv`, `data/raw`, `data/checkpoints`,
`data/events/source`), rồi:

```bash
scp hw4.zip user@vm:~/
ssh user@vm
unzip hw4.zip && cd "Default Project"   # hoặc tên thư mục sau khi giải nén
```

## 4. Chạy

```bash
docker compose up -d          # kafka 9092, postgres 5433, spark
uv sync
uv run hw4 env                # kiểm tra containers/topic/schema
uv run hw4 collect            # tải 48 MB TLC, tạo 60.000 sự kiện
bash scripts/run_chain.sh     # E1,E2,E4,E3,E5 (~1.5 giờ, có retry)
uv run hw4 charts             # 4 biểu đồ + summary.csv
uv run hw4 report             # report/HW4_report.pdf
```

Chạy riêng từng suite (nếu máy chập chờn):

```bash
bash scripts/run_chain.sh e4
bash scripts/run_chain.sh e3
bash scripts/run_chain.sh e5
```

## 5. Lấy kết quả về

```bash
scp -r user@vm:'~/Default Project/metrics' .
scp -r user@vm:'~/Default Project/report' .
```

## 6. Lưu ý

* **Không trộn số liệu giữa hai máy.** E4 so với E2, và E5 so sánh C1/C2, đều phải cùng máy.
  Nếu chuyển cloud thì chạy lại **toàn bộ**, không chỉ phần còn thiếu.
* Trên Linux, `data/` là bind-mount thường (không qua 9p như Docker Desktop Windows)
  nên batch đọc Parquet nhanh hơn; số liệu sẽ khác laptop một chút — đó là lý do phải chạy lại cả bộ.
* Nếu dùng VM ARM (Oracle Always Free), phải đổi `apache/spark:3.5.5-python3` sang image có
  arm64 và tải đúng `spark-sql-kafka-0-10_2.12` (vẫn chạy được, nhưng mất thời gian build).
