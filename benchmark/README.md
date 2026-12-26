# Scientific Benchmark Suite — NYC Taxi Pipeline V2

Thư mục này quản lý toàn bộ cấu hình, kịch bản chạy và kết quả đối chiếu hiệu năng theo **6 Workloads (W1–W6)** × **7 Khía cạnh đánh giá khoa học** (tạm bỏ đánh giá độ chính xác của Spike 15s theo thống nhất hiện tại).

## Cấu trúc thư mục
- `workloads.yaml` — Định nghĩa chuẩn 6 workloads + Multi-Day + Overnight Soak và ngưỡng SLO.
- `run.py` — Trình chạy & tổng hợp báo cáo benchmark (lưu bản sao kết quả vào `results/`).
- `results/` — Lưu các báo cáo `benchmark_result.json` và `benchmark_report.md` để so sánh giữa các phiên bản.

## 6 Workloads chuẩn
| Mã | Tên | Fixture / Nguồn | Tốc độ mặc định | Mục tiêu |
| :--- | :--- | :--- | :---: | :--- |
| `W1` | Normal + Velocity | `data/fixtures/case-03` | `1x` | Hiệu năng cơ sở, ghép chuyến 1s burst, tie-breaking |
| `W2` | High Volume | `data/fixtures/case-04` | `1x` | Thông lượng (5 đợt 1s × 240 events/s) |
| `W3` | Spike *(tạm bỏ accuracy)* | `data/fixtures/case-01` | `1x` | Đột biến cục bộ (chỉ đo performance/stability) |
| `W4` | Sparse + 90m | `data/fixtures/case-05` | `1x` | 20 vùng thưa, Serving 60m eviction, Batch 2 `K=4` |
| `W5` | Skewed (85%) | `data/fixtures/case-06` | `1x` | Data skew (85% tải dồn vào 1 vùng nóng `161`) |
| `W6` | Late & Dirty (P04) | `data/fixtures/case-07` | `1x` | Out-of-order, trùng lặp, outlier `2099`, JSON lỗi |
| `multiday` | Midnight Rollover | `data/fixtures/case-08` | `1x` | Qua mốc `00:00`, Batch 1 Ngày 2, Batch 3 `previous_day` |
| `tlc-15m` | HDFS TLC thật (15p) | HDFS Parquet (`2025-01-20 08:00`) | `20x` | Kiểm chứng nhanh End-to-End trên dữ liệu thật |
| `tlc-90m` | HDFS TLC thật (90p) | HDFS Parquet (`2025-01-20 08:00`) | `20x` | Scalability, Serving 60m, Batch 2 `K=4`, Resource trên dữ liệu thật |

## Cách chạy nhanh
```powershell
# 1. Đảm bảo hạ tầng Docker đang chạy
docker compose up -d

# 2. Chạy trên bộ Fixture (so khớp tự động với expected.json)
.\.venv\Scripts\python.exe benchmark/run.py --workload W1
.\.venv\Scripts\python.exe benchmark/run.py --workload W2 --speed 10

# 3. Chạy trên dữ liệu HDFS TLC thật
.\.venv\Scripts\python.exe benchmark/run.py --workload tlc-15m
.\.venv\Scripts\python.exe benchmark/run.py --workload tlc-90m --speed 20

# 4. Phân tích một thư mục run đã có và lưu báo cáo vào benchmark/results/
.\.venv\Scripts\python.exe benchmark/run.py --analyze output/runs/tlc-20261224-133839-f9301031
```
