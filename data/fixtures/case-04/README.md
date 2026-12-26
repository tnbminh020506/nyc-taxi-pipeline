# Case 04 — W2 High Volume (5 đợt 1-giây × 240 events/s)

- **Workload:** W2 (High volume) chạy ở `speed = 1x`, nén **1.201 sự kiện** vào 5 đợt bùng nổ 1 giây (mỗi đợt 240 sự kiện/giây) trải đều 10 vùng (`161..170`).
- **Mục tiêu:** Đo thông lượng (Throughput) của `intake_batch`, Kafka, Spark S1/S2 và OLAP 3B ở tốc độ `1x`.
- **Kỳ vọng:** Toàn cục `400/400/400/400/0` (mỗi vùng `40/40/40/40/0`), `reconciliation_status = equal`, `restarts = 0`.
