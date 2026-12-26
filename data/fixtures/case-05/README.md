# Case 05 — W4 Sparse + Multi-Window 90 phút (6 windows)

- **Workload:** W4 (Sparse) chạy 6 cửa sổ liên tiếp `[08:00, 09:30)` với 21 vùng (20 vùng thưa chỉ 0–1 chuyến).
- **Mục tiêu:**
  - Kiểm chứng `stream_serving_60m` tự động evict các phút cũ hơn 61 phút khi vượt mốc `09:01` mà không deadlock.
  - Kiểm chứng **Batch 2 Gradient (`K=4`)** chuyển sang `ok` từ cửa sổ thứ 4 (`09:00`) với chuỗi tăng đều `[2, 4, 6, 8]`.
  - Kiểm chứng **Batch 1 không đọc lại `history`** ở các cửa sổ 2..6 trong cùng ngày.
- **Kỳ vọng:** Cả 6 cửa sổ đều `reconciliation_status = equal`.
