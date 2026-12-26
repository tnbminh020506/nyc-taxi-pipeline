# Case 03 — W1 Normal + 1x Velocity Burst & Edge Cases

- **Workload:** W1 (Normal) chạy ở `speed = 1x`, nén các cụm sự kiện trong vòng 1 giây.
- **Tổng sự kiện:** 126 bản ghi trong 1 cửa sổ `[08:00, 08:15)` + 1 bản ghi mở cửa sổ `08:15`.
- **Edge cases tích hợp:**
  - 20 cặp chuyến ghép (`shared_trip`) bắn dồn trong 1 giây (`08:01:00–08:01:01`), xen kẽ `dropoff_ordered = true/false`.
  - 1 chuyến ghép trả khách **đồng thời ở 2 vùng khác nhau** (`162` và `163`, tie-breaking cộng `completed_trip_count = 1` cho cả 2 vùng).
  - 10 sự kiện sát mép đóng cửa sổ `08:14:58–08:14:59.900` (gồm 3 yêu cầu `dropoff_zone_id = null` → `match_eligible = false`).
- **Kỳ vọng:** `reconciliation_status = equal`, vượt Baseline `35.0` tại vùng `161`.
