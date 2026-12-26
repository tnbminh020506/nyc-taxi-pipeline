# Case 07 — W6 Late Events, Out-of-Order, Trùng lặp & Dữ liệu bẩn (P04)

- **Workload:** W6 (Late & Dirty) chứa đầy đủ các edge-case khắt khe nhất của Admission và Stream S2:
  1. `dropoff_completed` đến **trước** `pickup_completed` (vẫn phải khớp và chốt chuyến `t2` ở vùng `162`).
  2. `dropoff_completed` sai thành viên (`wrong_member`, `r-ghost` không thuộc `t1`) → không được tính.
  3. Trùng `event_id` và trùng business key (`r1`) → loại 2 bản trùng.
  4. **Outlier năm `2099` (P04)** → phải bị cách ly `future_timestamp`, và bản ghi `r3` đến sau đó vẫn được **chấp nhận** (chứng minh watermark không bị đầu độc).
  5. `foreign_scope`, JSON lỗi cú pháp, thiếu múi giờ (`missing_timezone_offset`).
- **Kỳ vọng:** Vùng `161`: `3/2/1/1/0`, Vùng `162`: `0/0/1/1/0`, `reconciliation_status = equal`.
