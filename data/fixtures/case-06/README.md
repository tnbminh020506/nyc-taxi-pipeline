# Case 06 — W5 Skewed (85% tải dồn vào 1 vùng nóng `161`)

- **Workload:** W5 (Skewed) chạy 2 cửa sổ `[08:00, 08:30)`, trong đó **85% lưu lượng** dồn vào vùng `161` trong đúng 1 giây, 15% rải ra 15 vùng lạnh (`162..176`).
- **Mục tiêu:** Kiểm tra điểm nghẽn Data Skew (khóa vùng ở Spark S1, mật độ ô H3 trên RAM, khóa hàng OLTP 3A).
- **Kỳ vọng:** Cả 2 cửa sổ `reconciliation_status = equal`, vùng `161` đạt `85/85/85/85/0` mỗi cửa sổ.
