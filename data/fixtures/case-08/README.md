# Case 08 — Đa ngày qua mốc nửa đêm `00:00` (`23:30 → 00:30`, 4 windows)

- **Workload:** Chạy xuyên nửa đêm từ Ngày 1 (`2025-01-20 23:30`) sang Ngày 2 (`2025-01-21 00:30`) ở `speed = 1x` (1 giờ thực tế).
- **Edge cases tích hợp:**
  - Chuyến `t-cross-mid` đón khách lúc `23:58` Ngày 1 ở vùng `161`, trả khách lúc `00:02` Ngày 2 ở vùng `162`.
  - Kiểm chứng Batch 1 tính lại Baseline cho Ngày 2 (`2025-01-21`) có gộp thêm dữ liệu Ngày 1 từ Archive mà không trùng History.
  - Kiểm chứng Batch 3 `is_day_final` & nhánh `previous_day` (`skipped_midnight_run` tại `00:00`, `included` tại `00:15`).
- **Kỳ vọng:** Cả 4 cửa sổ đều `reconciliation_status = equal`.
