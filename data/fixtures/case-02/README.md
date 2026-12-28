# Case 02 · Ngoại lệ 1 cửa sổ 15 phút (Trùng lặp, JSON lỗi, Out-of-Order, Đồng thời đa vùng W09, Spike từ 0 & Late-after-Final)

- **Cửa sổ kiểm tra:** `[08:00, 08:15)` ngày thứ Hai `2025-01-20` (giờ New York `-05:00`).
- **Phạm vi vùng (3 vùng trong `taxi_zone_lookup.csv`):**
  - `161` — Midtown Center
  - `230` — Times Sq/Theatre District
  - `236` — Upper East Side North *(vùng không có sự kiện để test dòng 0)*
- **Ngưỡng áp dụng:** `spike_k = 2.0`, `spike_m = 5`, `spike_ewma_alpha = 0.5`.

---

## 1. Dữ liệu đầu vào (dạng rút gọn dễ đọc)

### 1.1. Lịch sử (`history.json`)

| Ngày lịch sử | Khung giờ | Vùng `161` | Vùng `230` | Vùng `236` |
| --- | --- | :---: | :---: | :---: |
| `2025-01-13` | `08:00–08:15` | `1` (`h2-01` lúc 08:02) | `0` | `0` |

---

### 1.2. Chuỗi sự kiện phát trong cửa sổ (`events.jsonl` — theo thứ tự thời gian đến, cố ý giữ 1 pickup đến trễ để test Out-of-Order)

| # | Giờ sự kiện (`event_at`) | Loại sự kiện | ID / Thành viên | Vùng | Quyết định Admission | Mục đích test / Bẫy cần bắt |
| :-: | :---: | --- | --- | :---: | :---: | --- |
| 1 | `08:01:00` | `ride_requested` | `u1` (`c02-req-u1`) | `161 → 161` | `accepted` | Request hợp lệ đầu tiên ở Zone `161`. |
| 2 | `08:01:00` | `ride_requested` | `u1` (`c02-req-u1`) | `161 → 161` | **`duplicate_event_id`** | **Bẫy trùng:** lặp nguyên `event_id` → bị loại, không cộng đúp. |
| 3 | *(lỗi)* | `{malformed-json...` | — | — | **`malformed_event`** | **Bẫy JSON hỏng:** bị cách ly, không làm sập Spark Admission. |
| 4 | `08:01:05` | `ride_requested` | `u2` (`c02-req-u2`) | `161 → 230` | `accepted` | Request hợp lệ thứ 2 ở Zone `161`. |
| 5–10 | `08:03:16`..`08:03:26` | 6× `ride_requested` | `z1..z6` | `230 → 230` | `accepted` (×6) | Bucket `08:03:00` có **0** req → bucket `08:03:15` nhảy lên **6** req (`> M=5`). |
| 11 | `08:04:00` | `ride_requested` | `z7` | `230 → 230` | `accepted` | Yêu cầu mới sau khoảng im lặng. S1 đánh giá bucket spike trước theo đồng hồ replay. |
| 12 | `08:06:00` | `dropoff_completed` | `t-tie-1` (`u1`) | `161` | `accepted` | **Out-of-order #1:** dropoff đến **TRƯỚC** pickup → tạm giữ `pending` ở S2. |
| 13 | `08:06:00` | `dropoff_completed` | `t-tie-1` (`u2`) | `230` | `accepted` | **Out-of-order #2 + Tie W09:** trùng đúng `08:06:00` với `u1` nhưng khác vùng (`230`). |
| 14 | `08:06:00` | `dropoff_completed` | `t-tie-1` (`intruder`) | `230` | `accepted` | **Bẫy thành viên lạ:** `intruder` không có trong `request_ids` → S2 gắn **`wrong_member`**, không đếm! |
| 15 | `08:02:00` *(đến sau #14)* | `pickup_completed` | `t-tie-1` (`u1, u2`) | `161` | `accepted` | **Cố ý đến muộn sau 3 dropoff `08:06:00`:** kích hoạt S2 resolve `u1`, `u2` thành `valid` & hoàn tất chuyến (`dropoff_ordered=false`). |

### 1.3. Sự kiện gửi SAU khi cửa sổ `[08:00, 08:15)` đã chốt (`late_after_final.jsonl`)

| # | Giờ sự kiện | Loại sự kiện | ID | Vùng | Quyết định Admission | Mục đích test |
| :-: | :---: | --- | --- | :---: | :---: | --- |
| 16 | `08:12:00` | `ride_requested` | `late-1` | `161` | **`late_after_final`** | **Quy tắc P01:** cửa sổ `08:00–08:15` đã chốt → cách ly, **không thay đổi số đã công bố**. |

---

## 2. Kết quả kỳ vọng (Expected Output)

### 2.1. Thống kê quyết định Admission (tổng 16 bản ghi)

| Quyết định | Số lượng | Bản ghi tương ứng |
| --- | :---: | --- |
| `accepted` | **13** | `u1`, `u2`, 3 dropoff (`u1`, `u2`, `intruder`), 1 pickup (`t-tie-1`), `z1..z7` |
| `duplicate_event_id` | **1** | Dòng #2 (`c02-req-u1` lặp lại) |
| `malformed_event` | **1** | Dòng #3 (`{malformed-json...`) |
| `late_after_final` | **1** | Dòng #16 (`late-1` lúc `08:12:00` gửi sau khi chốt cửa sổ) |

---

### 2.2. Các chuyến đi & Cách tính hoàn tất đồng thời đa vùng (W09)

| Mã chuyến | Chế độ | Thành viên hợp lệ | Thành viên bị loại | Đón lúc (Vùng) | Trả khách hợp lệ | Cách tính `completed_trip_count` |
| --- | :---: | --- | --- | --- | --- | --- |
| `t-tie-1` | **shared** | `u1`, `u2` | `intruder` (`wrong_member`) | `08:02:00` (`161`) | `u1`: `08:06:00` (`161`)<br/>`u2`: `08:06:00` (`230`) | Vì `u1` và `u2` trả **cùng lúc `08:06:00` ở 2 vùng khác nhau** và `dropoff_ordered=false`:<br/>• **Theo từng vùng:** Zone `161` tính `+1`, Zone `230` tính `+1`.<br/>• **Toàn hệ thống (`global`):** chỉ tính **`1`** chuyến hoàn tất (không cộng đúp thành 2!). |

---

### 2.3. Cảnh báo phát ra từ Stream 1 (`Kafka taxi-alerts`)

| Loại cảnh báo | Nguồn phát | Mốc áp dụng | Điều kiện đạt được | Ghi chú |
| --- | :---: | --- | --- | --- |
| **Demand Spike 15s** | **S1** | Bucket `08:03:15–08:03:30`, Zone `230` | `R_prev = 0`, trung vị `0`, `R_cur = 6 > M(5)` | Đúng 1 đợt, `ratio = null`, `reason = increase_from_zero`, EWMA lúc mở `3` |

---

### 2.4. Đối soát Batch vs Stream (`reconcile`) — Theo từng vùng & Toàn cục (`[08:00, 08:15)`)

| Phạm vi | `request` (B/S) | `pickup` (B/S) | `dropoff` (B/S) | `completed` (B/S) | `shared` (B/S) | Trạng thái | Ghi chú |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | --- |
| **Zone `161`** | `2 / 2` | `1 / 1` | `1 / 1` | **`1 / 1`** | `1 / 1` | **`equal`** | `u1, u2` (loại dup & `late-1`); trả `u1`; tính 1 tie-completion |
| **Zone `230`** | `7 / 7` | `0 / 0` | `1 / 1` | **`1 / 1`** | `0 / 0` | **`equal`** | `z1..z7`; trả `u2` (loại `intruder`); tính 1 tie-completion |
| **Zone `236`** | `0 / 0` | `0 / 0` | `0 / 0` | `0 / 0` | `0 / 0` | **`equal`** | Vùng 0 sự kiện vẫn có dòng `0` (`coverage = confirmed`) |
| **Toàn cục (`global`)** | **`9 / 9`** | **`1 / 1`** | **`2 / 2`** | **`1 / 1`** | **`1 / 1`** | **`equal`** | **Lưu ý W09:** tổng `completed` toàn cục là **`1`** (không phải `1 + 1 = 2`) |
