# Case 01 · Luồng chuẩn 1 cửa sổ 15 phút (Baseline + Spike 15s + Ghép 500m + Biên cửa sổ)

- **Cửa sổ kiểm tra:** `[08:00, 08:15)` ngày thứ Hai `2025-01-20` (giờ New York `-05:00`, `slot_15m = 32`).
- **Phạm vi vùng:** `161` (Midtown Center, Manhattan).
- **Ngưỡng áp dụng:** `spike_k = 2.0`, `spike_m = 5`, `spike_ewma_alpha = 0.5`, bán kính ghép `<= 500m`.

---

## 1. Dữ liệu đầu vào (dạng rút gọn dễ đọc)

### 1.1. Lịch sử tạo Baseline (`history.json`)

| Ngày lịch sử (thứ Hai) | Khung giờ | Vùng | Số request | Bản ghi |
| --- | --- | :---: | :---: | --- |
| `2025-01-06` | `08:00–08:15` | `161` | `2` | `h-01` (08:01), `h-02` (08:05) |
| `2025-01-13` | `08:00–08:15` | `161` | `4` | `h-03` (08:01), `h-04` (08:04), `h-05` (08:08), `h-06` (08:12) |

> **Kết quả Batch 1 (Baseline):** `all_days = (2 + 4) / 2 = 3.0`, `same_weekday = 3.0` (`reference_windows = 2`).

---

### 1.2. Chuỗi sự kiện phát vào hệ thống (`events.jsonl` — sắp xếp tăng dần theo `event_at`)

| # | Giờ sự kiện | Loại sự kiện | ID / Thành viên | Vùng (đón → trả) | Ghi chú nghiệp vụ / Mục đích test |
| :-: | :---: | --- | --- | :---: | --- |
| 1 | `08:01:02` | `ride_requested` | `r1` | `161 → 161` | Bucket `08:01:00` (#1). `match_eligible=true`, duration `120s`. |
| 2 | `08:01:08` | `ride_requested` | `r2` | `161 → 161` | Bucket `08:01:00` (#2). Cách `r1` **98.4m** (đón) & **83.7m** (trả) → **khớp ghép `<= 500m`**. |
| 3 | `08:01:12` | `pickup_completed` | `t-shared-1` (`r1, r2`) | `161` | Đón chung 2 khách `r1`, `r2` → tính **1 pickup**, **1 shared**. |
| 4 | `08:01:16` | `ride_requested` | `r3` | `161 → 161` | Bucket `08:01:15` (#1). Cách `r1` **522.6m** (> 500m) → **không ghép**, đi solo (`150s`). |
| 5 | `08:01:18` | `ride_requested` | `r4` | `161 → 161` | Bucket `08:01:15` (#2). Tổng req đạt **4 > baseline 3.0** → **kích hoạt Baseline Alert**. |
| 6 | `08:01:20` | `ride_requested` | `r5` | `161 → 161` | Bucket `08:01:15` (#3). Đã vượt baseline trước đó → **không bắn lại** Baseline Alert. |
| 7 | `08:01:22` | `ride_requested` | `r6` | `161 → 161` | Bucket `08:01:15` (#4). |
| 8 | `08:01:24` | `ride_requested` | `r7` | `161 → 161` | Bucket `08:01:15` (#5). |
| 9 | `08:01:26` | `ride_requested` | `r8` | `161 → 161` | Bucket `08:01:15` (#6). Bucket đạt **6 req** (trung vị của `[0,0,0,2]` là `0`, số đếm `> 5`) → **đủ điều kiện Spike 15s**. |
| 10 | `08:01:30` | `pickup_completed` | `t-solo-3` (`r3`) | `161` | Đón riêng 1 khách `r3` → tính **1 pickup**, **0 shared**. |
| 11 | `08:02:00` | `ride_requested` | `r9` | `161 → 161` | Yêu cầu mới sau bucket spike. S1 đánh giá bucket trước theo đồng hồ replay. |
| 12 | `08:03:12` | `dropoff_completed` | `t-shared-1` (`r1`) | `161` | Trả khách đầu (`08:01:12 + 120s`) → chuyến chưa hoàn tất (còn `r2`). |
| 13 | `08:04:00` | `dropoff_completed` | `t-solo-3` (`r3`) | `161` | Trả `r3` (`08:01:30 + 150s`) → **`t-solo-3` hoàn tất** tại `08:04:00`, vùng `161`. |
| 14 | `08:04:12` | `dropoff_completed` | `t-shared-1` (`r2`) | `161` | Trả khách cuối (`08:01:12 + 180s`) → **`t-shared-1` hoàn tất** tại `08:04:12`, vùng `161`. |
| 15 | `08:15:00` | `ride_requested` | `r10` | `161 → 161` | **Biên nửa mở:** đúng `08:15:00` thuộc cửa sổ kế `[08:15, 08:30)`, **không tính vào `08:00–08:15`**. |

*(Ghi chú: `r4..r9` chỉ phục vụ đẩy số đếm request để kích hoạt Baseline & Spike, `match_eligible = false` và không có pickup/dropoff trong cửa sổ này.)*

---

## 2. Kết quả kỳ vọng (Expected Output)

### 2.1. Các chuyến đi & Ghép cặp (`Trips` & `H3 Matching`)

| Mã chuyến | Chế độ | Khách thành viên | Đón lúc (Vùng) | Lượt trả từng khách | Hoàn tất lúc (Vùng) | Kết quả |
| --- | :---: | --- | --- | --- | --- | --- |
| `t-shared-1` | **shared** | `r1`, `r2` | `08:01:12` (`161`) | `r1`: `08:03:12` (`161`)<br/>`r2`: `08:04:12` (`161`) | `08:04:12` (`161`) | `completed` (ghép thành công, 1 pickup / 2 dropoff / 1 completed / 1 shared) |
| `t-solo-3` | **solo** | `r3` | `08:01:30` (`161`) | `r3`: `08:04:00` (`161`) | `08:04:00` (`161`) | `completed` (không ghép vì cách `r1` 522.6m > 500m) |
| *(không tạo trip)* | — | `r4..r9` | — | — | — | Chỉ tính vào `request_count` của `[08:00, 08:15)` |
| *(cửa sổ kế)* | — | `r10` | — | — | — | Thuộc cửa sổ `[08:15, 08:30)` (`request_count = 1`) |

---

### 2.2. Cảnh báo phát ra từ Stream 1 (`Kafka taxi-alerts`)

| Loại cảnh báo | Nguồn phát | Mốc áp dụng | Điều kiện đạt được | Số lượng cảnh báo |
| --- | :---: | --- | --- | :---: |
| **Baseline Crossing** | **S1** | Window `08:00–08:15`, Zone `161` | Tại `r4`: `prev = 3 <= 3.0 < current = 4` (gộp `all_days` & `same_weekday`) | **Đúng 1** (không bắn lặp ở `r5..r9`) |
| **Demand Spike 15s** | **S1** | Bucket `08:01:15–08:01:30`, Zone `161` | `R_prev = 2`, trung vị `0`, `R_cur = 6`, `ratio = null`, `reason = increase_from_zero`, EWMA lúc mở `3` | **Đúng 1** |

---

### 2.3. Đối soát Batch vs Stream (`reconcile`) & Serving 60p

**Cửa sổ `[08:00, 08:15)` — Zone `161` (cũng là tổng toàn hệ thống `global`):**

| Chỉ số | Batch | Stream | Delta | Giải thích ngắn |
| --- | :---: | :---: | :---: | --- |
| `request_count` | **9** | **9** | **0** | `r1..r9` (loại `r10` lúc `08:15:00`) |
| `pickup_trip_count` | **2** | **2** | **0** | `t-shared-1` + `t-solo-3` |
| `dropoff_request_count` | **3** | **3** | **0** | `r1` + `r2` + `r3` |
| `completed_trip_count` | **2** | **2** | **0** | `t-shared-1` + `t-solo-3` |
| `shared_trip_count` | **1** | **1** | **0** | Chỉ `t-shared-1` |
| **Trạng thái đối soát** | — | — | **`equal`** | Khớp tuyệt đối 5/5 chỉ số (`exact_match`) |

- **Serving View 60 phút (`stream_serving_60m`, Zone `161`):** `pickup_trip_count = 2`.
- **Cửa sổ kế `[08:15, 08:30)` (Zone `161`):** `request_count = 1` (`r10`), các chỉ số khác `= 0`.
