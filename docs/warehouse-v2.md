

Mình đã hoàn thiện toàn bộ **7 đầu mục Data Warehouse** theo bản thiết kế mới ngày 18/11 (`demo/mvp` commit `29e5954` — mô hình **3 Batch + 3 Stream + 3 Sự kiện**), đã test chạy thật trên **PostgreSQL 18 + PostGIS 3.6** và đẩy lên nhánh `demo/warehouse` (đồng bộ trực tiếp từ `demo/mvp` `29e5954`).

- **Môi trường thống nhất:** Python 3.13 (tương thích 3.12+), JDK 17 (cho Spark khi tích hợp), PostgreSQL 18 + PostGIS 3.6.
- **File test End-to-End duy nhất của phần Warehouse:** [`tests/e2e_warehouse.py`](../tests/e2e_warehouse.py) *(đã gọn sạch, không để nhiều file test vụn)*.

---

## 0. Bảng báo cáo tiến độ lần lượt từng Task (Task 01 → Task 07)

| Task | Tên công việc (`docs/guide/warehouse/`) | Trạng thái | Các file triển khai (`.py` & `.sql`) |
| :---: | :--- | :---: | :--- |
| **01** | [3.1 · Schema phân tích và vận hành](guide/warehouse/01-schema.md) | **Đã hoàn thành** | [`connection.py`](../src/nyc_taxi_pipeline/warehouse/connection.py), [`sql/schema.sql`](../src/nyc_taxi_pipeline/warehouse/sql/schema.sql) |
| **02** | [3.2 · Nạp bảng tra và dữ liệu vùng](guide/warehouse/02-zone-lookup.md) | **Đã hoàn thành** | [`zone_loader.py`](../src/nyc_taxi_pipeline/warehouse/zone_loader.py), [`sql/load/zone_lookup.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/zone_lookup.sql), [`connection.py`](../src/nyc_taxi_pipeline/warehouse/connection.py) |
| **03** | [3.2 · Công bố sau ba batch](guide/warehouse/03-batch-publication.md) | **Đã hoàn thành** | [`batch_repository.py`](../src/nyc_taxi_pipeline/warehouse/batch_repository.py), [`sql/load/baseline.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/baseline.sql), [`sql/load/gradients.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/gradients.sql), [`sql/load/daily_pickups.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/daily_pickups.sql), [`sql/load/batch_windows.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/batch_windows.sql) |
| **04** | [3.2 · Stream counts, phút và serving view](guide/warehouse/04-demand-storage.md) | **Đã hoàn thành** | [`demand_repository.py`](../src/nyc_taxi_pipeline/warehouse/demand_repository.py), [`minute_repository.py`](../src/nyc_taxi_pipeline/warehouse/minute_repository.py), [`batch_repository.py`](../src/nyc_taxi_pipeline/warehouse/batch_repository.py) *(đọc baseline/trend)*, [`sql/load/demand_windows.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/demand_windows.sql), [`sql/load/minute_counts.sql`](../src/nyc_taxi_pipeline/warehouse/sql/load/minute_counts.sql), [`sql/queries/traffic_dashboard.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/traffic_dashboard.sql) |
| **05** | [3.2 · Giao dịch điều phối và pickup outbox](guide/warehouse/05-matching-transactions.md) | **Đã hoàn thành** | [`matching_repository.py`](../src/nyc_taxi_pipeline/warehouse/matching_repository.py), [`schedule_repository.py`](../src/nyc_taxi_pipeline/warehouse/schedule_repository.py) *(claim/ack pickup outbox)*, [`sql/operations/matching.sql`](../src/nyc_taxi_pipeline/warehouse/sql/operations/matching.sql) |
| **06** | [Sơ đồ · Outbox, hoàn tất và retention vận hành](guide/warehouse/06-schedule-retention.md) | **Đã hoàn thành** | [`schedule_repository.py`](../src/nyc_taxi_pipeline/warehouse/schedule_repository.py), [`archive_repository.py`](../src/nyc_taxi_pipeline/warehouse/archive_repository.py), [`retention.py`](../src/nyc_taxi_pipeline/warehouse/retention.py), [`matching_repository.py`](../src/nyc_taxi_pipeline/warehouse/matching_repository.py) *(tạo outbox/lịch)*, [`sql/operations/lifecycle.sql`](../src/nyc_taxi_pipeline/warehouse/sql/operations/lifecycle.sql), [`sql/operations/retention.sql`](../src/nyc_taxi_pipeline/warehouse/sql/operations/retention.sql) |
| **07** | [3.3 · Đối soát batch–stream và dashboard](guide/warehouse/07-reconciliation.md) | **Đã hoàn thành** | [`sql/queries/compare_pickup_demand.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/compare_pickup_demand.sql), [`sql/queries/demand_trends.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/demand_trends.sql), [`sql/queries/traffic_dashboard.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/traffic_dashboard.sql), [`sql/queries/ride_lifecycle.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/ride_lifecycle.sql), [`sql/queries/reconcile_views.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/reconcile_views.sql), [`demand_repository.py`](../src/nyc_taxi_pipeline/warehouse/demand_repository.py), [`minute_repository.py`](../src/nyc_taxi_pipeline/warehouse/minute_repository.py), [`archive_repository.py`](../src/nyc_taxi_pipeline/warehouse/archive_repository.py) |

*(Tất cả 9 module `.py` đều đã gắn comment danh sách Task ở đầu file và có block `if __name__ == "__main__":` ở cuối file).*

---

## 1. Tổng quan phần Warehouse đã triển khai

Toàn bộ 26 file khung `# TODO` trong [`src/nyc_taxi_pipeline/warehouse/`](../src/nyc_taxi_pipeline/warehouse/) (10 module Python + 16 file SQL) và file kiểm thử End-to-End [`tests/e2e_warehouse.py`](../tests/e2e_warehouse.py) đã được triển khai theo đúng hợp đồng tại [`docs/guide/contracts.md`](guide/contracts.md):

### 1.1. Kiến trúc 18 bảng PostgreSQL / PostGIS ([`schema.sql`](../src/nyc_taxi_pipeline/warehouse/sql/schema.sql))

- **Danh mục (1 bảng):**
  - `taxi_zones`: khóa `(zone_id)`, có cột `geom geometry(MultiPolygon, 4326)` + GIST index. Không đặt FK cứng từ các bảng số liệu sang `taxi_zones` để giữ lại các mã vùng chưa có tên lookup khi đối soát (`LEFT JOIN`).
- **Phân tích Batch & Stream (7 bảng):**
  - `batch_runs`: khóa `(scope_id, batch_version)`, quản lý trạng thái từng nhánh `b1_status`, `b2_status`, `b3_status` và `publication_status` (barrier công bố nguyên tử).
  - `batch_window_counts`: khóa `(scope_id, batch_version, zone_id, window_start)`, lưu độc lập 5 chỉ số Batch (`request`, `pickup_trip`, `dropoff_request`, `completed_trip`, `shared_trip`).
  - `stream_window_counts`: khóa `(scope_id, zone_id, window_start)`, tách riêng version và cờ chốt cho 2 writer (`request_update_version` / `request_is_final` cho S1 và `lifecycle_update_version` / `lifecycle_is_final` cho S2), cờ `is_final` chung chỉ bật khi cả hai xong, đồng thời giữ cứng snapshot 2 baseline lúc mở cửa sổ.
  - `stream_minute_counts`: khóa `(replay_id, zone_id, minute_start)`, gán tổng tuyệt đối theo `update_version` (bỏ qua version cũ/retry) và giữ toàn bộ lịch sử phút trong PostgreSQL (không TTL 60 phút).
  - `historical_baseline`: khóa `(scope_id, batch_version, baseline_type, zone_id, slot_15m, weekday_key, applies_on)` với `weekday_key = 0` cho `all_days` và `1..7` cho `same_weekday`; ràng buộc `reference_windows = 0 => baseline_value IS NULL`.
  - `demand_gradients`: khóa `(scope_id, batch_version, zone_id, business_date, series_end, pair_index)`, giữ đủ $K$ khung và $K - 1$ gradient trong cùng ngày hiện tại (`trend_window_count >= 2`).
  - `daily_pickup_averages`: khóa `(scope_id, batch_version, zone_id, business_date)`, tách riêng `pickup_trip_sum` và `active_window_count` (chỉ tính khung $P > 0$; mẫu số 0 thì trung bình `NULL`).
- **Vận hành, Outbox & Lưu trữ (10 bảng):**
  - `ride_requests`: khóa `(replay_id, request_id)`, dùng `geography(Point, 4326)` + partial GIST index cho các request `waiting`.
  - `match_proposals`: partial unique index đảm bảo 1 request chỉ nằm trong tối đa 1 đề xuất `pending`, khoảng cách đón và đến đều `<= 500 m`.
  - `rejected_pairs`: khóa `(replay_id, request_low_id, request_high_id)` kèm `CHECK (request_low_id < request_high_id)` để từ chối A–B tự động chặn luôn B–A.
  - `trips` & `trip_requests`: khóa cứng ở mức DB `1 request = tối đa 1 trip`, unique `(replay_id, idempotency_key)` để retry trả cùng 1 trip.
  - `pickup_outbox` (`trip_id UNIQUE` — đúng 1 pickup/trip) & `scheduled_events` (`UNIQUE (replay_id, trip_id, request_id)` — đúng 1 lịch trả/thành viên).
  - `dedup_ledger`, `transition_journal` và `archive_receipts`.

### 1.2. Cơ chế chống xung đột & bảo toàn dữ liệu

- Trong [`matching_repository.py`](../src/nyc_taxi_pipeline/warehouse/matching_repository.py), mọi giao dịch giữ cặp (`reserve_pair`) và chốt chuyến (`commit_dispatch`) đều khóa 2 request theo thứ tự ID tăng dần (`ORDER BY request_id ASC FOR UPDATE`) để chống deadlock, kiểm tra `expected_version` và `idempotency_key`.
- `commit_dispatch` / `start_solo` tạo đồng thời `trips`, `trip_requests`, `pickup_outbox`, `scheduled_events`, `transition_journal` và `dedup_ledger` trong **cùng 1 transaction** (không gọi Kafka bên trong transaction).
- `retention.py` chặn dọn dữ liệu vận hành nếu thiếu receipt `committed` (`events` & `journal`) từ HDFS, không xóa request đang chờ/gia hạn, và tuyệt đối không xóa `dedup_ledger` hay các bảng phân tích (`stream_minute_counts`, `batch_window_counts`, `stream_window_counts`).

---

## 2. Hướng dẫn ghép nối trực tiếp cho Chính và Mạnh

Toàn bộ API công khai đã được export tại [`src/nyc_taxi_pipeline/warehouse/__init__.py`](../src/nyc_taxi_pipeline/warehouse/__init__.py). Hai bạn chỉ cần gọi hàm Python thuần (DTO/dict), không cần tự viết SQL rải rác.

### 2.1. Bàn giao cho Chính (`origin/demo/ingestion`)

Mình đã đọc trực tiếp `pickup_publisher.py`, `dropoff_simulator.py` và `event_archive.py` trên nhánh `origin/demo/ingestion` để căn khớp 100% Protocol:

| Module / Class của Bảo | Hàm cung cấp | Cách ghép với phía Chính |
| :--- | :--- | :--- |
| `ScheduleRepository(dsn)` ([`schedule_repository.py`](../src/nyc_taxi_pipeline/warehouse/schedule_repository.py)) | `claim_pickup`, `acknowledge_pickup`, `claim_dropoff`, `acknowledge_dropoff`, `quarantine_dropoff` | Truyền thẳng `ScheduleRepository(dsn)` vào `publish_pickup` và `publish_dropoff`. `claim_dropoff` chỉ nhả lịch khi `pickup_outbox.status = 'acked'`. |
| [`archive_repository.py`](../src/nyc_taxi_pipeline/warehouse/archive_repository.py) | `record_archive_receipt`, `read_archive_receipts`, `mark_journal_archived` | Nhận trực tiếp JSON receipt từ `event_archive.py` (`events` / `journal` / `admission`) làm điều kiện mở khóa cho `retention.py`. |
| [`zone_loader.py`](../src/nyc_taxi_pipeline/warehouse/zone_loader.py) | `load_zone_lookup(dsn, manifest_path=...)` | Tự đọc mục `zone_lookup` & `zone_boundaries` (`status=ready`) từ manifest, kiểm tra CRS `EPSG:4326`, có hook `hdfs_downloader`. |

### 2.2. Bàn giao cho anh Mạnh (`pipeline` — 3 Batch & 3 Stream)

| Nhánh của anh Mạnh | Module của Bảo | Luồng hàm gọi vào Warehouse |
| :--- | :--- | :--- |
| **Batch 1 / 2 / 3 & Tổng hợp cuối** | [`batch_repository.py`](../src/nyc_taxi_pipeline/warehouse/batch_repository.py) | `begin_batch_run` → `stage_baselines` / `stage_gradients` / `stage_daily_pickups` → `publish_batch_run(..., window_counts)` *(chỉ công bố nguyên tử khi cả 3 nhánh xong)*. |
| **Stream 1 (Cảnh báo baseline)** | [`batch_repository.py`](../src/nyc_taxi_pipeline/warehouse/batch_repository.py)<br>[`demand_repository.py`](../src/nyc_taxi_pipeline/warehouse/demand_repository.py) | Đọc ngưỡng bằng `read_baseline_pair` & `read_latest_trend`; sau Kafka ack gọi `upsert_stream_request_total` và chốt bằng `finalize_stream_window(..., writer="request")`. |
| **Stream 2 (Lưu lượng, Phút & Vòng đời)** | [`minute_repository.py`](../src/nyc_taxi_pipeline/warehouse/minute_repository.py)<br>[`demand_repository.py`](../src/nyc_taxi_pipeline/warehouse/demand_repository.py) | Ghi phút bằng `upsert_minute_total` *(đọc view 60p qua `read_rolling_60m_pickups`)*; ghi 4 count vòng đời 15p bằng `upsert_stream_lifecycle_totals` + `finalize_stream_window(..., writer="lifecycle")`. |
| **Stream 3 (Ghép 500m & Vòng đời)** | [`matching_repository.py`](../src/nyc_taxi_pipeline/warehouse/matching_repository.py)<br>[`schedule_repository.py`](../src/nyc_taxi_pipeline/warehouse/schedule_repository.py) | `register_ride_request` → `find_candidates` *(PostGIS 500m)* → `reserve_pair` → `commit_dispatch` / `start_solo` / `reject_pair` / `extend_request` / `expire_requests`; khi nhận `dropoff_completed` gọi `complete_request`. |

---

## 3. 5 File SQL Đối soát (Bước 3.3) & Bằng chứng kiểm thử

5 truy vấn trong [`src/nyc_taxi_pipeline/warehouse/sql/queries/`](../src/nyc_taxi_pipeline/warehouse/sql/queries/):

1. [`compare_pickup_demand.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/compare_pickup_demand.sql): đối soát điểm nóng theo snapshot 2 baseline của cửa sổ (không join `historical_baseline` hiện hành thay thế; trả `NULL` + lý do nếu thiếu hoặc bằng 0).
2. [`demand_trends.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/demand_trends.sql): trả đủ chuỗi $K$ khung và $K - 1$ gradient của phiên bản đã công bố.
3. [`traffic_dashboard.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/traffic_dashboard.sql): kết hợp rolling 60 phút từ `stream_minute_counts` với `daily_pickup_averages` (Batch 3).
4. [`ride_lifecycle.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/ride_lifecycle.sql): truy vết chuỗi `request → proposal → trip → pickup_outbox → scheduled_events → dropoff → archive_receipt → retention_eligible`.
5. [`reconcile_views.sql`](../src/nyc_taxi_pipeline/warehouse/sql/queries/reconcile_views.sql): `FULL OUTER JOIN` giữa `batch_window_counts` và `stream_window_counts`, hiện đủ 5 count, 5 delta và trạng thái `equal / pending / mismatch`.

### Kết quả chạy kiểm thử thật trên PostgreSQL 18 + PostGIS 3.6

- **Chạy [`tests/e2e_warehouse.py`](../tests/e2e_warehouse.py):** `Ran 7 tests — OK` (6 test hợp đồng offline + 1 test tích hợp end-to-end thật trên DB: nạp zone, barrier công bố 3 Batch, dual-writer S1/S2, chống ghi lùi phút `2→3→6→8`, ghép PostGIS 500m khác zone, khóa `claim_dropoff` trước `acknowledge_pickup`, đóng trip ghép khi đủ 2 người và chặn retention khi thiếu HDFS receipt).
- **Chạy trực tiếp 5/5 file SQL Bước 3.3 trên database `nyc_taxi`:**

```text
PostGIS version: 3.6 USE_GEOS=1 USE_PROJ=1 USE_STATS=1
[OK] compare_pickup_demand.sql: 1 row(s)
[OK] demand_trends.sql: 0 row(s)
[OK] traffic_dashboard.sql: 1 row(s)
[OK] ride_lifecycle.sql: 0 row(s)
[OK] reconcile_views.sql: 1 row(s)
  reconcile sample: {
    'zone_name': 'Midtown Center',
    'batch_request_count': 5, 'stream_request_count': 5,
    'batch_pickup_trip_count': 4, 'stream_pickup_trip_count': 4,
    'batch_shared_trip_count': 1, 'stream_shared_trip_count': 1,
    'reconciliation_status': 'equal', 'reconciliation_reason': 'exact_match'
  }
```

### Cách chạy lại bộ test trên máy có PostgreSQL/PostGIS

```bash
export POSTGRES_DSN="postgresql://postgres:<password>@localhost:5432/nyc_taxi"
python -m unittest tests/e2e_warehouse.py -v
```

*(Trên Windows PowerShell dùng `$env:POSTGRES_DSN = "postgresql://postgres:<password>@localhost:5432/nyc_taxi"`).*

---

## 4. 4 điểm nhờ Minh và cả nhóm chốt trước khi ghép toàn tuyến

1. **Cách merge nhánh Git:** Toàn bộ bản Warehouse v2 đã được đẩy sạch lên nhánh `demo/warehouse` (đi thẳng từ `demo/mvp` `29e5954`, 0 conflict khi merge vào `demo/mvp`).
2. **Điền 4 tham số còn `null` & chốt người làm API:** Trong [`configs/demo.example.yaml`](../configs/demo.example.yaml) còn `spike_multiplier` ($k > 1$), `spike_min_requests` ($M \ge 0$), `extension_duration_seconds` và `watermark_delay_seconds`. Nhờ nhóm chốt giá trị thử nghiệm (đặc biệt ngưỡng spike 15 giây để tránh bị quá nhiễu hoặc không nổ spike trên dữ liệu NYC) và thống nhất người triển khai `pipeline/service/api.py`.
3. **Góp ý nhỏ về `stream_window_counts` và đối chứng Batch–Stream:** Mình đã tách riêng `request_is_final` và `lifecycle_is_final` để S1 không bị kẹt chờ S2 khi có chuyến đi dài. Ngoài ra, khi Mạnh làm phần đối chứng dữ liệu muộn, nên giữ quy tắc cắt `cutoff` / `offset` chung cho cả hai phía thay vì để Batch đọc kết quả lọc riêng của Stream để đảm bảo tính độc lập khi bảo vệ.
4. **Phần trực quan hóa (Dashboard):** Hiện repo chưa có giao diện biểu đồ/bản đồ, nhưng dữ liệu và `traffic_dashboard.sql` đã sẵn sàng. Nếu Minh thấy cần một trang Dashboard nhẹ (Streamlit hoặc Power BI nối thẳng vào `nyc_taxi`) để buổi demo trực quan hơn thì báo mình làm thêm sau khi ghép xong luồng với Mạnh nhé.
