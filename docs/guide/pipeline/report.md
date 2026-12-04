# Báo cáo phần Data Processing (Spark) · Mạnh

Báo cáo tóm tắt phần code Mạnh đã làm trên nhánh `demo/pipeline`, theo 9 guide trong `docs/guide/pipeline/`. Thuật ngữ theo [contracts.md](../contracts.md). Các giả định chưa chốt có mã G/T, tra trong [decisions.md](decisions.md).

## 1. Tóm tắt các task

| Guide | Nội dung | Tiến độ | File code (trong `src/nyc_taxi_pipeline/`) |
| --- | --- | --- | --- |
| [01](01-normalization-routing.md) | Chuẩn hóa và router ba loại sự kiện | Xong | `pipeline/normalization.py`, `pipeline/stream/router.py`, `shared/events.py`, `shared/windows.py` |
| [02](02-historical-baselines.md) | Batch 1: hai historical baseline | Xong | `pipeline/batch/historical_baseline.py` |
| [03](03-demand-gradients.md) | Batch 2: demand gradients | Xong | `pipeline/batch/demand_gradients.py` |
| [04](04-demand-alerts.md) | Stream 1: baseline alerts | Xong | `pipeline/stream/demand_alerts.py`, `request_repository.py`, `alert_publisher.py` |
| [05](05-ride-matching.md) | Stream 3: ride matching và dispatch | Xong, kho in-memory | `pipeline/stream/ride_matching.py` |
| [06](06-service-api.md) | Dispatch API và read API | Xong, chưa có authentication | `pipeline/service/api.py`, `client.py` |
| [07](07-daily-pickups.md) | Batch 3: daily pickup average | Xong | `pipeline/batch/daily_pickup_average.py` |
| [08](08-traffic-spikes.md) | Stream 2: traffic view và spike 15 giây | Xong | `pipeline/stream/traffic_view.py`, `demand_spikes.py` |
| [09](09-batch-summary.md) | Tổng hợp cuối và publish batch | Xong, publish ra file | `pipeline/batch/window_summary.py`, `archive_input.py`, `orchestrator.py`, `staging.py`, `watch.py`, `published.py` |
| ngoài guide | Admission ledger cho batch | Xong | `pipeline/stream/admission.py` |


**Chưa làm:**
- Repository đang là **in-memory** (kho giả trong bộ nhớ), chờ kho PostgreSQL/PostGIS của Bảo.
- Chưa chạy với Kafka và HDFS thật. Demo dùng file JSON Lines và ổ cục bộ.
- Hơn 50 điểm C/B/G trong [decisions.md](decisions.md) chưa họp chốt. Code đang theo cột Đề xuất.

## 2. Luồng hoạt động

```
                         Kafka topic (Chính replay)
                                  │
              ┌───────────────────┼─────────────────────────┐
              ▼                   ▼                         │
     Normalization + router   Admission ledger              │
     requests / pickups /     (accepted, duplicate,         │
     dropoffs / rejected       quarantined)                 │
        │      │      │           │                         │
        ▼      ▼      ▼           ▼                         │
   Stream 1  Stream 2  Stream 3   Archive snapshot (Chính) ◄┘
   alerts    traffic,  matching,        │        History manifest (Chính)
             spikes    dispatch         ▼                 │
        │      │      │         Batch cycle mỗi 15 phút ◄─┘
        │      │      │          Batch 1 · Batch 2 · Batch 3
        │      │      │          + batch_window_counts → publish
        ▼      ▼      ▼                 │
   taxi-alerts, repository  ◄───────────┘ (baseline, gradient nạp vào Stream 1)
        │
        ▼
   Service API (dispatch, read)
```

| Module | Input | Output | Ai dùng output |
| --- | --- | --- | --- |
| Normalization + router | Sự kiện JSON từ Kafka (demo: file JSON Lines) | 4 nhánh `requests`, `pickups`, `dropoffs`, `rejected`, đã validate và dedupe | Stream 1, 2, 3; batch (đọc lại từ archive) |
| Admission ledger | Sự kiện Kafka trước dedupe, kèm offset | Quyết định cho từng offset | Archive của Chính → snapshot |
| Batch cycle (1, 2, 3, tổng hợp) | Archive snapshot + history manifest | 6 bảng publish cùng lúc: `historical_baseline`, `demand_gradients`, `series_status`, `daily_pickup_averages`, `batch_window_counts`, `batch_runs` | Stream 1 (baseline, gradient), API, dashboard |
| Stream 1 | `requests` + baseline đã publish | Cảnh báo `baseline_crossing` lên `taxi-alerts`; `request_count` của `stream_window_counts` | Consumer cảnh báo, API |
| Stream 2 | `requests`, `pickups`, `dropoffs` | `stream_minute_counts`, cột lifecycle của `stream_window_counts`, view 60 phút; cảnh báo `demand_spike` | API, dashboard |
| Stream 3 | `requests`, `pickups`, `dropoffs` + quyết định từ API | Proposal, trip, pickup outbox, lịch dropoff | API; ingestion phát pickup/dropoff |
| Service API | HTTP JSON | Kết quả điều phối; dữ liệu đọc cho dashboard | Người dùng, dashboard |

Batch và stream tách nhau: batch không đọc số đếm của stream. Stream 1 chỉ đọc bản batch **đã publish**.

## 3. Chi tiết từng module

Đường dẫn file tính từ `src/nyc_taxi_pipeline/`. Quy tắc chung cho mọi module:
- window tính theo event time, giờ `America/New_York`, khoảng `[start, end)`;
- chạy lại cùng micro-batch hay cùng snapshot thì kết quả không đổi (idempotent).

### 3.1 Normalization và router (guide 01)

- **Input:** sự kiện JSON `schema_version = 2` gồm ba loại `ride_requested`, `pickup_completed`, `dropoff_completed`. Batch 1 còn đọc thêm Parquet history.
- **Output:** 4 nhánh `requests`, `pickups`, `dropoffs`, `rejected`, cùng số đếm chất lượng theo `reject_reason`.
- **Xử lý:**
  - Validate từng field. Thời gian phải có offset. Lỗi thì gán `reject_reason`.
  - Request có tọa độ lỗi vẫn tính demand (`demand_valid`), chỉ không được ghép (`match_eligible = false`).
  - Sự kiện của `replay_id` khác chỉ được đếm, không coi là lỗi.
  - Dedupe hai tầng trong watermark: theo `event_id`, rồi theo business key (ví dụ `request_id`).
  - Pickup và dropoff không bao giờ vào nhánh `requests`.

| File | Chức năng |
| --- | --- |
| [shared/events.py](../../../src/nyc_taxi_pipeline/shared/events.py) | Schema v2, tên event type, business key của từng loại |
| [shared/windows.py](../../../src/nyc_taxi_pipeline/shared/windows.py) | Hàm window 15 phút, bucket phút, bucket 15 giây, business date, slot; đặt timezone New York |
| [pipeline/normalization.py](../../../src/nyc_taxi_pipeline/pipeline/normalization.py) | Validate, `reject_reason`, `demand_valid`, `match_eligible`; chuẩn hóa Parquet history |
| [pipeline/stream/router.py](../../../src/nyc_taxi_pipeline/pipeline/stream/router.py) | Đọc Kafka hoặc file, chia 4 nhánh, dedupe, tổng hợp số liệu chất lượng |
| [pipeline/spark_session.py](../../../src/nyc_taxi_pipeline/pipeline/spark_session.py) | Tạo SparkSession dùng chung (timezone New York, tắt ANSI của Spark 4) |

### 3.2 Batch 1: historical baselines (guide 02)

- **Input:** request đã chuẩn hóa, lấy từ history manifest v2 (Parquet của Chính), cộng thêm request trong archive của phiên replay (G7). Kèm theo danh sách window đủ coverage, danh sách zone và `cutoff`.
- **Output:** bảng `historical_baseline`, mỗi dòng ứng với một `(baseline_type, zone_id, slot_15m, applies_on)` và có `request_sum`, `reference_windows`, `baseline_value`, `history_start`, `history_end`, `batch_version`.
- **Xử lý:**
  - `all_days`: lấy cùng slot 15 phút của các ngày trước ngày áp dụng.
  - `same_weekday`: lấy cùng slot và cùng thứ của các tuần trước.
  - `baseline_value = request_sum / reference_windows`. Window đủ coverage mà không có request vẫn được tính, với giá trị 0.
  - Không dùng dữ liệu của ngày áp dụng hay sau `cutoff`. Không có mẫu thì `baseline_value` là NULL.
  - Kết quả chỉ được stage. Bước publish do batch cycle làm (mục 3.5).

| File | Chức năng |
| --- | --- |
| [pipeline/batch/historical_baseline.py](../../../src/nyc_taxi_pipeline/pipeline/batch/historical_baseline.py) | Đọc manifest, chọn dữ liệu history, tính hai baseline, stage kết quả |
| [pipeline/batch/common.py](../../../src/nyc_taxi_pipeline/pipeline/batch/common.py) | Hàm chung của ba batch: kiểm scope, dedupe, lưới zone × window, ngày hiện tại |

### 3.3 Batch 2: demand gradients (guide 03)

- **Input:** request đã chuẩn hóa của snapshot, danh sách window đủ coverage, `cutoff`, tham số `K` (mặc định 4, tối thiểu 2).
- **Output:**
  - bảng `demand_gradients`: K−1 dòng mỗi zone, gồm `previous_count`, `current_count`, `gradient`, `series_end`;
  - bảng `series_status`: một dòng mỗi zone, cho biết tính được hay `insufficient_data` kèm lý do.
- **Xử lý:**
  - Lấy K window liên tiếp đã chốt, kết thúc ở window chốt gần nhất của ngày hiện tại.
  - `gradient = (count_sau − count_trước) / 15`, đơn vị request/phút.
  - Đầu ngày chưa đủ K window thì báo `not_enough_windows`, không lấy ngày trước bù. Chuỗi có window thiếu coverage thì báo `coverage_gap`.

| File | Chức năng |
| --- | --- |
| [pipeline/batch/demand_gradients.py](../../../src/nyc_taxi_pipeline/pipeline/batch/demand_gradients.py) | Tạo chuỗi K window, tính gradient và trạng thái chuỗi, stage kết quả |

### 3.4 Batch 3: daily pickup average (guide 07)

- **Input:** nhánh `pickups` của snapshot (mỗi trip một `pickup_completed`, trip ghép cũng chỉ tính một), danh sách window đủ coverage, `cutoff`.
- **Output:** bảng `daily_pickup_averages`, mỗi zone một dòng, gồm `pickup_trip_sum`, `active_window_count`, `average_pickup_trips`, `is_day_final` và các cột coverage.
- **Xử lý:**
  - Chỉ xét các window đã chốt của ngày hiện tại. Bỏ window có 0 pickup.
  - `average = tổng pickup / số window có pickup`. Cả ngày không có pickup thì kết quả là NULL.
  - `is_day_final` chỉ đúng khi ngày đã qua và đủ coverage (G5). Batch cycle tính thêm một dòng final cho ngày hôm trước.
  - Chỉ phục vụ dashboard, không kích hoạt cảnh báo.

| File | Chức năng |
| --- | --- |
| [pipeline/batch/daily_pickup_average.py](../../../src/nyc_taxi_pipeline/pipeline/batch/daily_pickup_average.py) | Tính trung bình pickup theo ngày, cột coverage, `is_day_final`, stage kết quả |

### 3.5 Tổng hợp cuối và batch cycle (guide 09)

- **Input:** archive snapshot do ingestion của Chính tạo. Snapshot gồm receipts, Kafka offset ranges, `cutoff`, coverage, cộng với admission ledger.
- **Output:** 6 bảng publish cùng một `batch_version`: kết quả của Batch 1, 2, 3, bảng `batch_window_counts` và `batch_runs`. Hiện ghi ra file `<output>/<batch_version>/`, kèm file dấu `_published.json` và con trỏ `latest`.
- **Xử lý:**
  1. `watch` quét thư mục snapshot. Mỗi snapshot mới chạy một batch cycle. Snapshot đã publish thì bỏ qua.
  2. Đọc snapshot một lần. Chỉ giữ offset nằm trong range và có quyết định `accepted` trong ledger.
  3. Chạy lần lượt Batch 1, 2, 3 và `batch_window_counts`. `batch_window_counts` gồm năm số đếm theo zone × window, tính độc lập từ sự kiện, không đọc số của stream.
  4. Đủ cả bốn thì **publish atomic**. Một bước lỗi thì đánh `failed` và không publish gì.
  5. Window chưa đủ coverage có số đếm là NULL (`pending`). Window đủ coverage mà không có sự kiện có số đếm là 0.

| File | Chức năng |
| --- | --- |
| [pipeline/batch/archive_input.py](../../../src/nyc_taxi_pipeline/pipeline/batch/archive_input.py) | Đọc và kiểm snapshot, áp admission ledger, chia nhánh bằng router |
| [pipeline/batch/window_summary.py](../../../src/nyc_taxi_pipeline/pipeline/batch/window_summary.py) | `batch_window_counts`: request, pickup trip, dropoff request, completed trip, shared trip |
| [pipeline/batch/orchestrator.py](../../../src/nyc_taxi_pipeline/pipeline/batch/orchestrator.py) | Một batch cycle: effective cutoff → ba batch → tổng hợp → publish |
| [pipeline/batch/staging.py](../../../src/nyc_taxi_pipeline/pipeline/batch/staging.py) | Stage từng nhánh, bảng `batch_runs`, publish atomic (in-memory) |
| [pipeline/batch/watch.py](../../../src/nyc_taxi_pipeline/pipeline/batch/watch.py) | Vòng quét snapshot mới, mỗi snapshot chạy một lần |
| [pipeline/batch/published.py](../../../src/nyc_taxi_pipeline/pipeline/batch/published.py) | Ghi và đọc bảng đã publish dạng file; nạp bản mới vào stream. Chỉ dùng tạm khi chưa có kho thật (G30) |
| [pipeline/batch/demo_snapshot.py](../../../src/nyc_taxi_pipeline/pipeline/batch/demo_snapshot.py) | Dữ liệu mẫu cho khối `__main__` và e2e, không dùng cho dữ liệu thật |

### 3.6 Stream 1: baseline alerts (guide 04)

- **Input:** nhánh `requests` từ router; cặp baseline đã publish của Batch 1; gradient đã publish của Batch 2.
- **Output:**
  - cảnh báo `baseline_crossing` gửi lên topic `taxi-alerts`;
  - `request_count`, snapshot baseline và `request_is_final` trong `stream_window_counts`.
- **Xử lý:**
  - Đếm request theo `(replay_id, scope_id, zone, window 15 phút)`.
  - Window mới thì lưu snapshot baseline. Snapshot này không đổi trong suốt window, kể cả khi batch publish bản mới.
  - Báo khi `prev_count <= baseline < current_count`. Vượt cả hai baseline cùng lúc thì gộp một message, kèm gradient mới nhất.
  - **Ack-then-write:** Kafka ack cảnh báo rồi mới ghi số đếm. Lần retry gửi lại đúng cảnh báo cũ, cùng ID.
  - Ghi absolute total kèm `update_version`, nên bản ghi cũ không đè được bản mới.
  - Khi watermark đi qua window thì chốt window đó và ghi dòng 0 cho zone không có request.

| File | Chức năng |
| --- | --- |
| [pipeline/stream/demand_alerts.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_alerts.py) | Đếm request 15 phút, xét vượt baseline, phát cảnh báo, chốt window |
| [pipeline/stream/request_repository.py](../../../src/nyc_taxi_pipeline/pipeline/stream/request_repository.py) | Interface và bản in-memory của `stream_window_counts`, baseline và gradient đã publish |
| [pipeline/stream/alert_publisher.py](../../../src/nyc_taxi_pipeline/pipeline/stream/alert_publisher.py) | Gửi cảnh báo lên Kafka (chờ ack) hoặc in ra console |
| [pipeline/stream/writer_version.py](../../../src/nyc_taxi_pipeline/pipeline/stream/writer_version.py) | `update_version = writer_generation × 10^9 + batch_id`, lưu trong checkpoint |

### 3.7 Stream 2: traffic view và spike (guide 08)

- **Input:** các nhánh `requests`, `pickups`, `dropoffs`; tham số spike `k` và `M`, bắt buộc truyền vào.
- **Output:**
  - `stream_minute_counts` (số đếm theo phút);
  - các cột lifecycle của `stream_window_counts`: pickup trip, dropoff request, completed trip, shared trip;
  - view pickup 60 phút;
  - cảnh báo `demand_spike` lên `taxi-alerts`.
- **Xử lý, phần traffic:**
  - Lưu sự kiện theo business key và bỏ sự kiện rơi vào bucket đã chốt.
  - Trip chỉ được tính completed khi đủ dropoff của mọi thành viên.
  - Ghi absolute total, rồi mới ghi watermark.
  - View trả tổng pickup trong `[t − 60 phút, t)`. Zone chưa có dữ liệu trả `null`, không trả 0.
- **Xử lý, phần spike:**
  - Đếm request theo bucket 15 giây.
  - Báo khi `R(t) > k × R(t − 15s)` và `R(t) > M`.
  - Một bucket chỉ được xét khi stream đã nhận bucket sau nó (grace 15 giây, G22).
  - Mỗi bucket báo tối đa một lần, ID ổn định.

| File | Chức năng |
| --- | --- |
| [pipeline/stream/traffic_view.py](../../../src/nyc_taxi_pipeline/pipeline/stream/traffic_view.py) | Số đếm phút, cột lifecycle 15 phút, chốt bucket, view 60 phút |
| [pipeline/stream/demand_spikes.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_spikes.py) | Đếm bucket 15 giây, xét spike, phát cảnh báo |

### 3.8 Stream 3: ride matching (guide 05)

- **Input:** các nhánh `requests` (chỉ request `match_eligible`), `pickups`, `dropoffs`; quyết định của người dùng gửi qua API.
- **Output:** trạng thái request, proposal, trip; pickup outbox và lịch dropoff để ingestion phát sự kiện.
- **Xử lý:**
  - Ghép hai request cùng phiên khi cả điểm đón và điểm trả cách nhau ≤ 500 m (haversine).
  - Người chờ lâu được ưu tiên, sau đó xét khoảng cách.
  - Hạn chờ mặc định 180 giây cho từng request. Hết hạn thì chờ người dùng gia hạn hoặc chọn đi riêng; hệ thống không tự chuyển sang đi riêng.
  - Đủ consent thì `commit_dispatch` tạo trip, pickup outbox và lịch dropoff trong một thao tác nguyên tử, nên retry hay gọi đồng thời không tạo hai trip.
  - Một vòng lặp riêng xử lý hết hạn ngay cả khi không có sự kiện mới.

| File | Chức năng |
| --- | --- |
| [pipeline/stream/ride_matching.py](../../../src/nyc_taxi_pipeline/pipeline/stream/ride_matching.py) | Interface và bản in-memory của kho điều phối, ghép cặp, dispatch, vòng lặp hết hạn, cập nhật trip từ pickup/dropoff |
| [pipeline/stream/lifecycle.py](../../../src/nyc_taxi_pipeline/pipeline/stream/lifecycle.py) | Không dùng. Phần cập nhật trip nằm trong `ride_matching.py`, để chạy cùng khóa với dữ liệu điều phối |

### 3.9 Service API (guide 06)

- **Input:** HTTP JSON. Mặc định chỉ nghe `127.0.0.1`.
- **Output:**
  - **Dispatch:** consent, gia hạn, đi riêng, chấp nhận hay từ chối proposal. Mỗi thao tác cần `expected_version` và `idempotency_key`; gọi lại cùng key thì nhận đúng kết quả cũ.
  - **Read:** baselines, trend, traffic (view 60 phút), daily-pickups, alerts, batch-runs.
- **Xử lý:**
  - API chạy cùng tiến trình stream (`run_stream.py --api-port`), dùng chung repository.
  - `run_api.py` chỉ đọc bản batch đã publish. Các endpoint cần dữ liệu stream trả `not_available`.

| File | Chức năng |
| --- | --- |
| [pipeline/service/api.py](../../../src/nyc_taxi_pipeline/pipeline/service/api.py) | `DispatchService`, `ReadService` và HTTP server |
| [pipeline/service/client.py](../../../src/nyc_taxi_pipeline/pipeline/service/client.py) | Client Python gọi API |

### 3.10 Admission ledger (bổ sung để nối với batch)

- **Input:** sự kiện Kafka trước dedupe, kèm topic, partition, offset.
- **Output:**
  - mỗi offset một quyết định `accepted`, `duplicate` hoặc `quarantined` kèm lý do, ghi vào journal theo định dạng archive của Chính đọc;
  - `coverage_statement` để tạo snapshot `confirmed`.
- **Xử lý:** xét theo thứ tự:
  1. Lỗi chuẩn hóa hoặc sai scope → `quarantined`.
  2. Trùng `event_id` hay business key → `duplicate`.
  3. Đến sau watermark của ledger → `quarantined` (`late`).
  4. Còn lại → `accepted`.

| File | Chức năng |
| --- | --- |
| [pipeline/stream/admission.py](../../../src/nyc_taxi_pipeline/pipeline/stream/admission.py) | Quyết định cho từng offset, journal cho archive, coverage statement |

Các script chạy những module trên: [run_batch.py](../../../scripts/run_batch.py) (`baseline`, `cycle`, `watch`), [run_stream.py](../../../scripts/run_stream.py) (các stream, kèm API), [run_api.py](../../../scripts/run_api.py) (API chỉ đọc).
