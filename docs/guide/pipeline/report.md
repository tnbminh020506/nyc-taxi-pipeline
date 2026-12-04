# Báo cáo phần Data Processing (Spark) · Mạnh

Thuật ngữ bám theo [contracts.md](../contracts.md) và [giao-viec-demo-taxi.md](../giao-viec-demo-taxi.md). Mục [7](#7-thuật-ngữ) giải thích các thuật ngữ dùng trong báo cáo.

## 1. Tóm tắt

**Cả 9 task trong `docs/guide/pipeline/` đã có code chạy được.** Code được kiểm bằng khối chạy thử (`__main__`) của từng module và 4 kịch bản end-to-end trong [tests/e2e_pipeline.py](../../../tests/e2e_pipeline.py), chạy trong Docker với Python 3.13, JDK 17 và Spark 4.0.1 (xem [mục 3](#3-môi-trường-và-cách-chạy)).

Phạm vi kiểm thử hiện tại:
- dữ liệu lưu trong **in-memory repository** (kho giả trong bộ nhớ);
- file JSON Lines thay cho Kafka;
- ổ đĩa cục bộ thay cho HDFS.

Chưa chạy với Kafka, HDFS, PostgreSQL/PostGIS hay module thật của Chính và Bảo. Xem [mục 6](#6-giới-hạn-và-việc-còn-lại).

| # | Task theo guide | Trạng thái | File chính |
| --- | --- | --- | --- |
| 01 | [Normalization và router](01-normalization-routing.md) | Xong | `normalization.py`, `stream/router.py`, `shared/events.py`, `shared/windows.py` |
| 02 | [Batch 1: historical baselines](02-historical-baselines.md) | Xong | `batch/historical_baseline.py` |
| 03 | [Batch 2: demand gradients](03-demand-gradients.md) | Xong | `batch/demand_gradients.py` |
| 04 | [Stream 1: baseline alerts](04-demand-alerts.md) | Xong | `stream/demand_alerts.py`, `stream/request_repository.py`, `stream/alert_publisher.py` |
| 05 | [Stream 3: ride matching](05-ride-matching.md) | Xong; kho thật PostGIS chờ Bảo | `stream/ride_matching.py` |
| 06 | [Service API](06-service-api.md) | Xong; chưa có authentication | `service/api.py`, `service/client.py` |
| 07 | [Batch 3: daily pickups](07-daily-pickups.md) | Xong | `batch/daily_pickup_average.py` |
| 08 | [Stream 2: traffic và spikes](08-traffic-spikes.md) | Xong | `stream/traffic_view.py`, `stream/demand_spikes.py` |
| 09 | [Batch summary và publish](09-batch-summary.md) | Xong; publish ra file thay vì PostgreSQL | `batch/window_summary.py`, `batch/orchestrator.py`, `batch/staging.py` |

Thêm ngoài 9 task, để các phần chạy nối được với nhau:
- `stream/admission.py`: admission ledger cho batch;
- `batch/archive_input.py`: đọc archive snapshot;
- `batch/watch.py` và `batch/published.py`: vòng batch 15 phút và bản publish dạng file;
- các script trong `scripts/`.

## 2. Kiến trúc tổng quan

```
           Kafka topic (Chính replay)                       History manifest (Chính)
                     │                                               │
          ┌──────────▼──────────┐                                    │
          │ 01 normalization +  │  request / pickup / dropoff /      │
          │    router           │  rejected                          │
          └──┬───────┬──────┬───┘                                    │
             │       │      │                                        │
   ┌─────────▼──┐ ┌──▼─────────────┐ ┌──▼──────────────┐             │
   │ 04 Stream 1│ │ 08 Stream 2    │ │ 05 Stream 3     │             │
   │ baseline   │ │ minute counts, │ │ ride matching,  │             │
   │ alerts     │ │ lifecycle,     │ │ dispatch,       │             │
   │            │ │ 15s spikes     │ │ trip lifecycle  │             │
   └─────┬──────┘ └──────┬─────────┘ └──────┬──────────┘             │
         │ taxi-alerts   │ stream_minute_counts   │ trip, pickup outbox │
         ▼               ▼ stream_window_counts   ▼                     │
   ┌─────────────────────────────────────────────────────┐            │
   │  Repository (hiện là in-memory; sau thay kho Bảo)   │◄─── 06 API │
   └─────────────────────────────────────────────────────┘            │
                                                                      │
   admission ledger ──► archive snapshot (Chính) ──┐                  │
                                                   ▼                  ▼
                        ┌──────────────────────────────────────────────┐
                        │ 09 batch cycle mỗi 15 phút (orchestrator)    │
                        │   02 Batch 1 baselines                       │
                        │   03 Batch 2 gradients                       │
                        │   07 Batch 3 daily pickups                   │
                        │   window_summary → batch_window_counts       │
                        │   publish_batch_run (atomic)                 │
                        └──────────────────────┬───────────────────────┘
                                               │ published tables
                                               ▼
                         Stream 1 nạp baseline + gradient; API đọc
```

Nguyên tắc chung, áp dụng cho mọi phần:
- **Event time và múi giờ:** mọi window tính theo event time, múi giờ `America/New_York`, khoảng `[start, end)`. Window 15 phút, phút và bucket 15 giây dùng chung hàm trong `shared/windows.py`.
- **Idempotent:** chạy lại cùng micro-batch hay cùng snapshot thì kết quả không đổi. Stream ghi **absolute total** (tổng tuyệt đối), không cộng delta. Mỗi lần ghi kèm `update_version = writer_generation × 10^9 + batch_id`, nên bản ghi cũ không đè được bản mới.
- **Ack-then-write:** cảnh báo phải được Kafka ack rồi mới ghi số đếm tương ứng. Kafka lỗi thì không ghi số đếm đã vượt ngưỡng (ô đã có giữ nguyên tổng cũ; ô mới chỉ có một dòng tổng 0 để giữ snapshot baseline), và lần retry gửi lại đúng cảnh báo cũ (ID ổn định).
- **Mốc tiến độ:** các mốc closed-through, progress, watermark được lưu trong repository, ghi **sau cùng** mỗi lô và không bao giờ lùi.
- **Batch tách khỏi stream:** batch không đọc stream counts. Mọi bảng chỉ được publish khi cả ba nhánh xong.

## 3. Môi trường và cách chạy

| Mục | Phiên bản đang dùng |
| --- | --- |
| Docker image | `nyc-taxi-spark:py313` ([Dockerfile](../../../docker/spark/Dockerfile)) |
| Python | 3.13 |
| Spark | PySpark 4.0.1 (Scala 2.13), connector Kafka tải sẵn |
| JDK | 17 (Temurin JRE) |
| Cấu hình Spark | `spark.sql.ansi.enabled=false` (giữ hành vi NULL khi cast hỏng như bản 3.5) |
| Thư viện | [requirements-pipeline.txt](../../../requirements-pipeline.txt) |

Chạy trong Git Bash ở gốc repo:

```bash
docker build -t nyc-taxi-spark:py313 docker/spark
run() { MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:py313 "$@"; }

# Chạy thử một module
run python -m nyc_taxi_pipeline.pipeline.batch.demand_gradients

# Chạy thử mọi module
run bash -c 'for f in $(find src/nyc_taxi_pipeline/pipeline src/nyc_taxi_pipeline/shared -name "*.py" ! -name __init__.py ! -name clock.py | sort); do m=${f#src/}; m=${m%.py}; m=${m//\//.}; echo "== $m"; python -m $m || exit 1; done'

# Test end-to-end (kết quả ở output/pipeline-e2e/report.json)
run python tests/e2e_pipeline.py
```

Các script dùng khi demo:

| Script | Lệnh con / cờ chính | Làm gì |
| --- | --- | --- |
| [run_batch.py](../../../scripts/run_batch.py) | `baseline` | Khởi tạo Batch 1 từ history manifest |
| | `cycle --snapshot` | Một batch cycle: ba batch, `batch_window_counts`, publish |
| | `watch --snapshot-dir [--once]` | Mỗi 15 phút quét snapshot mới, mỗi snapshot chạy một lần |
| [run_stream.py](../../../scripts/run_stream.py) | `--queries alerts,lifecycle,spikes,matching,admission` | Chạy các streaming query chung một repository |
| | `--batch-output` | Nạp baseline và gradient đã publish |
| | `--api-port` | Mở API trên cùng tiến trình stream |
| [run_api.py](../../../scripts/run_api.py) | `--batch-output` | API chỉ đọc bản publish, không cần stream |

## 4. Chi tiết từng task

Mỗi task ghi ba ý:
- commit thực hiện;
- file và nội dung;
- cách đáp ứng tiêu chí hoàn thành của guide, kèm chỗ kiểm chứng.

Chỗ kiểm chứng ghi theo hai dạng:
- **demo `x.y`**: khối `__main__` của module, chạy bằng `python -m nyc_taxi_pipeline.x.y`;
- **e2e N**: kịch bản N của [tests/e2e_pipeline.py](../../../tests/e2e_pipeline.py): 1 admission → snapshot → batch, 2 stream + API, 3 chạy lại stream, 4 API chỉ đọc.

Các giả định chưa được nhóm chốt có mã G/T, tra trong [decisions.md](decisions.md).

### Task 01 · Normalization và router (guide 01)

**Commit:** `12fb88f`, bổ sung ở `5e5a609`.

| File | Nội dung |
| --- | --- |
| [shared/events.py](../../../src/nyc_taxi_pipeline/shared/events.py) | Schema v2 của ba event type, business key của từng loại theo contracts |
| [shared/windows.py](../../../src/nyc_taxi_pipeline/shared/windows.py) | Hằng số và hàm window 15 phút, phút, bucket 15 giây; ép Spark session timezone `America/New_York` |
| [pipeline/normalization.py](../../../src/nyc_taxi_pipeline/pipeline/normalization.py) | Parse JSON, validate từng field, gán `reject_reason`; cờ `demand_valid` và `match_eligible` tách riêng; chuẩn hóa history |
| [pipeline/stream/router.py](../../../src/nyc_taxi_pipeline/pipeline/stream/router.py) | Đọc Kafka hoặc file; chia request / pickup / dropoff / rejected; dedupe theo `event_id` và business key trong watermark; giữ Kafka metadata; đếm chất lượng theo `reject_reason` |
| [pipeline/spark_session.py](../../../src/nyc_taxi_pipeline/pipeline/spark_session.py) | Tạo SparkSession dùng chung |

Đáp ứng tiêu chí:
- **Đúng mốc biên:** window `[start, end)` theo giờ New York, kể cả ngày lùi giờ (demo `shared.windows`).
- **Retry không tăng count:** gửi lại cùng `event_id` hoặc cùng `request_id` chỉ đếm một lần (demo `pipeline.stream.router`). Chạy lại stream cùng checkpoint không đếm lại (e2e 3).
- **Pickup không tăng request:** demo `pipeline.stream.router`.
- **Tọa độ lỗi vẫn đếm:** request có tọa độ hỏng vẫn tính demand nhưng không được ghép (demo `pipeline.normalization`).
- **Dropoff đến trước pickup:** được giữ lại và chờ pickup. Phần state xuyên window nằm ở Stream 2 và Stream 3 (demo `pipeline.stream.traffic_view`).
- **Admission metadata cho batch:** làm ở Task 10 (`stream/admission.py`; demo `pipeline.stream.admission`).

### Task 02 · Batch 1: hai historical baseline (guide 02)

**Commit:** `c8be630`.

[batch/historical_baseline.py](../../../src/nyc_taxi_pipeline/pipeline/batch/historical_baseline.py) tính hai baseline:
- `all_days`: cùng slot 15 phút của các ngày trước;
- `same_weekday`: cùng slot, cùng thứ của các tuần trước.

Output gồm `request_sum`, `reference_windows`, `baseline_value`, `cutoff`, `applies_on`, `batch_version`, rồi **stage** (chưa publish).

Nguồn dữ liệu:
- đọc history qua manifest v2, gồm source version, coverage và zone lookup;
- trong batch cycle, cộng thêm dữ liệu archive của phiên replay (G7);
- không cho history và archive chồng lên nhau.

Đáp ứng tiêu chí:
- **Mẫu số và truy vết:** mỗi dòng có `reference_windows` và `batch_version` (demo `pipeline.batch.historical_baseline`, e2e 1).
- **Window rỗng:** window 0 request nhưng đủ coverage được tính là 0; window thiếu coverage bị bỏ (demo `pipeline.batch.historical_baseline`).
- **Không dùng tương lai:** không lấy dữ liệu của ngày áp dụng hay sau đó (demo `pipeline.batch.historical_baseline`).
- **Thiếu mẫu:** `baseline_value` là NULL (demo `pipeline.batch.historical_baseline`).
- **Retry không tăng mẫu:** dòng lặp không tăng mẫu (demo `pipeline.batch.historical_baseline`).
- **DST:** chính sách ngày đổi giờ nằm trong code; hiện **không còn kiểm tự động** cho Batch 1 (xem mục 6).
- **Không tự publish:** chỉ gọi `stage_baselines`; publish do Task 09 thực hiện (demo `pipeline.batch.staging`).

### Task 03 · Stream 1: baseline alerts (guide 04)

**Commit:** `b0e752d`, bổ sung ở `5e5a609`.

| File | Nội dung |
| --- | --- |
| [stream/demand_alerts.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_alerts.py) | Đếm request theo `(replay_id, scope_id, zone, window 15 phút)`; giữ baseline snapshot của window đang mở; phát `baseline_crossing` khi `prev <= baseline < current`; gộp hai loại baseline vào một message; ack-then-write; chốt window (G28); gắn trend từ Batch 2 (G27) |
| [stream/request_repository.py](../../../src/nyc_taxi_pipeline/pipeline/stream/request_repository.py) | Interface `StreamRequestRepository` (đề xuất cho Bảo) và bản in-memory. Writer request chỉ ghi các cột của mình (`request_count`, snapshot baseline, `request_is_final`) |
| [stream/alert_publisher.py](../../../src/nyc_taxi_pipeline/pipeline/stream/alert_publisher.py) | Publisher Kafka (chờ ack) và console |
| [stream/writer_version.py](../../../src/nyc_taxi_pipeline/pipeline/stream/writer_version.py) | `writer_generation` lưu trong checkpoint, dùng để tính `update_version` |

Đáp ứng tiêu chí:
- **Ví dụ 20/25 báo ở 21/26:** demo `pipeline.stream.demand_alerts`. Vượt cả hai mức cùng lúc thì gộp một message (cùng demo).
- **Baseline đã publish được dùng đúng:** e2e 2.
- **Retry không báo lặp:** demo `pipeline.stream.demand_alerts`; chạy lại stream cho cùng alert ID (e2e 3).
- **Kafka lỗi:** chưa ghi `request_count` (demo `pipeline.stream.demand_alerts`).
- **Snapshot cố định:** snapshot không đổi trong window đang mở, kể cả khi batch publish bản mới (demo `pipeline.stream.demand_alerts`).
- **Không ghi đè Stream 2:** writer request không chạm cột lifecycle (demo `pipeline.stream.request_repository`).
- **Chốt window:** zone không có request được ghi dòng 0 (e2e 2); dòng chỉ `is_final` khi cả hai writer đã chốt (demo `pipeline.stream.request_repository`).
- **Alert ID:** ổn định giữa hai lần chạy cùng đầu vào (e2e 3).

### Task 04 · Batch 2: gradients và Batch 3: daily pickups (guide 03, 07)

**Commit:** `dd7e5ab`.

| File | Nội dung |
| --- | --- |
| [batch/demand_gradients.py](../../../src/nyc_taxi_pipeline/pipeline/batch/demand_gradients.py) | K window liên tiếp đã chốt, cùng zone, scope và business day; `g = (count_sau − count_trước) / 15` request/phút. K mặc định 4, tối thiểu 2. Trả K counts, K−1 gradients, `series_end`; thiếu dữ liệu thì `series_status = insufficient_data` kèm lý do |
| [batch/daily_pickup_average.py](../../../src/nyc_taxi_pipeline/pipeline/batch/daily_pickup_average.py) | Dedupe `pickup_completed` theo `(replay_id, trip_id)`. Chọn window đã chốt từ đầu ngày có P > 0: `average = sum(P) / count`. Có `is_day_final`; ngày chưa xong thì là giá trị tạm tính |
| [batch/common.py](../../../src/nyc_taxi_pipeline/pipeline/batch/common.py) | Hàm dùng chung cho ba batch: kiểm scope, dedupe event, lưới zone × window, business day |
| [batch/staging.py](../../../src/nyc_taxi_pipeline/pipeline/batch/staging.py) | Stage kết quả từng nhánh; về sau thêm publish atomic (Task 06) |

Đáp ứng tiêu chí Batch 2:
- **Ví dụ 20, 35, 65, 50 → +1, +2, −1:** demo `pipeline.batch.demand_gradients`.
- **Đổi K đúng số phần tử:** demo `pipeline.batch.demand_gradients`.
- **Đầu ngày thiếu K:** báo thiếu, không lấy ngày trước bù (demo `pipeline.batch.demand_gradients`).
- **Không nối window thiếu coverage:** demo `pipeline.batch.demand_gradients`.

Đáp ứng tiêu chí Batch 3:
- **Ví dụ 2, 0, 6, 4 → 4:** demo `pipeline.batch.daily_pickup_average`.
- **Cả ngày 0 → NULL:** demo `pipeline.batch.daily_pickup_average`.
- **Qua ngày reset phạm vi:** pickup của ngày trước không cộng vào ngày hiện tại (demo `pipeline.batch.daily_pickup_average`).
- **Trip ghép hai request chỉ tính một:** e2e 1 (3 trip từ 4 request đã đón).
- **Chỉ phục vụ dashboard:** không dùng để kích hoạt cảnh báo; không module stream nào đọc bảng này.

### Task 05 · Đọc archive snapshot và đếm batch window (guide 09, phần 1)

**Commit:** `1ca9c50`.

| File | Nội dung |
| --- | --- |
| [batch/archive_input.py](../../../src/nyc_taxi_pipeline/pipeline/batch/archive_input.py) | Đọc snapshot v1 của ingestion (receipts, Kafka offset ranges, coverage, admission ledger). Chỉ giữ offset trong range và có quyết định `accepted`; chuẩn hóa bằng cùng code của Task 01; tính các window được coverage phủ |
| [batch/window_summary.py](../../../src/nyc_taxi_pipeline/pipeline/batch/window_summary.py) | `batch_window_counts`: `request_count`, `pickup_trip_count`, `dropoff_request_count`, `completed_trip_count`, `shared_trip_count` theo zone × window, tính độc lập từ event của snapshot (không đọc stream counts) |

Đáp ứng tiêu chí:
- **Ví dụ 5/4/5/4/1 đúng:** demo `pipeline.batch.window_summary`.
- **Trip ghép:** chỉ completed khi đủ dropoff của mọi thành viên (demo `pipeline.batch.window_summary`).
- **Archive chưa đủ thì pending:** window chưa phủ là NULL (demo `pipeline.batch.window_summary`), window phủ mà rỗng là 0 (e2e 1).
- **Offset ngoài range của snapshot bị bỏ:** demo `pipeline.batch.archive_input`.

### Task 06 · Batch orchestrator và publish atomic (guide 09, phần 2)

**Commit:** `483680f`.

| File | Nội dung |
| --- | --- |
| [batch/orchestrator.py](../../../src/nyc_taxi_pipeline/pipeline/batch/orchestrator.py) | `run_batch_cycle`: `effective_cutoff` → Batch 1, 2, 3 và window summary trên cùng snapshot → chờ cả ba → `publish_batch_run`. Lỗi một nhánh thì đánh `failed`, không publish. Retry cùng `batch_version`. Batch 3 tính thêm hàng `is_day_final` cho ngày hôm trước (G17) |
| [batch/staging.py](../../../src/nyc_taxi_pipeline/pipeline/batch/staging.py) | `begin_batch_run`, `mark_batch_failed`, `publish_batch_run` (tất cả hoặc không); bảng `batch_runs` |
| [scripts/run_batch.py](../../../scripts/run_batch.py) | Lệnh `baseline` và `cycle` |

Đáp ứng tiêu chí:
- **Một nhánh lỗi không lộ nửa run:** demo `pipeline.batch.orchestrator`, `pipeline.batch.staging`.
- **Retry:** chạy lại cùng version thì publish được; run đã publish không bị tính lại (demo `pipeline.batch.orchestrator`).
- **Đối soát độc lập:** số publish khớp với số tính tay từ event cùng cutoff (e2e 1).

### Task 07 · Stream 2, phần 1: minute counts, lifecycle và view 60 phút (guide 08)

**Commit:** `2acd268`.

[stream/traffic_view.py](../../../src/nyc_taxi_pipeline/pipeline/stream/traffic_view.py) gồm:
- Bảng `stream_minute_counts`: tổng theo phiên–zone–phút. Mỗi trigger ghi absolute total, ví dụ delta 2, 1, 3, 2 thành 2, 3, 6, 8.
- **Lifecycle writer:** ghi các cột ngoài request của `stream_window_counts`: pickup trip, dropoff request, completed trip, shared trip. Completed trip được đếm khi đủ dropoff của thành viên; state giữ xuyên window.
- **Chốt bucket:** bucket chốt khi watermark của phiên đi qua; zone trong `--zones` không có event thì được ghi dòng 0.
- `serving_view`: tổng pickup trong `[t − 60m, t)`. Zone không có dữ liệu trả `None`, không giả 0 (T27). Dữ liệu cũ vẫn giữ trong repository.

Đáp ứng tiêu chí:
- **Retry hoặc stale write không đổi tổng:** demo `pipeline.stream.traffic_view`.
- **61 phút dữ liệu chỉ 60 phút trong view:** demo `pipeline.stream.traffic_view`; view đủ 60 phút chốt (e2e 2).
- **Trip ghép:** đếm 1 pickup và 2 dropoff (demo `pipeline.stream.traffic_view`).
- **Mọi zone có dòng:** zone không có event được ghi dòng 0 (e2e 2).

### Task 08 · Stream 2, phần 2: spike 15 giây (guide 08)

**Commit:** `076e8d4`.

[stream/demand_spikes.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_spikes.py) tính `R(t)` là số request mới trong `[t − 15s, t)`. Điều kiện spike là `R(t) > k × R(t − 15s)` AND `R(t) > M`.

Cách đánh giá:
- `k` và `M` bắt buộc truyền vào, không có default (theo bảng tham số của giao-viec).
- Bucket chỉ được xét khi dữ liệu đã đi quá nó `grace_seconds`, mặc định 15 (G22).
- Spike dùng bucket 15 giây riêng, không dùng tổng phút.
- Alert ID ổn định. Cảnh báo không bị thu hồi; dữ liệu muộn có thể kích hoạt đúng một lần.

Đáp ứng tiêu chí:
- **k = 2, M = 5:** 3 → 7 cảnh báo, 3 → 6 không, 0 → 6 báo `increase_from_zero` (demo `pipeline.stream.demand_spikes`).
- **Bucket đầu phiên không bị xét:** demo `pipeline.stream.demand_spikes`.
- **Dữ liệu muộn chỉ kích hoạt một lần:** demo `pipeline.stream.demand_spikes`.
- **Chạy lại không đổi gì:** cùng alert ID và cùng tổng (e2e 3).

### Task 09 · Stream 3: ride matching và dispatch API (guide 05, 06)

**Commit:** `dd3192d`.

| File | Nội dung |
| --- | --- |
| [stream/ride_matching.py](../../../src/nyc_taxi_pipeline/pipeline/stream/ride_matching.py) | Interface `MatchingRepository` (đề xuất cho Bảo) và bản in-memory. Ghép theo các điều kiện: cùng phiên và scope, request còn hạn, hai khoảng cách ≤ 500 m (haversine), zone không là điều kiện. Chọn ứng viên theo thời gian chờ → khoảng cách → ID. `reserve_pair` → `commit_dispatch` tạo trip, pickup outbox và lịch dropoff một cách nguyên tử. Hạn chờ 3 phút riêng từng request; hết hạn thì chờ gia hạn, không tự chuyển solo. Cặp đã từ chối không đề xuất lại. `MatchingLoop` vẫn chạy hạn chờ khi không có event mới. Có simulation clock (`ScaledClock`) |
| [service/api.py](../../../src/nyc_taxi_pipeline/pipeline/service/api.py) | `DispatchService` cho consent, extension, solo, accept/reject proposal; mọi thao tác có `expected_version` và `idempotency_key`. HTTP JSON chạy bằng `http.server` của thư viện chuẩn (G26) |
| [service/client.py](../../../src/nyc_taxi_pipeline/pipeline/service/client.py) | `DispatchClient` gọi API bằng `urllib` |
| [stream/lifecycle.py](../../../src/nyc_taxi_pipeline/pipeline/stream/lifecycle.py) | **Không dùng.** Cập nhật trip từ pickup và dropoff nằm trong `ride_matching.py`, để chạy dưới cùng khóa với dữ liệu điều phối (ghi chú trong file) |

Đáp ứng tiêu chí Stream 3:
- **Hai request ghép thành một pickup và hai dropoff:** demo `pipeline.stream.ride_matching`; qua stream và HTTP (e2e 2).
- **Concurrent hoặc retry không tạo hai trip:** demo `pipeline.stream.ride_matching`.
- **Timeout vẫn tiến khi vắng event:** demo `pipeline.stream.ride_matching`.
- **Giới hạn 500 m:** demo `pipeline.stream.ride_matching`.

Đáp ứng tiêu chí API:
- **Không hỏi lại consent:** consent gửi trước proposal vẫn được dùng (demo `pipeline.stream.ride_matching`).
- **Sai consent hoặc version bị từ chối:** demo `pipeline.service.api`.
- **Retry cùng kết quả:** demo `pipeline.service.api`.
- **Gia hạn, solo, timeout:** mỗi thao tác chỉ thực hiện một chuyển trạng thái hợp lệ (demo `pipeline.service.api`).

### Task 10 · Nối các phần và read API (guide 01, 04, 06, 09)

**Commit:** `5e5a609`.

| File | Nội dung |
| --- | --- |
| [stream/admission.py](../../../src/nyc_taxi_pipeline/pipeline/stream/admission.py) | **Admission ledger** ghi quyết định cho từng Kafka offset của phiên: `accepted`, `duplicate` hoặc `quarantined` (G29). Ghi vào journal đúng format mà `event_archive` của Chính kiểm. `coverage_statement` tạo coverage `confirmed` cho snapshot |
| [stream/demand_alerts.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_alerts.py), [request_repository.py](../../../src/nyc_taxi_pipeline/pipeline/stream/request_repository.py) | Stream 1 chốt window (`request_is_final`, dòng 0) và gắn gradient đã publish vào cảnh báo (`read_latest_trend`) |
| [batch/watch.py](../../../src/nyc_taxi_pipeline/pipeline/batch/watch.py) | `watch_once`: quét thư mục snapshot; mỗi snapshot mới chạy một batch cycle, ghi bảng → file dấu `_published.json` → con trỏ `latest` |
| [batch/published.py](../../../src/nyc_taxi_pipeline/pipeline/batch/published.py) | Ghi và đọc bảng đã publish dạng file. `BatchOutputLoader` nạp phiên bản mới vào repository của stream. Chỉ dùng tạm khi chưa có kho thật (G30) |
| [service/api.py](../../../src/nyc_taxi_pipeline/pipeline/service/api.py) | `ReadService` với các endpoint đọc: baselines, trend, traffic (view 60 phút), daily-pickups, alerts, batch-runs |
| [scripts/run_stream.py](../../../scripts/run_stream.py), [run_api.py](../../../scripts/run_api.py) | `--queries admission`, `--batch-output`, `--api-port`; API chỉ đọc |

Đáp ứng tiêu chí:
- **Snapshot confirmed với số đếm thật:** ledger → snapshot `confirmed` → batch publish số đếm thật, không còn NULL (e2e 1).
- **Mỗi snapshot chỉ chạy một lần:** lần `watch --once` thứ hai bỏ qua (e2e 1, demo `pipeline.batch.watch`).
- **Dispatch qua HTTP:** chạy stream cùng API và điều phối một trip bằng HTTP (e2e 2).
- **API chỉ đọc:** đọc được bản publish, endpoint cần stream trả `not_available` (e2e 4).

## 5. Bảng file → task trong guide

Đường dẫn tính từ `src/nyc_taxi_pipeline/`. Cột "Guide" là số file trong `docs/guide/pipeline/`.

| File | Guide | Vai trò |
| --- | --- | --- |
| `shared/events.py` | 01 | Schema v2, event type, business key |
| `shared/windows.py` | 01 (dùng ở mọi task) | Window 15 phút, phút, 15 giây; timezone New York |
| `pipeline/normalization.py` | 01 | Validate, `reject_reason`, `demand_valid`, `match_eligible` |
| `pipeline/spark_session.py` | chung | Tạo SparkSession |
| `pipeline/stream/router.py` | 01 | Đọc Kafka/file, chia nhánh, dedupe, quality counts |
| `pipeline/batch/historical_baseline.py` | 02 | Batch 1 |
| `pipeline/batch/demand_gradients.py` | 03 | Batch 2 |
| `pipeline/batch/daily_pickup_average.py` | 07 | Batch 3 |
| `pipeline/batch/common.py` | 02, 03, 07, 09 | Hàm chung của batch |
| `pipeline/batch/archive_input.py` | 09 | Đọc archive snapshot làm input chung của batch cycle |
| `pipeline/batch/window_summary.py` | 09 | `batch_window_counts` |
| `pipeline/batch/orchestrator.py` | 09 | Batch cycle: ba nhánh → publish |
| `pipeline/batch/staging.py` | 02, 03, 07, 09 | Stage, `batch_runs`, publish atomic |
| `pipeline/batch/watch.py` | 09 | Vòng batch 15 phút |
| `pipeline/batch/published.py` | 04, 09 | Bản publish dạng file (tạm thời) |
| `pipeline/batch/demo_snapshot.py` | chung | Dữ liệu mẫu cho khối `__main__` và e2e (không dùng cho dữ liệu thật) |
| `pipeline/stream/demand_alerts.py` | 04 | Stream 1 |
| `pipeline/stream/request_repository.py` | 04, 08 | Repository của `stream_window_counts` (Stream 1 và 2 dùng chung) |
| `pipeline/stream/alert_publisher.py` | 04, 08 | Gửi `taxi-alerts` |
| `pipeline/stream/writer_version.py` | 04, 08 | `writer_generation`, `update_version` |
| `pipeline/stream/traffic_view.py` | 08 | Stream 2: phút, lifecycle, view 60 phút |
| `pipeline/stream/demand_spikes.py` | 08 | Stream 2: spike 15 giây |
| `pipeline/stream/ride_matching.py` | 05 | Stream 3 và trip lifecycle |
| `pipeline/stream/lifecycle.py` | 05 | Không dùng (xem Task 09) |
| `pipeline/stream/admission.py` | 01, 09 | Admission ledger cho batch |
| `pipeline/service/api.py` | 06 | Dispatch API và read API |
| `pipeline/service/client.py` | 06 | Client |
| `scripts/run_batch.py` | 02, 09 | CLI batch |
| `scripts/run_stream.py` | 01, 04, 05, 08 | CLI stream |
| `scripts/run_api.py` | 06 | CLI read API |

`shared/clock.py` và các script `run_ingestion.py`, `replay_taxi_stream.py`, … là phần của Chính, vẫn là khung TODO trên nhánh này.

## 6. Giới hạn và việc còn lại

| Việc | Ảnh hưởng | Cần ai |
| --- | --- | --- |
| Repository đều là in-memory, mất khi dừng tiến trình | Chưa ghi PostgreSQL/PostGIS. Ledger chưa được archive của Chính đọc | Bảo: kho thật theo các interface `*Repository` |
| Chưa chạy với Kafka, HDFS thật | Demo hiện dùng file JSON Lines và snapshot giả | Chính |
| `event_at` thiếu offset làm `publish_snapshot` từ chối snapshot `confirmed` (T37) | Có thể chặn batch trên dữ liệu thật | Chính |
| Chưa có script gọi `coverage_statement` khi tạo snapshot | Snapshot thật chưa có coverage `confirmed` | Chính và Mạnh |
| "Bản publish mới nhất" tính theo thứ tự publish (T38) | Snapshot cũ retry thành công sau bản mới hơn sẽ làm stream lùi về baseline cũ | Nhóm trưởng chốt G27, G30 |
| API chưa có authentication (T34) | Chỉ nghe `127.0.0.1` mặc định | Nhóm |
| `tests/ingestion_contract.py` là bản chép logic ingestion (commit `7aa1cfd`) | Ingestion đổi thì e2e không tự phát hiện | Mạnh, Chính: thay bằng import khi ghép nhánh |
| Unit test chi tiết đã bỏ; còn demo module và e2e | Ít ca biên được kiểm tự động hơn, ví dụ DST của Batch 1, offset nằm trong hai receipt, Kafka publisher khi broker không ack | Mạnh |
| E2e chỉ chạy với file JSON Lines và in-memory repository | Chưa kiểm đường Kafka (gồm `--queries admission`), HDFS, PostgreSQL trên Spark 4 | Chính, Bảo, Mạnh |
| Spark 4 đã tắt ANSI để giữ hành vi cũ | Phiên Spark tạo ngoài `build_spark` sẽ chạy ANSI và xử lý dữ liệu hỏng khác đi | Cả nhóm: luôn dùng `build_spark` |
| Hơn 50 dòng C/B/G trong `decisions.md` chưa có kết quả | Code đang theo cột Đề xuất | Họp nhóm |

## 7. Thuật ngữ

| Thuật ngữ | Nghĩa trong project |
| --- | --- |
| **event time** | Thời điểm trong sự kiện (`requested_at`, `event_at`), dùng để chia window; khác processing time |
| **window** | Khoảng 15 phút `[start, end)` theo giờ New York; **bucket** là khoảng 15 giây hoặc 1 phút |
| **slot** | Vị trí của window trong ngày (0–95), dùng để so baseline giữa các ngày |
| **watermark** | Mốc "dữ liệu cũ hơn mốc này coi là muộn" = event time lớn nhất trừ độ trễ cho phép |
| **closed-through / final** | Window đã chốt, số không đổi nữa. `is_final` chỉ đúng khi cả writer request và writer lifecycle đã chốt |
| **coverage** | Khoảng thời gian mà input được xác nhận là đủ: `confirmed`, `pending`, `provisional` |
| **scope / replay** | `scope_id`: phạm vi dữ liệu (history hay một phiên replay); `replay_id`: một lần phát lại |
| **business key** | Khóa nghiệp vụ dùng để dedupe, ví dụ `request_id`, `(trip_id, request_id)` |
| **micro-batch** | Một lần xử lý của Spark Structured Streaming (`foreachBatch`) |
| **checkpoint** | Thư mục Spark lưu offset và state để restart không đếm lại |
| **absolute total / upsert** | Ghi tổng tuyệt đối đè lên dòng cũ, không cộng delta, nên retry an toàn |
| **update_version** | `writer_generation × 10^9 + batch_id`; dòng có version nhỏ hơn không đè được dòng lớn hơn |
| **ack-then-write** | Chờ Kafka xác nhận đã nhận cảnh báo rồi mới ghi repository |
| **idempotent / idempotency_key** | Gọi lại nhiều lần cho cùng kết quả; API nhớ key của lời gọi đã thành công |
| **snapshot** | Tập input bất biến của một batch cycle: receipts, Kafka offset ranges, cutoff, coverage |
| **admission ledger** | Bảng quyết định nhận hay loại từng Kafka offset, để batch tái lập đúng input |
| **cutoff / effective cutoff** | Mốc chốt dữ liệu của batch; effective cutoff là mốc 15 phút gần nhất không sau cutoff |
| **stage / publish** | Stage: ghi kết quả nháp của từng nhánh. Publish: công bố cả run một lần, nguyên tử |
| **batch_version** | Tên của một batch cycle, mặc định `run-<input_snapshot_id>` |
| **repository** | Lớp truy cập kho dữ liệu; hiện là in-memory, sau thay bằng PostgreSQL của Bảo |
| **outbox** | Bản ghi pickup cần phát, tạo trong cùng giao dịch với trip để không mất hay phát trùng |
| **consent_reference** | Bằng chứng đồng ý ghép chuyến của từng người dùng, gửi qua API |

## 8. Gợi ý thứ tự review

1. Đọc [mục 2](#2-kiến-trúc-tổng-quan) và [contracts.md](../contracts.md) để nắm luồng.
2. Đọc `shared/windows.py` → `normalization.py` → `stream/router.py`: quy tắc chung mà mọi phần dùng.
3. Đọc batch theo đường đi của một cycle: `archive_input.py` → ba batch → `window_summary.py` → `orchestrator.py` → `staging.py`.
4. Đọc stream: `demand_alerts.py` → `traffic_view.py` → `demand_spikes.py` → `ride_matching.py`.
5. Đọc `service/api.py`, rồi chạy thử theo [mục 9](#9-lệnh-demo-toàn-tuyến).
6. Đọc các dòng G/T trong [decisions.md](decisions.md) để biết chỗ nào đang theo giả định.

Đầu mỗi file `.py` (trừ `spark_session.py` và dữ liệu mẫu `demo_snapshot.py`) có dòng `# Guide: ...` trỏ về guide tương ứng. Docstring đầu file mô tả quy tắc và giới hạn của module đó.

## 9. Lệnh demo toàn tuyến

Chạy trên một máy, không cần Kafka hay PostgreSQL. Dữ liệu mẫu là ngày thứ Hai 31/03/2025, giờ New York.

**Bước 1.** Ở Git Bash tại gốc repo, mở một container (cổng API chỉ mở trên máy này):

```bash
docker build -t nyc-taxi-spark:py313 docker/spark
MSYS_NO_PATHCONV=1 docker run -it --rm --name taxi-demo -p 127.0.0.1:8080:8080 \
  -v "$(pwd -W):/workspace" nyc-taxi-spark:py313 bash
```

**Bước 2.** Trong container, tạo dữ liệu mẫu (snapshot, history manifest, input của stream):

```bash
python - <<'PY'
import json
from pathlib import Path
from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
from nyc_taxi_pipeline.pipeline.spark_session import build_spark

root = Path("/tmp/demo")
archive = D.SampleArchive(root / "data")
archive.events(D.sample_events())
archive.accept_all()
archive.snapshot(root / "snapshots")                      # coverage confirmed 08:00–09:00
spark = build_spark("demo-data", master="local[2]")
D.write_history(spark, root)                              # /tmp/demo/history-manifest.json
spark.stop()

ride = lambda i, t, **o: D.ride(i, D.local(t), **{"pickup_lat": None, "pickup_lon": None, **o})
batches = [
    [ride(f"r{i}", f"08:0{i}") for i in range(4)]         # 4 request > baseline 3
    + [D.pickup("x1", ["r0", "r1"], D.local("08:10"))],
    [ride("A", "08:50", pickup_lat=40.75, pickup_lon=-73.98),
     ride("B", "08:50:05", pickup_lat=40.751, pickup_lon=-73.98)],
    [ride("later", "10:30")],                             # watermark qua 09:00
]
(root / "stream").mkdir(parents=True, exist_ok=True)
for n, events in enumerate(batches):
    (root / "stream" / f"batch-{n}.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
PY
```

**Bước 3.** Một batch cycle, rồi chạy stream kèm API:

```bash
python scripts/run_batch.py watch --snapshot-dir /tmp/demo/snapshots \
  --range-start 2025-03-31T08:00:00-04:00 --history-manifest /tmp/demo/history-manifest.json \
  --output /tmp/demo/published --zones 161,230 --once

python scripts/run_stream.py --replay-id demo-01 --source files --input-dir /tmp/demo/stream \
  --queries alerts,lifecycle,spikes,matching --batch-output /tmp/demo/published \
  --checkpoint-root /tmp/demo/checkpoints --zones 161,230 --spike-k 2 --spike-m 2 \
  --extension-seconds 120 --initial-wait-seconds 100000 --clock-start 2025-03-31T09:00:00-04:00 \
  --trigger "2 seconds" --api-port 8080 --api-host 0.0.0.0
```

**Bước 4.** Mở Git Bash thứ hai. Các truy vấn stream chạy độc lập, nên chờ đến khi A được đề xuất ghép:

```bash
B=http://127.0.0.1:8080/replays/demo-01
until curl -s $B/requests/A | grep -q '"status": "proposed"'; do echo "đang chờ stream..."; sleep 3; done

get() { curl -s "$1"; echo; }
get "$B/alerts?since=2000-01-01T00:00:00Z"
get "$B/zones/161/baselines?window_start=2025-03-31T08:00:00-04:00"
get "$B/zones/161/trend?as_of=2025-03-31T09:00:00-04:00"
get "$B/traffic?as_of=2025-03-31T09:00:00-04:00"
get "$B/daily-pickups?date=2025-03-31"
get "http://127.0.0.1:8080/batch-runs?scope_id=replay-demo"

# Hai người đồng ý ghép
ver() { curl -s $B/requests/$1 | sed -E 's/^\{"status": "[a-z_]+", "version": ([0-9]+).*/\1/'; }
for r in A B; do
  curl -s -X POST $B/requests/$r/consent -H 'Content-Type: application/json' \
    -d "{\"consent_reference\":\"ok-$r\",\"expected_version\":$(ver $r),\"idempotency_key\":\"k-$r\"}"; echo
done
get $B/requests/A          # status dispatched, trip_mode shared
```

**Bước 5.** Ở container, nhấn Ctrl+C để dừng stream, rồi chạy API chỉ đọc trên bản publish:

```bash
python scripts/run_api.py --batch-output /tmp/demo/published --api-port 8080 --api-host 0.0.0.0
```

Ở cửa sổ thứ hai: `batch-runs`, `baselines`, `trend`, `daily-pickups` vẫn trả dữ liệu; `alerts` trả 404 `not_available`.
