# Điểm cần chốt — Data Processing (Mạnh)

Hợp đồng gốc: [contracts.md](../contracts.md). Cột **Kết quả** điền sau khi nhóm chốt.

## Với Chính

| # | Câu hỏi | Đề xuất | Kết quả |
| --- | --- | --- | --- |
| C1 | Schema sự kiện v2: tên trường của `ride_requested`, `pickup_completed`, `dropoff_completed` và `schema_version = 2` có đúng như producer sẽ gửi không? | Lấy [shared/events.py](../../../src/nyc_taxi_pipeline/shared/events.py) làm bản chuẩn. Chính gửi một tệp JSON mẫu thật để chạy thử router | |
| C2 | Ai đặt `scope_id`, đặt theo quy ước nào? | Bắt buộc trên mọi sự kiện. Đặt tên dạng `history-<kỳ>` cho history và `replay-<replay_id>` cho replay | |
| C3 | Thời gian trong sự kiện có luôn kèm offset không, và `event_at` có luôn bằng thời điểm nghiệp vụ không? | Luôn gửi `…+00:00` hoặc `Z`. `event_at` bằng `requested_at`, `picked_up_at` hoặc `completed_at` tùy loại | |
| C4 | Xử lý giờ địa phương không offset vào ngày đổi giờ (DST) thế nào? | Đổi sang UTC ngay lúc ingest. Giờ không tồn tại (02:30 ngày 09/03) thì đánh dấu `validation_error`. Giờ mơ hồ (01:30 ngày 02/11) thì lấy lần đầu (EDT) và ghi cờ | |
| C5 | `event_id` và `request_id` sinh thế nào để ổn định khi gửi lại? | Hash từ `source_record_id`. Gửi lại giữ nguyên `event_id`; pickup và dropoff có `event_id` khác request | |
| C6 | Parquet history có đủ cột `source_record_id`, `pickup_at`, `dropoff_at`, `pickup_zone_id`, `dropoff_zone_id`, `source_file`, tọa độ, `validation_error` không? | Đặt tên cột đúng như contracts.md | |
| C7 | Manifest ghi độ phủ thế nào để phân biệt khung 0 request với khung thiếu dữ liệu? | Ghi rõ các khoảng thời gian đã tải đủ, như `confirmed_windows` trước đây | |
| C8 | Tốc độ replay bao nhiêu, đặt `watermark_delay_seconds` bằng bao nhiêu? | Chốt tốc độ replay trước, rồi đặt watermark tương ứng, ví dụ 1 giờ theo event time | |
| C9 | Archive snapshot cho batch định kỳ: đường dẫn, định dạng, cách đánh dấu đã commit? | Snapshot cố định trên HDFS, kèm receipt và khoảng offset Kafka | |
| C10 | Giao diện đồng hồ mô phỏng (`shared/clock.py`), pickup outbox và simulator dropoff? | Chính chốt giao diện clock sớm vì Stream 3 cần hạn chờ 3 phút. Dropoff chỉ phát sau khi pickup có ack | |
| C11 | Ingestion loại các dòng có giờ địa phương mơ hồ (01:00–02:00 ngày lùi giờ) nhưng coverage vẫn ghi `confirmed` cho cả khoảng. Như vậy 8 cửa sổ đó bị coi là đủ dữ liệu và có 0 request | Coverage của Chính loại 8 cửa sổ này ra, hoặc ghi danh sách khoảng bị loại. Trong lúc chờ, Batch 1 tự bỏ các cửa sổ đó (xem T5) | |
| C12 | Manifest v2 của bộ mẫu (fixture) ghi coverage là cả tuần 06/01–13/01, trong khi chỉ hai cửa sổ 08:00–08:15 có dữ liệu (`confirmed_history_windows` chỉ còn ở đường v1) | Đưa danh sách cửa sổ đã xác nhận vào `coverage` của manifest v2. Trong lúc chờ, chạy bộ mẫu với `--coverage` | |

## Với Bảo

| # | Câu hỏi | Đề xuất | Kết quả |
| --- | --- | --- | --- |
| B1 | DDL của 7 bảng `historical_baseline`, `demand_gradients`, `daily_pickup_averages`, `batch_runs`, `batch_window_counts`, `stream_window_counts`, `stream_minute_counts`? | Theo contracts.md. `scope_id` NOT NULL; `weekday_key` = 0 cho `all_days`, 1–7 cho `same_weekday` | |
| B2 | Chữ ký hàm repository của batch: `begin_batch_run`, `stage_baselines`, `stage_gradients`, `stage_daily_pickups`, `publish_batch_run`? | Spark truyền list dict, không truyền DataFrame. Bảo viết trước phần khai báo hàm để code theo | |
| B3 | Công bố có nguyên tử không, gọi lại cùng `batch_version` thì sao? | `publish_batch_run` chạy trong một transaction. Gọi lại cùng version thì không có tác dụng | |
| B4 | `read_baseline_pair` và `read_latest_trend` chọn phiên bản theo quy tắc nào, snapshot baseline lưu ở đâu? | Chọn bản đã công bố mới nhất có `applies_on` đúng ngày của cửa sổ. Snapshot lưu trong `stream_window_counts` | |
| B5 | `upsert_stream_request_total`, `upsert_stream_lifecycle_totals`, `upsert_minute_total`: ý nghĩa `update_version`, ai chốt `is_final`? | Ghi tổng tuyệt đối; bỏ qua bản có version cũ hơn. Version = `writer_generation × 10^9 + batch_id`. `writer_generation` lưu trong checkpoint, nên checkpoint mới luôn có version lớn hơn. Dùng `batch_id` trần sẽ hỏng khi đổi checkpoint | |
| B6 | Khi nào bỏ bảng cũ `replay_pickup_counts`? | Bỏ sau khi có `stream_window_counts`. Sink hiện tại đang ghi tạm vào bảng cũ | |
| B7 | Repository ghép chuyến (PostGIS): `find_candidates`, `reserve_pair`, `commit_dispatch`, `reject_pair`, `extend_request`, `start_solo`, `expire_requests`? | Kho kiểm tra lại dưới khóa, dùng `expected_version` và `idempotency_key`. Chốt trước task Stream 3 | |
| B8 | `daily_pickup_averages` không có cột độ phủ. Dashboard không phân biệt được trung bình đủ dữ liệu với trung bình đang thiếu khung, và NULL vì không có pickup với NULL vì thiếu dữ liệu | Thêm `covered_window_count` (số khung đủ độ phủ tính đến `cutoff`) và `coverage_status` (`complete` / `partial` / `none`). Batch 3 bỏ hẳn khung thiếu độ phủ, kể cả khi đã thấy P > 0 | |
| B9 | Stream 1 cần đọc lại trạng thái đã ghi của cửa sổ (`request_count`, snapshot hai baseline, `request_update_version`) để biết `prev_count` và giữ snapshot qua restart. Contracts chưa có hàm đọc này. `read_baseline_pair` cũng cần đọc theo lô, vì một micro-batch có thể mở hàng trăm cửa sổ | Thêm `read_request_windows(scope_id, keys)`. `read_baseline_pair(scope_id, keys)` nhận danh sách `(zone_id, window_start)`. Kho chính là state bền vững của Stream 1 | |

## Cả nhóm

| # | Câu hỏi | Đề xuất | Chốt với | Kết quả |
| --- | --- | --- | --- | --- |
| G1 | Mỗi lần chạy Batch 2 tính một chuỗi gradient mới nhất cho mỗi vùng, hay mọi chuỗi trong ngày? | Một chuỗi mới nhất, kết thúc ở khung chốt cuối trước `cutoff` | Nhóm trưởng | |
| G2 | `insufficient_data` của Batch 2 lưu ở đâu? Bảng `demand_gradients` chỉ có khóa theo cặp gradient | Thêm một dòng trạng thái cho từng vùng, hoặc ghi trong `batch_runs`. Stream 1 phải đọc được lý do | Bảo | |
| G3 | Batch 2 tính cho những vùng nào? Vùng không có request cả ngày có dòng không? | Mọi vùng trong bảng tra vùng × các khung đủ độ phủ, như lưới của Batch 1. Vùng toàn 0 thì gradient = 0 | Nhóm trưởng, Bảo | |
| G4 | Độ phủ của archive lấy từ đâu? | Từ receipt và offset của archive. Khung nào cả archive lẫn watermark đều đã qua thì coi là đủ | Chính | |
| G5 | Batch 3: khi nào `is_day_final = true`? Lần chạy lúc 00:00 có tạo dòng final cho ngày hôm trước không? | `true` khi `cutoff` đã qua 00:00 ngày hôm sau và mọi khung của ngày đủ độ phủ. Lần chạy 00:00 tính lại ngày hôm trước để tạo dòng final; còn khung thiếu thì giữ `false` đến khi đủ | Nhóm trưởng, Bảo | |
| G6 | Mã lý do của `insufficient_data` (Batch 2) gồm những gì? | Ít nhất hai mã: `not_enough_windows` (đầu ngày chưa đủ K khung) và `coverage_gap` (có khung thiếu độ phủ trong K khung). Đi cùng G2 | Nhóm trưởng, Bảo | |
| G7 | Batch 1 định kỳ cho scope replay có dùng cả cửa sổ history lẫn sự kiện archive của replay không? | Có, nếu hai nguồn không chồng thời gian (history kết thúc trước khi replay bắt đầu). Cửa sổ nào cả hai nguồn cùng phủ thì báo lỗi, không cộng hai lần | Nhóm trưởng | |
| G8 | Một lần chạy Batch 1 tính baseline cho những ngày `applies_on` nào? | Mặc định là ngày của `cutoff`. Lần khởi tạo trước replay thì truyền ngày đầu của replay | Nhóm trưởng | |
| G9 | `baseline_history_range` mặc định bao nhiêu? | `all_days` lấy 28 ngày trước, `same_weekday` lấy 4 tuần trước. Bỏ trống thì dùng toàn bộ lịch sử có độ phủ | Nhóm trưởng | |
| G10 | Kịch bản demo trong [data/fixtures/README.md](../../../data/fixtures/README.md) vẫn theo hợp đồng cũ: một baseline, `baseline_trip_count`, `replay_pickup_counts`, baseline tự cập nhật sau khi chốt. Ai viết lại theo thiết kế mới? | Nhóm trưởng viết lại khung kịch bản. Mỗi người điền số liệu mong đợi cho phần của mình; Mạnh điền phần hai baseline và cảnh báo | Nhóm trưởng | |
| G11 | Stream 1 của phiên replay so với baseline của scope nào? Batch 1 khởi tạo tính cho scope history, còn sự kiện replay mang scope replay | Thêm tham số `baseline_scope_id`. Lần demo đầu trỏ tới scope history; khi có Batch 1 định kỳ cho scope replay (G7) thì chuyển sang scope đó | Nhóm trưởng | |
| G12 | `publish_snapshot` của Chính nhận `coverage` do phía xử lý cung cấp, nhưng chưa quy định nội dung ngoài `status` (`pending`/`confirmed`). Batch cần biết khoảng thời gian nào đã đủ | `coverage = {status, range_start, range_end}` giống mục coverage của manifest v2. `confirmed` nghĩa là mọi cửa sổ nằm trong `[range_start, range_end)` đã đủ; `range_end` không vượt watermark của stream (G4). Code của Chính hiện chỉ ghi `{status}` hoặc `{status, reason}`, nên snapshot `confirmed` thật sẽ bị batch từ chối cho tới khi có hai mốc | Chính | |
| G13 | Ai ghi admission ledger (`accepted`/`quarantined`/`duplicate` theo topic–partition–offset) để snapshot được `confirmed`? Router hiện chưa ghi | Stream của Mạnh ghi quyết định cho từng offset vào journal `kind = admission` qua kho; làm ở task stream sau. Trong lúc chờ, test dùng ledger giả | Chính, Bảo | |
| G14 | `completed_trip_count`: hai dropoff cuối cùng `completed_at` thì chọn zone theo `request_id` nhỏ hay lớn? | Chọn dropoff có `(completed_at, request_id)` lớn nhất, tức “lượt trả cuối” theo cả hai khóa | Nhóm trưởng | |
| G15 | `batch_window_counts`: cửa sổ đã chốt nhưng chưa đủ độ phủ có dòng không? | Có dòng, năm count là NULL, `coverage = pending`, `is_final = false`. Cửa sổ đủ độ phủ có `coverage = confirmed`, count 0 nếu không có sự kiện, `is_final = true` | Bảo | |
| G16 | Lượt batch dùng `cutoff` nào? Snapshot có `cutoff`, nhưng `coverage.range_end` có thể sớm hơn; dùng `cutoff` của snapshot thì Batch 2 luôn ra `coverage_gap` | `cutoff` hiệu lực = `min(snapshot.cutoff, coverage.range_end)` khi `confirmed`, bằng `snapshot.cutoff` khi `pending`. `batch_runs.cutoff` ghi `cutoff` hiệu lực, thêm `snapshot_cutoff` | Nhóm trưởng, Bảo | |
| G17 | Ngày đã qua lỡ lượt chạy nửa đêm thì `is_day_final` không bao giờ thành `true` (T17) | Mỗi lượt tính thêm Batch 3 cho ngày hôm trước với `cutoff` = 00:00 ngày hiện tại, stage chung một lần (khóa có `business_date`). Bỏ qua khi ngày hôm trước nằm trước `range_start` | Nhóm trưởng, Bảo | |
| G18 | `batch_version` của lượt định kỳ đặt thế nào để retry không cộng lại? | Mặc định `run-<input_snapshot_id>`: cùng snapshot thì cùng version. `begin_batch_run` gặp version đã công bố thì không chạy lại; gặp version cùng tên mà khác snapshot thì báo lỗi | Bảo | |

## Đã áp dụng tạm, chờ xác nhận

Code trên nhánh `demo/pipeline` đang chạy theo các giả định này.

| # | Giả định | Ở đâu | Kết quả |
| --- | --- | --- | --- |
| T1 | `scope_id` bắt buộc; thiếu thì loại với `missing_scope_id` | [normalization.py](../../../src/nyc_taxi_pipeline/pipeline/normalization.py) | |
| T2 | Sự kiện của `replay_id` khác không tính là lỗi, không vào nhánh `rejected` | [router.py](../../../src/nyc_taxi_pipeline/pipeline/stream/router.py) | |
| T3 | `schema_version` nhận cả `2` lẫn `"2"`; tọa độ và thời lượng dạng chuỗi số vẫn đọc được | [normalization.py](../../../src/nyc_taxi_pipeline/pipeline/normalization.py) | |
| T4 | Giờ địa phương không offset trong Parquet: giờ không tồn tại bị Spark đẩy sang 03:30 EDT, giờ mơ hồ lấy lần đầu (EDT). Chỉ là hành vi hiện tại, chờ C4 | [test_router_v2.py](../../../tests/test_router_v2.py) | |
| T5 | Batch 1: khi manifest ghi `dst_policy` là loại giờ mơ hồ, bỏ khỏi độ phủ các cửa sổ có giờ địa phương 01:00–02:00 của ngày lùi giờ, cả bản EDT lẫn EST. Chờ C11 | [historical_baseline.py](../../../src/nyc_taxi_pipeline/pipeline/batch/historical_baseline.py) | |
| T6 | Batch 1: `history_days`/`history_weeks` mặc định `None`, tức dùng toàn bộ lịch sử có độ phủ. Chờ G9 | [historical_baseline.py](../../../src/nyc_taxi_pipeline/pipeline/batch/historical_baseline.py) | |
| T7 | Batch 1: `history_start`/`history_end` là cửa sổ tham chiếu đầu và cuối thực sự được dùng; NULL khi không có mẫu | [historical_baseline.py](../../../src/nyc_taxi_pipeline/pipeline/batch/historical_baseline.py) | |
| T8 | Batch 1: kết quả `insufficient_data` vẫn stage một lưới toàn NULL | [historical_baseline.py](../../../src/nyc_taxi_pipeline/pipeline/batch/historical_baseline.py) | |
| T9 | Stream 1: snapshot baseline lưu thành cột phẳng `<loại>_baseline_value`, `<loại>_reference_windows`, `<loại>_batch_version` trong `stream_window_counts`. Chờ B1, B4 | [request_repository.py](../../../src/nyc_taxi_pipeline/pipeline/stream/request_repository.py) | |
| T10 | Stream 1: khi lô có cảnh báo, mọi cửa sổ mới của lô được ghi trước với `request_count` = số trước đó (0) và snapshot, rồi mới phát Kafka. `update_version` lớn cỡ 1,8 × 10^18: cột phải là `bigint`. Nhờ vậy snapshot không đổi khi chạy lại | [demand_alerts.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_alerts.py) | |
| T11 | Stream 1: `evaluated_at` là giờ thực UTC, chưa dùng đồng hồ mô phỏng. Chờ C10 | [demand_alerts.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_alerts.py) | |
| T12 | Thông điệp `taxi-alerts` có `schema_version = 1`, Kafka key `<replay_id>/<zone_id>`, `alert_id` là `uuid5(replay_id\|zone_id\|epoch\|baseline_type)`. Phía nhận cảnh báo cần biết định dạng này | [demand_alerts.py](../../../src/nyc_taxi_pipeline/pipeline/stream/demand_alerts.py) | |
| T13 | Batch 2: mỗi lần chạy tính một chuỗi K khung (mặc định 4) kết thúc ở khung chốt cuối trước `cutoff`, `W_last` không xét độ phủ. Thiếu khung đầu ngày → `not_enough_windows`, thiếu độ phủ trong chuỗi → `coverage_gap`, xét theo thứ tự đó. Chờ G1, G6 | [demand_gradients.py](../../../src/nyc_taxi_pipeline/pipeline/batch/demand_gradients.py) | |
| T14 | Batch 2: bảng `series_status` riêng, một dòng mỗi vùng (`status` `ok`/`insufficient_data`, `reason`, `series_end`, `K`, `cutoff`); `stage_gradients` ghi bảng này cùng `demand_gradients` trong một lần gọi. Chờ G2 | [demand_gradients.py](../../../src/nyc_taxi_pipeline/pipeline/batch/demand_gradients.py), [staging.py](../../../src/nyc_taxi_pipeline/pipeline/batch/staging.py) | |
| T15 | Batch 2 và 3: mọi vùng trong danh sách truyền vào đều có dòng; vùng toàn 0 có gradient 0, trung bình NULL. Không truyền danh sách thì chỉ có vùng xuất hiện trong dữ liệu. Chờ G3 | [demand_gradients.py](../../../src/nyc_taxi_pipeline/pipeline/batch/demand_gradients.py), [daily_pickup_average.py](../../../src/nyc_taxi_pipeline/pipeline/batch/daily_pickup_average.py) | |
| T16 | Batch 3: thêm `covered_window_count`, `expected_window_count` (khung đã chốt của ngày, theo giờ tuyệt đối: 92/96/100), `coverage_status` `complete`/`partial`/`none`; pickup trong khung thiếu độ phủ bị bỏ. Chờ B8 | [daily_pickup_average.py](../../../src/nyc_taxi_pipeline/pipeline/batch/daily_pickup_average.py) | |
| T17 | Batch 3: ngày `d` là ngày của khung chốt cuối, nên chỉ lần chạy có `cutoff` trong [00:00, 00:15) tạo được dòng `is_day_final = true` cho ngày vừa hết. Lượt đó lỡ hoặc còn thiếu độ phủ thì phải chạy lại với `cutoff` = 00:00. Orchestrator đã làm theo G17: mỗi lượt tính thêm ngày hôm trước, nhưng chỉ vớt được một ngày. Chờ G5 | [daily_pickup_average.py](../../../src/nyc_taxi_pipeline/pipeline/batch/daily_pickup_average.py) | |
| T18 | Archive: `coverage = pending` không cần `range_start`/`range_end` và cho 0 cửa sổ đủ độ phủ; `confirmed` bắt buộc hai mốc đúng mốc 15 phút. Chờ G12 | [archive_input.py](../../../src/nyc_taxi_pipeline/pipeline/batch/archive_input.py) | |
| T19 | Archive: không kiểm `sha256`; thay vào đó báo lỗi khi thiếu offset trong `archive_offset_ranges` hoặc hai bản cùng offset khác nội dung. Khử trùng trước router giữ bản có offset nhỏ nhất để chạy lại ra cùng kết quả | [archive_input.py](../../../src/nyc_taxi_pipeline/pipeline/batch/archive_input.py) | |
| T20 | Archive: khi `confirmed`, chỉ nhận offset `accepted`; offset của phiên thiếu quyết định thì báo lỗi; offset không đọc được định danh mà thiếu quyết định thì bỏ. Chờ G13 | [archive_input.py](../../../src/nyc_taxi_pipeline/pipeline/batch/archive_input.py) | |
| T21 | `batch_window_counts`: lưới vùng = danh sách vùng hợp với vùng quan sát được trong cả snapshot. Trip hoàn tất dùng mọi pickup trong snapshot; dropoff không có pickup vẫn vào `dropoff_request_count`. Chờ G14, G15 | [window_summary.py](../../../src/nyc_taxi_pipeline/pipeline/batch/window_summary.py) | |
| T22 | Orchestrator: `begin_batch_run` đưa lượt về `running` và xóa staging cũ của cùng version; lượt `published` không stage lại, không đánh dấu `failed`. `batch_runs` thêm `snapshot_cutoff`, `failed_branch`, `error`; `b*_status` có thêm `failed`. Kho giả không có khóa, kho thật cần khóa theo version. Chờ B2, B3, G18 | [staging.py](../../../src/nyc_taxi_pipeline/pipeline/batch/staging.py) | |
| T23 | Batch 1 gộp history và archive: mỗi nguồn chỉ góp request nằm trong độ phủ của chính nó; khóa khử trùng chung là JSON `[nguồn, định danh…]`; vùng lấy theo `zone_lookup` của history. Chờ G7 | [orchestrator.py](../../../src/nyc_taxi_pipeline/pipeline/batch/orchestrator.py) | |
| T24 | `published` không có nghĩa là có số liệu: snapshot `pending` vẫn công bố với ba nhánh `insufficient_data` và count NULL. Phía đọc phải xem `b*_status` và `coverage` | [orchestrator.py](../../../src/nyc_taxi_pipeline/pipeline/batch/orchestrator.py) | |
