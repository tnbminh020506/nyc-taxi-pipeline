# NYC Taxi Pipeline

Workspace chia việc cho hệ thống nhu cầu đặt xe và ghép xe NYC: **ba batch** (hai baseline lịch sử, gradient trong ngày, trung bình lượt đón trong ngày) và **ba stream** (cảnh báo baseline, lưu lượng/spike, ghép/điều phối). Đơn vị nhu cầu là yêu cầu đặt xe; ghép hai yêu cầu vẫn tính hai yêu cầu.

Bắt đầu từ [bản đồ giao việc](docs/guide/README.md), [sơ đồ tổng thể](docs/guide/giao-viec-demo-taxi.md) và [hợp đồng chung](docs/guide/contracts.md).

## Kiến trúc tổng thể (V2)

![Kiến trúc tổng quan NYC Taxi Pipeline V2](docs/guide/architecture-v2.png)

## Chạy E2E với dữ liệu TLC thật

Từ thư mục có `docker-compose.yml`, chạy lần lượt hai lệnh sau.

```powershell
docker compose run --rm e2e
docker compose run --rm report
```

Lệnh đầu khởi động các dịch vụ cần thiết, tải dữ liệu Yellow Taxi, chuẩn bị baseline và chờ tất cả worker báo `READY`. Đồng hồ tự chạy **360 giây ở tốc độ 20×**, tương ứng 08:00–10:00 ngày 20/01/2025 theo giờ New York. Request lấy từ TLC. Các quyết định của khách, đón và trả khách do simulator phát. Khi đồng hồ dừng, hệ thống xử lý nốt dữ liệu đã nhận và đợi Batch công bố đủ 8 cửa sổ. Thời gian chuẩn bị và chờ công bố nằm ngoài 360 giây.

Mỗi lần chạy tạo ID riêng cho phiên, topic Kafka, nhóm consumer và checkpoint. Có thể chạy lại mà không xóa volume hay chỉnh YAML. Xem ID trong terminal và cấu hình, log, `summary.json` trong `output/runs/<replay_id>/`. Các dịch vụ hạ tầng tiếp tục chạy khi lệnh kết thúc.

### Thay đổi thời gian

Mỗi dòng dưới đây chạy một phiên mới. `--duration` tính bằng giây thực sau READY, `--speed` là số giây nghiệp vụ trong một giây thực. `--start` nhận thời điểm ISO 8601 kèm độ lệch UTC.

```powershell
docker compose run --rm e2e --duration 300 --speed 30
docker compose run --rm e2e --start 2025-03-15T08:00:00-04:00 --duration 120 --speed 60
```

Thời điểm kết thúc bằng thời điểm bắt đầu cộng `duration × speed` giây. Hệ thống chọn các file TLC theo tháng ở New York. Khi đổi ngày chạy, khoảng lịch sử cũng dịch theo lịch địa phương. Với cấu hình mặc định, lịch sử bắt đầu trước 14 ngày ở đầu khung 15 phút tương ứng và kéo dài 2 giờ. Nếu chạy lệch mốc 15 phút, các phần cửa sổ chưa trọn ở đầu và cuối vẫn mở. Ví dụ chạy 08:02–08:46 chỉ đối soát hai cửa sổ 08:15–08:30 và 08:30–08:45.

### Tra cứu kết quả

`report` mặc định chọn phiên TLC mới nhất trong kho, hiển thị ID và trạng thái. Lệnh chỉ cần hai dịch vụ PostgreSQL. Dùng `--replay-id` để xem lại một phiên cụ thể.

| Lệnh | Nội dung |
|---|---|
| `docker compose run --rm report requests` | Số khách theo trạng thái và lượt gia hạn |
| `docker compose run --rm report trips` | Chuyến ghép, đi riêng, đang chạy, hoàn tất và đã hủy |
| `docker compose run --rm report matching` | Kết quả đề xuất ghép và số lần gia hạn |
| `docker compose run --rm report admission` | Số sự kiện theo quyết định và lý do |
| `docker compose run --rm report batch` | Công bố từng cửa sổ, độ phủ, trạng thái B1–B3 và thời gian xử lý |
| `docker compose run --rm report reconcile` | Năm chỉ số Batch/Stream cho toàn hệ thống theo từng cửa sổ và tổng |
| `docker compose run --rm report reconcile --zone 161` | Đối soát riêng vùng 161 |
| `docker compose run --rm report performance` | Tốc độ Spark, Kafka lag, p95/p99 API, hàng đợi theo mẫu log và số việc còn chờ khi dừng |
| `docker compose run --rm report --replay-id tlc-20261215-104252` | Báo cáo tổng hợp của một phiên theo ID |

`requests` và `trips` phản ánh trạng thái vận hành ở 3A. Một chuyến ghép hoàn tất có thể trả hai khách. `reconcile` so sánh các sự kiện trong cửa sổ nửa mở `[đầu, cuối)` ở 3B. Sự kiện đúng mốc kết thúc thuộc cửa sổ tiếp theo. Các ô hiện theo thứ tự **Batch/Stream**. Dấu `-` biểu thị thiếu số liệu, `pending` là chưa đủ bằng chứng, `equal` là khớp và `mismatch` là có sai lệch.

Tổng toàn hệ thống có thể khớp dù một vùng thiếu dòng dữ liệu. Khi đó bảng **Vùng cần kiểm tra** cho biết mốc thời gian, mã vùng và lý do. Dùng `report reconcile --zone` với mã vùng này để xem chi tiết.

## Chạy Benchmark (Fixture & Dữ liệu HDFS thật)

Xem [hướng dẫn chạy suite và chấm lại](benchmark/README.md). Chạy từ thư mục repo.

```powershell
.\.venv\Scripts\python.exe benchmark/run.py --check-coverage
.\.venv\Scripts\python.exe benchmark/run.py --case 02
.\.venv\Scripts\python.exe benchmark/run.py --suite fixtures
.\.venv\Scripts\python.exe benchmark/run.py --suite overnight --speed 1 --tlc-duration 300
```

Thư mục [`benchmark/`](benchmark/README.md) hỗ trợ chạy chuẩn hóa cả trên các bộ kiểm thử có Ground Truth (`data/fixtures/case-01..case-08`) lẫn trên dữ liệu Yellow Taxi thật từ HDFS, tự động lấy mẫu CPU/RAM và xuất báo cáo 7 khía cạnh vào `benchmark/results/`.

```powershell
# 1. Khởi động hạ tầng nền
docker compose up -d

# 2. Chạy trên Fixture (phát events.jsonl và tự động so khớp expected.json)
.\.venv\Scripts\python.exe benchmark/run.py --workload W3          # case-01: Baseline, H3, Serving
.\.venv\Scripts\python.exe benchmark/run.py --workload W1          # case-03: Normal + Velocity 1s burst (1x)
.\.venv\Scripts\python.exe benchmark/run.py --workload W2          # case-04: High volume 240 events/s (1x)
.\.venv\Scripts\python.exe benchmark/run.py --workload W4          # case-05: Sparse + 90m Serving 60m + B2 K=4
.\.venv\Scripts\python.exe benchmark/run.py --workload W5          # case-06: Skewed 85% vùng nóng 161
.\.venv\Scripts\python.exe benchmark/run.py --workload W6          # case-07: Late, out-of-order, dirty & P04
.\.venv\Scripts\python.exe benchmark/run.py --workload multiday    # case-08: Qua mốc 00:00 (23:30 -> 00:30)

# 3. Chạy trên dữ liệu HDFS TLC thật
.\.venv\Scripts\python.exe benchmark/run.py --workload tlc-15m     # 1 cửa sổ 15p (mặc định 20x)
.\.venv\Scripts\python.exe benchmark/run.py --workload tlc-90m     # 6 cửa sổ 90p (mặc định 20x)

# 4. Tùy chỉnh tốc độ / phân tích lại phiên đã chạy
.\.venv\Scripts\python.exe benchmark/run.py --workload W2 --speed 10
.\.venv\Scripts\python.exe benchmark/run.py --analyze output/runs/<replay_id>
```

## Điều khiển kiến trúc song song bằng API

```sh
docker compose up -d --build mvp
docker compose logs -f mvp
```

Compose dùng `configs/parallel.example.yaml` cho demo. PostgreSQL/PostGIS 3A ở cổng 5432 giữ request, consent, thành viên, transaction outbox và lịch vận hành. 3B ở cổng 5433 giữ baseline, số liệu phút, cửa sổ và phiên bản công bố. Trong container, hai DSN được cấp qua `POSTGRES_OLTP_DSN` và `POSTGRES_OLAP_DSN`. Khi chạy trên host, cấu hình hai DSN và địa chỉ Kafka/HDFS cho máy đó.

### Điều khiển demo

Supervisor chuẩn bị dữ liệu, baseline, Spark, các consumer và simulator. Đồng hồ đứng yên cho đến khi log báo `READY` và API nhận lệnh Start. Nhấn Ctrl+C để thoát màn hình theo dõi log. Các container đã chạy nền tiếp tục hoạt động.

Ví dụ PowerShell để chủ động bắt đầu và dừng phiên thủ công sau khi hệ thống sẵn sàng.

```powershell
$sim = 'http://127.0.0.1:8080/simulation'
$state = Invoke-RestMethod "$sim/status"
if ($state.status -ne 'READY') { throw "Demo đang ở trạng thái $($state.status)" }
Invoke-RestMethod -Method Post -Uri "$sim/speed" -ContentType 'application/json' -Body '{"speed":60}'
Invoke-RestMethod -Method Post -Uri "$sim/start"
Start-Sleep -Seconds 120
Invoke-RestMethod -Method Post -Uri "$sim/stop"
```

`POST /simulation/pause` và `POST /simulation/resume` tạm dừng và tiếp tục đồng hồ. Có thể đổi tốc độ khi sẵn sàng, đang chạy hoặc tạm dừng. Hệ thống giữ tốc độ đã chọn cả khi worker xử lý chậm. Lệnh Stop đóng băng giờ nghiệp vụ, ngừng phát request mới và đợi xử lý dữ liệu đã nhận. Cửa sổ cuối chưa đủ 15 phút hoặc chưa có đủ bằng chứng vẫn để mở. Vì vậy thời gian khởi động và chờ Batch khi dừng nằm ngoài 120 giây trên.

Xem `output/runs/<replay_id>/` trên máy host. `supervisor.log` ghi quá trình khởi động và các mốc chốt, từng worker có file `.log` riêng. `admission.jsonl` và `q1.jsonl` ghi số dòng, tốc độ, thời gian từng nhịp Spark và độ trễ offset Kafka. Các log S1, S2, Q2, outbox và Archive ghi tốc độ xử lý và công việc còn chờ. `customer.log` ghi số lần thử gửi quyết định mỗi giây. `api.log` ghi thời gian xử lý từng yêu cầu. Sau khi dừng bình thường, `summary.json` tổng hợp quyết định Admission, số request và chuyến theo trạng thái, lượng việc còn chờ, các lần công bố Batch và đối soát cửa sổ gần nhất. Có thể tiếp tục truy vấn SQL khi container `mvp` đã dừng.

Riêng khi điều khiển `mvp` thủ công, để chạy phiên mới sau `STOPPED`, đổi `replay.scope_id`, `replay.replay_id`, các topic Kafka và `archive.group_id` trong cấu hình. Giữ nguyên các giá trị này khi khởi động lại phiên bị gián đoạn. Demo mặc định tạo topic với hai partition và đặt trigger hai giây. Các topic đã tồn tại giữ nguyên số partition.

| Tiến trình | Dữ liệu đọc | Đầu ra bền |
| --- | --- | --- |
| Admission | Kafka raw | Quyết định theo offset gốc ở 3A, payload accepted, tọa độ Kafka sau ack |
| Q1 query | Kafka accepted | Một công việc cho mỗi offset gốc và hai receipt độc lập ở 3B |
| S1 | Hàng đợi S1 | Cảnh báo theo ID ổn định, số request và snapshot baseline sau ack |
| S2 | Hàng đợi S2 | Số đếm phút, state theo chuyến và các bản ghi đóng góp vào năm chỉ số |
| Intake, Q2, API | Accepted và topic trạng thái | Đăng ký request, tìm hai đầu trong 500 m bằng H3/PostGIS, giữ cặp và chốt chuyến ở 3A |
| Customer (demo) | Trạng thái request và đề xuất trong 3A | Gọi API đồng ý, từ chối, gia hạn hoặc đi riêng |
| Outbox, pickup demo, simulator | Trạng thái sau commit và pickup đọc lại từ Kafka | Pickup trên raw, lịch trả từng khách ở 3A, dropoff trên raw |
| Archive events và journal | Kafka raw và ledger đã commit | Lô HDFS bất biến và receipt sau khi ghi |
| Batch | Snapshot HDFS được ghim | Ba nhánh tính song song, công bố trong một transaction ở 3B |

Demo dùng các topic `taxi.parallel.raw.v1`, `taxi.accepted.v1`, `taxi.dispatch.v1` và `taxi.parallel.alerts.v1`. Mỗi worker có thể chạy bằng lệnh sau từ thư mục repo trong container. Khi chạy cả hệ thống, supervisor tự khởi động các worker.

```sh
python scripts/run_admission.py --config configs/parallel.example.yaml
python scripts/run_q1.py query --config configs/parallel.example.yaml
python scripts/run_q1.py s1 --config configs/parallel.example.yaml
python scripts/run_q1.py s2 --config configs/parallel.example.yaml
python scripts/run_event_archive.py events --config configs/parallel.example.yaml
python scripts/run_event_archive.py journal --config configs/parallel.example.yaml
python scripts/run_dispatch_worker.py --role q2 --config configs/parallel.example.yaml
```

Các role điều phối còn lại là `intake`, `outbox`, `customer`, `pickup` và `dropoff`. Profile live chạy `intake`, `q2` và `outbox` theo giờ thực, nhận quyết định từ ứng dụng và pickup/dropoff schema v2 với `source_kind=live`. Đặt `scope_id` và `replay_id` nhất quán trên từng sự kiện. Các lệnh điều khiển đồng hồ chỉ dành cho demo.

Trong demo, `customer_simulator` dùng seed 2025 và độ trễ 5–30 giây nghiệp vụ. Ban đầu 80% khách chờ ghép và 20% chọn đi riêng. Khi có đề xuất, mỗi khách chờ ghép có xác suất đồng ý 85%. Khi hết hạn, xác suất gia hạn là 40%, tối đa hai lần, sau đó khách chọn đi riêng. Có thể tăng `change_to_solo_probability` từ 0 để mô phỏng người đang chờ đổi ý trước hạn. Ứng dụng luôn có thể gọi API đi riêng trong lúc chờ, kể cả khi đã có đề xuất. Sau khi đủ hai đồng ý, hệ thống ưu tiên đi riêng đến hết giây nghiệp vụ tiếp theo. Simulator lưu lịch sau khi thấy đúng pickup trên raw và lấy tiếp các lịch chưa ack sau restart.

### Cutoff và đối soát

Khi hai khách trả cùng lúc tại hai vùng khác nhau, mỗi vùng ghi nhận một chuyến hoàn tất. Nếu cùng vùng thì vùng đó chỉ ghi nhận một chuyến. Trong cả hai trường hợp, tổng toàn hệ thống là một. Đọc `rows` theo vùng và `global` cho cả hệ thống trên API đối soát. Batch và Stream tính tổng độc lập, không cộng `completed_trip_count` giữa các vùng.

`pickup_wait_v1` giữ dropoff đến sớm theo khóa scope/replay/trip/request. Pickup xác nhận thành viên. Một pickup có event time muộn hơn hoặc bằng thời điểm dropoff cộng 24 giờ hết quyền giải quyết dropoff đó. Khi watermark Admission đã vượt hạn và S2 đã ghi đủ dải tương ứng, cutoff có thể ghi kết quả `pickup_timeout`. Một cutoff đang đợi pickup có thể mở rộng dải offset để chứa pickup đến sau. Những dải đã thử được giữ để truy nguyên.

Coordinator ghim phạm vi nửa mở theo từng partition, kiểm tra từng offset trong ledger đã archive và receipt S1/S2 cho từng accepted. Snapshot và số đếm Q1 công bố dùng chung scope, policy, dải gốc và snapshot ID. Sau khi có bằng chứng, hệ thống mới điền số 0 cho zone rỗng. API trả `pending` trong lúc chờ bằng chứng, `equal` khi cả năm chỉ số khớp và `mismatch` khi có sai lệch.

```sh
curl "http://127.0.0.1:8080/replays/parallel-demo-v1/reconciliation?window_start=2025-01-20T08%3A00%3A00-05%3A00"
docker compose run --rm mvp python scripts/run_retention.py --config configs/parallel.example.yaml --cutoff 2025-01-20T10:00:00-05:00
```

### Kiểm thử và chuyển đổi

```sh
docker compose run --rm mvp python tests/e2e_parallel.py
docker compose run --rm mvp python tests/e2e_parallel_transport.py
docker compose run --rm mvp python tests/e2e_parallel_dispatch.py
docker compose run --rm mvp python tests/e2e_parallel_launch.py
docker compose run --rm mvp python tests/e2e_parallel_launch.py --manual-stop
```

`run_mvp.py --config configs/parallel.example.yaml --manifest <uri> --until <cutoff>` chạy đến khi Batch công bố cutoff đã chọn. Restart dùng lại manifest, điểm đầu Kafka, ID phiên và checkpoint của từng query. Khi chuyển từ đường tích hợp, dừng nguồn cũ ở cutoff đã công bố, khởi tạo scope/replay và topic raw mới rồi phát phần dữ liệu tiếp theo. Mỗi query mới dùng thư mục checkpoint phiên bản riêng trên HDFS. Giữ lại scope cũ để đối soát hoặc chạy lại đường tích hợp bằng `configs/replay.example.yaml` với `POSTGRES_DSN` và topic riêng. Hệ thống chưa tự sao chép các chuyến đang vận hành giữa hai scope.

Profile tải live và lệnh đo Admission nằm trong [cấu hình tải](configs/load.example.yaml) và [bài đo Admission](tests/benchmark_admission.py).

## Phân công và khu vực code

| Nhánh | Phụ trách | Guide | Code |
| --- | --- | --- | --- |
| Ingestion | Chính | [6 công việc](docs/guide/README.md#danh-mục) trong docs/guide/ingestion | [ingestion](src/nyc_taxi_pipeline/ingestion) |
| Pipeline | Mạnh | [9 công việc](docs/guide/README.md#danh-mục) trong docs/guide/pipeline | [pipeline](src/nyc_taxi_pipeline/pipeline) |
| Warehouse | Bảo | [7 công việc](docs/guide/README.md#danh-mục) trong docs/guide/warehouse | [warehouse](src/nyc_taxi_pipeline/warehouse) |

API/client có module và hợp đồng riêng; người triển khai do nhóm phân công. Shared chứa schema, quy tắc thời gian và đồng hồ dùng chung. SQL thuộc warehouse/sql; scripts chỉ làm điểm chạy gọi module.

## Bản đồ công việc theo bước

| Bước README | Hướng dẫn và bàn giao |
| --- | --- |
| 1.1 Lấy dữ liệu | [API và nguồn vùng](docs/guide/ingestion/01-api-source.md): JSON nguồn, lookup và ranh giới |
| 1.2 Lưu HDFS | [HDFS/manifest](docs/guide/ingestion/02-hdfs-manifest.md): raw, Parquet và manifest ready |
| 1.3 Tạo sự kiện | [Replay](docs/guide/ingestion/03-request-replay.md): yêu cầu kèm điểm đến và tọa độ ổn định |
| 1.4 Kafka | [Publisher](docs/guide/ingestion/04-kafka-publisher.md): taxi-events và ack |
| Sơ đồ: trả khách và archive | [Simulator](docs/guide/ingestion/05-dropoff-simulator.md), [HDFS archive](docs/guide/ingestion/06-event-archive.md) |
| 2.1 Quy tắc chung | [Chuẩn hóa/router](docs/guide/pipeline/01-normalization-routing.md): kiểm tra, khử trùng, phân luồng |
| 2.2 Batch | [Hai baseline](docs/guide/pipeline/02-historical-baselines.md), [gradient](docs/guide/pipeline/03-demand-gradients.md), [trung bình đón trong ngày](docs/guide/pipeline/07-daily-pickups.md), [tổng hợp cuối](docs/guide/pipeline/09-batch-summary.md) |
| 2.3 Stream | [Cảnh báo](docs/guide/pipeline/04-demand-alerts.md), [lưu lượng/spike](docs/guide/pipeline/08-traffic-spikes.md), [ghép/vòng đời](docs/guide/pipeline/05-ride-matching.md), [hợp đồng API/client](docs/guide/pipeline/06-service-api.md) |
| 3.1 Tạo bảng | [Schema PostgreSQL/PostGIS](docs/guide/warehouse/01-schema.md) |
| 3.2 Nạp và ghi dữ liệu | [Lookup](docs/guide/warehouse/02-zone-lookup.md), [công bố batch](docs/guide/warehouse/03-batch-publication.md), [số đếm](docs/guide/warehouse/04-demand-storage.md), [giao dịch ghép](docs/guide/warehouse/05-matching-transactions.md), [lịch/retention](docs/guide/warehouse/06-schedule-retention.md) |
| 3.3 Đối soát | [SQL đối soát](docs/guide/warehouse/07-reconciliation.md) |
| 4.1 Bộ mẫu — cả nhóm tự làm | [Fixture](data/fixtures/README.md), [khung test](tests/test_pipeline_contract.py) |
| 4.2 Chạy và bàn giao — cả nhóm tự làm | [Báo cáo](docs/mvp-report.md), [cấu hình](configs/demo.example.yaml) |

## Nguyên tắc tích hợp

Chính công bố history/replay trên HDFS; Bảo chuẩn bị schema và repository; Mạnh đọc history, tính và công bố batch ban đầu. Stream giữ cặp baseline lúc mở cửa sổ, cảnh báo khi vừa vượt ngưỡng và chờ Kafka ack trước ghi tổng tương ứng. Chốt cửa sổ chỉ tạo đầu vào cho batch định kỳ, không tự đổi baseline bằng SQL. Gradient cung cấp ngữ cảnh, không là điều kiện cảnh báo riêng.

Nhánh ghép dùng hai bán kính 500 m, kiểm tra đồng ý đã có từ phía người dùng và chốt qua giao dịch kho. Publisher phát một pickup mỗi trip sau commit; simulator phát trả khách theo từng request từ lịch bền vững; archive lưu raw/journal lên HDFS trước khi kho được phép dọn chi tiết. Thời gian trao đổi có múi giờ, nghiệp vụ theo America/New_York.

Mục 4.1–4.2 và các file fixture/test/báo cáo của cả nhóm giữ nguyên trong lần tổ chức này; chúng còn mô tả thiết kế cũ và cần nhóm cập nhật trước nghiệm thu. Không dùng chúng làm hợp đồng mới thay cho guide.

## Các nhịp xử lý và đối soát

- Ba batch chạy mỗi 15 phút; sau cả ba mới tổng hợp/công bố batch view. Batch 3 lấy trung bình các khung có lượt đón trong ngày hiện tại, không lấy cùng slot qua nhiều ngày.
- Stream kiểm tra spike mỗi 15 giây: số request mới > k lần khoảng trước và > M. Cùng phiên–zone–phút thì upsert tổng vào cùng bản ghi, không cộng lại khi retry.
- Serving view giữ 60 phút gần nhất; PostgreSQL giữ toàn bộ bản ghi phút. Bucket phút chứa số phát sinh, không phải tổng rolling.
- Batch đọc HDFS sự kiện đặt/đón/trả thực tế, stream tính ngay trên cùng sự kiện. Hai view 15 phút giữ riêng, đối soát sau khi đủ dữ liệu và đã chốt. Ví dụ 5 request, một cặp ghép, ba solo, tất cả trả trong khung: 5 đặt — 4 trip đón — 5 khách trả — 4 trip hoàn tất.

Xem [hợp đồng](docs/guide/contracts.md) để thống nhất khóa, zone, event time, độ phủ và phiên bản công bố.
## Đo Admission trên Docker Desktop

Ngày 11/12/2026, Docker Engine có 16 CPU logic và 7,41 GiB RAM. Kafka, Spark và PostgreSQL dùng chung máy và thiết bị lưu trữ của Docker Desktop. PostgreSQL vận hành và phân tích có volume riêng. Bài đo dùng 24 partition, Spark `local[8]`, trigger 5 giây, tối đa 100.000 offset/trigger. Sáu producer phát trong 15 giây, chờ Kafka ack; query Admission chạy đến khi checkpoint bắt kịp.

| Chỉ số | Kết quả |
| --- | ---: |
| Tổng sự kiện raw | 149.002 |
| Request / pickup / dropoff | 53.215 / 42.572 / 53.215 |
| Payload JSON trung bình | 439 byte |
| Chuyến ghép / tổng số chuyến | 25% |
| Tải tập trung vào cùng vị trí | 100% |
| Late / duplicate được chèn | 0 / 0 |
| Tốc độ producer tính đến ack cuối | 9.762 sự kiện/s |
| Admission, theo thời gian thực thi các micro-batch có dữ liệu | 1.889 sự kiện/s |
| Micro-batch lớn nhất | 99.989 bản ghi trong 39,32 giây |
| Số sự kiện đã checkpoint sau khi ngừng phát và chờ xử lý | 149.002 |

Điểm nghẽn xuất hiện ngay ở Admission. Tốc độ hiện tại chưa đáp ứng mục tiêu duy trì 10.000 sự kiện nghiệp vụ/s. Bài đo cô lập Admission, chưa đo p95/p99 API, độ trễ toàn tuyến, tải dashboard hoặc tải duy trì qua nhiều chu kỳ Batch. Fixture tích hợp và phép đo tải dùng scope riêng.

```sh
docker compose run --rm mvp python tests/benchmark_admission.py --producers 6 --seconds 15 --drain-seconds 120
```
Profile ứng viên `live-v1` đặt ngưỡng cho lần nghiệm thu tiếp theo trong `configs/load.example.yaml`: duy trì 10.000/s qua ít nhất ba chu kỳ Batch, API p95 ≤ 250 ms và p99 ≤ 1 giây, độ trễ toàn tuyến p99 ≤ 30 giây, bắt kịp backlog sau restart trong 300 giây. Các giá trị này là tiêu chí cấu hình. Lần đo Admission ở trên chưa kiểm tra các ngưỡng đó.
