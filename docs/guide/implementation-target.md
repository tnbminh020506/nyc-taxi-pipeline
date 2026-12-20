# Guide triển khai kiến trúc đích NYC Taxi Pipeline

**Điểm xuất phát** `demo/mvp` tại `fb0edae`. **Mục tiêu nghiệm thu** 10.000 sự kiện nghiệp vụ/giây trên toàn tuyến với tải và cấu hình máy được công bố. Guide này giao việc triển khai. Kết quả đo tải sẽ quyết định sizing.

[Sơ đồ kiến trúc đích](../../../output/nyc-taxi-kien-truc-tong-quan.svg) · [Luồng nghiệp vụ đích](../../../output/nyc-taxi-luong-nghiep-vu.md) · [Hợp đồng nghiệp vụ trong repo](contracts.md)

## 1. Kiến trúc và hợp đồng chung

```text
TLC Yellow Taxi → HDFS lịch sử → Batch khởi tạo baseline
                             └→ Replay demo ─┐
App khách và tài xế (live) ────────────────────┴→ Kafka raw → Admission
                                                                       ├→ Kafka accepted → Q1 (Stream 1–2) → 3B
                                                                       │                  ├→ Q2 (Stream 3) → API 3A
                                                                       │                  └→ Intake vận hành → 3A
                                                                       └→ Quyết định Admission → Archive
Kafka raw → Archive độc lập → HDFS raw + ledger → snapshot → Batch 1–3 → 3B
API 3A → transaction outbox → Kafka trạng thái đã commit → Q2
Kafka trạng thái đã commit → Bộ phát pickup demo → Kafka raw
Pickup demo đã commit trên Kafka → Simulator dropoff → Kafka raw
```

- Giữ ba sự kiện nghiệp vụ `ride_requested`, `pickup_completed`, `dropoff_completed`. Trạng thái điều phối như `dispatch_committed` đi trên luồng điều khiển riêng. Một request được đếm theo `request_id`, pickup theo `trip_id`, dropoff theo `(trip_id, request_id)`. Mọi khóa nghiệp vụ và checkpoint được cô lập theo scope phù hợp. Chuyến ghép hai khách tạo một pickup, hai dropoff và một completed trip sau lượt trả cuối hợp lệ.
- Mỗi sự kiện đã duyệt giữ `event_id`, `event_time`, scope/replay, `source_kind`, phiên bản schema và tọa độ gốc `topic–partition–offset`. Giữ phiên bản chính sách Admission trong quyết định. Cửa sổ dùng `[start, end)` theo nghiệp vụ `America/New_York`. Trao đổi thời điểm có offset hoặc bằng UTC, giữ hai instant khác nhau khi DST lặp giờ.
- OLTP 3A là nguồn trạng thái điều phối chính thức. H3 là state tìm ứng viên có thể khôi phục. OLAP 3B giữ projection phân tích. HDFS giữ raw, ledger và snapshot bất biến. Tên topic trong guide là tên logic. Chốt mapping sang cấu hình trước khi ghép các phần.
- Mỗi writer phải chịu được retry, restart và ghi thành công một phần. Dùng khóa idempotency ổn định, cập nhật theo version hoặc upsert giá trị tuyệt đối thích hợp. Chỉ xác nhận tiến độ sau khi state và đầu ra cần thiết đã ghi bền. Các lỗi có thể thử lại cần giữ đủ thông tin để chạy tiếp từ checkpoint.

## 2. Điểm phải thay trong implementation

| Hiện trạng | Thay bằng |
| --- | --- |
| [Cấu hình demo](../../configs/replay.example.yaml) dùng một Kafka partition, `local[4]`, 1.000 offsets mỗi nhịp 5 giây. | Giữ profile demo nhẹ và thêm profile tải. Cấu hình partition, trigger, rate limit, tài nguyên và số kết nối theo từng query. |
| [Consumer tích hợp](../../src/nyc_taxi_pipeline/pipeline/stream/kafka_replay_consumer.py) gom hai bản của micro-batch lên driver rồi chờ WebHDFS. Các đường chạy riêng của Admission, vòng đời và ghép cũng gom từng sự kiện. | Thay đường tích hợp bằng các điểm chạy Admission, Q1, Q2 và Archive riêng. Xử lý bản ghi trên executor hoặc consumer được phân vùng. Driver chỉ nhận metadata hoặc kết quả nhỏ có giới hạn. |
| [Vòng ghép](../../src/nyc_taxi_pipeline/pipeline/stream/ride_matching.py) duyệt request đang chờ và truy vấn PostGIS. [Dispatch repository](../../src/nyc_taxi_pipeline/warehouse/dispatch_repository.py) tuần tự hóa theo khóa cả scope. | H3 tìm ứng viên trong Q2. API chốt bằng transaction trên các request liên quan, theo thứ tự khóa ổn định và ràng buộc duy nhất theo thành viên. |
| [Worker tích hợp](../../scripts/run_stream.py) chạy ghép, pickup, dropoff tuần tự. [Publisher](../../src/nyc_taxi_pipeline/ingestion/kafka_publisher/__init__.py) chờ ack sau từng lần gửi. | Tách phát outbox theo lô, replay demo theo lô có giới hạn và simulator đọc pickup từ Kafka. Production dùng sự kiện thực. |
| [Kết nối kho](../../src/nyc_taxi_pipeline/warehouse/connection.py) mở kết nối theo DSN. [Stream repository](../../src/nyc_taxi_pipeline/warehouse/stream_repository.py) ghi từng dòng và đếm lại bucket từ `mvp_state`. | Pool có giới hạn, ghi set-based theo lô và tổng hợp tăng dần theo state nghiệp vụ. OLTP/OLAP có DSN và ngân sách tài nguyên riêng. |
| [Cutoff](../../src/nyc_taxi_pipeline/replay_coordinator.py) gắn với đường tích hợp. [SQL đối soát](../../src/nyc_taxi_pipeline/warehouse/sql/queries/reconcile_views.sql) kết luận từ số đếm mà chưa xét finality và provenance. | Ghép bằng chứng cutoff từ Admission, hai writer Q1, Archive và Batch. Kết quả chờ là `pending`. |

## 3. Gói công việc giao agent

### Gói A · Nguồn, Admission và Archive

**Điểm vào** `scripts/run_ingestion.py`, `scripts/run_event_archive.py`, `ingestion/replay`, `ingestion/event_archive`, `pipeline/stream/admission.py` và `pipeline/stream/router.py` trong `src/nyc_taxi_pipeline`.

1. Nạp lịch sử TLC Yellow Taxi theo kỳ và công bố manifest có phạm vi, nguồn, schema, trạng thái và bằng chứng độ phủ. Chạy lại cùng kỳ theo định danh phiên bản ổn định. Bootstrap baseline từ phạm vi lịch sử đủ coverage. Replay kiểm thử dùng scope riêng và baseline chỉ từ trước mốc kiểm thử. Giữ dấu vết giờ request và tọa độ suy ra từ dữ liệu TLC.
2. Admission là nơi duy nhất quyết định `accepted`, `duplicate`, `quarantined`. Phân vùng xử lý và khử trùng theo khóa nghiệp vụ phù hợp. Xác định rõ watermark của scope và cách ghi nhận dữ liệu muộn. Offset đã có quyết định phải trả lại cùng kết quả khi xử lý lại. Sự kiện thiếu tọa độ vẫn có thể được tính nhu cầu theo hợp đồng nếu đủ dữ liệu đếm.
3. Công bố quyết định bền có payload chuẩn hóa cho bản ghi `accepted`. Cách triển khai ưu tiên là để luồng accepted dẫn xuất từ log quyết định này. Nếu ghi hai topic trực tiếp, dùng cơ chế công bố nguyên tử hoặc đường phát lại có thể khôi phục và kiểm chứng sự tương ứng. Bàn giao cách đánh dấu các dải offset gốc đã quyết định xong và ánh xạ đầu ra accepted đến các dải đó.
4. Archive tiêu thụ raw và quyết định độc lập, ghi lô bất biến rồi mới xác nhận receipt. Retry sau khi ghi HDFS phải nhận diện cùng dữ liệu đã commit. Snapshot chỉ báo đủ khi mọi offset cần đối soát có raw và quyết định tương ứng. Raw bị cách ly vẫn có dấu vết. Chặn tạo hàng loạt file nhỏ và cung cấp số đo backlog của cả hai đầu vào Archive.

**Bàn giao** Replay/demo và chế độ live dùng cùng schema đầu vào. Có bài kiểm chứng lỗi giữa lúc ghi quyết định, phát accepted và lưu HDFS, gồm restart mà đầu vào Q1 và Batch vẫn tương ứng.

### Gói B · Q1, cảnh báo và vòng đời phân tích

**Điểm vào** `pipeline/stream/demand_alerts.py`, `demand_spikes.py`, `traffic_view.py`, `warehouse/stream_repository.py` và `scripts/run_stream.py`.

1. Q1 đọc accepted bằng checkpoint riêng. Tính state và số đếm gia tăng trên executor theo khóa zone/cửa sổ và trip/thành viên. Áp dụng ngưỡng spike lên hai bucket 15 giây, giữ snapshot hai baseline cho mỗi cửa sổ và phục vụ lịch sử phút cùng rolling 60 phút. Ghi 3B theo lô có giới hạn.
2. Giữ một query phân tích và hai writer logic có tiến độ riêng. Tách bước ghi nhận đầu ra của Q1 khỏi chờ ack cảnh báo Stream 1. Ví dụ Q1 ghi bền đầu ra theo nhánh, writer S1 phát cảnh báo rồi ghi số đếm vượt ngưỡng sau ack, writer S2 xử lý số đếm phút và vòng đời độc lập. Nếu chọn cách khác, chứng minh S2 tiếp tục ghi trong ca Kafka cảnh báo bị treo. Giữ cảnh báo ổn định theo ID và writer chỉ cập nhật các cột thuộc nhánh mình.
3. Khi dropoff đến sớm, lưu payload và khóa `(scope, trip_id, request_id)` trong state có checkpoint. Pickup xác nhận tập thành viên rồi phát lại xử lý các lượt trả đang chờ. Một lượt trả hợp lệ được tính theo event time và zone của chính nó. Áp dụng quy tắc lượt trả cuối của hợp đồng cho completed trip. Dropoff sai thành viên phải cách ly, và duplicate qua restart chỉ tính một lần.
4. Đặc tả thời hạn chờ pickup dưới dạng chính sách có phiên bản trước khi bật finality. Trong thời gian còn khả năng đổi số đếm, cửa sổ liên quan giữ `pending`. Khi hết hạn, ghi kết quả có lý do theo chính sách chung của Q1 và Batch. Giữ provenance để giải thích mọi điều chỉnh muộn. State phải có chính sách giải phóng, kể cả khi thiếu pickup vĩnh viễn.

**Bàn giao** Hai writer công bố tiến độ bền và finality theo cùng hợp đồng cutoff. Thử nghiệm dropoff đến sớm, dropoff sai thành viên, retry sau restart và S2 vẫn ghi số phút khi S1 chờ ack.

### Gói C · Q2, API điều phối và mô phỏng

**Điểm vào** `pipeline/stream/ride_matching.py`, `pipeline/service/api.py`, `warehouse/dispatch_repository.py`, `warehouse/matching_repository.py`, `scripts/run_api.py`, `scripts/run_pickup_publisher.py` và `scripts/run_dropoff_simulator.py`.

1. Q2 đọc request đã duyệt và cập nhật trạng thái đã commit bằng checkpoint riêng. Định tuyến về ô chủ H3 của điểm đón theo scope. Đặc tả rõ cách tra ô lân cận qua partition trong một query, bằng định tuyến hoặc bản sao state ứng viên có giới hạn. Có bước kiểm tra tập ô phủ đủ 500 m, sau đó tính khoảng cách thật cho cả hai đầu. Giữ thứ tự ưu tiên đã đặc tả và khử đề xuất trùng bằng định danh cặp ổn định. Kiểm thử hai request đến cùng lô, qua ranh giới H3 và ô tập trung tải cao.
2. Intake vận hành đăng ký request đã duyệt ở 3A. Đề xuất đến trước lúc đăng ký được xử lý lại khi request sẵn sàng. API kiểm tra trạng thái, version, thời hạn, bằng chứng consent và lịch sử từ chối trước khi giữ cặp hoặc chốt. Chốt cặp là một giao dịch ghi trip, các thành viên và outbox. Bảo đảm mỗi request được chốt tối đa một lần bằng ràng buộc ở cấp thành viên. Bỏ khóa toàn scope khỏi đường nóng, khóa các request liên quan theo thứ tự ổn định. Retry cùng idempotency key trả về cùng quyết định, khóa dùng lại với payload khác trả conflict.
3. Outbox theo lô hoặc CDC phát mọi trạng thái cần thiết để cache hội tụ. Q2 áp dụng theo version tại ô chủ từng request, loại ứng viên ngay khi đã chốt và chỉ thêm lại khi trạng thái là `WAITING` và còn hạn. Khi chưa có mục trong cache, vẫn giữ đủ version hoặc tombstone bền trong phạm vi có thể nhận sự kiện cũ. Không để cập nhật cũ hồi sinh request đã chốt.
4. Production nhận pickup/dropoff thực từ ứng dụng tài xế có `trip_id` và thông tin thành viên. Intake vận hành giữ dropoff đến sớm bằng ghi bền, xác thực thành viên khi có pickup rồi áp dụng idempotent. Demo phát pickup từ chuyến đã commit, simulator chỉ tạo lịch trả sau khi đọc pickup đã commit trên Kafka. Lịch chưa đến hạn phải được checkpoint bền hoặc dựng lại sau restart. Kiểm tra sự cố giữa khi nhận pickup, lưu lịch, phát dropoff và xác nhận tiến độ.

**Bàn giao** Một cặp khác partition đi hết vòng đời. Ca tranh cùng request chỉ chốt một chuyến. Q2 xóa ứng viên trước pickup và khôi phục đúng sau restart. Demo vẫn trả đủ khách sau khi simulator restart.

### Gói D · Kho, Batch và đối soát

**Điểm vào** `docker-compose.yml`, `warehouse/sql`, `warehouse/batch_repository.py`, `pipeline/batch/orchestrator.py`, `scripts/run_batch.py`, `replay_coordinator.py` và `scripts/run_retention.py`.

1. Tách kết nối và schema 3A/3B. 3A giữ điều phối, thành viên, outbox, dữ liệu chờ vận hành và receipt cho retention. 3B giữ zone lookup, baseline, gradient, số đếm phút, kết quả Batch/Stream và dashboard. Dùng ghi set-based, pool hữu hạn, index theo truy vấn và lọc range trong DB. Profile tải phải ghi rõ mức chia sẻ CPU, bộ nhớ và thiết bị lưu trữ.
2. Ghim cutoff, scope, cửa sổ, phiên bản Admission, phạm vi offset gốc theo partition và coverage. Tiến độ của topic accepted phải ánh xạ được về dải gốc, kể cả dải mà toàn bộ bản ghi bị loại. Chỉ chốt Q1 khi cả S1 và S2 đã xử lý đủ tập thuộc dải và không còn phụ thuộc vòng đời có thể đổi kết quả theo chính sách đã chốt. Không dùng offset lớn nhất đã thấy làm bằng chứng đủ dải. Q2 nằm ngoài điều kiện chờ.
3. Archive chứng minh snapshot có raw và ledger bao phủ dải đã ghim. Batch tính lại năm chỉ số từ dữ liệu gốc và các quyết định Admission, dùng cùng quy tắc vòng đời và truy xuất pickup ở cửa sổ trước khi cần. Nếu một liên kết vòng đời cần dữ liệu đến sau, cả hai phía phải dùng chung snapshot đã phiên bản hóa với phạm vi tương ứng trước khi chốt. Batch công bố nguyên tử sau ba nhánh. Giới hạn lượng đọc theo phạm vi lịch sử, cửa sổ và dữ liệu vòng đời cần thiết để tránh quét lại toàn bộ archive tích lũy qua mỗi lượt.
4. `FULL OUTER JOIN` dùng cùng scope, zone, cửa sổ và phiên bản dữ liệu. `pending` khi chưa đủ bằng chứng hoặc hai phía đang ở khác phạm vi. `equal` khi đủ điều kiện và cả năm số đếm khớp. `mismatch` khi đủ điều kiện mà lệch số đếm hoặc thiếu dòng cần có. Cửa sổ rỗng chỉ ghi `0` khi coverage được xác nhận. Sau final, giữ phiên bản công bố bất biến và áp dụng chính sách xử lý muộn có dấu vết. Retention chỉ dọn chi tiết vận hành khi đã có bằng chứng lưu và các điều kiện bảo vệ retry.

**Bàn giao** Migration và cấu hình hai kho, kiểm chứng snapshot bất biến, API đối soát trả đúng ba trạng thái và lỗi một nhánh Batch không làm lộ kết quả công bố dở.

### Gói E · Tích hợp và đo tải

**Điểm vào** `scripts/run_mvp.py`, Docker Compose, README và các bài kiểm thử trong `tests/`.

- Chốt schema, khóa, checkpoint và hợp đồng tiến độ trước khi ghép A–D. Cho phép triển khai từng gói độc lập bằng fixture hợp đồng chung. Đưa cả đường demo lẫn live qua entrypoint mới và giữ đường rollback cấu hình. Với query hoặc state schema thay đổi, lập kế hoạch checkpoint mới và điểm bắt đầu theo offset. Kiểm chứng không bỏ sót hoặc đếm đôi trong giai đoạn chuyển đường đọc.
- Nghiệm thu đúng nghiệp vụ trước khi benchmark. Fixture chính có 5 request, một cặp ghép và ba chuyến riêng, tất cả đón/trả trong cùng cửa sổ. Cả hai phía phải ra `5 / 4 / 5 / 4 / 1`. Bổ sung ca lệch thứ tự, ở hai cửa sổ, retry, xung đột cặp, archive thiếu ledger, toàn bộ offset bị cách ly, cửa sổ rỗng, lỗi một writer và tải dồn vào một ô H3. Chạy từ entrypoint thật để phát hiện các đường cũ còn được gọi.
- Đo **10.000 sự kiện nghiệp vụ/giây theo thời gian thực**, cộng request, pickup và dropoff. Công bố tỷ lệ sự kiện, tỉ lệ ghép, kích thước payload, phần trăm late/duplicate, hotspot và cấu hình hạ tầng. Lấy tải duy trì qua nhiều chu kỳ Batch 15 phút, có truy vấn dashboard và archive đồng thời, rồi kiểm tra restart và thời gian bắt kịp backlog. Profile demo mô phỏng và profile live cần được ghi riêng nếu cùng benchmark.
- Điểm bắt đầu sizing có thể là 16–32 Kafka partitions và lô outbox 500–1.000. Điều chỉnh theo độ lệch tải và thời gian thực thi. Ở 10.000/s, trigger 5–15 giây cần xử lý khoảng 50.000–150.000 sự kiện gốc mỗi nhịp để theo kịp đầu vào. Đo throughput và lag riêng cho Admission, Q1, Q2, Archive và vòng outbox. Đo thêm p95/p99 API và độ trễ end-to-end, thời gian Batch công bố, kích thước state, pool, WAL/I/O và tỷ lệ lỗi. Chốt trước ngưỡng độ trễ và thời gian phục hồi theo môi trường kiểm thử. Nghiệm thu khi lag không tăng kéo dài, số đếm giữ đúng qua lỗi, và đạt các ngưỡng đã chốt.

## 4. Thứ tự bàn giao và chuẩn hoàn thành

1. **Khóa hợp đồng chung.** Các gói thống nhất ba schema sự kiện, quyết định Admission, thông điệp điều phối, bằng chứng cutoff, chính sách dropoff đến sớm và quy tắc phiên bản.
2. **Thay đường nóng.** Nối A với B/C theo luồng accepted. Nối C với 3A và luồng phản hồi Q2. Nối Archive và B vào D để đối soát. Mỗi gói bàn giao điểm chạy, cấu hình, hợp đồng và bằng chứng kiểm thử theo ca.
3. **Đổi điểm chạy mặc định và nghiệm thu.** E xác nhận demo/live đi đúng đường, kiểm thử lỗi và restart, sau đó ghi báo cáo benchmark. Chỉ gọi hoàn thành mục tiêu tải khi có số đo đạt tiêu chí.

Các lựa chọn agent có thể quyết định trong phạm vi guide gồm query hay service cho Admission, công nghệ phát outbox và cách tổ chức hai writer của Q1. Quyết định về thời hạn chờ pickup, ngưỡng độ trễ nghiệm thu và ngân sách tài nguyên phải được ghi vào hợp đồng hoặc cấu hình có phiên bản trước khi công bố profile tải.
