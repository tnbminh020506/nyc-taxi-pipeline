# Batch V3 · Chốt snapshot, xử lý tăng dần và đối soát theo phiên bản

**Trạng thái** — Batch V3 triển khai sau cờ `batch.separate_reconciliation: true` trên Spark local. Chọn một hoặc hai lượt Spark đồng thời qua `batch.concurrent_jobs`. Có thể đặt `batch.drain_timeout_seconds` để replay kết thúc có báo cáo khi còn công việc tồn. V2 tiếp tục là chế độ mặc định.

Chỉ mục Batch đặt trong `batch-index/` cạnh cấu hình của phiên replay. Thư mục này nằm trên ổ đĩa của VPS và được dùng lại khi Worker khởi động lại với cùng cấu hình. HDFS giữ dữ liệu gốc và các manifest bất biến, gồm cả manifest hiệu chỉnh. PostgreSQL 3B giữ queue, lease, tiến độ B3 và lịch sử công bố.

## 1. Quyết định kiến trúc

Giữ cửa sổ nghiệp vụ 15 phút theo thời gian sự kiện. Đến mốc kết thúc cửa sổ, Coordinator ghim dải offset theo partition. **Coordinator commit snapshot gốc theo thứ tự cửa sổ khi HDFS Archive và Admission ledger đã đủ cho dải đã ghim.** Scheduler giao các job Batch bất đồng bộ sau commit. Bước đối soát chờ kết quả Batch và bằng chứng S1/S2 trên cùng snapshot.

| Mục tiêu | Cơ chế | Dấu hiệu kiểm chứng |
|---|---|---|
| Worker rảnh khi thiếu bằng chứng | Coordinator lưu trạng thái chờ và lý do trong PostgreSQL | Cửa sổ đang chờ có 0 lượt giữ Worker |
| Giảm quét Archive | Lập chỉ mục tệp, xử lý từng dải offset và dùng lại kết quả trung gian của Batch | Đo số byte thực đọc, số dòng parse và số offset mới |
| Job Batch chậm ít ảnh hưởng cửa sổ sau | Commit tuần tự, thực thi bất đồng bộ có giới hạn | W3 có thể publish khi W2 đã commit nhưng job W2 còn chạy |
| Tận dụng thời gian chờ | Chuẩn bị baseline, lookup, chỉ mục và kiểm tra tệp đã commit | Có thể chạy các việc này khi chưa có snapshot cửa sổ |
| Giữ khả năng đối soát | Lưu bản gốc, các bản hiệu chỉnh và bằng chứng từng lần so sánh | Truy ngược được từ số liệu hiện hành về snapshot gốc |

**Điều kiện thành công** — Với cùng dữ liệu và chính sách, kết quả Batch tăng dần phải khớp kết quả Batch đọc đầy đủ cùng snapshot. Đo thời gian Draining sau khi đã kiểm tra tính đúng đắn. Backlog có thể đến từ khâu chốt, tính toán hoặc ghi kết quả. Cần đo riêng từng khâu.

## 2. Điểm xuất phát trong V2

| Vị trí trong repo | Hành vi hiện tại | Thay đổi V3 |
|---|---|---|
| [parallel_runtime.py](../../../scripts/parallel_runtime.py) · vòng gọi `seal` | Chỉ tăng biến cutoff sau khi chốt thành công | Ghim phạm vi cho các cửa sổ đến hạn, commit snapshot gốc theo thứ tự |
| [parallel_cutoff.py](../../../src/nyc_taxi_pipeline/parallel_cutoff.py) · `_prepare_snapshot`, `freeze_projection` | Kiểm tra phần bằng chứng mới, lưu phạm vi lũy kế, kiểm tra dropoff chưa phân giải trước cutoff | Tách commit snapshot dùng HDFS và Admission khỏi việc đóng băng kết quả S1/S2 |
| [replay_coordinator.py](../../../src/nyc_taxi_pipeline/replay_coordinator.py) · `pending` và [run_batch.py](../../../scripts/run_batch.py) · `publish_pending_cutoffs` | Worker duyệt lần lượt các cutoff đã lưu. Job chậm giữ lượt, job lỗi có thể bị vượt qua | Hàng đợi bền vững, nhận việc có thời hạn, retry riêng |
| [archive_input.py](../../../src/nyc_taxi_pipeline/pipeline/batch/archive_input.py) · `read_archive` | Cache tệp giảm tải HDFS nhưng Spark vẫn parse, khử trùng và ghép ledger trên phạm vi lũy kế | Tái sử dụng dữ liệu đã chuẩn hóa theo dải offset |
| [orchestrator.py](../../../src/nyc_taxi_pipeline/pipeline/batch/orchestrator.py) · `run_batch_cycle` | B1 và B3 chạy trước bước tính năm số đếm. B2 định kỳ đã bỏ | Công bố số đếm độc lập với tiến độ thống kê ngày |
| [admission.py](../../../src/nyc_taxi_pipeline/pipeline/stream/admission.py) | Cách ly sự kiện theo lý do `late` và `late_after_final` | Giữ quyết định gốc và bổ sung quy trình duyệt hiệu chỉnh |

## 3. Luồng xử lý

```mermaid
flowchart TD
    K[Kafka raw] --> A[Archive consumer]
    K --> S[Admission và Stream]
    A --> H[(HDFS Archive bất biến)]
    A --> I[Receipt và chỉ mục tệp]
    S --> E[Admission ledger]
    S --> W[Bằng chứng S1 và S2]
    S --> V[Stream View sớm]
    I --> C[Coordinator theo cửa sổ]
    E --> C
    C --> D{Đến lượt và đủ HDFS cùng ledger?}
    D -->|Thiếu| P[(Pending và lý do)]
    P -->|Có bằng chứng mới| C
    D -->|Đủ| M[Commit snapshot và ghi việc]
    M --> F[Đóng băng kết quả Stream khi đủ bằng chứng]
    W --> F
    M --> J[Scheduler]
    J --> B[Spark Batch]
    H --> B
    T[(Trạng thái riêng của Batch)] --> B
    B --> T
    B --> U[(Kết quả theo phiên bản)]
    U --> G[B3 theo ngày]
    U --> R[Đối soát bản gốc]
    F --> R
    S --> L[Sự kiện muộn được cách ly]
    L --> X{Đủ điều kiện hiệu chỉnh?}
    X -->|Có| Y[Snapshot hiệu chỉnh]
    Y --> J
    X -->|Thiếu| Z[Lưu lý do và bằng chứng]
    U --> Q[So sánh các phiên bản Batch]
```

Stream tiếp tục phục vụ kết quả sớm. Sau commit, nhánh đóng băng Stream và nhánh chạy Batch tiến hành độc lập. Khi S1/S2 đủ bằng chứng, ghi bản Stream theo chính xác phạm vi đã ghim, kể cả khi Stream đã xử lý tới các offset mới hơn. Dùng `input_snapshot_id` liên kết hai kết quả. Retry việc đóng băng và đối soát theo ID này.

### 3.1. Trạng thái cần lưu riêng

| Đối tượng | Luồng bình thường | Khi gặp trở ngại |
|---|---|---|
| Cửa sổ | `OPEN → PENDING → SNAPSHOT_COMMITTED` | Chờ cửa sổ trước commit, độ phủ HDFS hoặc quyết định Admission |
| Job | `QUEUED → RUNNING → STAGED → PUBLISHED` | `RETRY_WAIT` hoặc `FAILED` khi hết lượt thử |
| Đối soát gốc | `WAITING → EQUAL / MISMATCH` | Ghi riêng bên đang thiếu kết quả hoặc bằng chứng. Dùng `INCOMPARABLE` nếu phạm vi hoặc chính sách khác nhau |
| Hiệu chỉnh | `COLLECTING → APPROVED → SNAPSHOT_COMMITTED` | Lưu từng quyết định loại, trùng hoặc chờ xác minh |

Một cửa sổ đã có v1 vẫn có thể có v2 đang tính và kết quả đối soát v1 đang chờ. Tách ba trạng thái này giúp dashboard hiển thị đúng tình huống. `PUBLISHED` mô tả việc công bố. `EQUAL` mô tả kết quả so sánh.

### 3.2. Khi nào Coordinator được chốt?

1. Khi đồng hồ qua `window_end`, tạo bản ghi duy nhất theo `(scope_id, replay_id, window_start)`. Nếu đồng hồ nhảy nhiều mốc, tạo đủ các cửa sổ đã qua. Lưu thời điểm thực quan sát offset từng partition. Khi khôi phục, dùng lại phạm vi đã lưu.
2. Ghim mốc kết thúc loại trừ cho mỗi `(topic, partition)`. Kiểm tra receipt và tệp HDFS đã commit bao phủ đủ dải. Admission ledger phải có quyết định bền vững cho từng offset trong dải, kể cả các bản ghi bị loại hoặc cách ly.
3. Xét commit theo thứ tự cửa sổ. Nếu cửa sổ trước đã commit và hai điều kiện dữ liệu ở bước 2 đã đủ, cửa sổ hiện tại đủ điều kiện commit. Lưu chính sách Admission và watermark liên quan tại thời điểm chốt. Mọi thay đổi phạm vi sau commit dùng snapshot mới.
4. Nếu thiếu, ghi `PREVIOUS_SNAPSHOT_PENDING`, `ARCHIVE_GAP` hoặc `LEDGER_GAP`. Đánh giá lại khi có dữ liệu hoặc đến hạn kiểm tra. Quá thời hạn thì cảnh báo kèm dải thiếu. Với S1/S2 còn thiếu bằng chứng hoặc còn dropoff chưa phân giải ở Stream, ghi lý do ở bước đối soát và giữ nguyên phạm vi đã commit.
5. Ghi manifest bất biến lên HDFS, kiểm tra checksum, sau đó ghi tham chiếu snapshot và job trong cùng giao dịch 3B. Scheduler chỉ nhìn thấy các job đã commit. Nếu tiến trình chết giữa hai kho, lần chạy lại xác minh và dùng lại manifest theo định danh nội dung.

**Đủ dữ liệu** được hiểu theo phạm vi offset đã ghim và quyết định Admission bền vững. Batch tự ghép vòng đời chuyến từ dữ liệu được phép dùng trong snapshot. Sự kiện ngoài dải ghim mang event time cũ có thể trở thành ứng viên hiệu chỉnh.

### 3.3. Thứ tự commit, chạy job và đối soát

| Tình huống | Hành vi |
|---|---|
| W2 thiếu dữ liệu HDFS hoặc quyết định Admission | W3 có thể được ghim offset. Commit W3 chờ W2 commit |
| W2 đã commit, job W2 còn chạy | W3 có thể commit rồi chạy hoặc publish trước W2, tùy đầu vào và công suất |
| W3 cần ghép dropoff với pickup của W2 | Batch đọc dữ kiện pickup thuộc phạm vi snapshot W3 từ Archive hoặc dữ liệu trung gian. Kết quả publish W2 không phải đầu vào |
| W2 thiếu xác nhận S1/S2 | Đối soát W2 chờ. Commit và chạy Batch của W2 và các cửa sổ sau tiếp tục khi đủ điều kiện |
| B3 tổng hợp ngày của W2 đang lỗi | Job số đếm tiếp tục. B3 ghi nhận độ phủ thiếu |

Khi triển khai, tách giao dịch commit snapshot khỏi `freeze_projection`. Xác định cách ghim quyết định Admission và tái dựng kết quả Stream theo offset đã ghim, kể cả khi Stream đã chạy qua cutoff. Giữ dữ kiện cần thiết cho đến khi đối soát hoàn tất.

## 4. Hợp đồng snapshot và xử lý tăng dần

HDFS Archive lưu sự kiện gốc và ledger. Snapshot mô tả chính xác tập đầu vào được phép dùng. Mỗi khoảng offset có dạng `[start, end)`, riêng cho từng topic và partition. Thời gian lưu UTC, biên ngày nghiệp vụ lấy theo `America/New_York`.

| Trường đề xuất | Ý nghĩa |
|---|---|
| `scope_id, replay_id, window_start, window_end` | Phạm vi nghiệp vụ và cửa sổ nửa mở |
| `input_snapshot_id, revision, parent_snapshot_id` | Định danh bất biến, số phiên bản và bản cha của chính cửa sổ này |
| `raw_ranges, coverage, watermark` | Phạm vi logic đã xác minh, bằng chứng độ phủ và mốc event time |
| `receipt_refs, ledger_refs, checksums` | Tệp nguồn và bằng chứng Admission có thể kiểm tra lại |
| `admission_policy_version, rule_version, lookup_version` | Chính sách, quy tắc tính và danh mục vùng dùng để tái lập kết quả |
| `dependency_refs, correction_refs` | Dữ kiện liên cửa sổ và các quyết định hiệu chỉnh được duyệt |

Lưu `delta_ranges` trong kế hoạch chạy của job. Đây là phần dữ liệu cần đọc thêm tùy trạng thái Batch tại thời điểm thực thi. Khi cache mất, kế hoạch có thể đọc nhiều hơn mà vẫn tái tạo cùng snapshot.

### 4.1. Ví dụ với hai partition

Giả sử Batch đã lưu bền vững toàn bộ phần đầu vào W1. Các số dưới đây minh họa phạm vi logic và phần còn phải đọc.

| Cửa sổ | Snapshot P0 | Snapshot P1 | Đọc thêm P0 | Đọc thêm P1 |
|---|---|---|---|---|
| W1 | [0, 1001) | [0, 751) | [0, 1001) | [0, 751) |
| W2 | [0, 2001) | [0, 1301) | [1001, 2001) | [751, 1301) |

Nếu P0 mới có hai đoạn đã xử lý `[0, 800)` và `[900, 1001)`, W2 phải lấy thêm cả `[800, 900)`. Dùng một giá trị offset lớn nhất sẽ làm mất 100 bản ghi. Tính hiệu tập khoảng theo từng partition và kiểm tra lại độ phủ trước khi publish.

### 4.2. Thuật toán cho một job hữu hạn

1. Nạp manifest và xác minh phiên, phiên bản quy tắc, checksum. Xác định các đoạn dữ liệu đã chuẩn hóa tương thích và còn truy xuất được. Chỉ dùng những dòng nằm trong phạm vi snapshot đích.
2. Lấy hiệu giữa phạm vi snapshot và hợp các đoạn đã lưu thành công. Tra chỉ mục receipt để chọn tệp event và ledger giao với phần thiếu. Tệp nén có thể phải đọc trọn nếu chứa cả đoạn cũ và mới. Lọc đúng offset sau khi giải nén và đo cả số byte đã đọc.
3. Khử trùng khóa nguồn `(topic, partition, offset)`, kiểm tra xung đột nội dung và ghép ledger. Áp dụng khử trùng nghiệp vụ xuyên các đoạn. Với cùng khóa nhưng dữ liệu mâu thuẫn, ghi lỗi chất lượng theo hợp đồng và giữ bằng chứng.
4. Ghi các đoạn chuẩn hóa bất biến theo phiên, loại sự kiện và cửa sổ event time. Lưu chỉ mục theo khóa chuyến để tra cứu pickup, thành viên và dropoff ở cửa sổ khác. Phạm vi đã xử lý chỉ có hiệu lực sau khi dữ liệu và metadata kiểm tra được. Hai job cùng tạo một đoạn có thể tái sử dụng kết quả đã xác minh.
5. Chọn các sự kiện thuộc cửa sổ đích từ **mọi đoạn hợp lệ**, kể cả đoạn đã xử lý trong job trước. Nạp thêm các sự kiện cần ghép theo khóa chuyến. Giới hạn mọi phép tra cứu theo snapshot để job cũ chạy muộn không thấy dữ kiện tương lai.
6. Tính lại năm số đếm của cửa sổ đích từ dữ liệu đã chuẩn hóa. Ghi staging theo job và lần thử. Xác minh đủ vùng, độ phủ và tổng toàn cục rồi công bố nguyên tử. Lần retry dùng lại snapshot và thay thế staging của chính lần thử đó.

Hai loại trạng thái cần phân biệt là **đoạn raw đã chuẩn hóa** và **cửa sổ đã publish**. Một đoạn raw có thể đóng góp cho nhiều cửa sổ. W3 có thể chuẩn hóa dữ liệu trước W2 mà vẫn để W2 tính đúng sau đó. Mất dữ liệu trung gian thì dựng lại từ manifest gốc và ghi nhận chi phí phục hồi.

Đường V3 dùng định danh tệp theo URI và checksum trong receipt. Nó lưu độ phủ và các hàng đã ghép Admission trong SQLite theo phiên. Các offset thiếu được xác định theo từng tệp và partition. Khi lấy cửa sổ đích, truy vấn có chỉ mục theo event time và khóa chuyến chọn cả dữ kiện từ cửa sổ trước, đồng thời giới hạn mọi hàng theo manifest đích. Công việc chuẩn hóa giữ dữ liệu và độ phủ trong một giao dịch SQLite. Công bố số đếm và ghi yêu cầu B3 vẫn dùng giao dịch PostgreSQL.

Trường `quality.archive.offsets_new` đếm offset mới đã kiểm tra và ghép ledger. `delta_ranges` lưu kế hoạch đã chạy. `raw_event_input_bytes` và `ledger_input_bytes` đo kích thước tệp nguồn được chọn, kể cả phần dư ở biên tệp. `events_selected` đếm hàng đưa vào Spark để tính cửa sổ. Đường đọc đầy đủ tiếp tục phục vụ manifest có receipt raw chồng lấn, snapshot chưa xác nhận hoặc khi cần tính baseline chưa có sẵn. Khi chuyển Worker sang máy khác, có thể dựng lại chỉ mục từ HDFS.

## 5. Nghiệp vụ Batch

### 5.1. Năm số đếm đối soát

Giữ quy tắc trong [window_summary.py](../../../src/nyc_taxi_pipeline/pipeline/batch/window_summary.py). Mọi khóa nghiệp vụ dưới đây nằm trong cùng phiên. Batch tính từ Archive và quyết định Admission, độc lập với số đếm Stream.

| Chỉ số | Đơn vị đếm | Thời gian và vùng |
|---|---|---|
| `request_count` | Một request duy nhất | Lúc yêu cầu, vùng đón |
| `pickup_trip_count` | Một trip được đón | Lúc đón, vùng đón |
| `shared_trip_count` | Một pickup có hai request khác nhau | Lúc đón, vùng đón |
| `dropoff_request_count` | Một cặp trip và request được trả hợp lệ | Lúc trả, vùng trả |
| `completed_trip_count` | Trip đã trả đủ mọi thành viên | Lượt trả cuối theo quy tắc hiện hành |

Ví dụ, chuyến ghép đón hai người lúc 08:13, trả người thứ nhất lúc 08:19 và người cuối lúc 08:32. W1 ghi một pickup và một shared trip. W2 ghi một dropoff. W3 ghi một dropoff và một completed trip. W3 cần dữ kiện của cả hai cửa sổ trước, dù các job tổng hợp trước đó có thể chưa publish. Với các lượt trả cuối đồng thời ở nhiều vùng, giữ quy tắc đếm theo vùng và chỉ tính một chuyến ở cấp toàn hệ thống.

### 5.2. B1, B2 và B3

- **B1** chuẩn bị baseline từ lịch sử trước replay. Khi qua ngày nghiệp vụ, chuẩn bị trước baseline ngày tiếp theo nếu dữ liệu cho phép. S1 dùng đúng phiên bản baseline của ngày. Ghi riêng trạng thái thiếu baseline để kiểm tra cảnh báo.
- **B2** tiếp tục bỏ qua trong chu kỳ định kỳ.
- **B3** đọc `pickup_trip_count` của các phiên bản Batch đang có hiệu lực theo vùng và ngày. Chỉ dùng cửa sổ đã xác nhận. Tổng số lượt đón chia cho số cửa sổ có lượt đón dương. Mẫu số 0 trả về `NULL`. Giữ các trường độ phủ và quy tắc ngày 92, 96 hoặc 100 cửa sổ theo [daily_pickup_average.py](../../../src/nyc_taxi_pipeline/pipeline/batch/daily_pickup_average.py).

Sau mỗi lần publish, đánh dấu ngày và vùng cần cập nhật B3 trong cùng giao dịch. B3 tính lại trên các hàng tổng hợp nhỏ, ghi dấu phiên bản đầu vào và chỉ công bố nếu tập phiên bản vẫn còn hiệu lực. Cách này xử lý được cả trường hợp một cửa sổ chuyển từ 0 lên số dương hoặc ngược lại. Dashboard hiển thị độ phủ và thời điểm B3 cập nhật gần nhất.

## 6. Scheduler, lỗi và khôi phục

| Tình huống | Cách xử lý |
|---|---|
| Nhiều Worker cùng nhận việc | Chọn job khả dụng bằng khóa hàng và `SKIP LOCKED`. Ghi chủ sở hữu, hạn thuê và mã lần thử rồi kết thúc giao dịch trước khi chạy Spark |
| Worker chết hoặc mất kết nối | Gia hạn khi còn chạy. Hết hạn thì cho nhận lại. Lúc publish kiểm tra mã lần thử để chặn Worker cũ ghi muộn |
| Thiếu dữ liệu phát hiện lúc đọc | Ghi chính xác tệp và dải thiếu, trả Worker, chuyển sang kiểm tra phục hồi. Nếu nội dung gốc sai thì tạo bản thay thế có truy vết |
| Spark lỗi tạm thời | Retry cùng snapshot với thời gian giãn dần, giới hạn số lần và cảnh báo khi hết lượt |
| Chết sau khi publish trước khi xác nhận | Tra khóa duy nhất của phiên bản, trả lại kết quả đã commit |
| Hai phiên bản hoàn thành ngược thứ tự | Khóa hàng hiện hành, kiểm tra phiên bản cha và thứ tự. Bản cũ hoàn tất muộn không được đẩy lùi bản hiện hành |
| Dọn dữ liệu | Giữ mọi receipt, ledger và dữ kiện mà snapshot, job đang chạy hoặc cửa sổ còn quyền hiệu chỉnh tham chiếu |

Khởi đầu với một lượt chạy Spark đồng thời để đo mức nền, sau đó thử hai lượt trên cùng VPS. Dành ưu tiên cho bản gốc, tăng dần ưu tiên theo thời gian chờ để correction vẫn được xử lý. Tách giới hạn số job khỏi số partition Spark. Không giữ giao dịch PostgreSQL mở trong thời gian chờ HDFS hoặc chạy Spark.

## 7. Hiệu chỉnh và đối soát theo phiên bản

### 7.1. Chính sách tiếp nhận sự kiện muộn

Giữ nguyên quyết định Admission gốc. Lưu sự kiện bị cách ly vì `late` hoặc `late_after_final` làm ứng viên. Kiểm tra lại schema, khóa trùng, scope, thành viên chuyến, thời gian và tính hợp lệ nghiệp vụ. Lưu kết luận, lý do, phiên bản quy tắc và offset nguồn. Chỉ các ứng viên hợp lệ, có bằng chứng lưu trữ đầy đủ và đã được duyệt mới đóng góp vào bản hiệu chỉnh.

Gom ứng viên theo cửa sổ và các chuyến bị ảnh hưởng. Chốt một đợt theo thời hạn cấu hình hoặc khi kết thúc replay. Phát sinh snapshot con gồm tham chiếu bản cha và tập quyết định mới. Nếu một pickup muộn làm thay đổi tính hợp lệ của dropoff ở cửa sổ khác, đánh dấu mọi cửa sổ liên quan và B3 tương ứng. Công bố đồng bộ nhóm hiệu chỉnh liên quan sau khi staging của cả nhóm đã đủ.

### 7.2. Ví dụ W1 có thêm 13 chuyến

Ví dụ chỉ xét `pickup_trip_count` toàn cửa sổ. Giả sử 13 pickup bổ sung đều hợp lệ và có khóa chuyến khác nhau.

| Bản ghi | Phạm vi | Số chuyến | Diễn giải |
|---|---|---:|---|
| Stream đã đóng băng | snap-01 | 1.000 | Kết quả được giữ để đối soát lần đầu |
| Batch v1 | snap-01 | 1.000 | Chênh lệch với Stream trên snap-01 bằng 0 |
| Batch v2 | snap-02, kế thừa snap-01 | 1.013 | Tăng 13 so với v1, trở thành kết quả lịch sử hiện hành |

**Giới hạn kết luận** — Hai tổng 1.000 bằng nhau chỉ cho phép kết luận chỉ số tổng đó khớp. Hai bên vẫn có thể đếm nhầm vùng hoặc bỏ sót và đếm thừa bù nhau. Để kết luận đối soát đầy đủ, cần cùng phạm vi, cùng chính sách, cùng danh mục vùng và khớp cả năm chỉ số ở từng vùng lẫn cấp toàn cục. Muốn xác minh đúng từng sự kiện, phải đối chiếu thêm tập khóa đóng góp hoặc bằng chứng tương đương. Chỉ có Stream 1.000 và Batch v2 1.013 thì chưa đủ đánh giá độ chính xác của Stream tại lần công bố đầu.

### 7.3. Hai phép so sánh cần lưu

- **Đối soát gốc** — Với cùng snapshot, lấy Stream đã đóng băng trừ Batch v1 theo từng khóa cửa sổ, vùng và chỉ số. Dùng phép nối ngoài đầy đủ để phát hiện hàng bị thiếu. Thiếu một bên thì ghi nhận thiếu, tránh tự chuyển thành 0. Giữ kết quả gốc sau mọi lần hiệu chỉnh.
- **Chênh lệch hiệu chỉnh** — Lấy Batch phiên bản mới trừ Batch bản cha. Lưu các khóa bị ảnh hưởng, lý do và tập quyết định được duyệt. Chỉ đối soát v2 với Stream nếu Stream cũng có bản đã tính trên cùng đầu vào hiệu chỉnh.

Dashboard mặc định đọc phiên bản lịch sử mới nhất đã công bố, kèm số phiên bản và độ phủ. Màn hình đối soát mở đúng cặp gốc và cho phép xem lịch sử thay đổi.

## 8. Dữ liệu cần lưu và tính nhất quán

Tên bảng dưới đây mô tả thiết kế logic. Ưu tiên mở rộng các bảng sẵn có sau khi rà soát khóa và các truy vấn đọc.

| Nơi lưu | Khóa hoặc ràng buộc chính | Nội dung |
|---|---|---|
| 3B · trạng thái cửa sổ | scope, replay, window | Mốc đã ghim, lý do chờ, dải thiếu, thời điểm kiểm tra lại |
| 3B · danh mục snapshot | scope, replay, window, revision duy nhất | ID, URI, checksum, bản cha, phiên bản chính sách |
| 3B · hàng đợi job | snapshot, loại job, phiên bản thuật toán | Trạng thái, hạn thuê, mã lần thử, thời gian và lỗi |
| SQLite trên ổ đĩa VPS · chỉ mục Batch | scope, replay, hash receipt, dải nguồn | Độ phủ đã kiểm tra, sự kiện đã ghép ledger, chỉ mục event time và khóa chuyến |
| HDFS · bằng chứng đầu vào | ID snapshot và checksum receipt | Raw Archive, quyết định Admission, snapshot gốc và manifest hiệu chỉnh để tái lập |
| 3B · `batch_runs` và `batch_window_counts` | Phiên bản Batch và khóa cửa sổ, vùng | Số liệu, độ phủ, nguồn gốc, thời điểm publish |
| 3B · phiên bản hiện hành | Một con trỏ cho mỗi scope, replay và window | Phiên bản đã publish đang được phục vụ |
| 3B · đối soát và hiệu chỉnh | Cặp phiên bản, vùng, chỉ số | Kết quả so sánh và bằng chứng chênh lệch |

Khi publish, ghi kết quả, chuyển trạng thái job, cập nhật con trỏ hiện hành và ghi yêu cầu cập nhật B3 trong một giao dịch 3B. Dữ liệu staging chưa commit không xuất hiện trên dashboard. Với dữ liệu V2, giữ nguyên lịch sử và ánh xạ bản gốc khi xác định được snapshot. Nếu thiếu bằng chứng thì ghi rõ giới hạn đối soát.

## 9. Đo hiệu năng và xác định lúc kết thúc

Với replay 20×, mỗi 15 phút nghiệp vụ tương ứng **45 giây thực**. Khung 08:00–15:00 có 28 cửa sổ trong 1.260 giây replay. Dùng đồng hồ thực cho các mốc đo bên dưới. Lưu giờ mô phỏng ở trường riêng.

| Khoảng đo | Cách tính | Nguyên nhân cần xem khi tăng |
|---|---|---|
| Chờ snapshot | Commit snapshot trừ lúc đến hạn | Archive, Admission ledger, cửa sổ trước chưa commit |
| Chờ Worker | Bắt đầu job trừ lúc đủ điều kiện chạy | Công suất Worker và chính sách ưu tiên |
| Tính Batch | Staging xong trừ lúc bắt đầu job | I/O, parse, join, shuffle, dữ liệu đọc lại |
| Publish | Commit kết quả trừ lúc staging xong | Khóa, ghi 3B, retry |
| Chờ S1/S2 | Từ lúc snapshot commit đến lúc đủ bằng chứng S1/S2 trên cùng phạm vi, hoặc 0 nếu đã đủ | Tiến độ writer, dropoff chưa phân giải |
| Độ trễ đối soát | Kết thúc đối soát trừ lúc cả hai kết quả cùng phạm vi đã sẵn sàng | Đóng băng kết quả Stream, truy vấn so sánh |
| Draining bản gốc | Mốc hoàn tất mọi công việc gốc bắt buộc trừ lúc replay dừng phát | Tổng tồn đọng cuối phiên |

Khi replay dừng, báo riêng số cửa sổ chờ snapshot, chờ Worker, đang chạy, đã publish, đã đối soát và lỗi. Phiên hoàn tất xử lý gốc khi mọi cửa sổ đủ 15 phút đã có bản gốc, đã ghi kết quả đối soát và các thành phần bắt buộc khác đã xử lý xong. Báo riêng `MISMATCH` để phân biệt hoàn tất xử lý với đạt kiểm tra. Nếu hết hạn mà còn thiếu bằng chứng, đánh dấu phiên chưa đầy đủ và lưu danh sách tồn.

Chốt phạm vi correction của lần benchmark bằng offset cuối phiên đã xác nhận. Báo thêm thời điểm kết thúc toàn bộ correction thuộc phạm vi này và trạng thái B3. Khi so với V2, dùng cùng điều kiện kết thúc để tránh rút ngắn Draining trên báo cáo chỉ nhờ chuyển việc sang nền.

## 10. Kế hoạch kiểm chứng và triển khai

| Ca kiểm thử | Kết quả mong đợi |
|---|---|
| Hai partition lệch tốc độ và một lỗ offset | Ghi đúng dải thiếu, không bỏ sót offset hoặc ghi số 0 sớm |
| W2 thiếu xác nhận S1/S2 | Batch W2 vẫn chạy sau commit. Chỉ đối soát W2 chờ |
| W2 thiếu raw hoặc ledger | W3 giữ phạm vi đã ghim và chờ W2 commit trước |
| Job W2 chậm sau commit, W3 đủ đầu vào | Job W3 có thể chạy và publish trước W2 |
| Stream đã xử lý sau phạm vi ghim | Bản Stream đóng băng theo đúng snapshot, loại dữ liệu ngoài dải |
| W1 đón, W2 và W3 trả khách, job chạy đảo thứ tự | Năm số đếm khớp lần đọc đầy đủ. Trip hoàn thành đúng một lần toàn cục |
| Hai snapshot tham chiếu cùng tệp nén | Khử trùng đúng offset, đo được byte đọc lặp ở biên |
| Worker chết trước và sau commit | Một phiên bản hiệu lực, không cộng trùng, Worker hết hạn không ghi được |
| 13 pickup muộn hợp lệ, kèm bản trùng và sai thành viên | v2 tăng đúng 13, v1 và đối soát gốc còn truy xuất được |
| Tổng khớp nhưng hai vùng bị đảo số đếm | Đối soát phát hiện sai lệch từng vùng |
| B3 nhận correction từ 0 lên dương, ngày đổi giờ | Cập nhật đúng tử số, mẫu số, số cửa sổ và độ phủ |
| Xóa cache tạm rồi khởi động lại môi trường kiểm thử | Dựng lại từ snapshot, kết quả khớp lần trước |

1. **Đo V2** trên cùng tập đầu vào cố định. Lưu snapshot, phiên bản code, cấu hình Spark, HDFS, tài nguyên và mốc thời gian. Hai lần replay cùng giờ có thể tạo sự kiện khác nhau, nên dùng cùng manifest và ledger khi so sánh độ đúng.
2. **Chạy thử Batch tăng dần** song song về mặt kiểm chứng với cách đọc đầy đủ trên cùng snapshot. Ghi kết quả vào vùng thử riêng. Chỉ chuyển đường đọc sau khi mọi cửa sổ khớp.
3. **Tách B3 và thêm hàng đợi**. Kiểm thử một Worker, retry và khôi phục trước khi tăng số job đồng thời.
4. **Tách commit snapshot khỏi đóng băng Stream**. Kiểm chứng commit tuần tự, job Batch chạy bất đồng bộ và bước đối soát chờ đúng bằng chứng S1/S2.
5. **Bật hiệu chỉnh theo phiên bản** sau khi chốt chính sách duyệt late event. Thử mất kết nối, đảo thứ tự và nhiều bản hiệu chỉnh cùng lúc.

Nếu số đếm lệch trong giai đoạn thử, giữ bản đang phục vụ và chạy lại đường đọc đầy đủ trên chính snapshot bị lệch. Ghi khóa nguồn sai khác trước khi thử lại.

## 11. Các quyết định cần review

| Câu hỏi | Phương án đề xuất |
|---|---|
| B3 có chặn publish số đếm? | Cho B3 cập nhật sau, hiển thị độ phủ và thời điểm cập nhật |
| Late event nào được bổ sung? | Xét riêng các bản ghi bị cách ly vì thời gian, duyệt lại toàn bộ quy tắc nghiệp vụ còn lại |
| Khi nào gom correction? | Bắt đầu với một đợt cuối replay để đo riêng chi phí, sau đó thử gom định kỳ nếu cần cập nhật sớm |
| Đối soát cần chứng minh điều gì? | Mặc định so năm chỉ số theo vùng và toàn cục. Lưu tập khóa đóng góp khi cần xác minh đến từng sự kiện |
| Chọn mức song song nào? | So một và hai lượt chạy trên cùng VPS, theo dõi thêm độ trễ Stream, bộ nhớ và I/O |

## 12. Dashboard và hợp đồng API đối soát

### 12.1. Chuẩn hóa thời gian Serving View

Thêm hàm `as_of()` tại lớp tạo yêu cầu Serving View. Dùng giờ mô phỏng hoặc mốc lịch sử người dùng chọn, cắt giây và mili giây xuống đầu phút, rồi gửi ISO 8601 kèm offset hoặc `Z`. Giữ nguyên thời điểm tương ứng giữa giờ New York và UTC. Ví dụ `2025-01-20T08:15:59.900-05:00` được gửi là `2025-01-20T08:15:00-05:00` hoặc `2025-01-20T13:15:00Z`. Đồng hồ hiển thị vẫn dùng thời gian gốc.

Áp dụng tại mọi đường gọi Serving View, kể cả khi backend tổng hợp dữ liệu dashboard rồi gọi `get_traffic`. Tham số `window_start` của đối soát vẫn theo biên 15 phút. Tham chiếu [API hiện hành](../../../src/nyc_taxi_pipeline/pipeline/service/api.py).

### 12.2. Hiển thị đối soát trên dashboard

Mở rộng phần đối soát hiện có trong [Overview](../../../frontend/web/views/Overview.jsx) và [Zones](../../../frontend/web/views/Zones.jsx). Với cửa sổ đang chọn, hiển thị trạng thái snapshot, tiến độ Batch và trạng thái S1/S2. Khi HDFS đã đủ nhưng chưa có quyết định Admission cho toàn bộ dải offset, hiển thị “HDFS đã đủ, đang chờ Admission ghi quyết định”. Nếu Batch đã publish và S1/S2 chưa đủ bằng chứng, hiển thị “Đang chờ S1/S2”.

Khi đủ hai kết quả cùng phạm vi, hiển thị mã snapshot gốc, năm số đếm của mỗi bên và chênh lệch theo vùng và toàn hệ thống. Với bản hiệu chỉnh, hiển thị phiên bản hiện hành, bản cha và thay đổi so với bản cha. Giữ cặp đối soát gốc để người dùng tra cứu. Dữ liệu chưa có hiển thị dấu gạch hoặc nhãn chờ. Số 0 dùng cho giá trị đã xác nhận.

### 12.3. Hợp đồng API đề xuất

Mở rộng `GET /replays/{replay_id}/reconciliation?window_start=<ISO-8601>`. Yêu cầu `window_start` có múi giờ và đúng biên 15 phút. Giữ các trường `global`, `rows` và quy ước chênh lệch hiện tại để các màn hình đang dùng API tiếp tục hoạt động. Nếu dashboard lấy dữ liệu qua API tổng hợp, chuyển tiếp các trường mới đến cùng phần `reconciliation`.

| Trường | Nội dung |
|---|---|
| `replay_id, scope_id, window_start, window_end` | Định danh và phạm vi cửa sổ trong phiên |
| `snapshot` | `status` là `open`, `pending` hoặc `committed`. Có `input_snapshot_id` và `committed_at` sau commit. Khi chờ, trả `pending_reasons` như `PREVIOUS_SNAPSHOT_PENDING`, `ARCHIVE_GAP`, `LEDGER_GAP` và độ phủ HDFS, ledger nếu có |
| `batch` | Trạng thái `waiting_for_snapshot`, `queued`, `running`, `retry_wait`, `published` hoặc `failed`. Trả phiên bản gốc, mã snapshot và thời điểm công bố khi có |
| `stream` | Trạng thái `waiting_for_snapshot`, `pending` hoặc `frozen`. Trả khâu S1/S2 còn thiếu bằng chứng nếu xác định được, kèm mã snapshot và thời điểm đóng băng khi đủ |
| `reconciliation_status` | `pending`, `equal`, `mismatch` hoặc `incomparable`. Chỉ trả `equal` hoặc `mismatch` khi hai bên có kết quả trên cùng đầu vào và chính sách |
| `global, rows` | Năm số đếm gốc của Stream và Batch, giá trị chênh lệch toàn cục và theo vùng. Theo quy ước dashboard hiện có, delta đối soát là **Stream − Batch**. Các giá trị thiếu hoặc chưa so sánh được trả `null` |
| `correction` | `null` khi chưa có bản hiệu chỉnh đã công bố. Khi có, trả phiên bản hiện hành, bản cha, mã snapshot, thời điểm publish và chênh lệch **Batch mới − Batch bản cha** cho năm chỉ số |

Trả HTTP 200 cho cửa sổ hợp lệ đang chờ, HTTP 400 cho mốc giờ sai định dạng hoặc sai biên và HTTP 404 cho replay hoặc cửa sổ ngoài phạm vi. Lỗi truy xuất dữ liệu được hiển thị riêng với trạng thái nghiệp vụ đang chờ. Nếu có nhiều điều kiện đang thiếu, trả từng trạng thái để dashboard hiển thị đồng thời điều kiện chờ Batch và chờ S1/S2.

### 12.4. Tiêu chí nghiệm thu

- Yêu cầu Serving View ở `08:15:59.900` tra cứu đúng phút `08:15`. Mốc UTC tương đương và mốc có offset New York cho cùng kết quả.
- Khi HDFS đủ và ledger thiếu, cửa sổ hiển thị lý do chờ Admission. Khi Batch đã publish và Stream chưa đóng băng, giao diện vẫn hiển thị dữ liệu Batch và trạng thái chờ S1/S2.
- Hai kết quả cùng snapshot hiển thị đúng trạng thái khớp hoặc lệch cùng dấu delta. Hai kết quả khác phạm vi trả `incomparable`.
- Khi bản hiệu chỉnh được công bố, giao diện cập nhật phiên bản lịch sử và vẫn cho tra cứu đối soát gốc.

## 13. Đối chiếu nghiệm thu triển khai

| Tiêu chí | Bài kiểm chứng |
|---|---|
| Chỉ đọc offset còn thiếu, giữ lỗ và phân biệt partition | `test_batch_offset_index.py` kiểm tra hiệu khoảng và phạm vi manifest. `e2e_batch_offset_index.py` đối chiếu Spark qua hai cửa sổ và đọc lại cutoff cũ sau cutoff mới |
| Chuyến xuyên cửa sổ và không dùng offset tương lai | Kiểm thử chỉ mục chọn pickup và dropoff theo khóa chuyến. Kiểm thử Spark so năm số đếm với đường đọc đầy đủ |
| Commit trước bằng chứng Stream, retry dùng đúng snapshot | `e2e_parallel_transport.py` thử ngắt sau khi Admission đã chốt, khôi phục snapshot rồi cho Batch publish trước khi khởi động S1/S2 |
| Hết lease và nhiều Worker | `e2e_batch_v3_sql.py` kiểm tra chỉ một claimant, thu hồi lease đã hết hạn và chặn token cũ công bố |
| B3 tách riêng, bản hiệu chỉnh chuyển từ 0 lên dương và ngày đổi giờ | `e2e_batch_v3_sql.py` đọc số đếm đã publish, kiểm tra mẫu số, độ phủ và kết quả B3 sau correction |
| Late event, bản trùng và sai thành viên | `test_batch_offset_index.py` kiểm tra duyệt 13 pickup cùng bản trùng và dropoff sai thành viên. `e2e_parallel_transport.py` kiểm tra luồng late event Kafka → HDFS → correction |
| Giữ đối soát gốc và phục vụ bản hiệu chỉnh qua API | `e2e_batch_v3_sql.py` kiểm tra v1 còn nguyên, v2 có delta riêng. Fixture `case-02` chạy toàn hệ thống ở 20× và công bố một bản hiệu chỉnh |
| Trạng thái chờ và Serving View theo phút | API trả trạng thái snapshot, tiến độ job, lý do chờ S1/S2 và thời điểm B3 refresh. Dashboard build bằng Vite |
| Đo Draining | Fixture `case-02` đã ghi `offsets_new`, thời gian chờ snapshot, Worker, publish và Draining vào `summary.json`. Chưa dùng kết quả này để kết luận về tốc độ trên bộ TLC đầy đủ |

Cấu hình HDFS của môi trường kiểm thử dùng ba DataNode và replication ba. WebHDFS của DataNode 3 dùng cổng `9868`. Cổng `9866` dành cho truyền block của Hadoop.
