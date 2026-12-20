# Review logic Ingestion, Pipeline và Warehouse

Rà soát ngày 12/12/2026 trên bản triển khai song song trong workspace của nhánh `demo/mvp`, trên nền `fb0edae`. Các ca còn tái hiện được ghi dưới đây. Những mục phụ thuộc vào chế độ chạy nêu rõ phạm vi.

Đã chạy 4 kiểm thử hợp đồng, luồng Kafka → Admission → Q1 và HDFS → Batch, cùng các ca riêng trên PostgreSQL/PostGIS. Ca retry ở chế độ xuất file dùng dữ liệu và thao tác ghi file giả lập để kiểm tra cách `watch_once` chọn con trỏ `latest`.

## Các bản sửa trên nền `fb0edae`

Xem 7 commit sửa 8 lỗi bằng `git diff fb0edae..513e610`. Commit `fc1b471` chỉ cập nhật [hợp đồng](../guide/contracts.md) về retry, công bố, đối soát và retention. Bảng review bên dưới ghi nhận hiện tượng trước khi sửa.

| Commit | Mã | Điểm cần kiểm tra |
|---|---|---|
| `a5f0625` | W01, W10 | Cửa sổ thiếu dữ liệu giữ `NULL` và `is_final=false`. Các polygon cùng zone được giữ đủ. |
| `a3c7bec` | P03 | Retry bản cũ bổ sung lịch sử, con trỏ và baseline đang phục vụ giữ cutoff mới. |
| `e560ed2` | W07 | Gọi trực tiếp với key cũ và nội dung khác trả conflict. Retry đúng còn kết quả sau khi dọn chuyến. |
| `bc5f41d` | W08 | Chốt và hết hạn đồng thời vẫn giữ nguyên vẹn cả cặp, không deadlock. |
| `c57fe30` | W05 | Cả hai chế độ chỉ đối soát khi có bằng chứng cùng snapshot, dải offset, chính sách và độ phủ. |
| `ed28956` | W03 | Hai chuyến cùng vùng và cửa sổ, chỉ chuyến có bằng chứng theo ID mới được xét dọn. |
| `513e610` | P01 | Cách ly event mới thuộc cửa sổ đã chốt, giữ nguyên quyết định khi đọc lại offset. |

P04 đã được loại khỏi phạm vi sửa. W09 chờ quyết định cho trường hợp live thiếu thứ tự trả và hai lượt trả trùng thời điểm.

**Kiểm thử sau sửa, 14/12/2026**

- Bản trích từ `513e610` trên database trống đã qua 19 kiểm thử hợp đồng và Warehouse. `tests/e2e_replay.py` xác nhận Batch và Stream cùng đếm 5 yêu cầu, 4 chuyến đón, 5 lượt trả, 4 chuyến hoàn tất và 1 chuyến ghép. Cửa sổ kế tiếp rỗng. Gửi thêm yêu cầu thuộc cửa sổ đã chốt vẫn giữ kết quả đối soát.
- Bản song song trong workspace đã qua `tests/e2e_parallel.py`, `tests/e2e_parallel_dispatch.py` và `tests/e2e_parallel_transport.py`. Khi dải offset còn thiếu, hệ thống hoãn chốt. Sau khi chốt, sự kiện `08:12` bị cách ly và `08:15` được nhận vào cửa sổ tiếp theo. Batch và Stream cùng ghi nhận lần lượt 5 và 1 yêu cầu ở hai cửa sổ.

## Bảng review

| Mã | Phạm vi | Dữ liệu gửi hoặc thao tác | Kỳ vọng | Kết quả thực tế | Hướng xử lý |
|---|---|---|---|---|---|
| [P01](../../src/nyc_taxi_pipeline/parallel_cutoff.py#L249) | Pipeline · Admission và cutoff song song | Chốt cửa sổ `[08:00, 08:15)` với 5 yêu cầu. Sau đó gửi thêm một yêu cầu có event time `08:12`, vẫn trong giới hạn watermark của Admission. | Áp dụng chính sách sau chốt. Giữ số đã công bố và ghi dấu vết riêng cho yêu cầu đến sau cutoff. | Admission ghi `accepted/on_time`. Bản công bố vẫn là 5 yêu cầu, và bản ghi phút `08:12` đã chốt vẫn bằng 0. Ca cũ về hai luồng tự đặt watermark đã đổi thành lệch giữa quyết định Admission và phạm vi đã công bố. | Thống nhất chính sách Admission với cutoff chính thức. Ghi rõ lý do khi sự kiện thuộc cửa sổ đã chốt. |
| [P03](../../src/nyc_taxi_pipeline/pipeline/batch/watch.py#L99) | Pipeline · Batch ở chế độ xuất file | Bản `08:15` lỗi ở lượt đầu. Bản `08:30` công bố trước. Sau đó bản `08:15` retry thành công. | `08:15` được lưu vào lịch sử. Bản đang phục vụ vẫn là `08:30`. | Chế độ xuất file trỏ `latest` về `08:15` vì bản đó có số thứ tự công bố cao hơn. Với cùng thứ tự công bố, PostgreSQL vẫn phục vụ bản `08:30`. | Giữ metadata của lượt Batch để retry đúng đầu vào. Chọn mốc phục vụ theo cutoff của cùng scope. |
| [P04](../../src/nyc_taxi_pipeline/pipeline/stream/partitioned_admission.py#L130) | Pipeline · Admission live | Gửi một sự kiện có giờ đi trước 365 ngày, rồi một yêu cầu đúng giờ ở lượt sau. | Cách ly sự kiện có giờ bất thường. Watermark tiếp tục tiến theo dữ liệu hợp lệ. | Admission nhận sự kiện đi trước 365 ngày. Watermark nhảy lên gần một năm và yêu cầu đúng giờ kế tiếp bị cách ly. Xem ca kiểm thử bên dưới. | Kiểm tra độ lệch về phía tương lai trước khi sự kiện có thể đẩy watermark. |
| [W01](../../src/nyc_taxi_pipeline/warehouse/batch_repository.py#L702) | Warehouse · Công bố Batch | Công bố baseline có 0 mẫu và cửa sổ `pending` với số đếm `NULL`, `is_final=false`. | Lưu baseline và số đếm chưa xác định bằng `NULL`. Cửa sổ `pending` giữ `is_final=false`. | Công bố thành công và giữ `NULL`. Hàm ghi đè cờ `is_final` thành `true` dù độ phủ vẫn là `pending`. | Giữ cờ `is_final` từ kết quả Batch để trạng thái chốt khớp với độ phủ. |
| [W03](../../src/nyc_taxi_pipeline/warehouse/sql/operations/retention.sql#L58) | Warehouse · Retention ở chế độ một kho | Hai chuyến A và B đã có receipt sự kiện riêng. Batch và Stream chỉ có tổng 1 chuyến hoàn tất trong cùng vùng, cùng cửa sổ. Ca thử tắt yêu cầu receipt journal để kiểm riêng điều kiện tổng hợp. | Chỉ chuyến có bằng chứng tổng hợp theo `trip_id` mới đủ điều kiện dọn. | Chạy `dry-run` ở chế độ một kho cho thấy cả A và B đều đủ điều kiện dọn. Ở chế độ hai kho, ca đối chứng chỉ cho phép A khi A có cả receipt và bằng chứng tổng hợp theo `trip_id`. | Dùng bằng chứng tổng hợp theo `trip_id` cho cả hai chế độ. |
| [W05](../../src/nyc_taxi_pipeline/warehouse/sql/queries/reconcile_views.sql#L1) | Warehouse · Đối soát ở chế độ tương thích | Batch đếm 5 yêu cầu và Stream đếm 6. Hai bên đã chốt nhưng khác snapshot và dải offset. | Trả `pending` cho đến khi có bằng chứng cả hai dùng cùng tập sự kiện và chính sách Admission. | Chế độ tương thích trả `mismatch`. Chế độ song song trả `pending` trong cùng ca. | Kiểm tra snapshot, dải offset, chính sách Admission và độ phủ trước khi so số đếm ở chế độ tương thích. |
| [W07](../../src/nyc_taxi_pipeline/warehouse/matching_repository.py#L519) | Warehouse · Gọi trực tiếp hàm điều phối | Chốt chuyến A bằng mã `K1`. Dùng `K1` để gọi hàm đi riêng cho yêu cầu khác. | Báo xung đột vì mã đã gắn với thao tác khác. Retry đúng thao tác cũ trả kết quả đã lưu. | Hàm Warehouse gọi trực tiếp trả chuyến A cho thao tác đi riêng. Qua `DispatchRepository`, thao tác khác bị từ chối với `idempotency_conflict`. Retry đúng vẫn trả kết quả cũ sau khi bản ghi chuyến bị xóa trong fixture. | Gắn mã với nội dung thao tác và tra kết quả đã lưu ở cả đường gọi trực tiếp. |
| [W08](../../src/nyc_taxi_pipeline/warehouse/matching_repository.py#L933) | Warehouse · Chốt chuyến đồng thời với hết hạn | Khách đồng ý ghép sát hạn. Ca thử cho giao dịch chốt giữ khóa đề xuất trước và giao dịch hết hạn giữ khóa yêu cầu trước, rồi cho cả hai chạy tiếp. | Hai giao dịch kết thúc với một trạng thái hợp lệ. Giao dịch đến sau đọc trạng thái mới và trả kết quả nghiệp vụ tương ứng. | PostgreSQL báo deadlock `40P01` cho giao dịch chốt chuyến. Giao dịch hết hạn hoàn tất. | Dùng cùng thứ tự khóa đề xuất và yêu cầu ở hai luồng. |
| [W09](../../src/nyc_taxi_pipeline/warehouse/schedule_repository.py#L322) | Warehouse và Pipeline · Hai lượt trả đồng thời ở chế độ live | Chuyến có kế hoạch nội bộ trả `z` trước, `a` sau. Pickup live không mang `dropoff_ordered`. Hai khách thực tế trả cùng lúc `08:20`, `a` ở vùng 161 và `z` ở vùng 230. | Kho vận hành và Pipeline chọn cùng vùng hoàn tất theo một quy tắc thống nhất. | Kho vận hành dùng thứ tự trong kế hoạch nội bộ và chọn **161**. S2 dùng dữ liệu pickup live và chọn **230**. Ca có `dropoff_ordered` vẫn giữ đúng thứ tự đã lưu. | Dùng cùng bằng chứng về thứ tự trả ở hai kho. Thống nhất quy tắc khi thiếu thứ tự và hai lượt trả cùng timestamp. |
| [W10](../../src/nyc_taxi_pipeline/warehouse/zone_loader.py#L234) | Warehouse · Dữ liệu vùng | Nạp hai polygon rời nhau mang cùng mã vùng. Kiểm tra một điểm nằm trong mỗi polygon. | Cả hai điểm thuộc vùng sau khi nạp. | Ingestion nhận cả hai điểm. PostGIS chỉ nhận điểm ở polygon thứ hai vì feature sau ghi đè feature trước. | Gộp các polygon cùng mã vùng trước khi ghi PostGIS. |

## Ca kiểm thử P04 · Một timestamp đi trước làm yêu cầu đúng giờ bị loại

Tôi dùng topic Kafka có một partition, chạy Admission trên Spark và đọc từng quyết định trong PostgreSQL. Lượt đầu xử lý offset 0–3. Lượt sau gửi offset 4 và chạy lại với cùng checkpoint để kiểm tra tác động của watermark đã lưu.

| Offset | Dữ liệu gửi | Kỳ vọng | Kết quả thực tế |
|---|---|---|---|
| 0 | Yêu cầu hợp lệ tại `T` | Chấp nhận | `accepted` |
| 1 | Gửi lại nguyên yêu cầu ở offset 0 | Nhận diện trùng | `duplicate_event_id` |
| 2 | JSON sai cú pháp | Cách ly | `malformed_event` |
| 3 | Yêu cầu có timestamp `T + 365 ngày` | Cách ly, giữ watermark theo dữ liệu hợp lệ | **`accepted/on_time`** |
| 4 | Yêu cầu hợp lệ tại `T + 1 giây`, gửi ở lượt sau | Chấp nhận | **`quarantined/late`** |

Admission lấy timestamp lớn nhất trong các sự kiện đã nhận rồi trừ độ trễ cấu hình là một giờ. Sau offset 3, watermark thành `T + 365 ngày − 1 giờ`. Offset 4 nằm trước mốc này nên bị loại dù timestamp hợp lệ. Trong cùng phiên, những sự kiện hợp lệ đến sau và nằm trước watermark này cũng có thể bị cách ly, làm hụt số đếm và cảnh báo.
