# Nghiệm thu lưu HDFS v2 theo guide 29e5954

Ngày **29/11/2026**, nhánh bàn giao **`demo/ingestion`**, mã nghiệm thu tại commit **`cf77a5e`**. Guide áp dụng là `docs/guide/ingestion/02-hdfs-manifest.md` tại commit Minh chốt **`29e5954`**.

[Workflow 46284106095](https://github.com/tnbminh020506/nyc-taxi-pipeline/actions/runs/46284106095) đã **success**. Cả hai job **hdfs-v2** và **hdfs-v2-live** đạt. Hai job test Windows/Ubuntu đạt **74 ca** mỗi hệ điều hành; Kafka roundtrip cũ đạt **2 ca**. Job kiểm tra HDFS v1 cũng đạt.

## Dữ liệu NYC đã lưu trong lượt thật

Lượt `hdfs-v2-live` đọc từ nguồn HTTPS TLC. Bản gốc được stream vào HDFS trước khi tạo Parquet chuẩn hóa. HDFS lưu đủ cột của nguồn, với hash đọc lại khớp byte đã nhận.

| Thành phần | Phạm vi / số lượng |
| --- | --- |
| Parquet gốc Yellow Taxi | Tháng 01/2025, 3.475.226 dòng, 59.158.238 bytes |
| History chuẩn hóa | 06/01/2025, 08–10 giờ New York, 8.461 dòng |
| Replay chuẩn hóa | 20/01/2025, 08–10 giờ New York, 5.651 dòng |
| Zone Lookup CSV | 265 mã vùng |
| Polygon vùng | 263 vùng, ZIP gốc 1.022.574 bytes, CRS nguồn EPSG:2263 |
| GeoJSON bàn giao | Đã chuyển polygon sang WGS84, giữ ZIP nguồn và checksum trong manifest |

SHA-256 Parquet nguồn tháng 01/2025 là `9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a`. Bản này được lưu nguyên bản trên HDFS, gồm cả các cột ngoài schema chuẩn hóa.

Mỗi block của các file raw, Parquet, lookup, polygon và manifest có **ít nhất 2 replica trên 2 DataNode khác nhau**. Test dùng block size 1 MiB để quan sát nhiều block; file nguồn tháng 01 có 57 block. Cấu hình vận hành mặc định vẫn dùng block size 64 MiB.

Bằng chứng đầy đủ gồm [JSON nghiệm thu dữ liệu thật](evidence/hdfs-v2-live-2026-11-29.json) và [log fsck dữ liệu thật](evidence/hdfs-v2-live-fsck-2026-11-29.txt). Trong JSON, `source_mode=real_tlc_https`, `datasets` chứa thông tin/đường dẫn bàn giao, `independent_consumer` ghi kết quả đọc lại và `replication_proof` có vị trí DataNode cho từng đối tượng.

## Lượt một triệu dòng tổng hợp

Lượt `hdfs-v2` tạo một triệu dòng có pickup/dropoff, mã vùng và cột payload bổ sung. Theo split theo số dòng và biên 15 phút, kết quả là **600.300 history và 399.700 replay**. Tổng hai tập giữ đủ một triệu dòng.

Lượt này dùng cùng module v2, bốn vai trò manifest, consumer riêng, Kafka và HDFS thật. Bằng chứng ở [JSON stress](evidence/hdfs-v2-synthetic-2026-11-29.json) và [log fsck stress](evidence/hdfs-v2-synthetic-fsck-2026-11-29.txt).

## Các tiêu chí đã kiểm chứng

| Tiêu chí của guide | Kết quả thực tế |
| --- | --- |
| Lưu raw trước và giữ nguồn | Stream original vào HDFS, xác minh bytes/SHA-256 và replica rồi rename; raw index tham chiếu bản bất biến |
| Công bố ready sau khi đầu ra hoàn chỉnh | Manifest v2 ghi sau raw/Parquet/lookup/polygon; job lỗi không trả ready |
| Hợp đồng history/replay | Hai khoảng tách biệt; Parquet giữ source_record_id, pickup_at/dropoff_at, pickup_zone_id/dropoff_zone_id và URI nguồn HDFS |
| Vai trò và khóa dữ liệu | Có history, replay, zone_lookup, zone_boundaries; dataset_key đúng vai trò–nguồn–khoảng hoặc nguồn–phiên bản |
| Retry | Công bố lại cùng đầu vào giữ nguyên URI manifest |
| URI dùng được từ tiến trình nhận | Consumer mới kiểm tra schema, hash, số dòng và polygon chỉ từ manifest HDFS |
| Loại phụ thuộc staging của producer | Vùng tạm của producer đã kết thúc trước khi consumer mới đọc lại |
| Dừng một DataNode | Consumer vẫn đọc được snapshot đã công bố qua replica còn sống |
| Thiếu replica khi công bố | Lượt mới ghi trạng thái failed; manifest cũ tiếp tục đọc được |
| Khôi phục và restart | Chờ đủ hai replica, restart NameNode và cả hai DataNode, consumer đọc lại thành công |
| Kiểm tra filesystem | Cả hai log fsck báo HEALTHY |

Hai lượt cũng gửi **8 message v2 với 7 event_id** qua Kafka thật, gồm bốn request, một pickup, hai dropoff và một request gửi lại. Archive trên HDFS đọc lại khớp nguyên payload, giữ Kafka offsets và tạo snapshot **pending**. Cơ chế final cần admission ledger của pipeline.

## Cách Minh chạy lại

Lệnh dựng cụm, công bố dữ liệu và test standalone ở [hướng dẫn HDFS v2](hdfs-v2.md). Cấu hình `configs/hdfs-v2.example.yaml` dùng nguồn TLC và ZIP vùng thật. Lệnh kiểm tra consumer là `scripts/inspect_hdfs_manifest.py`.

Cụm nghiệm thu chạy trên runner Ubuntu của GitHub Actions, có một NameNode và hai DataNode Docker trên **cùng một host**. Các job đã dừng cụm khi hoàn tất. URI trong bằng chứng thuộc filesystem của lượt CI đó. Để dùng lâu dài cho nhóm, chạy Compose trên host của nhóm và lấy manifest URI từ chính lượt công bố của host đó. Dữ liệu được giữ trong các volume Docker của host qua restart và thao tác down thông thường.

Phạm vi công việc chốt ở đây là **lưu phân tán, công bố và đọc lại HDFS v2**. Việc ghép outbox, lịch trả, journal/admission của warehouse/pipeline và đối soát final tiếp tục theo các mục còn lại của guide. Báo cáo này xác nhận phần HDFS đã được nghiệm thu bằng code v2.

## Tỷ lệ dòng lệch kỳ

Trong phép quét nguồn đủ 12 tháng năm 2025 ngày 26/11, 214/48.722.602 dòng có timestamp lệch tháng hoặc lỗi thời gian, tương đương khoảng **0,00044%**. Con số này mô tả chất lượng timestamp của nguồn. Lỗi tải HTTP, thiếu trang/file hoặc thiếu replica làm lượt công bố thất bại và được ghi nhận riêng.
