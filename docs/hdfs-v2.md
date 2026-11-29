# Lưu HDFS phân tán và bàn giao v2

Triển khai theo `docs/guide/ingestion/02-hdfs-manifest.md` và hợp đồng chung tại **`demo/mvp@29e5954`**. Mã, test và báo cáo được bàn giao trên **`demo/ingestion`**.

[Nghiệm thu ngày 29/11](hdfs-v2-validation.md) đã đạt cả lượt một triệu dòng tổng hợp và lượt TLC tháng 01/2025 trên HDFS/Kafka thật, gồm fault-test và restart cụm.

## Luồng lưu

Với nguồn TLC HTTPS, chương trình stream bản Parquet gốc vào tệp upload tạm trên HDFS. Sau khi kiểm tra số bytes, SHA-256 đọc lại và hai replica, chương trình rename thành đối tượng bất biến. DuckDB lấy bản gốc đã xác minh từ HDFS vào thư mục xử lý tạm để tạo Parquet chuẩn hóa. Các file tạm được dọn khi kết thúc. Bản raw đầy đủ cột và Parquet dẫn xuất nằm trên HDFS.

API phân trang tiếp tục ghi trang gốc, kiểm tra count/ID và công bố qua cùng manifest v2. Tải thiếu, checksum sai, thiếu replica hoặc chuyển đổi lỗi đều làm lượt công bố thất bại. Manifest ready chỉ được ghi sau khi cả bốn vai trò đã hoàn thành. Khi chọn `--role`, manifest chỉ có các vai trò đã chọn.

Nguồn vùng gồm CSV tra tên và shapefile ZIP chính thức của TLC. Bản ZIP gốc được giữ trên HDFS, kèm nguồn và checksum. Polygon được chuyển từ CRS khai báo trong `.prj` sang WGS84 với thứ tự lon/lat. Bản GeoJSON WGS84 là `raw_path` của `zone_boundaries` để replay và loader dùng được ngay. Manifest có `original_source` để tra về ZIP gốc và CRS nguồn.

| Vai trò | raw_path | parquet_path |
| --- | --- | --- |
| history / replay | Index JSON tham chiếu các file raw bất biến | Parquet có pickup/dropoff, zone, định danh dòng và nguồn HDFS |
| zone_lookup | CSV với LocationID, Zone, Borough | null |
| zone_boundaries | GeoJSON WGS84; ZIP nguồn ở original_source | null |

`dataset_key` của history/replay theo vai trò, nguồn, khoảng. Lookup/polygon dùng vai trò, nguồn, phiên bản. Mỗi manifest có một entry cho từng vai trò được chọn. Retry cùng đầu vào giữ dataset_key và URI manifest. Snapshot mới có URI riêng khi đầu vào thay đổi. Consumer pin URI manifest để đọc cùng snapshot qua các lần chạy.

## Chạy trên máy có Docker

Compose tạo một NameNode, hai DataNode với volume riêng, replication 2 và các cổng chỉ bind localhost. Dữ liệu HDFS nằm trong các volume Docker trên host chạy cụm.

```powershell
python -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements-dev.txt
docker compose -p taxi-hdfs-v2 -f docker-compose.hdfs.yml up -d --wait --wait-timeout 240
docker compose -p taxi-kafka-v2 -f docker-compose.ingestion.yml up -d --wait --wait-timeout 180
.venv/Scripts/python.exe scripts/run_ingestion.py --config configs/hdfs-v2.example.yaml --status-file output/hdfs-v2-publication.json
$manifestUri = (Get-Content output/hdfs-v2-publication.json -Raw | ConvertFrom-Json).manifest_uri
.venv/Scripts/python.exe scripts/inspect_hdfs_manifest.py --config configs/hdfs-v2.example.yaml --manifest $manifestUri --report output/hdfs-v2-readback.json
```

Cấu hình mẫu chọn bản gốc **tháng 01/2025**, với history ngày 06/01 và replay ngày 20/01, cùng 08–10 giờ New York. Muốn kỳ khác, sửa hai khoảng và `source_version`. Chương trình liệt kê các tháng giao khoảng và nhập nguồn HTTPS tương ứng. Có thể khai báo `source.files` để dùng bản gốc đã có sẵn. Chỉ khai báo `files` khi tất cả tháng cần dùng đều có đường dẫn.

`inspect_hdfs_manifest.py` là consumer riêng, chỉ cần cấu hình filesystem và URI manifest. Nó đọc lại bốn vai trò, xác minh checksum raw/Parquet, schema, số dòng và polygon qua WebHDFS. Có thể chuyển URI cùng cấu hình filesystem cho Mạnh/Bảo. Tiến trình chạy trong container dùng địa chỉ NameNode/DataNode nội bộ; tiến trình host dùng ánh xạ cổng trong config mẫu.

Lệnh `docker compose down` dừng các container, volume Docker giữ dữ liệu cho lần khởi động tiếp theo. NameNode dùng thư mục metadata đã format khi volume có sẵn. Cụm trên một host kiểm tra phân phối block và lỗi từng DataNode. Vị trí host có thể là máy nhóm hoặc máy cloud do nhóm triển khai. GitHub Actions tạo cụm riêng cho nghiệm thu và giải phóng sau khi job kết thúc.

## Test standalone trên HDFS thật

```powershell
# Một triệu dòng tổng hợp, sử dụng cùng bốn vai trò và schema v2
.venv/Scripts/python.exe tests/standalone_hdfs_v2.py --rows 1000000 --fault-test
# TLC tháng 01/2025 và nguồn vùng thật, chạy cùng các phép kiểm tra
.venv/Scripts/python.exe tests/standalone_hdfs_v2.py --live-tlc --fault-test --report output/hdfs-v2-live/report.json
```

Các lệnh này cần cụm HDFS/Kafka đã khởi động ở trên. Test `--fault-test` điều khiển project Docker `taxi-hdfs-v2`. Có thể chạy test đọc/ghi trên một cụm khác bằng config riêng và bỏ cờ fault-test.

Kịch bản nghiệm thu gồm các bước sau.

1. Công bố raw, Parquet, CSV, polygon và manifest v2. Đối chiếu bytes/SHA-256 và vị trí replica thực tế của từng block.
2. Công bố lại cùng đầu vào và kiểm tra URI manifest giữ nguyên.
3. Kết thúc vùng xử lý tạm của producer, rồi chạy consumer ở tiến trình mới để đọc lại dữ liệu từ HDFS.
4. Phát ba loại event v2 qua Kafka thật, gồm một lần gửi lại cùng ID. Archive giữ nguyên raw bytes và metadata Kafka trên HDFS, commit offset sau receipt và tạo snapshot có coverage pending.
5. Dừng DataNode 2, đợi NameNode nhận biết lỗi, kiểm tra consumer vẫn đọc được snapshot cũ. Thử công bố mới khi chỉ có một replica và kiểm tra trạng thái failed.
6. Khôi phục DataNode 2, chờ đủ replica, restart toàn bộ NameNode/DataNode rồi đọc lại snapshot. Chạy `hdfs fsck` với thông tin file, block và vị trí lưu.

Test archive trong kịch bản này xác minh lưu ba loại sự kiện và snapshot pending. Admission ledger và đối soát batch–stream final thuộc bước tích hợp tiếp với pipeline. Kịch bản chưa chốt trạng thái hoàn thành toàn bộ sáu đầu việc của Chính.

## Cách đọc bằng chứng

Workflow `Ingestion checks` có job `hdfs-v2` cho dữ liệu tổng hợp. Khi dispatch với `run_live_hdfs_v2=true`, job `hdfs-v2-live` chạy với TLC và nguồn vùng thật. Artifact giữ manifest, báo cáo consumer, danh sách replica/checksum và log fsck. Báo cáo JSON ghi rõ source_mode để phân biệt các lượt chạy.

Nguồn tham chiếu là [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) và [WebHDFS 3.4.2](https://hadoop.apache.org/docs/r3.4.2/hadoop-project-dist/hadoop-hdfs/WebHDFS.html).
