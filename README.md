# NYC Taxi Pipeline — Big Data 2026.1

Nhánh `demo/ingestion`, phần của Chính. Yêu cầu gốc: [guide](docs/guide/README.md), [thiết kế](docs/guide/giao-viec-demo-taxi.md), [hợp đồng](docs/guide/contracts.md). Phần Mạnh/Bảo và khung test chung của nhóm giữ nguyên.

## Báo cáo 6 module

Code ở `src/nyc_taxi_pipeline/ingestion/`. Mỗi thư mục có `__main__.py` để chạy riêng; đầu file ghi task tương ứng. `common.py`, `config.py`, `cli.py` là tiện ích chung.

| Task | Thư mục và file chính | Đã làm | Còn phải kiểm tra tích hợp |
| --- | --- | --- | --- |
| 01 Nguồn | `source_api/`: `__init__`, `tlc`, `zones`, `schema`, `coordinates` | API/TLC, ID nguồn, lookup/polygon. | Nguồn/cấu hình nhóm chọn. |
| 02 HDFS | `hdfs_store/`: `__init__`, `manifest`, `handoff` | Raw/Parquet, checksum, replication 2, manifest immutable. | Ghép cụm HDFS của nhóm và dữ liệu nghiệm thu. |
| 03 Replay | `replay/__init__.py`, `shared/clock.py` | Request v2, ID/tọa độ ổn định, đồng hồ chung. | Router của Mạnh. |
| 04 Kafka/pickup | `kafka_publisher/`: `__init__`, `pickup` | Chờ Kafka ack, retry pickup cùng ID. | Outbox PostgreSQL của Bảo. |
| 05 Simulator | `dropoff_simulator/__init__.py` | Trả từng request đúng lịch, sau pickup ack. | Schedule repository của Bảo. |
| 06 Archive | `event_archive/__init__.py` | Raw/journal/admission, receipt trước commit, snapshot. | Admission/retention của nhóm. |

**Cả 6 phần đạt test với HDFS/Kafka thật trên dữ liệu fixture; chưa nghiệm thu toàn tuyến với Mạnh/Bảo.** Đã bỏ đường chạy v1, test nhỏ, script đo thử và báo cáo ingestion cũ. Báo cáo của Chính chỉ còn ở README này; kết quả chạy sinh vào `output/`, không đưa lên Git.

## Môi trường và cách test

Dùng **Python 3.13, JDK 17** (`JAVA_HOME`), **Docker Desktop với Linux containers và Compose v2**. Windows cần WSL 2/virtualization hoạt động. JDK 17 dành cho Spark của nhóm; ingestion không chạy Spark. Dependency nằm trong `requirements-ingestion.txt`.

PowerShell, tại thư mục repo:

```powershell
.\scripts\setup_ingestion.ps1
.\.venv\Scripts\python.exe tests/e2e_ingestion.py
```

Setup nhận thêm `-PythonExe C:\path\python.exe -JdkHome C:\path\jdk-17` nếu dùng bản portable. Venv cũ không tương thích được chuyển sang `output/venv-before-setup-*` trước khi tạo mới. Script dừng khi thiếu môi trường hoặc cài dependency lỗi.

**Chỉ một script test của Chính:** `tests/e2e_ingestion.py`. Mặc định tự dựng HDFS (1 NameNode, 2 DataNode) và Kafka, chạy đủ 6 phần rồi đọc lại snapshot; dùng API/TLC fixture cố định, không tải NYC ngoài mạng. Lịch/outbox dùng adapter SQLite kiểm tra restart, chưa phải PostgreSQL của Bảo. Test tự dọn project Docker riêng; cần trống các cổng 9092, 9870, 8020, 9864, 9865.

Chưa có Docker: setup với `-LocalOnly`, rồi chạy cùng script với `--local`. Chế độ này dùng HTTP/Kafka giả lập, **không chứng minh HDFS/Kafka thật hoạt động**. Kết quả: `output/ingestion-e2e/report.json`; lỗi trả exit code khác 0.

## Chạy thử từng component

Đặt `$env:PYTHONPATH = 'src'`, rồi dùng `.\.venv\Scripts\python.exe -m nyc_taxi_pipeline.ingestion.<module> --help`. Thay `<module>` bằng một trong 6 tên thư mục trên. Có thể dùng các lệnh quen thuộc:

```powershell
# Nguồn + HDFS: tải dữ liệu thật theo config; manifest_uri nằm trong file kết quả
docker compose -f docker-compose.hdfs.yml -f docker-compose.ingestion.yml up -d --wait
.\.venv\Scripts\python.exe scripts/run_ingestion.py --config configs/hdfs-v2.example.yaml
$manifest = (Get-Content output/ingestion-publication.json -Raw | ConvertFrom-Json).manifest_uri
# Replay thử ra JSONL
.\.venv\Scripts\python.exe scripts/replay_taxi_stream.py --config configs/hdfs-v2.example.yaml --manifest $manifest --scope-id demo --replay-id demo --dry-run --output output/requests.jsonl
```

Config mẫu tải **file TLC tháng 01/2025 đầy đủ** rồi lọc hai khoảng history/replay. `source_api --role zone_lookup --output output/lookup --config ...` kiểm tra riêng nguồn. Pickup/simulator dùng `--config ... --once`, cần điền `warehouse.schedule_repository` bằng factory của Bảo. Archive dùng `events --config ... --once`; nó chỉ đọc event đã có. Khi phát replay lên Kafka, bỏ `--dry-run/--output` và cấu hình cùng `clock.wall_start` có múi giờ cho các worker. Các file trong `scripts/` chỉ gọi module.

## Kết quả ngày 02/12/2026

- **Python 3.13.18, JDK 17.0.21.1:** đã kiểm tra phiên bản; dependency cài được trên Windows trong môi trường mới.
- **Local đạt:** đủ 6 module, 9 message/7 event khác ID; kiểm tra retry sau restart, chờ pickup ack, HDFS lỗi không commit, snapshot thiếu admission bị từ chối. Cả API và TLC fixture được chạy.
- **CI đạt cả 3 job** trên commit `70286e7`: local Windows, local Ubuntu và **HDFS/Kafka thật** (1 NameNode, 2 DataNode, replication 2). Test chạy đủ 6 module, gửi/đọc lại 9 message với 7 event khác ID, công bố và đọc lại snapshot; vẫn dùng nguồn fixture và adapter lịch/outbox SQLite, chưa tích hợp PostgreSQL hay Spark của nhóm.
- [Lần chạy CI và log](https://github.com/tnbminh020506/nyc-taxi-pipeline/actions/runs/46923949046) · [Artifact kết quả HDFS/Kafka](https://github.com/tnbminh020506/nyc-taxi-pipeline/actions/runs/46923949046/artifacts/15630222355). Code và kết quả được push lên `demo/ingestion` theo yêu cầu của Chính.

## Kiểm tra lịch sử main

Đã fetch ngày 02/12/2026: `origin/main` ở `31c54fe`, 4 commit đều đứng tên Minh, không có commit tác giả `dequynoce`/`dequyce@gmail.com`. Các PushEvent GitHub còn lưu của bạn đều vào `demo/ingestion`; sự kiện lên `main` tìm thấy thuộc Minh và Bảo. **Không tìm thấy bằng chứng Chính từng push main.** Git hiện tại và sự kiện còn lưu không thể loại trừ tuyệt đối những lần push đã bị ghi đè hoặc hết thời gian lưu.
