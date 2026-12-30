# Benchmark NYC Taxi Pipeline

Chạy PowerShell từ thư mục có `docker-compose.yml`. Docker cần image MVP và các dịch vụ nền. Các worker đọc mã nguồn từ thư mục repo được mount vào `/workspace`.

```powershell
$py = ".\.venv\Scripts\python.exe"
docker compose up -d
& $py benchmark/run.py --check-coverage
& $py benchmark/run.py --case 03
& $py benchmark/run.py --workload W1 --speed 10
& $py benchmark/run.py --suite fixtures
& $py benchmark/run.py --suite overnight --speed 1 --tlc-duration 300
```

Chọn một lệnh chạy mỗi lần. Suite fixtures chạy tuần tự case-01 đến case-09. Overnight chạy thêm TLC ở 1x mặc định, tổng thời gian replay khoảng 9 giờ 15 phút, chưa tính khởi tạo và drain. Tốc độ cao giúp thử nhanh nhưng có thể làm thay đổi cách các sự kiện được gom vào micro-batch.

| Case | Workload | Phút | Nội dung chính |
|---|---|---:|---|
| 01 | W3 | 15 | Baseline, cảnh báo, H3, Serving, biên cửa sổ |
| 02 | case-02 | 15 | Admission, sai thành viên, phát sự kiện muộn sau FINAL |
| 03 | W1 | 15 | Đếm theo zone, baseline 35, cảnh báo |
| 04 | W2 | 15 | Burst, tổng toàn hệ thống và từng zone |
| 05 | W4 | 90 | Sáu cửa sổ, gradient K=4 và loại dữ liệu cũ khỏi Serving |
| 06 | W5 | 30 | Hai cửa sổ, phân phối 85% ở zone 161 |
| 07 | W6 | 15 | Quarantine, duplicate, r3 sau timestamp năm 2099 |
| 08 | multiday | 60 | Chuyến qua nửa đêm và trạng thái previous_day của Batch 3 |
| 09 | W7 | 60 | Tải lớn liên tục 4 cửa sổ (~24k sự kiện), 20 zone, burst, shared tie, cross-window |

## TLC, chạy lại và đối chiếu

```powershell
& $py benchmark/run.py --workload tlc-15m
& $py benchmark/run.py --workload tlc-90m
& $py benchmark/run.py --tlc --start "2025-01-20T08:00:00-05:00" --duration 300 --speed 1
& $py benchmark/run.py --resume <suite_id>
& $py benchmark/run.py --suite fixtures --failed-only
& $py benchmark/run.py --analyze output/runs/<replay_id>
& $py benchmark/run.py --analyze output/runs/<replay_id> --compare <benchmark_result.json>
```

Thay các chuỗi trong dấu nhọn bằng ID hoặc đường dẫn thật. Đơn vị của `--duration` là phút mô phỏng. Với Docker E2E trực tiếp, `--duration` là giây thực. TLC 15m và 90m mặc định 20x. Cấu hình ở [workloads.yaml](workloads.yaml).

- `--resume` dùng cấu hình đã lưu, chạy lại từ đầu từng job chưa có kết quả. Job đã có kết quả lỗi được giữ lại.
- `--failed-only` tạo suite mới từ FAIL, ERROR và INCOMPLETE của suite cùng loại được cập nhật gần nhất.
- Mỗi E2E có thời hạn bằng thời lượng replay cộng 20 phút cho khởi động và xử lý nốt. Suite ghi kết quả sau mỗi job rồi tiếp tục nếu job lỗi.
- `--analyze` đọc thư mục gốc trong `output/runs` và ghi vào thư mục analysis mới. Phiên cũ thiếu bằng chứng được đánh dấu INCOMPLETE khi chưa phát hiện sai lệch cụ thể.

## Nguồn và phạm vi kiểm tra

Fixture lưu bản sao đầu vào trong `output/runs/<replay_id>/inputs`. Batch 1 đọc manifest cục bộ trỏ tới các file Parquet tạo từ từng slot của `history.json`. Với lịch sử tổng hợp, mỗi request thành một dòng riêng. Chỉ những slot được khai báo mới có coverage. CSV xác định danh sách zone của phiên, giữ nguyên thông tin những zone đã tồn tại trong bảng dùng chung. TLC vẫn dùng manifest HDFS.

`expected.json` chỉ dùng để chấm. Đối chiếu số đếm riêng cho cả Batch và Stream. Với case-01, worker Q2 trực tiếp được tắt trong chế độ fixture. Phép thử H3 độc lập chạy lại tìm cặp từ request được Admission chấp nhận, kiểm tra khoảng cách r3 tới r1. Kết quả này không chứng minh luồng đồng ý và điều phối trực tiếp. Case-05 lấy mẫu Serving theo phút mô phỏng. Case-08 đọc kết quả previous_day do Batch 3 phát khi công bố. Case-01 và case-02 chấm spike 15 giây từ cảnh báo S1 đã lưu, gồm số đợt, bucket, trung vị tham chiếu, tỷ lệ và EWMA lúc mở.

## Đọc báo cáo

Replay ở chế độ demo ghi thêm `output/runs/<replay_id>/spike_measurement.json`. Mục Spike timing observation trong báo cáo benchmark cho biết số yêu cầu S1 ghi tại biên bucket, trong 2 giây, từ trên 2 đến 5 giây và sau 5 giây thực. So quyết định đã chạy với số đếm mà S1 ghi được trước biên cộng 5 giây, giữ nguyên tham chiếu và trạng thái đợt đang mở. Báo riêng bucket thiếu mốc đồng hồ, đang trong đợt đã mở hoặc được đánh giá sau hạn giả định. Thời điểm ghi đo tại SQL sát lúc commit lô. Số đo dùng để phân tích và giữ nguyên tiêu chí chấm benchmark. Có thể tắt bằng `q1.spike_measurement: false`.

Mở `benchmark/results/<suite_id>/suite_report.md` hoặc `suite_summary.csv`. Mỗi job có đường dẫn về phiên gốc trong `run_reference.json`. Xem `validation.json` để tra từng giá trị expected, actual và nguồn. Số liệu hiệu năng ở `metrics.json`. Báo cáo từng phiên lưu trong `benchmark_report.md` và `benchmark_result.json`.

- PASS và FAIL biểu thị kết quả đối chiếu. ERROR là lỗi thực thi. INCOMPLETE biểu thị thiếu bằng chứng hoặc có trường chưa hỗ trợ. N/A áp dụng cho tiêu chí ngoài phạm vi, ví dụ Ground Truth của TLC và độ trễ API khi fixture không tạo tải API.
- Coverage tính theo trường nghiệp vụ đã được đo, bao gồm cả phép đo sai. Các trường mô tả được tách riêng. `--check-coverage` kiểm tra ánh xạ tĩnh trước khi chạy, chưa xác minh kết quả thực tế.
- SLO API yêu cầu P95 dưới 200 ms. Với ít nhất ba cửa sổ, thời gian Batch cuối không vượt 1,5 lần cửa sổ đầu theo YAML. Chỉ số tổng hợp giữ lỗi SLO kể cả khi kết quả nghiệp vụ đúng.
- Mã thoát 0 khi PASS. Dùng `--suite` để tiếp tục qua nhiều job có lỗi.

Chạy test bằng `& $py -m pytest tests -q`.
