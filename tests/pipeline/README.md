# Bộ test pipeline: H3, API điều phối, S1/S2 và tải cao

Mục tiêu: **tìm lỗi còn sót** ở phần Processing (Admission → S1/S2 → H3/Q2 → API điều phối → Batch), nhất là những chỗ bộ fixture
`data/fixtures/case-01..08` không chạm tới: ở chế độ `--fixture`, `parallel_runtime.commands()` chỉ chạy `outbox`, nên **không có
Q2, H3, pickup, dropoff, customer**.

Test không sửa code sản phẩm. Ca nào phát hiện lỗi được viết thành test tái hiện và đánh dấu
`@pytest.mark.xfail(strict=True, reason="BUG-xx: …")`. Khi lỗi được sửa, test chuyển thành `XPASS` và fail (do `strict`), nhắc bỏ
dấu `xfail`.

## Cấu trúc

| Tệp | Mức | Nội dung |
| --- | --- | --- |
| `test_h3_matcher.py` | 1 (`unit`) | `InMemoryH3Matcher`: bán kính 500 m, độ phủ `covered_cells`, so với brute force, hòa, biên thời gian, version, rò bộ nhớ, ô nóng |
| `test_q2_propose.py` | 1 (`unit`) | `propose_one` với session HTTP giả: phản hồi nào dẫn tới hành vi nào |
| `test_api_http.py` | 1 (`unit`) | Hợp đồng HTTP của API điều phối qua socket thật: khung thân, trường, ID lạ, tham số đọc, đồng hồ mô phỏng, slowloris, đợt kết nối |
| `test_api_dispatch_db.py` | 2 (`infra`) | `DispatchService` trên PostgreSQL OLTP thật: luồng đủ, idempotency, tranh chấp đồng thời, bão kết nối, bất biến SQL |
| `test_stream_s1_s2_db.py` | 2 (`infra`) | `process_s1_events`/`process_s2_events` trên kho analytics thật: chạy lại, thứ tự, đồng thời, biên thời gian. Spike (từ `1586f5c`): E05 `finalize_spikes` + `publish_pending_spikes` (trung vị 4 bucket, đợt mở/đóng, gửi lại, idempotent, so với mô hình độc lập), E07 bộ chốt trong điều kiện thật (event đến trễ, 4 luồng ghi + luồng chốt, hai tiến trình chốt, nhảy đồng hồ, 200/1000 vùng) |
| `test_q2_live.py` | 2 (`infra`) | `api` + `outbox` + `q2` chạy thật qua Kafka: cặp chắc chắn, 5.000 request, kill q2, đồng hồ chạm `until`, request hỏng |
| `load_pipeline.py` (+ `load_report.py`, `synth_data.py`) | 3 | Tải cao và soak trên runtime V2 đầy đủ (không phải pytest); cần thêm `namenode`, `datanode-1`, `datanode-2`, khoảng 5 GB RAM trống cho Spark |
| `helpers.py`, `infra.py`, `spike_tools.py`, `conftest.py` | — | hàm dùng chung, dựng kho/`LiveStack`, mô hình độc lập của quy tắc spike và bộ nạp bucket, marker và ghi kết quả |

Mỗi tệp `.py` có khối `if __name__ == "__main__":` (tệp test chạy `pytest` trên chính nó; `load_pipeline.py` chạy profile `tiny`).

## Chạy

Ở thư mục gốc repo, PowerShell hoặc Git Bash.

```bash
docker compose build mvp
docker compose up -d --wait postgres analytics kafka namenode datanode-1 datanode-2

# Mức 1: không cần hạ tầng, khoảng 100 giây
docker compose run --rm -T mvp python -m pytest tests/pipeline -m unit -q

# Mức 2: cần postgres, analytics, kafka; khoảng 5 phút
docker compose run --rm -T mvp python -m pytest tests/pipeline -m infra -q

# Mức 3 (cần thêm HDFS): từ nhỏ đến lớn
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile tiny    # kiểm máy móc, khoảng 8 phút
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile low     # 2→4→6→8 req/s: tìm mức bền vững (khoảng 20 phút)
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile find    # 10→25→50→100 req/s
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile smoke   # 200 req/s × 2 phút
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile ramp    # 100→250→500→1000 req/s, 3 phút mỗi bậc
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile soak --minutes 60
docker compose run --rm -T mvp python tests/pipeline/load_pipeline.py --profile chaos   # 500 req/s, kill q2, api, một worker S2
```

Chạy riêng một tệp: `python -m pytest tests/pipeline/test_h3_matcher.py -q`. Mọi tệp test đều chạy được bằng
`python tests/pipeline/<tệp>.py`.

Nếu chạy ngoài compose (không có tên service `postgres`, `analytics`, `kafka`), đặt `POSTGRES_OLTP_DSN`, `POSTGRES_OLAP_DSN`,
`KAFKA_BOOTSTRAP_SERVERS` cho đúng. Ca `infra` sẽ **bỏ qua** (kèm hướng dẫn) nếu không nối được dịch vụ.

Biến môi trường tùy chọn: `PIPELINE_TEST_RUN_ID` (đặt tên thư mục kết quả), `PIPELINE_D07_SECONDS` (rút ngắn D07, mặc định 60).

## Kết quả

Mọi kết quả nằm ở `output/pipeline-tests/<run-id>/` (thư mục `output/` đã nằm trong `.gitignore`):

| Tệp | Nội dung |
| --- | --- |
| `results.jsonl` | kết quả từng ca pytest, gồm cả `xfail`/`xpass` và lý do |
| `h3_hot_cell.jsonl`, `d07_http_storm.json`, `f02_q2_latency.json`, `f04_clock_until.json` | số đo của H12, D07, F02, F04 |
| `live-<tag>/` | log từng process con của mức 2 (`api.log`, `q2.log`, …) |
| `samples.jsonl` | mức 3: một dòng mỗi 10 giây (lag từng chặng, số request theo trạng thái, CPU/RAM theo vai trò) |
| `result.json`, `report.md` | mức 3: bảng PASS/WARN/FAIL và bảng bậc tải |
| `logs/` | mức 3: bản sao log mọi worker và `summary.json` của supervisor |

`load_pipeline.py` trả mã khác 0 khi có tiêu chí **đúng** bị FAIL. Thông lượng và soak chỉ là cảnh báo (WARN); thêm
`--strict-throughput` để coi WARN thông lượng là lỗi. Thiếu RAM hoặc đĩa thì dừng ngay với mã 3 và nêu thiếu gì, trước khi
sinh dữ liệu.

## Mức 3: cách bơm tải

Dữ liệu là Parquet TLC **tổng hợp** (`synth_data.py`) đi qua `source.files` → HDFS → manifest, nên không cần internet và không
dùng `--fixture`. Có hai nguồn tải (`--source`): `replay` là `publish_replay` của sản phẩm (đủ cho vài chục req/s trở xuống);
`direct` tự phát vào raw topic bằng `TaxiPublisher` và tắt replay bằng cách ghi sẵn dấu `run/replay_done` vào `mvp_state`
(mặc định `auto`: `direct` khi tải đặt > 10 req/s, vì `publish_replay` tụt hậu từ khoảng 50 req/s). Mật độ chuyến mỗi giây mô phỏng của Parquet quyết định tốc
độ thật vì đồng hồ giữ `speed = 1` trong lúc phát. Lý do: tốc độ cao làm thời hạn chờ 180 giây mô phỏng ngắn lại bấy nhiêu lần
so với giờ thật, request hết hạn trước khi Q2 xử lý kịp. Sau khi phát xong, `POST /simulation/speed` đẩy nhanh phần đồng hồ còn
lại tới `until`.

## Dọn dẹp

`docker compose down -v` xóa volume của dự án compose. Dữ liệu mức 3 ở HDFS (`/nyc-taxi-load-<tag>`), topic Kafka theo `<tag>` và
dòng PostgreSQL theo `scope_id` đều mang tag riêng của lượt chạy, nên các lượt không giẫm lên nhau.
