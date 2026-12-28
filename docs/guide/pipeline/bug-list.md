# Danh sách bug luồng pipeline (bộ test `tests/pipeline/`)

Kiểm trên `main` `1586f5c` (28/12/2026). Chưa bug nào được fix.

## Cách đọc

- **Severity:**
  - **High**: crash hoặc bottleneck cả hệ thống.
  - **Medium**: sai hoặc mất data trong một tình huống cụ thể.
  - **Low**: hiếm gặp hoặc chỉ tốn resource.
- **Test**: test reproduce bug.
  - Phần lớn được đánh dấu `xfail(strict=True, reason="BUG-xx")`. Fix xong thì test thành `XPASS`, nên xóa marker `xfail` trong cùng commit.
  - Test ghi "measurement" chỉ đo metric, không có assert nên không fail.
- **Fix đề xuất**: cần thống nhất trước khi làm.
- **Chạy lại:**
  - Level 1 (không cần Docker): `pytest tests/pipeline -m unit`
  - Level 2 (cần Postgres, Kafka): `pytest tests/pipeline -m infra`
  - Level 3 (load test): `python tests/pipeline/load_pipeline.py --profile low`

Đường dẫn viết tắt:
- `h3` = `src/nyc_taxi_pipeline/pipeline/stream/h3_matching.py`
- `worker` = `src/nyc_taxi_pipeline/pipeline/dispatch_worker.py`
- `api` = `src/nyc_taxi_pipeline/pipeline/service/api.py`

## Glossary

Đây là tên riêng trong code của project, không phải thuật ngữ chung:

| Term | Nghĩa |
| --- | --- |
| anchor | Request đang `waiting`, nằm trong queue của q2 để được tìm partner |
| candidate | Request `waiting` có thể ghép với anchor (cả pickup và dropoff đều nằm trong H3 res-9 neighborhood của anchor và cách ≤ 500 m theo haversine) |
| partner | Candidate được `find_partner` chọn cho anchor |
| proposal | Lời gọi `POST /requests/{id}/reserve` của q2 cho một pair (anchor, partner) |
| rejected pair | Pair đã bị API trả 409 `pair_rejected`; q2 không được propose lại pair này |
| intake | Consumer nhúng trong API: đọc `taxi.accepted.v1` và ghi request vào DB |
| q2 | Worker matching: đọc state topic `taxi.dispatch.v1`, giữ in-memory state và gửi proposal |
| `until` / `clock_frozen` | Mốc kết thúc của simulation clock / trạng thái clock đã dừng ở mốc đó |

Thuật ngữ chuẩn được dùng trong file:
- lost update
- tombstone
- listen backlog
- consumer lag
- retry storm
- metastable failure
- head-of-line blocking
- hotspot
- orphan record
- terminal state
- exponential backoff
- transient / permanent error

## Tóm tắt

| ID | Severity | Component | Một câu |
| --- | --- | --- | --- |
| BUG-02 | High | q2 `propose_one` | Một request lỗi (API trả 400) làm process q2 exit; restart quá 4 lần thì supervisor dừng cả hệ thống |
| BUG-04 | High | q2 `propose_one` | Gặp 409 `version_conflict`/`invalid_state` thì retry cùng partner vô hạn, mỗi 0,25 s |
| BUG-20 | High | q2 loop | Mỗi iteration gọi `propose_one` tuần tự nên bị block 75–90 s, không `poll` kịp state topic |
| BUG-14 | High | `api` `make_server` | Listen backlog chỉ 5: 100 client concurrent thì 90 request quá 1 s |
| BUG-15 | High | API read path + `expire_requests` | Thêm thread client thì throughput giảm (100/s xuống 20–35/s) |
| BUG-16 | High | intake → outbox → q2 | Intake khoảng 35 req/s; throughput sustainable của cả hệ thống khoảng 6 req/s |
| BUG-18 | High | intake embedded trong API | Intake stall 190 s, cùng lúc kafka-python báo `Invalid frame length` |
| BUG-19 | High | `publish_replay` (ingestion) | Từ khoảng 50 req/s replay bị lag, không bao giờ ghi `replay_done` |
| BUG-01 | Medium | `h3` `prune_stale_versions` | Request đã `dispatched` bị resurrect sau khi prune |
| BUG-03 | Medium | q2 `propose_one` | Một số mã 409/422 làm anchor bị drop khỏi queue vĩnh viễn |
| BUG-05 | Medium | S1 `process_s1_events` | Hai batch cùng zone chạy concurrent gây lost update |
| BUG-06 | Medium | `h3` `find_partner` | Hotspot (một H3 cell có 50.000 request): latency p99 344 ms mỗi lần `find_partner` |
| BUG-11 | Medium | `h3` `_evict` | Event đến out-of-order thì mất rejected pair |
| BUG-08 / BUG-17 | Low | q2 + `clock_frozen` | Clock chạm `until` thì `clear_work()` xóa queue; 66/100 pair cuối không được match |
| BUG-12 | Low | `h3` rejected pairs | Orphan record: rejected pair của request đã rời in-memory state không bao giờ được cleanup |
| BUG-13 | Low | `POST /simulation/speed` | `speed = 1e300` làm hỏng clock của API, không reset được |

Không confirm:
- BUG-07: không bị treo.
- BUG-09: `SharedClock.now()` chỉ tốn 1,1 ms.
- BUG-10: đã merge vào BUG-15.

## Nhóm 1: crash hoặc bottleneck

### BUG-02: một request lỗi làm q2 crash

- **Vị trí:**
  - `h3` `propose_one` gọi `raise_for_status()` với các status code không được handle (400/401/403).
  - q2 loop trong `worker` (`for _ in range(limit): propose_one(...)`) không có `try/except`.
- **Reproduce:** một request có `request_id` dài 201 ký tự, cùng một pair hợp lệ.
- **Expected:** skip request lỗi, các pair khác vẫn được match.
- **Actual:**
  - API trả 400 và `HTTPError` làm process q2 exit.
  - Không pair nào được match cho đến khi supervisor restart.
  - Sau 4 lần restart, supervisor dừng cả hệ thống.
- **Test:**
  - `test_q2_propose.py::test_q06_client_error_must_not_crash_the_worker`
  - `test_q2_propose.py::test_q06_worker_loop_has_no_guard_around_propose_one`
  - `test_q2_live.py::test_f05_one_malformed_request_must_not_kill_q2`
- **Fix đề xuất:**
  - Coi 4xx là permanent error của anchor đó: log, drop anchor, không `raise`.
  - Thêm `try/except` quanh mỗi `propose_one` trong q2 loop.
  - Validate độ dài ID ngay ở intake.

### BUG-04: retry cùng partner vô hạn

- **Vị trí:** `h3` `propose_one`. Với `version_conflict`, `invalid_state`, `partner_unavailable` và `already_reserved`, code retry sau 0,25 s với **cùng** partner, không giới hạn số lần.
- **Actual:**
  - Level 1: 39 POST trong 10 s cho cùng một pair.
  - Level 3 (`find-1`): 2.186/2.530 request `reserve` trả 409 (86%); một request bị `reserve` 83 lần.
  - Đây là **retry storm**: in-memory state stale gây 409, retry làm API overload hơn, nên state càng stale. Khi load giảm mà hệ thống vẫn kẹt ở trạng thái này thì gọi là **metastable failure**.
  - API không bao giờ trả `partner_unavailable` và `already_reserved` (dead code).
- **Test:** `test_q2_propose.py::test_q04_conflicts_retry_the_same_partner_every_quarter_second`
- **Fix đề xuất:**
  - Tạm exclude pair đó và thử candidate tiếp theo.
  - Giới hạn số lần retry, dùng exponential backoff.
  - Xóa hai mã dead code, hoặc ghi rõ API có trả chúng không.

### BUG-20: q2 loop bị block lâu

- **Vị trí:** q2 loop trong `worker`. Mỗi iteration gọi tuần tự tối đa `limit` lần `propose_one`. Mỗi POST mất 40–300 ms, cộng thêm thời gian sleep giữa các lần retry 0,25 s.
- **Actual:**
  - Các log sample cách nhau 75–90 s, thay vì 10 s.
  - Chỉ đạt 0,9–15 records/s, trong khi consumer lag của state topic lên 1.000–5.000.
  - In-memory state càng stale thì càng nhiều 409 (liên quan BUG-04).
  - Đây là **head-of-line blocking**: các `propose_one` chậm ở đầu iteration chặn việc `poll` state topic phía sau.
- **Test:** `load_pipeline.py --profile find`; `test_q2_live.py::test_f02_five_thousand_requests_in_one_simulated_minute`
- **Fix đề xuất:**
  - Giới hạn mỗi iteration theo time budget (ví dụ 1 s) hoặc số request, rồi quay lại `poll` state topic.
  - Hoặc gửi proposal concurrent, có giới hạn số request đồng thời.

### BUG-14: listen backlog của API quá nhỏ

- **Vị trí:** `api` `make_server` dùng `ThreadingHTTPServer` với `request_queue_size` mặc định là 5.
- **Actual:**
  - 100 client concurrent: 90/100 request quá 1 s, chậm nhất 4,5 s.
  - Nguyên nhân: SYN bị drop, client phải retransmit sau 1–3 s.
- **Test:** `test_api_http.py::test_p13_burst_of_connections_is_served_within_a_second`
- **Fix đề xuất:** override `request_queue_size` lớn hơn (ví dụ 128) trong server class.

### BUG-15: throughput của API giảm khi tăng thread

- **Vị trí:**
  - Read path của dispatch API gọi `expire_requests` trong một write transaction.
  - `warehouse/connection.py` `pooled_connection` dùng `BoundedSemaphore` không có timeout, với `WAREHOUSE_POOL_SIZE = 8`.
- **Actual:**
  - Throughput 100/s với 1 thread, nhưng chỉ 20–35/s từ 8 thread trở lên, và không phục hồi.
  - p50 tăng lên 8,9 s ở 200 thread.
  - Không có 503 hay reject: mọi request ngầm chờ trong queue.
  - Ở level 3, p95 của API là 0,9–1,4 s khi load từ 100 req/s trở lên.
- **Test:** `test_api_dispatch_db.py::test_d07_two_hundred_threads_against_a_pool_of_eight` (measurement)
- **Fix đề xuất:**
  - Bỏ write `expire_requests` khỏi GET, chuyển sang một periodic job riêng.
  - Thêm timeout cho semaphore, trả 503 khi pool hết slot.
  - Benchmark trước và sau khi fix.

### BUG-16: intake chậm, throughput cả hệ thống chỉ khoảng 6 req/s

- **Vị trí:** chuỗi accepted → intake (`worker` `run_intake_loop`) → outbox → state topic → q2.
- **Actual:**
  - 5.000 request trong 3 s: proposal đến sau p50 28 s, p95 49 s.
  - Intake cố định khoảng 35 req/s, bất kể load đầu vào.
  - Throughput sustainable của cả hệ thống khoảng 6 req/s (`low-1`), còn rất xa target 1000 req/s.
  - Admission, S1 và S2 theo kịp ít nhất 300–400 events/s, nên **không** phải bottleneck.
- **Test:** `test_q2_live.py::test_f02_five_thousand_requests_in_one_simulated_minute` (measurement); `load_pipeline.py --profile low`
- **Fix đề xuất:**
  - Profile từng bước trước (thời gian insert, commit, publish).
  - Sau đó chuyển sang batch insert.
  - Fix BUG-04, BUG-15 và BUG-20 trước, vì intake dùng chung API và DB với chúng.

### BUG-18: intake stall 190 s

- **Vị trí:** intake embedded trong API (`run_api.py --dispatch`).
- **Actual (`find-1`):**
  - `requests_registered` đứng yên ở đúng 8.192 trong khoảng 190 s, dù API vẫn xử lý 300–400 request/30 s.
  - Consumer lag của intake tăng lên 9.064.
  - Cùng thời điểm, log có `InvalidReceiveError: Invalid frame length: 1524047` của kafka-python.
- **Test:** `load_pipeline.py --profile find` (output ở `output/pipeline-tests/find-1`)
- **Fix đề xuất:** chưa rõ root cause. Cần:
  - log từ phía Kafka broker;
  - kiểm tra consumer config (`fetch_max_bytes`, `max_partition_fetch_bytes`);
  - kiểm tra consumer có bị share giữa các thread không.

### BUG-19: replay lag khi load cao (phần ingestion)

- **Vị trí:** `ingestion/replay` `publish_replay` và `shared/clock.py` `wait_until`.
- **Actual:**
  - Từ khoảng 50 req/s, replay chỉ publish được 25–45 events/s, theo từng burst.
  - `find` publish 24.576/33.300 request, `smoke` publish 16.384/24.000; `replay_done` không bao giờ được ghi.
  - Ở load thấp (`tiny`, `low`), replay publish hết.
- **Nghi ngờ:** mỗi event đọc clock state từ PostgreSQL (`wait_until` refresh mỗi 5 ms).
- **Test:** `load_pipeline.py --profile find`, `load_pipeline.py --profile smoke --source replay`
- **Fix đề xuất:** cache clock state in-memory, chỉ refresh từ DB theo chu kỳ; publish theo batch.
- **Ghi chú:** phần này không thuộc luồng pipeline. Cần thống nhất ai fix.

## Nhóm 2: sai hoặc mất data

### BUG-05: S1 lost update khi hai batch cùng zone chạy concurrent

- **Vị trí:** `stream_s1_alerts.py` `process_s1_events`.
  1. Phase 1 tính `request_count` absolute trong zone lock.
  2. Phase 2 publish Kafka **ngoài** lock.
  3. Phase 3 `_commit_s1_totals` ghi `request_count = excluded.request_count`.
- **Reproduce:** batch A có alert và đang chờ Kafka ack; batch B cùng zone, cùng window chen vào và commit trước.
- **Expected:** total 10.
- **Actual:**
  - Total 4: 6 events của batch B bị overwrite. Các event này đã có receipt nên mất vĩnh viễn.
  - 4 thread cùng zone: 240 xuống 192.
- **Khi nào xảy ra thật:** Spark partition các zone tách rời, nên chỉ xảy ra khi có batch trùng zone chạy concurrent (task retry, speculation).
- **Test:** `test_stream_s1_s2_db.py::test_e03_s1_alert_path_does_not_overwrite_a_concurrent_batch`
- **Fix đề xuất:**
  - Phase 3 cộng delta: `request_count = request_count + delta`.
  - Hoặc re-read trong lock rồi tính lại.
- **Ghi chú:** từ `5f7bc50`, logic spike chuyển sang `spike_finalizer`. Đường lost update vẫn còn ở `1586f5c`; Task 12b sẽ kiểm tra lại.

### BUG-01: request đã dispatched bị resurrect

- **Vị trí:** `h3` `prune_stale_versions` xóa cả version của request đã ở terminal state.
- **Reproduce:** `waiting` v1 → `dispatched` v2 → prune sau TTL → Kafka redeliver `waiting` v1.
- **Actual:** request bị resurrect trong `requests` và `cells`. q2 propose một pair không còn hợp lệ, API trả 409 lặp lại (liên quan BUG-04).
- **Test:** `test_h3_matcher.py::test_h10_stale_waiting_event_after_prune_does_not_resurrect`
- **Fix đề xuất:**
  - Giữ tombstone cho request ở terminal state (không prune version cuối).
  - Hoặc giữ version lâu hơn khoảng thời gian Kafka có thể redeliver.

### BUG-03: anchor bị drop khỏi queue vĩnh viễn

- **Vị trí:** `h3` `propose_one`. Các mã 409/422 sau làm anchor bị drop:
  - `expired`
  - `not_eligible`
  - `too_far`
  - `not_dispatchable`
  - `lease_conflict`
  - `idempotency_conflict`
  - `missing_consent`
- **Actual:** A không bao giờ được thử với candidate C, cho đến khi A có event mới.
- **Test:** `test_q2_propose.py::test_q05_other_conflicts_must_not_lose_the_anchor` (7 case)
- **Fix đề xuất:**
  - Mã liên quan đến partner (ví dụ `too_far`, hoặc `not_eligible` của B): exclude partner đó và re-enqueue anchor.
  - Chỉ drop anchor khi chính anchor đã expired hoặc không còn hợp lệ.

### BUG-11: mất rejected pair khi event đến out-of-order

- **Vị trí:** `h3` `_evict` xóa luôn các rejected pairs của request khi request rời trạng thái `waiting`.
- **Reproduce:** `pair_rejected` đến **trước** `request_state` reserved của cùng request. Xảy ra ở 34/120 permutation.
- **Actual:** A và B lại được match in-memory. API vẫn chặn bằng 409, nhưng tốn request thừa.
- **Test:** `test_h3_matcher.py::test_h09_any_delivery_order_keeps_the_rejection`
- **Fix đề xuất:** chỉ cleanup rejected pairs khi request ở terminal state (`dispatched`, `expired`, `cancelled`), không cleanup ở `reserved`.

### BUG-06: `find_partner` chậm ở hotspot

- **Vị trí:** `h3` `find_partner` tính lại `covered_cells` mỗi lần gọi và scan toàn bộ request trong cell đó (hotspot).
- **Actual:**
  - 50.000 request trong radius 300 m: p50 154 ms, p99 344 ms mỗi lần `find_partner`.
  - 10.000 request: p99 61 ms.
- **Test:** `test_h3_matcher.py::test_h12_hot_cell_find_partner_latency` (measurement)
- **Fix đề xuất:**
  - Cache `covered_cells`.
  - Prefilter theo khoảng cách hoặc thời gian trước khi tính haversine.
  - Giới hạn số candidate xét mỗi lần.

## Nhóm 3: low

### BUG-08 / BUG-17: clock chạm `until` thì mất anchor queue

- **Vị trí:** q2 loop gọi `clear_work()` khi `clock_frozen`.
- **Actual:**
  - Anchor queue bị xóa. Request `waiting` cũ chỉ còn là candidate, không còn là anchor.
  - Chạy thật: 66/100 pair publish ngay trước `until` không bao giờ được match.
  - Các request này cũng không expire, vì clock dừng ở `until`.
- **Test:**
  - `test_q2_propose.py::test_q08_clear_work_drops_every_anchor_until_new_events`
  - `test_q2_live.py::test_f04_clock_reaches_until_how_many_pairs_miss_the_match` (measurement)
- **Fix đề xuất:**
  - Cần thống nhất trước: sau `until` có cần match tiếp không.
  - Nếu cần: không clear queue, hoặc re-enqueue các request `waiting` khi clock resume.

### BUG-12: rejected pair thành orphan record

- **Vị trí:**
  - `h3` `warmup_from_store` load toàn bộ `rejected_pairs`.
  - `pair_rejected` của request không còn in-memory vẫn được lưu lại.
- **Actual:** các rejected pair này thành orphan record, không bao giờ được cleanup, nên memory tăng dần khi chạy lâu.
- **Test:** `test_h3_matcher.py::test_h11_rejected_pairs_of_absent_requests_are_dropped`
- **Fix đề xuất:**
  - Khi warmup, chỉ load pair của request đang `waiting`.
  - Ignore `pair_rejected` của request không có in-memory.

### BUG-13: speed bất thường làm hỏng clock của API

- **Vị trí:** `POST /simulation/speed` và `SharedClock`.
- **Reproduce:** set `speed = 1e300` rồi `start`.
- **Actual:**
  - API chấp nhận giá trị này.
  - `GET /simulation/status` trả 500 (`OverflowError`).
  - Set lại speed cũng bị 400, nên không recover được qua API.
- **Test:** `test_api_http.py::test_p08_absurd_speed_is_refused_or_survivable`
- **Fix đề xuất:** validate `speed` trong một range hợp lý (ví dụ 0 < speed ≤ 1000), trả 400 nếu vượt.

## Điểm cần thống nhất thêm (không phải bug code)

1. **Rule spike (T44 trong `decisions.md`):**
   - Từ `5f7bc50`, spike được so với median của 4 bucket 15 s trước, có episode open/close và EWMA.
   - Diagram và `contracts.md` vẫn ghi "R mới > k × R trước".
   - Cần chốt: sửa docs theo code, hay sửa code theo docs.
2. **BUG-08 / BUG-17:** sau `until` có cần match tiếp không?
3. **BUG-19:** ai fix phần replay?
4. **Thứ tự fix đề xuất:**
   1. BUG-02 (crash).
   2. BUG-04, BUG-20, BUG-15 và BUG-14 (bottleneck ở q2 và API).
   3. Chạy lại load test (BUG-16, BUG-18).
   4. Các bug về data (BUG-05, BUG-01, BUG-03, BUG-11).
   5. Các bug còn lại.
