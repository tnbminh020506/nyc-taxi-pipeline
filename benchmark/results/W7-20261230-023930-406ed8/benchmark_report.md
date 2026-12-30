# Benchmark Report — `tlc-20261229-193935-5caba4bd`

- **Overall Status:** **PASS**
- **Elapsed:** `3893.496` s | **Analyzed at:** `2026-12-29T20:44:38.578648+00:00`

## 1. SLO Checks
| Check | Result |
| :--- | :---: |
| `summary_exists` | **PASS** |
| `e2e_exit_ok` | **PASS** |
| `reconciliation_equal` | **PASS** |
| `ground_truth_match` | **PASS** |
| `zero_restarts` | **PASS** |
| `zero_backlog` | **PASS** |
| `zero_http_5xx` | **N/A** |
| `api_p95_under_200ms` | **N/A** |
| `batch_time_stable` | **PASS** |
| `fixture_inputs` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `105.23s` ([106.06, 101.93, 117.18, 95.77])
- **Throughput (Spark rows/s):** `{'admission': 10.64, 'stream_s1': 16.54, 'stream_s2': 16.41}`
- **Scalability:** `4` windows published, first-vs-last Batch = `[106.06, 95.77]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `320` samples collected across `8` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 46/46 (100.0%)

## Spike timing observation
- Waiting 5 wall seconds would open 6 additional spikes across 2895 comparable buckets.
- Requests after the boundary: up to 2s = 1180, 2–5s = 852, after 5s = 11.
- Buckets without a clock boundary = 0. Buckets already evaluated after the deadline = 0.

## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **PASS**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-09|case-09|PASS|fixture inputs|
|replay_id|tlc-20261229-193935-5caba4bd|tlc-20261229-193935-5caba4bd|PASS|fixture inputs|
|events.jsonl|ad92a21960b4bbaf1a75397a0631d5b41d712d58c1d7810ee8cfd332c4f5a7fa|ad92a21960b4bbaf1a75397a0631d5b41d712d58c1d7810ee8cfd332c4f5a7fa|PASS|fixture inputs|
|events.jsonl.acks|23937|23937|PASS|fixture inputs|
|history.json|0fc58655000f2d0951892bb2723983fa6757a95bbc941be9424894c737760f8f|0fc58655000f2d0951892bb2723983fa6757a95bbc941be9424894c737760f8f|PASS|fixture inputs|
|taxi_zone_lookup.csv|f38135cc9dbea43a3f1e857e70005a3441810a69307864ed09a490308d66bb63|f38135cc9dbea43a3f1e857e70005a3441810a69307864ed09a490308d66bb63|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00', '2025-01-20T08:15:00-05:00', '2025-01-20T08:30:00-05:00', '2025-01-20T08:45:00-05:00']|['2025-01-20T08:00:00-05:00', '2025-01-20T08:15:00-05:00', '2025-01-20T08:30:00-05:00', '2025-01-20T08:45:00-05:00']|PASS|fixture inputs|
|case|case-09|case-09|PASS|actual.json|
|total_events|23937|23937|PASS|actual.json|
|windows_count|4|4|PASS|actual.json|
|reconciliation_status_all_windows|equal|equal|PASS|windows[0]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[1]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[2]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[3]|
|range.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|range.end|2025-01-20T09:00:00-05:00|2025-01-20T09:00:00-05:00|PASS|actual.json|
|global_by_window.w0.request_count|2112|2112|PASS|windows[0]/global/batch|
|global_by_window.w0.request_count|2112|2112|PASS|windows[0]/global/stream|
|global_by_window.w0.pickup_trip_count|1760|1760|PASS|windows[0]/global/batch|
|global_by_window.w0.pickup_trip_count|1760|1760|PASS|windows[0]/global/stream|
|global_by_window.w0.dropoff_request_count|1936|1936|PASS|windows[0]/global/batch|
|global_by_window.w0.dropoff_request_count|1936|1936|PASS|windows[0]/global/stream|
|global_by_window.w0.completed_trip_count|1584|1584|PASS|windows[0]/global/batch|
|global_by_window.w0.completed_trip_count|1584|1584|PASS|windows[0]/global/stream|
|global_by_window.w0.shared_trip_count|352|352|PASS|windows[0]/global/batch|
|global_by_window.w0.shared_trip_count|352|352|PASS|windows[0]/global/stream|
|hot_zone_161_by_window.w0.request_count|627|627|PASS|windows[0]/161/batch|
|hot_zone_161_by_window.w0.request_count|627|627|PASS|windows[0]/161/stream|
|hot_zone_161_by_window.w0.pickup_trip_count|524|524|PASS|windows[0]/161/batch|
|hot_zone_161_by_window.w0.pickup_trip_count|524|524|PASS|windows[0]/161/stream|
|hot_zone_161_by_window.w0.dropoff_request_count|576|576|PASS|windows[0]/161/batch|
|hot_zone_161_by_window.w0.dropoff_request_count|576|576|PASS|windows[0]/161/stream|
|hot_zone_161_by_window.w0.completed_trip_count|498|498|PASS|windows[0]/161/batch|
|hot_zone_161_by_window.w0.completed_trip_count|498|498|PASS|windows[0]/161/stream|
|hot_zone_161_by_window.w0.shared_trip_count|103|103|PASS|windows[0]/161/batch|
|hot_zone_161_by_window.w0.shared_trip_count|103|103|PASS|windows[0]/161/stream|
|global_by_window.w1.request_count|2112|2112|PASS|windows[1]/global/batch|
|global_by_window.w1.request_count|2112|2112|PASS|windows[1]/global/stream|
|global_by_window.w1.pickup_trip_count|1760|1760|PASS|windows[1]/global/batch|
|global_by_window.w1.pickup_trip_count|1760|1760|PASS|windows[1]/global/stream|
|global_by_window.w1.dropoff_request_count|2112|2112|PASS|windows[1]/global/batch|
|global_by_window.w1.dropoff_request_count|2112|2112|PASS|windows[1]/global/stream|
|global_by_window.w1.completed_trip_count|1760|1760|PASS|windows[1]/global/batch|
|global_by_window.w1.completed_trip_count|1760|1760|PASS|windows[1]/global/stream|
|global_by_window.w1.shared_trip_count|352|352|PASS|windows[1]/global/batch|
|global_by_window.w1.shared_trip_count|352|352|PASS|windows[1]/global/stream|
|hot_zone_161_by_window.w1.request_count|635|635|PASS|windows[1]/161/batch|
|hot_zone_161_by_window.w1.request_count|635|635|PASS|windows[1]/161/stream|
|hot_zone_161_by_window.w1.pickup_trip_count|529|529|PASS|windows[1]/161/batch|
|hot_zone_161_by_window.w1.pickup_trip_count|529|529|PASS|windows[1]/161/stream|
|hot_zone_161_by_window.w1.dropoff_request_count|609|609|PASS|windows[1]/161/batch|
|hot_zone_161_by_window.w1.dropoff_request_count|609|609|PASS|windows[1]/161/stream|
|hot_zone_161_by_window.w1.completed_trip_count|531|531|PASS|windows[1]/161/batch|
|hot_zone_161_by_window.w1.completed_trip_count|531|531|PASS|windows[1]/161/stream|
|hot_zone_161_by_window.w1.shared_trip_count|106|106|PASS|windows[1]/161/batch|
|hot_zone_161_by_window.w1.shared_trip_count|106|106|PASS|windows[1]/161/stream|
|global_by_window.w2.request_count|2112|2112|PASS|windows[2]/global/batch|
|global_by_window.w2.request_count|2112|2112|PASS|windows[2]/global/stream|
|global_by_window.w2.pickup_trip_count|1760|1760|PASS|windows[2]/global/batch|
|global_by_window.w2.pickup_trip_count|1760|1760|PASS|windows[2]/global/stream|
|global_by_window.w2.dropoff_request_count|2112|2112|PASS|windows[2]/global/batch|
|global_by_window.w2.dropoff_request_count|2112|2112|PASS|windows[2]/global/stream|
|global_by_window.w2.completed_trip_count|1760|1760|PASS|windows[2]/global/batch|
|global_by_window.w2.completed_trip_count|1760|1760|PASS|windows[2]/global/stream|
|global_by_window.w2.shared_trip_count|352|352|PASS|windows[2]/global/batch|
|global_by_window.w2.shared_trip_count|352|352|PASS|windows[2]/global/stream|
|hot_zone_161_by_window.w2.request_count|615|615|PASS|windows[2]/161/batch|
|hot_zone_161_by_window.w2.request_count|615|615|PASS|windows[2]/161/stream|
|hot_zone_161_by_window.w2.pickup_trip_count|515|515|PASS|windows[2]/161/batch|
|hot_zone_161_by_window.w2.pickup_trip_count|515|515|PASS|windows[2]/161/stream|
|hot_zone_161_by_window.w2.dropoff_request_count|655|655|PASS|windows[2]/161/batch|
|hot_zone_161_by_window.w2.dropoff_request_count|655|655|PASS|windows[2]/161/stream|
|hot_zone_161_by_window.w2.completed_trip_count|557|557|PASS|windows[2]/161/batch|
|hot_zone_161_by_window.w2.completed_trip_count|557|557|PASS|windows[2]/161/stream|
|hot_zone_161_by_window.w2.shared_trip_count|100|100|PASS|windows[2]/161/batch|
|hot_zone_161_by_window.w2.shared_trip_count|100|100|PASS|windows[2]/161/stream|
|global_by_window.w3.request_count|2112|2112|PASS|windows[3]/global/batch|
|global_by_window.w3.request_count|2112|2112|PASS|windows[3]/global/stream|
|global_by_window.w3.pickup_trip_count|1760|1760|PASS|windows[3]/global/batch|
|global_by_window.w3.pickup_trip_count|1760|1760|PASS|windows[3]/global/stream|
|global_by_window.w3.dropoff_request_count|2288|2288|PASS|windows[3]/global/batch|
|global_by_window.w3.dropoff_request_count|2288|2288|PASS|windows[3]/global/stream|
|global_by_window.w3.completed_trip_count|1936|1936|PASS|windows[3]/global/batch|
|global_by_window.w3.completed_trip_count|1936|1936|PASS|windows[3]/global/stream|
|global_by_window.w3.shared_trip_count|352|352|PASS|windows[3]/global/batch|
|global_by_window.w3.shared_trip_count|352|352|PASS|windows[3]/global/stream|
|hot_zone_161_by_window.w3.request_count|601|601|PASS|windows[3]/161/batch|
|hot_zone_161_by_window.w3.request_count|601|601|PASS|windows[3]/161/stream|
|hot_zone_161_by_window.w3.pickup_trip_count|506|506|PASS|windows[3]/161/batch|
|hot_zone_161_by_window.w3.pickup_trip_count|506|506|PASS|windows[3]/161/stream|
|hot_zone_161_by_window.w3.dropoff_request_count|678|678|PASS|windows[3]/161/batch|
|hot_zone_161_by_window.w3.dropoff_request_count|678|678|PASS|windows[3]/161/stream|
|hot_zone_161_by_window.w3.completed_trip_count|599|599|PASS|windows[3]/161/batch|
|hot_zone_161_by_window.w3.completed_trip_count|599|599|PASS|windows[3]/161/stream|
|hot_zone_161_by_window.w3.shared_trip_count|95|95|PASS|windows[3]/161/batch|
|hot_zone_161_by_window.w3.shared_trip_count|95|95|PASS|windows[3]/161/stream|
|recommended_speed|10|None|METADATA|expected.json|
|workload|W7-Sustained-High-Volume-Multi-Window|None|METADATA|expected.json|