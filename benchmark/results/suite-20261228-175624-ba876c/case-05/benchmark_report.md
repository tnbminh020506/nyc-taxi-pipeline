# Benchmark Report — `tlc-20261228-120705-64a7d134`

- **Overall Status:** **FAIL**
- **Elapsed:** `5535.552` s | **Analyzed at:** `2026-12-28T13:39:29.970880+00:00`

## 1. SLO Checks
| Check | Result |
| :--- | :---: |
| `summary_exists` | **PASS** |
| `e2e_exit_ok` | **PASS** |
| `reconciliation_equal` | **PASS** |
| `ground_truth_match` | **FAIL** |
| `zero_restarts` | **PASS** |
| `zero_backlog` | **PASS** |
| `zero_http_5xx` | **N/A** |
| `api_p95_under_200ms` | **N/A** |
| `batch_time_stable` | **PASS** |
| `fixture_inputs` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `42.98s` ([45.22, 33.38, 37.49, 34.76, 71.96, 35.09])
- **Throughput (Spark rows/s):** `{'admission': 1.51, 'stream_s1': 2.41, 'stream_s2': 3.01}`
- **Scalability:** `6` windows published, first-vs-last Batch = `[45.22, 35.09]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `456` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 9/9 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **FAIL**
- performance: **PASS**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-05|case-05|PASS|fixture inputs|
|replay_id|tlc-20261228-120705-64a7d134|tlc-20261228-120705-64a7d134|PASS|fixture inputs|
|events.jsonl|5d67a6448a32b031f2a4a803b28849f18af2ee4cdf6af85dbe78f335b1be728a|5d67a6448a32b031f2a4a803b28849f18af2ee4cdf6af85dbe78f335b1be728a|PASS|fixture inputs|
|events.jsonl.acks|145|145|PASS|fixture inputs|
|history.json|ff76868ee8bd59cfa70b033887518d063fc32490e90bccedcfe328a704a83285|ff76868ee8bd59cfa70b033887518d063fc32490e90bccedcfe328a704a83285|PASS|fixture inputs|
|taxi_zone_lookup.csv|d760ae8976e19ae641ddf8333244665e8a88fcacf6b81a5e6fcc73ca178967b3|d760ae8976e19ae641ddf8333244665e8a88fcacf6b81a5e6fcc73ca178967b3|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00', '2025-01-20T08:15:00-05:00', '2025-01-20T08:30:00-05:00', '2025-01-20T08:45:00-05:00', '2025-01-20T09:00:00-05:00', '2025-01-20T09:15:00-05:00']|['2025-01-20T08:00:00-05:00', '2025-01-20T08:15:00-05:00', '2025-01-20T08:30:00-05:00', '2025-01-20T08:45:00-05:00', '2025-01-20T09:00:00-05:00', '2025-01-20T09:15:00-05:00']|PASS|fixture inputs|
|case|case-05|case-05|PASS|actual.json|
|total_events|145|145|PASS|actual.json|
|windows_count|6|6|PASS|actual.json|
|reconciliation_status_all_windows|equal|equal|PASS|windows[0]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[1]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[2]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[3]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[4]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[5]|
|range.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|range.end|2025-01-20T09:30:00-05:00|2025-01-20T09:30:00-05:00|PASS|actual.json|
|zone_161_requests_by_window|[2, 4, 6, 8, 10, 12]|[2, 4, 6, 8, 10, 12]|PASS|batch|
|zone_161_requests_by_window|[2, 4, 6, 8, 10, 12]|[2, 4, 6, 8, 10, 12]|PASS|stream|
|batch2_k4_gradient_zone_161_at_0900|[2, 2, 2]|[0.13333333333333333, 0.13333333333333333, 0.13333333333333333]|FAIL|actual.json|
|serving_60m_eviction_verified_after|2025-01-20T09:01:00-05:00|{'oldest': '2025-01-20 13:15:00+00:00', 'newest': '2025-01-20 14:16:00+00:00', 'n': 1264, 'at': '2025-01-20 14:29:08.045059+00:00'}|FAIL|serving.jsonl / oldest minute within 61m|
|recommended_speed|1|None|METADATA|expected.json|
|workload|W4-Sparse-MultiWindow-90m|None|METADATA|expected.json|