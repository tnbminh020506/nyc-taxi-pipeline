# Benchmark Report — `tlc-20261228-105631-505eebca`

- **Overall Status:** **FAIL**
- **Elapsed:** `1066.827` s | **Analyzed at:** `2026-12-28T11:14:23.535439+00:00`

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
| `batch_time_stable` | **N/A** |
| `fixture_inputs` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `55.69s` ([55.69])
- **Throughput (Spark rows/s):** `{'admission': 0.38, 'stream_s1': 0.54, 'stream_s2': 0.61}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[55.69]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `89` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 26/28 (92.86%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **FAIL**
- performance: **N/A**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-01|case-01|PASS|fixture inputs|
|replay_id|tlc-20261228-105631-505eebca|tlc-20261228-105631-505eebca|PASS|fixture inputs|
|events.jsonl|e43de98ae8f4726f94b14059e5311f654f606980a24d55a3582c4ebb86bbb59d|e43de98ae8f4726f94b14059e5311f654f606980a24d55a3582c4ebb86bbb59d|PASS|fixture inputs|
|events.jsonl.acks|15|15|PASS|fixture inputs|
|history.json|301f6c0636fa774af187b622e33d4fd97481164bdbb71f19dd8cfab2bebbef24|301f6c0636fa774af187b622e33d4fd97481164bdbb71f19dd8cfab2bebbef24|PASS|fixture inputs|
|taxi_zone_lookup.csv|51d17f84001ddb650c77c418410965293affe4bf65cc2595d5e54ff81886f33e|51d17f84001ddb650c77c418410965293affe4bf65cc2595d5e54ff81886f33e|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00']|['2025-01-20T08:00:00-05:00']|PASS|fixture inputs|
|alerts_from_s1.spike_count|1|1|PASS|S1 alerts|
|alerts_from_s1.spike_bucket_start|2025-01-20T08:01:15-05:00|2025-01-20T08:01:15-05:00|PASS|S1 alerts|
|alerts_from_s1.spike_previous_count|2|2|PASS|S1 alerts|
|alerts_from_s1.spike_reference_count|0|0.0|PASS|S1 alerts|
|alerts_from_s1.spike_current_count|6|6|PASS|S1 alerts|
|alerts_from_s1.spike_ratio|None|None|PASS|S1 alerts|
|alerts_from_s1.spike_reason|increase_from_zero|increase_from_zero|PASS|S1 alerts|
|alerts_from_s1.spike_opening_ewma|3.0|3.0|PASS|S1 alerts|
|case|case-01|case-01|PASS|actual.json|
|reconciliation_status|equal|equal|PASS|actual.json|
|window.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|window.end|2025-01-20T08:15:00-05:00|2025-01-20T08:15:00-05:00|PASS|actual.json|
|window_counts_zone_161.request_count|9|9|PASS|161/batch|
|window_counts_zone_161.request_count|9|9|PASS|161/stream|
|window_counts_zone_161.pickup_trip_count|2|2|PASS|161/batch|
|window_counts_zone_161.pickup_trip_count|2|2|PASS|161/stream|
|window_counts_zone_161.dropoff_request_count|3|3|PASS|161/batch|
|window_counts_zone_161.dropoff_request_count|3|3|PASS|161/stream|
|window_counts_zone_161.completed_trip_count|2|2|PASS|161/batch|
|window_counts_zone_161.completed_trip_count|2|2|PASS|161/stream|
|window_counts_zone_161.shared_trip_count|1|1|PASS|161/batch|
|window_counts_zone_161.shared_trip_count|1|1|PASS|161/stream|
|baseline.zone_id|161|161|PASS|actual.json|
|baseline.slot_15m|32|32|PASS|actual.json|
|baseline.reference_windows|2|2|PASS|actual.json|
|baseline.all_days_value|3.0|3.0|PASS|actual.json|
|baseline.same_weekday_value|3.0|3.0|PASS|actual.json|
|alerts_from_s1.baseline_crossing_count|1|1|PASS|actual.json|
|alerts_from_s1.baseline_triggered_at_request_count|4|5|FAIL|actual.json|
|h3_matching.matched_pairs|[['r1', 'r2']]|None|INCOMPLETE|H3 isolated replay|
|h3_matching.unmatched_due_to_radius_gt_500m|['r3']|None|INCOMPLETE|H3 isolated replay|
|serving_60m_zone_161_pickups|2|2|FAIL|actual.json|
|next_window_0815_zone_161_requests|1|1|PASS|actual.json|