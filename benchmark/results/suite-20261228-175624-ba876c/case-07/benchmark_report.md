# Benchmark Report — `tlc-20261228-141211-cde5fbd9`

- **Overall Status:** **PASS**
- **Elapsed:** `1058.558` s | **Analyzed at:** `2026-12-28T14:29:55.340198+00:00`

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
| `batch_time_stable` | **N/A** |
| `fixture_inputs` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `49.99s` ([49.99])
- **Throughput (Spark rows/s):** `{'admission': 0.53, 'stream_s1': 0.47, 'stream_s2': 0.55}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[49.99]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `90` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 18/18 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **N/A**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-07|case-07|PASS|fixture inputs|
|replay_id|tlc-20261228-141211-cde5fbd9|tlc-20261228-141211-cde5fbd9|PASS|fixture inputs|
|events.jsonl|5975e0e0c92a3d40722c65f8cca9cb66a2b81b1c2bf1cbd1cdf53dec04afc3ff|5975e0e0c92a3d40722c65f8cca9cb66a2b81b1c2bf1cbd1cdf53dec04afc3ff|PASS|fixture inputs|
|events.jsonl.acks|15|15|PASS|fixture inputs|
|history.json|06f2d424df2d42e0a4ea78fc76842c28236fa95f261502ebe7961a70cb74508e|06f2d424df2d42e0a4ea78fc76842c28236fa95f261502ebe7961a70cb74508e|PASS|fixture inputs|
|taxi_zone_lookup.csv|3bafbc391eb9806cbcb2c2779d2220d7dce66e301d5aa0174a5d18d1cee0ddc9|3bafbc391eb9806cbcb2c2779d2220d7dce66e301d5aa0174a5d18d1cee0ddc9|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00']|['2025-01-20T08:00:00-05:00']|PASS|fixture inputs|
|case|case-07|case-07|PASS|actual.json|
|total_raw_lines|15|15|PASS|actual.json|
|reconciliation_status|equal|equal|PASS|actual.json|
|window.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|window.end|2025-01-20T08:15:00-05:00|2025-01-20T08:15:00-05:00|PASS|actual.json|
|quarantined_reasons_expected|['foreign_scope', 'future_timestamp', 'malformed_event', 'missing_timezone_offset']|['foreign_scope', 'future_timestamp', 'malformed_event', 'missing_timezone_offset']|PASS|actual.json|
|duplicate_events_expected|2|2|PASS|actual.json|
|accepted_window_counts_zone_161.request_count|3|3|PASS|161/batch|
|accepted_window_counts_zone_161.request_count|3|3|PASS|161/stream|
|accepted_window_counts_zone_161.pickup_trip_count|2|2|PASS|161/batch|
|accepted_window_counts_zone_161.pickup_trip_count|2|2|PASS|161/stream|
|accepted_window_counts_zone_161.dropoff_request_count|1|1|PASS|161/batch|
|accepted_window_counts_zone_161.dropoff_request_count|1|1|PASS|161/stream|
|accepted_window_counts_zone_161.completed_trip_count|1|1|PASS|161/batch|
|accepted_window_counts_zone_161.completed_trip_count|1|1|PASS|161/stream|
|accepted_window_counts_zone_161.shared_trip_count|0|0|PASS|161/batch|
|accepted_window_counts_zone_161.shared_trip_count|0|0|PASS|161/stream|
|accepted_window_counts_zone_162.request_count|0|0|PASS|162/batch|
|accepted_window_counts_zone_162.request_count|0|0|PASS|162/stream|
|accepted_window_counts_zone_162.pickup_trip_count|0|0|PASS|162/batch|
|accepted_window_counts_zone_162.pickup_trip_count|0|0|PASS|162/stream|
|accepted_window_counts_zone_162.dropoff_request_count|1|1|PASS|162/batch|
|accepted_window_counts_zone_162.dropoff_request_count|1|1|PASS|162/stream|
|accepted_window_counts_zone_162.completed_trip_count|1|1|PASS|162/batch|
|accepted_window_counts_zone_162.completed_trip_count|1|1|PASS|162/stream|
|accepted_window_counts_zone_162.shared_trip_count|0|0|PASS|162/batch|
|accepted_window_counts_zone_162.shared_trip_count|0|0|PASS|162/stream|
|watermark_not_poisoned_r3_accepted|True|True|PASS|actual.json|
|recommended_speed|1|None|METADATA|expected.json|
|workload|W6-Late-OutOfOrder-Dirty-P04|None|METADATA|expected.json|