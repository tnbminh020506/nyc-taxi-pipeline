# Benchmark Report — `tlc-20261228-113206-a55f552b`

- **Overall Status:** **PASS**
- **Elapsed:** `1045.479` s | **Analyzed at:** `2026-12-28T11:49:35.731043+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `49.13s` ([49.13])
- **Throughput (Spark rows/s):** `{'admission': 4.8, 'stream_s1': 6.48, 'stream_s2': 6.83}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[49.13]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `87` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 22/22 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **N/A**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-03|case-03|PASS|fixture inputs|
|replay_id|tlc-20261228-113206-a55f552b|tlc-20261228-113206-a55f552b|PASS|fixture inputs|
|events.jsonl|e9bffb8de885808ae0bdb73ba5304845277db6269d26d7e8ed40b58b841f8339|e9bffb8de885808ae0bdb73ba5304845277db6269d26d7e8ed40b58b841f8339|PASS|fixture inputs|
|events.jsonl.acks|126|126|PASS|fixture inputs|
|history.json|fd5b34e77c7025cd4bc0e3b9423539eeec172c731728f0d60c441126be649860|fd5b34e77c7025cd4bc0e3b9423539eeec172c731728f0d60c441126be649860|PASS|fixture inputs|
|taxi_zone_lookup.csv|bcd28dce46487c7cd43509c8038f8528e218a079851f4402a66deeafa4e4c66e|bcd28dce46487c7cd43509c8038f8528e218a079851f4402a66deeafa4e4c66e|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00']|['2025-01-20T08:00:00-05:00']|PASS|fixture inputs|
|case|case-03|case-03|PASS|actual.json|
|total_events|126|126|PASS|actual.json|
|reconciliation_status|equal|equal|PASS|actual.json|
|window.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|window.end|2025-01-20T08:15:00-05:00|2025-01-20T08:15:00-05:00|PASS|actual.json|
|window_counts_zone_161.request_count|52|52|PASS|161/batch|
|window_counts_zone_161.request_count|52|52|PASS|161/stream|
|window_counts_zone_161.pickup_trip_count|26|26|PASS|161/batch|
|window_counts_zone_161.pickup_trip_count|26|26|PASS|161/stream|
|window_counts_zone_161.dropoff_request_count|5|5|PASS|161/batch|
|window_counts_zone_161.dropoff_request_count|5|5|PASS|161/stream|
|window_counts_zone_161.completed_trip_count|5|5|PASS|161/batch|
|window_counts_zone_161.completed_trip_count|5|5|PASS|161/stream|
|window_counts_zone_161.shared_trip_count|21|21|PASS|161/batch|
|window_counts_zone_161.shared_trip_count|21|21|PASS|161/stream|
|window_counts_zone_162.request_count|0|0|PASS|162/batch|
|window_counts_zone_162.request_count|0|0|PASS|162/stream|
|window_counts_zone_162.pickup_trip_count|0|0|PASS|162/batch|
|window_counts_zone_162.pickup_trip_count|0|0|PASS|162/stream|
|window_counts_zone_162.dropoff_request_count|41|41|PASS|162/batch|
|window_counts_zone_162.dropoff_request_count|41|41|PASS|162/stream|
|window_counts_zone_162.completed_trip_count|21|21|PASS|162/batch|
|window_counts_zone_162.completed_trip_count|21|21|PASS|162/stream|
|window_counts_zone_162.shared_trip_count|0|0|PASS|162/batch|
|window_counts_zone_162.shared_trip_count|0|0|PASS|162/stream|
|window_counts_zone_163.request_count|0|0|PASS|163/batch|
|window_counts_zone_163.request_count|0|0|PASS|163/stream|
|window_counts_zone_163.pickup_trip_count|0|0|PASS|163/batch|
|window_counts_zone_163.pickup_trip_count|0|0|PASS|163/stream|
|window_counts_zone_163.dropoff_request_count|1|1|PASS|163/batch|
|window_counts_zone_163.dropoff_request_count|1|1|PASS|163/stream|
|window_counts_zone_163.completed_trip_count|1|1|PASS|163/batch|
|window_counts_zone_163.completed_trip_count|1|1|PASS|163/stream|
|window_counts_zone_163.shared_trip_count|0|0|PASS|163/batch|
|window_counts_zone_163.shared_trip_count|0|0|PASS|163/stream|
|baseline_zone_161_all_days|35.0|35.0|PASS|actual.json|
|baseline_crossing_expected|True|True|PASS|actual.json|
|recommended_speed|1|None|METADATA|expected.json|
|workload|W1-Normal-Velocity-EdgeCases|None|METADATA|expected.json|