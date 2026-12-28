# Benchmark Report — `tlc-20261228-061158-e49aab3a`

- **Overall Status:** **ERROR**
- **Elapsed:** `None` s | **Analyzed at:** `2026-12-28T06:15:10.110726+00:00`

## 1. SLO Checks
| Check | Result |
| :--- | :---: |
| `summary_exists` | **FAIL** |
| `e2e_exit_ok` | **FAIL** |
| `reconciliation_equal` | **FAIL** |
| `ground_truth_match` | **FAIL** |
| `zero_restarts` | **N/A** |
| `zero_backlog` | **N/A** |
| `zero_http_5xx` | **N/A** |
| `api_p95_under_200ms` | **N/A** |
| `batch_time_stable` | **N/A** |
| `fixture_inputs` | **N/A** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `Nones` ([])
- **Throughput (Spark rows/s):** `{'admission': 1.31, 'stream_s1': 1.25, 'stream_s2': 1.36}`
- **Scalability:** `0` windows published, first-vs-last Batch = `[]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `17` samples collected across `7` containers
- **Accuracy (excl. Spike):** Reconciliation = `None`
- **Reliability:** Restarts = `0`, Final backlog = `{}`

## Assessment
- execution: **ERROR**
- input_integrity: **INCOMPLETE**
- correctness: **FAIL**
- consistency: **FAIL**
- reliability: **INCOMPLETE**
- performance: **N/A**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|replay_id|tlc-20261228-061158-e49aab3a|None|INCOMPLETE|fixture inputs|
|events.jsonl|05580ebe739b62c76c41d85dd1778b9b71e69c83952ccf4bedd5d5184e813304|None|INCOMPLETE|fixture inputs|
|events.jsonl.acks|15|None|INCOMPLETE|fixture inputs|
|history.json|8a450b8edb001c48557c1284deccc124590d426dc8bef19289930b362bf862ec|None|INCOMPLETE|fixture inputs|
|taxi_zone_lookup.csv|61f9a34380c63caf489a873064133945cbc36b80dd9456fdabab1b24ed713d06|None|INCOMPLETE|fixture inputs|
|late_after_final.jsonl|dc75606a2ffeaf2f538c12c7762f407540026af20bf58fa86e6eef54937ef655|None|INCOMPLETE|fixture inputs|
|late_after_final.jsonl.acks|1|None|INCOMPLETE|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00']|None|INCOMPLETE|fixture inputs|
|case|case-02|None|INCOMPLETE|actual.json|
|reconciliation_status|equal|None|INCOMPLETE|actual.json|
|window.start|2025-01-20T08:00:00-05:00|None|INCOMPLETE|actual.json|
|window.end|2025-01-20T08:15:00-05:00|None|INCOMPLETE|actual.json|
|admission_decisions.accepted|13|None|INCOMPLETE|actual.json|
|admission_decisions.duplicate_event_id|1|None|INCOMPLETE|actual.json|
|admission_decisions.malformed_event|1|None|INCOMPLETE|actual.json|
|admission_decisions.late_after_final|1|None|INCOMPLETE|actual.json|
|window_counts_by_zone.161.request_count|2|None|INCOMPLETE|161/batch|
|window_counts_by_zone.161.request_count|2|None|INCOMPLETE|161/stream|
|window_counts_by_zone.161.pickup_trip_count|1|None|INCOMPLETE|161/batch|
|window_counts_by_zone.161.pickup_trip_count|1|None|INCOMPLETE|161/stream|
|window_counts_by_zone.161.dropoff_request_count|1|None|INCOMPLETE|161/batch|
|window_counts_by_zone.161.dropoff_request_count|1|None|INCOMPLETE|161/stream|
|window_counts_by_zone.161.completed_trip_count|1|None|INCOMPLETE|161/batch|
|window_counts_by_zone.161.completed_trip_count|1|None|INCOMPLETE|161/stream|
|window_counts_by_zone.161.shared_trip_count|1|None|INCOMPLETE|161/batch|
|window_counts_by_zone.161.shared_trip_count|1|None|INCOMPLETE|161/stream|
|window_counts_by_zone.230.request_count|7|None|INCOMPLETE|230/batch|
|window_counts_by_zone.230.request_count|7|None|INCOMPLETE|230/stream|
|window_counts_by_zone.230.pickup_trip_count|0|None|INCOMPLETE|230/batch|
|window_counts_by_zone.230.pickup_trip_count|0|None|INCOMPLETE|230/stream|
|window_counts_by_zone.230.dropoff_request_count|1|None|INCOMPLETE|230/batch|
|window_counts_by_zone.230.dropoff_request_count|1|None|INCOMPLETE|230/stream|
|window_counts_by_zone.230.completed_trip_count|1|None|INCOMPLETE|230/batch|
|window_counts_by_zone.230.completed_trip_count|1|None|INCOMPLETE|230/stream|
|window_counts_by_zone.230.shared_trip_count|0|None|INCOMPLETE|230/batch|
|window_counts_by_zone.230.shared_trip_count|0|None|INCOMPLETE|230/stream|
|window_counts_by_zone.236.request_count|0|None|INCOMPLETE|236/batch|
|window_counts_by_zone.236.request_count|0|None|INCOMPLETE|236/stream|
|window_counts_by_zone.236.pickup_trip_count|0|None|INCOMPLETE|236/batch|
|window_counts_by_zone.236.pickup_trip_count|0|None|INCOMPLETE|236/stream|
|window_counts_by_zone.236.dropoff_request_count|0|None|INCOMPLETE|236/batch|
|window_counts_by_zone.236.dropoff_request_count|0|None|INCOMPLETE|236/stream|
|window_counts_by_zone.236.completed_trip_count|0|None|INCOMPLETE|236/batch|
|window_counts_by_zone.236.completed_trip_count|0|None|INCOMPLETE|236/stream|
|window_counts_by_zone.236.shared_trip_count|0|None|INCOMPLETE|236/batch|
|window_counts_by_zone.236.shared_trip_count|0|None|INCOMPLETE|236/stream|
|global_counts.request_count|9|None|INCOMPLETE|global/batch|
|global_counts.request_count|9|None|INCOMPLETE|global/stream|
|global_counts.pickup_trip_count|1|None|INCOMPLETE|global/batch|
|global_counts.pickup_trip_count|1|None|INCOMPLETE|global/stream|
|global_counts.dropoff_request_count|2|None|INCOMPLETE|global/batch|
|global_counts.dropoff_request_count|2|None|INCOMPLETE|global/stream|
|global_counts.completed_trip_count|1|None|INCOMPLETE|global/batch|
|global_counts.completed_trip_count|1|None|INCOMPLETE|global/stream|
|global_counts.shared_trip_count|1|None|INCOMPLETE|global/batch|
|global_counts.shared_trip_count|1|None|INCOMPLETE|global/stream|
|wrong_member_dropoffs|['intruder']|None|INCOMPLETE|actual.json|
|alerts_from_s1.zone_230_spike.bucket_start|2025-01-20T08:03:15-05:00|None|SKIPPED|Spike 15s excluded|
|alerts_from_s1.zone_230_spike.current_count|6|None|SKIPPED|Spike 15s excluded|
|alerts_from_s1.zone_230_spike.previous_count|0|None|SKIPPED|Spike 15s excluded|
|alerts_from_s1.zone_230_spike.ratio|None|None|SKIPPED|Spike 15s excluded|
|alerts_from_s1.zone_230_spike.reason|increase_from_zero|None|SKIPPED|Spike 15s excluded|