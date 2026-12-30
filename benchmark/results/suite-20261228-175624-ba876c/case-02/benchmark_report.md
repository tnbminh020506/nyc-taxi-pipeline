# Benchmark Report — `tlc-20261228-111428-1a1bd2ed`

- **Overall Status:** **PASS**
- **Elapsed:** `1047.889` s | **Analyzed at:** `2026-12-28T11:32:01.108745+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `50.27s` ([50.27])
- **Throughput (Spark rows/s):** `{'admission': 0.53, 'stream_s1': 0.73, 'stream_s2': 0.87}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[50.27]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `87` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 37/37 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **N/A**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-02|case-02|PASS|fixture inputs|
|replay_id|tlc-20261228-111428-1a1bd2ed|tlc-20261228-111428-1a1bd2ed|PASS|fixture inputs|
|events.jsonl|210711c479e55da9f79885810df6d410b2648ffe2555a500d400d93921dc3b9c|210711c479e55da9f79885810df6d410b2648ffe2555a500d400d93921dc3b9c|PASS|fixture inputs|
|events.jsonl.acks|15|15|PASS|fixture inputs|
|history.json|8a450b8edb001c48557c1284deccc124590d426dc8bef19289930b362bf862ec|8a450b8edb001c48557c1284deccc124590d426dc8bef19289930b362bf862ec|PASS|fixture inputs|
|taxi_zone_lookup.csv|61f9a34380c63caf489a873064133945cbc36b80dd9456fdabab1b24ed713d06|61f9a34380c63caf489a873064133945cbc36b80dd9456fdabab1b24ed713d06|PASS|fixture inputs|
|late_after_final.jsonl|dc75606a2ffeaf2f538c12c7762f407540026af20bf58fa86e6eef54937ef655|dc75606a2ffeaf2f538c12c7762f407540026af20bf58fa86e6eef54937ef655|PASS|fixture inputs|
|late_after_final.jsonl.acks|1|1|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00']|['2025-01-20T08:00:00-05:00']|PASS|fixture inputs|
|alerts_from_s1.zone_230_spike.count|1|1|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.bucket_start|2025-01-20T08:03:15-05:00|2025-01-20T08:03:15-05:00|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.previous_count|0|0|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.reference_count|0|0.0|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.current_count|6|6|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.ratio|None|None|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.reason|increase_from_zero|increase_from_zero|PASS|S1 alerts|
|alerts_from_s1.zone_230_spike.opening_ewma|3.0|3.0|PASS|S1 alerts|
|case|case-02|case-02|PASS|actual.json|
|reconciliation_status|equal|equal|PASS|actual.json|
|window.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|window.end|2025-01-20T08:15:00-05:00|2025-01-20T08:15:00-05:00|PASS|actual.json|
|admission_decisions.accepted|13|13|PASS|actual.json|
|admission_decisions.duplicate_event_id|1|1|PASS|actual.json|
|admission_decisions.malformed_event|1|1|PASS|actual.json|
|admission_decisions.late_after_final|1|1|PASS|actual.json|
|window_counts_by_zone.161.request_count|2|2|PASS|161/batch|
|window_counts_by_zone.161.request_count|2|2|PASS|161/stream|
|window_counts_by_zone.161.pickup_trip_count|1|1|PASS|161/batch|
|window_counts_by_zone.161.pickup_trip_count|1|1|PASS|161/stream|
|window_counts_by_zone.161.dropoff_request_count|1|1|PASS|161/batch|
|window_counts_by_zone.161.dropoff_request_count|1|1|PASS|161/stream|
|window_counts_by_zone.161.completed_trip_count|1|1|PASS|161/batch|
|window_counts_by_zone.161.completed_trip_count|1|1|PASS|161/stream|
|window_counts_by_zone.161.shared_trip_count|1|1|PASS|161/batch|
|window_counts_by_zone.161.shared_trip_count|1|1|PASS|161/stream|
|window_counts_by_zone.230.request_count|7|7|PASS|230/batch|
|window_counts_by_zone.230.request_count|7|7|PASS|230/stream|
|window_counts_by_zone.230.pickup_trip_count|0|0|PASS|230/batch|
|window_counts_by_zone.230.pickup_trip_count|0|0|PASS|230/stream|
|window_counts_by_zone.230.dropoff_request_count|1|1|PASS|230/batch|
|window_counts_by_zone.230.dropoff_request_count|1|1|PASS|230/stream|
|window_counts_by_zone.230.completed_trip_count|1|1|PASS|230/batch|
|window_counts_by_zone.230.completed_trip_count|1|1|PASS|230/stream|
|window_counts_by_zone.230.shared_trip_count|0|0|PASS|230/batch|
|window_counts_by_zone.230.shared_trip_count|0|0|PASS|230/stream|
|window_counts_by_zone.236.request_count|0|0|PASS|236/batch|
|window_counts_by_zone.236.request_count|0|0|PASS|236/stream|
|window_counts_by_zone.236.pickup_trip_count|0|0|PASS|236/batch|
|window_counts_by_zone.236.pickup_trip_count|0|0|PASS|236/stream|
|window_counts_by_zone.236.dropoff_request_count|0|0|PASS|236/batch|
|window_counts_by_zone.236.dropoff_request_count|0|0|PASS|236/stream|
|window_counts_by_zone.236.completed_trip_count|0|0|PASS|236/batch|
|window_counts_by_zone.236.completed_trip_count|0|0|PASS|236/stream|
|window_counts_by_zone.236.shared_trip_count|0|0|PASS|236/batch|
|window_counts_by_zone.236.shared_trip_count|0|0|PASS|236/stream|
|global_counts.request_count|9|9|PASS|global/batch|
|global_counts.request_count|9|9|PASS|global/stream|
|global_counts.pickup_trip_count|1|1|PASS|global/batch|
|global_counts.pickup_trip_count|1|1|PASS|global/stream|
|global_counts.dropoff_request_count|2|2|PASS|global/batch|
|global_counts.dropoff_request_count|2|2|PASS|global/stream|
|global_counts.completed_trip_count|1|1|PASS|global/batch|
|global_counts.completed_trip_count|1|1|PASS|global/stream|
|global_counts.shared_trip_count|1|1|PASS|global/batch|
|global_counts.shared_trip_count|1|1|PASS|global/stream|
|wrong_member_dropoffs|['intruder']|['intruder']|PASS|actual.json|