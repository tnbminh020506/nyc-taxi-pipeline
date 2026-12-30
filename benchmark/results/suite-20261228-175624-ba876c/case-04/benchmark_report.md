# Benchmark Report — `tlc-20261228-114939-14d33f91`

- **Overall Status:** **PASS**
- **Elapsed:** `1038.362` s | **Analyzed at:** `2026-12-28T12:07:01.669141+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `46.69s` ([46.69])
- **Throughput (Spark rows/s):** `{'admission': 57.81, 'stream_s1': 74.25, 'stream_s2': 82.33}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[46.69]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `86` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 15/15 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **N/A**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-04|case-04|PASS|fixture inputs|
|replay_id|tlc-20261228-114939-14d33f91|tlc-20261228-114939-14d33f91|PASS|fixture inputs|
|events.jsonl|2e1dfedc0b2cd0dae9082e43cba5809b509a2dc4e416f232fb1126d9d1d3ad53|2e1dfedc0b2cd0dae9082e43cba5809b509a2dc4e416f232fb1126d9d1d3ad53|PASS|fixture inputs|
|events.jsonl.acks|1201|1201|PASS|fixture inputs|
|history.json|765eb4c3d8d3dfd55c7ecd655521b3e011ce416b1f2b8112caa0b33112837020|765eb4c3d8d3dfd55c7ecd655521b3e011ce416b1f2b8112caa0b33112837020|PASS|fixture inputs|
|taxi_zone_lookup.csv|1ce4107814388e6b61250bdd624a3828fb9e476b8f2c4bcf62c6fbd8f187211f|1ce4107814388e6b61250bdd624a3828fb9e476b8f2c4bcf62c6fbd8f187211f|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00']|['2025-01-20T08:00:00-05:00']|PASS|fixture inputs|
|case|case-04|case-04|PASS|actual.json|
|total_events|1201|1201|PASS|actual.json|
|reconciliation_status|equal|equal|PASS|actual.json|
|window.start|2025-01-20T08:00:00-05:00|2025-01-20T08:00:00-05:00|PASS|actual.json|
|window.end|2025-01-20T08:15:00-05:00|2025-01-20T08:15:00-05:00|PASS|actual.json|
|global_window_counts.request_count|400|400|PASS|global/batch|
|global_window_counts.request_count|400|400|PASS|global/stream|
|global_window_counts.pickup_trip_count|400|400|PASS|global/batch|
|global_window_counts.pickup_trip_count|400|400|PASS|global/stream|
|global_window_counts.dropoff_request_count|400|400|PASS|global/batch|
|global_window_counts.dropoff_request_count|400|400|PASS|global/stream|
|global_window_counts.completed_trip_count|400|400|PASS|global/batch|
|global_window_counts.completed_trip_count|400|400|PASS|global/stream|
|global_window_counts.shared_trip_count|0|0|PASS|global/batch|
|global_window_counts.shared_trip_count|0|0|PASS|global/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|161/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|161/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|161/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|161/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|161/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|161/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|161/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|161/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|161/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|161/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|162/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|162/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|162/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|162/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|162/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|162/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|162/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|162/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|162/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|162/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|163/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|163/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|163/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|163/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|163/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|163/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|163/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|163/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|163/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|163/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|164/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|164/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|164/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|164/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|164/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|164/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|164/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|164/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|164/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|164/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|165/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|165/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|165/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|165/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|165/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|165/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|165/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|165/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|165/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|165/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|166/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|166/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|166/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|166/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|166/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|166/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|166/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|166/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|166/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|166/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|167/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|167/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|167/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|167/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|167/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|167/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|167/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|167/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|167/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|167/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|168/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|168/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|168/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|168/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|168/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|168/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|168/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|168/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|168/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|168/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|169/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|169/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|169/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|169/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|169/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|169/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|169/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|169/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|169/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|169/stream|
|per_zone_counts_161_to_170.request_count|40|40|PASS|170/batch|
|per_zone_counts_161_to_170.request_count|40|40|PASS|170/stream|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|170/batch|
|per_zone_counts_161_to_170.pickup_trip_count|40|40|PASS|170/stream|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|170/batch|
|per_zone_counts_161_to_170.dropoff_request_count|40|40|PASS|170/stream|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|170/batch|
|per_zone_counts_161_to_170.completed_trip_count|40|40|PASS|170/stream|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|170/batch|
|per_zone_counts_161_to_170.shared_trip_count|0|0|PASS|170/stream|
|recommended_speed|1|None|METADATA|expected.json|
|workload|W2-High-Volume-1s-Bursts|None|METADATA|expected.json|