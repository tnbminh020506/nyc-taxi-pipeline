# Benchmark Report — `tlc-20261228-143000-22666e11`

- **Overall Status:** **PASS**
- **Elapsed:** `3730.206` s | **Analyzed at:** `2026-12-28T15:32:16.049871+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `45.62s` ([50.01, 43.25, 53.92, 35.29])
- **Throughput (Spark rows/s):** `{'admission': 1.07, 'stream_s1': 1.43, 'stream_s2': 1.55}`
- **Scalability:** `4` windows published, first-vs-last Batch = `[50.01, 35.29]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `312` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 12/12 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **PASS**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-08|case-08|PASS|fixture inputs|
|replay_id|tlc-20261228-143000-22666e11|tlc-20261228-143000-22666e11|PASS|fixture inputs|
|events.jsonl|4bd84a16e53e6bba8f0572c0f3c95e2be8b7a1615f50b27941a4797d48feffcb|4bd84a16e53e6bba8f0572c0f3c95e2be8b7a1615f50b27941a4797d48feffcb|PASS|fixture inputs|
|events.jsonl.acks|64|64|PASS|fixture inputs|
|history.json|a352c616a38007fdc433cd5d78100203da9906407fdce4b752add3928f853712|a352c616a38007fdc433cd5d78100203da9906407fdce4b752add3928f853712|PASS|fixture inputs|
|taxi_zone_lookup.csv|3bafbc391eb9806cbcb2c2779d2220d7dce66e301d5aa0174a5d18d1cee0ddc9|3bafbc391eb9806cbcb2c2779d2220d7dce66e301d5aa0174a5d18d1cee0ddc9|PASS|fixture inputs|
|window_starts|['2025-01-20T23:30:00-05:00', '2025-01-20T23:45:00-05:00', '2025-01-21T00:00:00-05:00', '2025-01-21T00:15:00-05:00']|['2025-01-20T23:30:00-05:00', '2025-01-20T23:45:00-05:00', '2025-01-21T00:00:00-05:00', '2025-01-21T00:15:00-05:00']|PASS|fixture inputs|
|case|case-08|case-08|PASS|actual.json|
|total_events|64|64|PASS|actual.json|
|windows_count|4|4|PASS|actual.json|
|reconciliation_status_all_windows|equal|equal|PASS|windows[0]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[1]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[2]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[3]|
|range.start|2025-01-20T23:30:00-05:00|2025-01-20T23:30:00-05:00|PASS|actual.json|
|range.end|2025-01-21T00:30:00-05:00|2025-01-21T00:30:00-05:00|PASS|actual.json|
|cross_midnight_trip.trip_id|t-cross-mid|t-cross-mid|PASS|actual.json|
|cross_midnight_trip.pickup_window|2025-01-20T23:45:00-05:00|2025-01-20T23:45:00-05:00|PASS|actual.json|
|cross_midnight_trip.completed_window|2025-01-21T00:00:00-05:00|2025-01-21T00:00:00-05:00|PASS|actual.json|
|cross_midnight_trip.completed_zone_id|162|162|PASS|actual.json|
|batch3_previous_day_expected.at_0000|skipped_midnight_run|skipped_midnight_run|PASS|Batch 3 quality|
|batch3_previous_day_expected.at_0015|included|included|PASS|Batch 3 quality|
|recommended_speed|1|None|METADATA|expected.json|
|workload|MultiDay-Midnight-Rollover|None|METADATA|expected.json|