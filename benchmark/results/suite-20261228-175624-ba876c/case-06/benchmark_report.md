# Benchmark Report — `tlc-20261228-133936-5faa9eb7`

- **Overall Status:** **PASS**
- **Elapsed:** `1940.587` s | **Analyzed at:** `2026-12-28T14:12:03.332872+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `43.1s` ([46.11, 40.09])
- **Throughput (Spark rows/s):** `{'admission': 22.87, 'stream_s1': 23.37, 'stream_s2': 30.42}`
- **Scalability:** `2` windows published, first-vs-last Batch = `[46.11, 40.09]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `163` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`

Ground truth coverage: 10/10 (100.0%)
## Assessment
- execution: **PASS**
- input_integrity: **PASS**
- correctness: **PASS**
- performance: **N/A**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|
|fixture|case-06|case-06|PASS|fixture inputs|
|replay_id|tlc-20261228-133936-5faa9eb7|tlc-20261228-133936-5faa9eb7|PASS|fixture inputs|
|events.jsonl|6f463d2dbabd42ca171d93855835d1e30c9e051c7609244eb6d56d3f37fee35c|6f463d2dbabd42ca171d93855835d1e30c9e051c7609244eb6d56d3f37fee35c|PASS|fixture inputs|
|events.jsonl.acks|601|601|PASS|fixture inputs|
|history.json|58e9312ea4f71894f9f223f430ffa7e4fcf726b9816f955929e01d1b4222865b|58e9312ea4f71894f9f223f430ffa7e4fcf726b9816f955929e01d1b4222865b|PASS|fixture inputs|
|taxi_zone_lookup.csv|f14a684da509f96f421c13a18ab3b58a0bb631926da4e5961d6498ff1159dda1|f14a684da509f96f421c13a18ab3b58a0bb631926da4e5961d6498ff1159dda1|PASS|fixture inputs|
|window_starts|['2025-01-20T08:00:00-05:00', '2025-01-20T08:15:00-05:00']|['2025-01-20T08:00:00-05:00', '2025-01-20T08:15:00-05:00']|PASS|fixture inputs|
|case|case-06|case-06|PASS|actual.json|
|total_events|601|601|PASS|actual.json|
|windows_count|2|2|PASS|actual.json|
|reconciliation_status_all_windows|equal|equal|PASS|windows[0]|
|reconciliation_status_all_windows|equal|equal|PASS|windows[1]|
|hot_zone_161_per_window.request_count|85|85|PASS|windows[0]/161/batch|
|hot_zone_161_per_window.request_count|85|85|PASS|windows[0]/161/stream|
|hot_zone_161_per_window.pickup_trip_count|85|85|PASS|windows[0]/161/batch|
|hot_zone_161_per_window.pickup_trip_count|85|85|PASS|windows[0]/161/stream|
|hot_zone_161_per_window.completed_trip_count|85|85|PASS|windows[0]/161/batch|
|hot_zone_161_per_window.completed_trip_count|85|85|PASS|windows[0]/161/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/162/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/162/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/162/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/162/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/162/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/162/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/163/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/163/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/163/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/163/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/163/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/163/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/164/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/164/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/164/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/164/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/164/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/164/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/165/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/165/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/165/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/165/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/165/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/165/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/166/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/166/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/166/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/166/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/166/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/166/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/167/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/167/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/167/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/167/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/167/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/167/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/168/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/168/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/168/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/168/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/168/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/168/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/169/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/169/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/169/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/169/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/169/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/169/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/170/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/170/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/170/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/170/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/170/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/170/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/171/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/171/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/171/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/171/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/171/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/171/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/172/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/172/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/172/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/172/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/172/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/172/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/173/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/173/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/173/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/173/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/173/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/173/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/174/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/174/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/174/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/174/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/174/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/174/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/175/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/175/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/175/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/175/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/175/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/175/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/176/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[0]/176/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/176/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[0]/176/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/176/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[0]/176/stream|
|hot_zone_161_per_window.request_count|85|85|PASS|windows[1]/161/batch|
|hot_zone_161_per_window.request_count|85|85|PASS|windows[1]/161/stream|
|hot_zone_161_per_window.pickup_trip_count|85|85|PASS|windows[1]/161/batch|
|hot_zone_161_per_window.pickup_trip_count|85|85|PASS|windows[1]/161/stream|
|hot_zone_161_per_window.completed_trip_count|85|85|PASS|windows[1]/161/batch|
|hot_zone_161_per_window.completed_trip_count|85|85|PASS|windows[1]/161/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/162/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/162/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/162/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/162/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/162/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/162/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/163/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/163/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/163/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/163/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/163/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/163/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/164/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/164/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/164/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/164/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/164/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/164/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/165/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/165/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/165/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/165/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/165/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/165/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/166/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/166/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/166/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/166/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/166/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/166/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/167/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/167/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/167/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/167/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/167/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/167/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/168/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/168/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/168/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/168/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/168/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/168/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/169/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/169/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/169/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/169/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/169/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/169/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/170/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/170/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/170/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/170/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/170/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/170/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/171/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/171/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/171/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/171/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/171/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/171/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/172/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/172/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/172/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/172/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/172/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/172/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/173/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/173/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/173/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/173/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/173/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/173/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/174/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/174/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/174/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/174/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/174/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/174/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/175/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/175/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/175/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/175/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/175/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/175/stream|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/176/batch|
|cold_zones_162_176_per_window_each.request_count|1|1|PASS|windows[1]/176/stream|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/176/batch|
|cold_zones_162_176_per_window_each.pickup_trip_count|1|1|PASS|windows[1]/176/stream|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/176/batch|
|cold_zones_162_176_per_window_each.completed_trip_count|1|1|PASS|windows[1]/176/stream|
|recommended_speed|1|None|METADATA|expected.json|
|workload|W5-Skewed-HotZone-85pct|None|METADATA|expected.json|