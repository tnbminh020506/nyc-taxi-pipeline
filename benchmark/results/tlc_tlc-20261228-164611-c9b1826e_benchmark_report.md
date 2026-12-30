# Benchmark Report — `tlc-20261228-164611-c9b1826e`

- **Overall Status:** **PASS**
- **Elapsed:** `632.503` s | **Analyzed at:** `2026-12-28T16:56:50.898608+00:00`

## 1. SLO Checks
| Check | Result |
| :--- | :---: |
| `summary_exists` | **PASS** |
| `e2e_exit_ok` | **PASS** |
| `reconciliation_equal` | **PASS** |
| `ground_truth_match` | **N/A** |
| `zero_restarts` | **PASS** |
| `zero_backlog` | **PASS** |
| `zero_http_5xx` | **PASS** |
| `api_p95_under_200ms` | **PASS** |
| `batch_time_stable` | **N/A** |
| `published_cutoffs` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `41.7 / 146.7 / 232.91 ms` (1435 calls); Batch avg = `60.53s` ([73.8, 47.27])
- **Throughput (Spark rows/s):** `{'admission': 6.88, 'stream_s1': 11.83, 'stream_s2': 12.06}`
- **Scalability:** `2` windows published, first-vs-last Batch = `[73.8, 47.27]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `53` samples collected across `7` containers
- **Accuracy:** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`


## Spike timing observation
- Waiting 5 wall seconds would open 0 additional spikes across 906 comparable buckets.
- Requests after the boundary: up to 2s = 489, 2–5s = 455, after 5s = 28.
- Buckets without a clock boundary = 0. Buckets already evaluated after the deadline = 0.

## Assessment
- execution: **PASS**
- input_integrity: **N/A**
- correctness: **N/A**
- performance: **PASS**
- reliability: **PASS**
- consistency: **PASS**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|