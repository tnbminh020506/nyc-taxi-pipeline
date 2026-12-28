# Benchmark Report — `tlc-20261227-231230-60ea7b1d`

- **Overall Status:** **FAIL**
- **Elapsed:** `457.581` s | **Analyzed at:** `2026-12-27T23:20:13.923480+00:00`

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
| `api_p95_under_200ms` | **FAIL** |
| `batch_time_stable` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `131.64 / 244.88 / 310.06 ms` (5259 calls); Batch avg = `46.56s` ([69.71, 47.14, 46.03, 46.07, 35.14, 35.27])
- **Throughput (Spark rows/s):** `{'admission': 46.92, 'stream_s1': 63.68, 'stream_s2': 74.0}`
- **Scalability:** `6` windows published, first-vs-last Batch = `[69.71, 35.27]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `39` samples collected across `7` containers
- **Accuracy (excl. Spike):** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`
