# Benchmark Report — `tlc-20261227-220701-b0150828`

- **Overall Status:** **PASS**
- **Elapsed:** `3724.658` s | **Analyzed at:** `2026-12-27T23:09:11.177106+00:00`

## 1. SLO Checks
| Check | Result |
| :--- | :---: |
| `summary_exists` | **PASS** |
| `e2e_exit_ok` | **PASS** |
| `reconciliation_equal` | **PASS** |
| `ground_truth_match` | **PASS** |
| `zero_restarts` | **PASS** |
| `zero_backlog` | **PASS** |
| `zero_http_5xx` | **PASS** |
| `api_p95_under_200ms` | **PASS** |
| `batch_time_stable` | **PASS** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `36.45s` ([46.2, 36.05, 32.73, 30.83])
- **Throughput (Spark rows/s):** `{'admission': 1.6, 'stream_s1': 2.56, 'stream_s2': 2.91}`
- **Scalability:** `4` windows published, first-vs-last Batch = `[46.2, 30.83]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `311` samples collected across `7` containers
- **Accuracy (excl. Spike):** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`
