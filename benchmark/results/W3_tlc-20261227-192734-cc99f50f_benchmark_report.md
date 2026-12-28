# Benchmark Report — `tlc-20261227-192734-cc99f50f`

- **Overall Status:** **PASS**
- **Elapsed:** `1037.135` s | **Analyzed at:** `2026-12-27T19:44:55.144755+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `41.32s` ([41.32])
- **Throughput (Spark rows/s):** `{'admission': 0.52, 'stream_s1': 0.69, 'stream_s2': 0.77}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[41.32]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `87` samples collected across `7` containers
- **Accuracy (excl. Spike):** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`
