# Benchmark Report — `tlc-20261227-211710-52e2def2`

- **Overall Status:** **PASS**
- **Elapsed:** `1930.522` s | **Analyzed at:** `2026-12-27T21:49:25.179408+00:00`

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
- **Performance:** API `p50/p95/p99` = `None / None / None ms` (0 calls); Batch avg = `35.95s` ([42.11, 29.78])
- **Throughput (Spark rows/s):** `{'admission': 39.13, 'stream_s1': 42.53, 'stream_s2': 55.82}`
- **Scalability:** `2` windows published, first-vs-last Batch = `[42.11, 29.78]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `162` samples collected across `7` containers
- **Accuracy (excl. Spike):** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`
