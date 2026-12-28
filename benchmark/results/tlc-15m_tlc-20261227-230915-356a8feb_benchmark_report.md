# Benchmark Report — `tlc-20261227-230915-356a8feb`

- **Overall Status:** **FAIL**
- **Elapsed:** `185.847` s | **Analyzed at:** `2026-12-27T23:12:26.307640+00:00`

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
- **Performance:** API `p50/p95/p99` = `126.26 / 228.96 / 268.16 ms` (563 calls); Batch avg = `45.66s` ([45.66])
- **Throughput (Spark rows/s):** `{'admission': 22.35, 'stream_s1': 33.58, 'stream_s2': 36.1}`
- **Scalability:** `1` windows published, first-vs-last Batch = `[45.66]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `16` samples collected across `7` containers
- **Accuracy (excl. Spike):** Reconciliation = `equal`
- **Reliability:** Restarts = `0`, Final backlog = `{'state_outbox': 0, 'pickups': 0}`
