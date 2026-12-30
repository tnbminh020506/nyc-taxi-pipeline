# Benchmark Report — `tlc-20261228-153221-e96e70c6`

- **Overall Status:** **ERROR**
- **Elapsed:** `None` s | **Analyzed at:** `2026-12-28T16:21:59.859310+00:00`

## 1. SLO Checks
| Check | Result |
| :--- | :---: |
| `summary_exists` | **FAIL** |
| `e2e_exit_ok` | **FAIL** |
| `reconciliation_equal` | **FAIL** |
| `ground_truth_match` | **N/A** |
| `zero_restarts` | **N/A** |
| `zero_backlog` | **N/A** |
| `zero_http_5xx` | **PASS** |
| `api_p95_under_200ms` | **PASS** |
| `batch_time_stable` | **N/A** |
| `published_cutoffs` | **FAIL** |

## 2. Seven Scientific Dimensions
- **Performance:** API `p50/p95/p99` = `22.94 / 55.67 / 100.13 ms` (2652 calls); Batch avg = `Nones` ([])
- **Throughput (Spark rows/s):** `{'admission': 2.41, 'stream_s1': 4.16, 'stream_s2': 4.27}`
- **Scalability:** `0` windows published, first-vs-last Batch = `[]`
- **Stress:** Max Kafka lag = `{'admission': 0, 'stream_s1': 0, 'stream_s2': 0}`, HTTP 5xx = `0`
- **Resource:** `246` samples collected across `7` containers
- **Accuracy:** Reconciliation = `None`
- **Reliability:** Restarts = `0`, Final backlog = `{}`

## Assessment
- execution: **ERROR**
- input_integrity: **N/A**
- correctness: **N/A**
- performance: **PASS**
- reliability: **INCOMPLETE**
- consistency: **FAIL**

|Check|Expected|Actual|Status|Evidence|
|---|---|---|---|---|