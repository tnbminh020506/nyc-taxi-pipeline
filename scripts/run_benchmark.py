"""Metrics and Docker execution shared by the CLI in benchmark/run.py."""
from __future__ import annotations

import json
import re
import math
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from benchmark.validation import evaluate as validate_fixture

FIXTURES_DIR = ROOT / "data" / "fixtures"
RUNS_DIR = ROOT / "output" / "runs"




def _percentile(sorted_vals: list[float], pct: float) -> float | None:
    if not sorted_vals:
        return None
    idx = max(0, min(len(sorted_vals) - 1, math.ceil(len(sorted_vals) * pct) - 1))
    return round(sorted_vals[idx], 2)


def parse_api_metrics(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "api.log"
    if not path.exists():
        return {"requests": 0, "p50_ms": None, "p95_ms": None, "p99_ms": None, "http_5xx": 0}
    latencies: list[float] = []
    http_5xx = 0
    with path.open(encoding="utf-8", errors="ignore") as f:
        for line in f:
            if "latency_ms=" in line:
                try:
                    latencies.append(float(line.rsplit("latency_ms=", 1)[1].split()[0]))
                except ValueError:
                    pass
            if re.search(r'(?:HTTP/[0-9.]+" |status=)5[0-9]{2}\b', line):
                http_5xx += 1
    latencies.sort()
    return {
        "requests": len(latencies),
        "p50_ms": _percentile(latencies, 0.50),
        "p95_ms": _percentile(latencies, 0.95),
        "p99_ms": _percentile(latencies, 0.99),
        "http_5xx": http_5xx,
    }


def parse_spark_metrics(run_dir: Path) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for name in ("admission", "stream_s1", "stream_s2", "q1"):
        path = run_dir / f"{name}.jsonl"
        if not path.exists():
            continue
        rows_total = 0
        durations: list[float] = []
        max_lag: int | None = None
        last_lag: int | None = None
        with path.open(encoding="utf-8", errors="ignore") as f:
            for line in f:
                if not line.endswith("\n"):
                    continue
                try:
                    batch = json.loads(line)
                except json.JSONDecodeError:
                    continue
                rows_total += int(batch.get("numInputRows", 0))
                dur = float(batch.get("durationMs", {}).get("triggerExecution", 0))
                durations.append(dur)
                for kafka in batch.get("kafka", ()):
                    if "maxOffsetsBehindLatest" in kafka:
                        val = int(kafka["maxOffsetsBehindLatest"])
                        last_lag = val
                        max_lag = val if max_lag is None else max(max_lag, val)
        total_ms = sum(durations)
        durations.sort()
        result[name] = {
            "batches": len(durations),
            "rows": rows_total,
            "throughput_rows_per_sec": round(rows_total * 1000.0 / total_ms, 2) if total_ms > 0 else 0.0,
            "avg_trigger_ms": round(total_ms / len(durations), 1) if durations else None,
            "p95_trigger_ms": _percentile(durations, 0.95),
            "max_trigger_ms": round(durations[-1], 1) if durations else None,
            "max_kafka_lag": max_lag,
            "last_kafka_lag": last_lag,
        }
    return result


def parse_resource_metrics(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "resources.jsonl"
    if not path.exists():
        return {"samples": 0, "services": {}}
    by_service: dict[str, list[dict[str, float]]] = {}
    total_samples = 0
    with path.open(encoding="utf-8", errors="ignore") as f:
        for line in f:
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            total_samples += 1
            for svc, stats in rec.get("services", {}).items():
                by_service.setdefault(svc, []).append(stats)
    summary: dict[str, Any] = {}
    for svc, pts in sorted(by_service.items()):
        mems = [p["mem_mb"] for p in pts if p.get("mem_mb") is not None]
        cpus = [p["cpu_pct"] for p in pts if p.get("cpu_pct") is not None]
        growth_pct = None
        if len(mems) >= 4:
            mid = len(mems) // 2
            first_avg = sum(mems[:mid]) / mid
            second_avg = sum(mems[mid:]) / (len(mems) - mid)
            if first_avg > 0:
                growth_pct = round((second_avg - first_avg) * 100.0 / first_avg, 1)
        summary[svc] = {
            "peak_mem_mb": round(max(mems), 1) if mems else None,
            "avg_cpu_pct": round(sum(cpus) / len(cpus), 1) if cpus else None,
            "rss_growth_pct": growth_pct,
        }
    return {"samples": total_samples, "services": summary}


def _parse_mem_mb(text: str) -> float | None:
    part = text.split("/", 1)[0].strip()
    for suffix, mult in (("GiB", 1024.0), ("MiB", 1.0), ("KiB", 1 / 1024.0), ("GB", 1000.0), ("MB", 1.0)):
        if part.endswith(suffix):
            try:
                return float(part[: -len(suffix)].strip()) * mult
            except ValueError:
                return None
    return None


def sample_docker_resources(out_path: Path, stop_event: threading.Event, interval: float = 10.0) -> None:
    """Background sampler recording Docker container CPU/RAM every `interval` seconds."""
    while not stop_event.is_set():
        try:
            proc = subprocess.run(
                ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}"],
                capture_output=True,
                text=True,
                timeout=8,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                services: dict[str, dict[str, float | None]] = {}
                for line in proc.stdout.strip().splitlines():
                    parts = line.split("\t")
                    if len(parts) != 3:
                        continue
                    name, cpu_s, mem_s = parts
                    try:
                        cpu = float(cpu_s.rstrip("%").strip())
                    except ValueError:
                        cpu = None
                    services[name] = {"cpu_pct": cpu, "mem_mb": _parse_mem_mb(mem_s)}
                with out_path.open("a", encoding="utf-8") as f:
                    f.write(json.dumps({"at": datetime.now(timezone.utc).isoformat(), "services": services}) + "\n")
        except Exception:
            pass
        stop_event.wait(interval)


def _compare_ground_truth(summary: dict[str, Any], expected_path: Path | None) -> tuple[bool | None, list[str]]:
    """Compare run summary against a fixture's expected.json (excluding Spike accuracy)."""
    if expected_path is None or not expected_path.exists():
        return None, []
    expected = json.loads(expected_path.read_text(encoding="utf-8"))
    mismatches: list[str] = []
    last_win = summary.get("last_window") or {}
    actual_reconcile = last_win.get("reconciliation_status")
    all_windows = expected.get("reconciliation_status_all_windows")
    exp_reconcile = expected.get("reconciliation_status") or all_windows
    if exp_reconcile and actual_reconcile != exp_reconcile:
        mismatches.append(f"reconciliation_status: actual={actual_reconcile!r} != expected={exp_reconcile!r}")

    if all_windows or "windows_count" in expected:
        cutoffs = set()
        for batch in summary.get("batches", []):
            if batch.get("publication_status") != "published":
                continue
            cutoff = batch.get("cutoff")
            if not cutoff:
                mismatches.append("published batch missing cutoff")
                continue
            cutoffs.add(cutoff)
            status = batch.get("reconciliation_status")
            if all_windows and status != all_windows:
                mismatches.append(f"{cutoff}: reconciliation_status={status!r} != expected={all_windows!r}")
        count = expected.get("windows_count")
        if count is not None and len(cutoffs) != count:
            mismatches.append(f"windows_count: actual={len(cutoffs)} != expected={count}")

    exp_global = expected.get("global_window_counts")
    act_global = last_win.get("global") or {}
    if exp_global:
        for metric, exp_val in exp_global.items():
            stream_key = f"stream_{metric}"
            if stream_key not in act_global:
                mismatches.append(f"missing {stream_key}: expected={exp_val}")
            elif act_global[stream_key] != exp_val:
                mismatches.append(f"{stream_key}: actual={act_global[stream_key]} != expected={exp_val}")

    exp_reasons = expected.get("quarantined_reasons_expected")
    if exp_reasons:
        act_reasons = {
            r.get("reason")
            for r in summary.get("admission", [])
            if r.get("decision") == "quarantined"
        }
        missing = [r for r in exp_reasons if r not in act_reasons]
        if missing:
            mismatches.append(f"missing quarantined reasons: {missing}")

    return (len(mismatches) == 0), mismatches


def evaluate_run(
    run_dir: Path,
    *,
    expected_path: Path | None = None,
    compare_path: Path | None = None,
    exit_code: int | None = None,
    output_dir: Path | None = None,
) -> dict[str, Any]:
    summary_path = run_dir / "summary.json"
    summary_exists = summary_path.exists()
    summary = json.loads(summary_path.read_text(encoding="utf-8")) if summary_exists else {}
    if exit_code is None:
        code_path = run_dir / "e2e_exit_code.txt"
        if code_path.exists():
            try:
                exit_code = int(code_path.read_text(encoding="utf-8").strip())
            except ValueError:
                exit_code = None
    api = parse_api_metrics(run_dir)
    spark = parse_spark_metrics(run_dir)
    resources = parse_resource_metrics(run_dir)

    batches = summary.get("batches", [])
    batch_secs = [round(float(b["seconds"]), 2) for b in batches
                  if b.get("publication_status") == "published" and b.get("seconds") is not None]
    restarts = sum(int(v) for v in (summary.get("restarts") or {}).values())
    backlog = summary.get("backlog") or {}
    backlog_total = sum(int(v) for v in backlog.values() if isinstance(v, (int, float)))
    last_win = summary.get("last_window") or {}
    reconcile_status = last_win.get("reconciliation_status")
    cfg_file = run_dir / "config.yaml"
    config = yaml.safe_load(cfg_file.read_text(encoding="utf8")) if cfg_file.exists() else {}
    fixture = config.get("replay", {}).get("fixture_path")
    if fixture:
        name = Path(fixture).name
        saved = run_dir / "inputs" / name / "expected.json"
        expected_path = saved if saved.parent.exists() else FIXTURES_DIR / name / "expected.json"
    slo = yaml.safe_load((ROOT / "benchmark/workloads.yaml").read_text(encoding="utf8"))["slo"]
    validation = dict(correctness="N/A", input_integrity="N/A", checks=[], inputs=[])
    gt_ok, gt_mismatches = _compare_ground_truth(summary, expected_path)
    if expected_path:
        validation = validate_fixture(run_dir, expected_path, config, skip_spike=slo["exclude_spike_accuracy"])
        if gt_ok is False:
            validation["correctness"] = "FAIL"
        gt_ok = {"PASS": True, "FAIL": False}.get(validation["correctness"])
        gt_mismatches += [c["field"] + ": " + c["status"] for c in validation["checks"]
                          if c["status"] in ("FAIL","UNSUPPORTED","INCOMPLETE")]
    published = [b for b in batches if b.get("publication_status") == "published"]
    if any(b.get("reconciliation_status") != "equal" for b in published):
        reconcile_status = "mismatch"

    # 7 Scientific Dimensions (excluding Spike accuracy per specification)
    checks = {
        "summary_exists": summary_exists,
        "e2e_exit_ok": (exit_code == 0) if exit_code is not None else None,
        "reconciliation_equal": reconcile_status == "equal" if reconcile_status is not None else (False if not summary_exists else None),
        "ground_truth_match": gt_ok,
        "zero_restarts": restarts == 0,
        "zero_backlog": backlog_total == 0,
        "zero_http_5xx": api["http_5xx"] == 0,
        "api_p95_under_200ms": None if api["p95_ms"] is None else api["p95_ms"] < slo["api_p95_ms_max"],
        "batch_time_stable": (
            None if len(batch_secs) < 3 or len(batch_secs) != len(published) else batch_secs[-1] <= batch_secs[0] * slo["batch_time_growth_ratio_max"]
        ),
    }
    def group(*keys):
        values = [checks[k] for k in keys]
        return "FAIL" if False in values else "INCOMPLETE" if None in values else "PASS"

    if "restarts" not in summary:
        checks["zero_restarts"] = None
    if not backlog:
        checks["zero_backlog"] = None
    if not api["requests"] and not api["http_5xx"]:
        checks["zero_http_5xx"] = None
    if expected_path:
        checks["fixture_inputs"] = {"PASS": True, "FAIL": False}.get(validation["input_integrity"])
    groups = dict(execution=group("summary_exists", "e2e_exit_ok"),
                  input_integrity=validation["input_integrity"],
                  correctness=validation["correctness"],
                  performance=group("api_p95_under_200ms", *(["batch_time_stable"] if len(published)>=3 else [])))
    if fixture and not api["requests"]:
        # Fixture dispatch simulators are disabled. There is no API load to measure.
        groups["performance"] = group("batch_time_stable") if len(published)>=3 else "N/A"
    if not fixture and config.get("datasets", {}).get("replay"):
        bounds = config["datasets"]["replay"]
        start, end = [datetime.fromisoformat(bounds[k]) for k in ("range_start", "range_end")]
        step = timedelta(minutes=15)
        start = datetime.fromtimestamp(math.ceil(start.timestamp()/900)*900, timezone.utc)
        wanted = {start + i * step for i in range(1, (end-start)//step + 1)}
        got = {datetime.fromisoformat(b["cutoff"]) for b in published if b.get("cutoff")}
        checks["published_cutoffs"] = got == wanted and len(published) == len(wanted)
    for name, keys in (("reliability", ("zero_restarts","zero_backlog","zero_http_5xx")),
                       ("consistency", ("reconciliation_equal","published_cutoffs"))):
        enabled = [k for k in keys if k in checks and slo.get(k, True)
                   and not (fixture and checks[k] is None and k == "zero_http_5xx")]
        groups[name] = group(*enabled) if enabled else "N/A"
    if not summary_exists or exit_code not in (0, None):
        groups["execution"] = "ERROR"
    overall = next((s for s in ("ERROR","FAIL","INCOMPLETE") if s in groups.values()), "PASS")

    report: dict[str, Any] = {
        "replay_id": summary.get("replay_id", run_dir.name),
        "analyzed_at": datetime.now(timezone.utc).isoformat(),
        "overall_status": overall,
        "groups": groups, "validation": validation, "slo": slo,
        "elapsed_seconds": summary.get("elapsed_seconds"),
        "dimensions": {
            "1_performance": {
                "api_latency_ms": {k: api[k] for k in ("p50_ms", "p95_ms", "p99_ms", "requests")},
                "spark_avg_trigger_ms": {k: v["avg_trigger_ms"] for k, v in spark.items()},
                "batch_seconds_per_window": batch_secs,
                "batch_avg_seconds": round(sum(batch_secs) / len(batch_secs), 2) if batch_secs else None,
            },
            "2_throughput": {
                "spark_rows_per_sec": {k: v["throughput_rows_per_sec"] for k, v in spark.items()},
                "spark_total_rows": {k: v["rows"] for k, v in spark.items()},
            },
            "3_scalability": {
                "windows_published": len(published),
                "first_vs_last_batch_sec": [batch_secs[0], batch_secs[-1]] if len(batch_secs) >= 2 else batch_secs,
                "batch_time_stable": checks["batch_time_stable"],
            },
            "4_stress": {
                "max_kafka_lag": {k: v["max_kafka_lag"] for k, v in spark.items()},
                "last_kafka_lag": {k: v["last_kafka_lag"] for k, v in spark.items()},
                "http_5xx": api["http_5xx"],
            },
            "5_resource": resources,
            "6_accuracy": {
                "reconciliation_status": reconcile_status,
                "ground_truth_match": gt_ok,
                "ground_truth_mismatches": gt_mismatches,
                "last_window_global": last_win.get("global"),
                "admission_breakdown": summary.get("admission", []),
                "expected_file": str(expected_path) if expected_path else None,
            },
            "7_reliability": {
                "worker_restarts": restarts,
                "final_backlog": backlog,
                "requests_summary": summary.get("requests", []),
                "trips_summary": summary.get("trips", []),
            },
        },
        "slo_checks": checks,
    }
    measurement_path = run_dir / "spike_measurement.json"
    if measurement_path.is_file():
        report["spike_measurement"] = json.loads(measurement_path.read_text(encoding="utf-8"))

    if compare_path and compare_path.exists():
        prev = json.loads(compare_path.read_text(encoding="utf-8"))
        prev_p95 = prev.get("dimensions", {}).get("1_performance", {}).get("api_latency_ms", {}).get("p95_ms")
        prev_batch = prev.get("dimensions", {}).get("1_performance", {}).get("batch_avg_seconds")
        report["delta_vs_baseline"] = {
            "baseline_replay_id": prev.get("replay_id"),
            "api_p95_delta_ms": round(api["p95_ms"] - prev_p95, 2) if (api["p95_ms"] is not None and prev_p95 is not None) else None,
            "batch_avg_delta_sec": round(report["dimensions"]["1_performance"]["batch_avg_seconds"] - prev_batch, 2)
            if (report["dimensions"]["1_performance"]["batch_avg_seconds"] is not None and prev_batch is not None)
            else None,
        }

    run_dir = output_dir or run_dir
    (run_dir / "validation.json").write_text(json.dumps(validation, indent=2), encoding="utf8")
    (run_dir / "benchmark_result.json").write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (run_dir / "benchmark_report.md").write_text(render_markdown(report), encoding="utf-8")
    return report


def render_markdown(report: dict[str, Any]) -> str:
    d = report["dimensions"]
    perf = d["1_performance"]
    tp = d["2_throughput"]
    stress = d["4_stress"]
    acc = d.get("6_accuracy") or d["6_accuracy_excl_spike"]
    rel = d["7_reliability"]
    lines = [
        f"# Benchmark Report — `{report['replay_id']}`",
        "",
        f"- **Overall Status:** **{report['overall_status']}**",
        f"- **Elapsed:** `{report['elapsed_seconds']}` s | **Analyzed at:** `{report['analyzed_at']}`",
        "",
        "## 1. SLO Checks",
        "| Check | Result |",
        "| :--- | :---: |",
    ]
    for k, v in report["slo_checks"].items():
        badge = "PASS" if v is True else ("N/A" if v is None else "FAIL")
        lines.append(f"| `{k}` | **{badge}** |")
    lines += [
        "",
        "## 2. Seven Scientific Dimensions",
        f"- **Performance:** API `p50/p95/p99` = `{perf['api_latency_ms']['p50_ms']} / {perf['api_latency_ms']['p95_ms']} / {perf['api_latency_ms']['p99_ms']} ms` ({perf['api_latency_ms']['requests']} calls); Batch avg = `{perf['batch_avg_seconds']}s` ({perf['batch_seconds_per_window']})",
        f"- **Throughput (Spark rows/s):** `{tp['spark_rows_per_sec']}`",
        f"- **Scalability:** `{d['3_scalability']['windows_published']}` windows published, first-vs-last Batch = `{d['3_scalability']['first_vs_last_batch_sec']}`",
        f"- **Stress:** Max Kafka lag = `{stress['max_kafka_lag']}`, HTTP 5xx = `{stress['http_5xx']}`",
        f"- **Resource:** `{d['5_resource']['samples']}` samples collected across `{len(d['5_resource']['services'])}` containers",
        f"- **Accuracy:** Reconciliation = `{acc['reconciliation_status']}`",
        f"- **Reliability:** Restarts = `{rel['worker_restarts']}`, Final backlog = `{rel['final_backlog']}`",
        "",
    ]
    if "coverage" in report["validation"]:
        coverage = report["validation"]["coverage"]
        lines.append(f"Ground truth coverage: {coverage['checked']}/{coverage['required']} ({coverage['percent']}%)")
    if measurement := report.get("spike_measurement"):
        decisions = measurement["decisions"]
        requests = measurement["requests"]
        lines += [
            "", "## Spike timing observation",
            f"- Waiting {measurement['grace_wall_seconds']} wall seconds would open "
            f"{decisions['changed_to_spike']} additional spikes across {decisions['compared']} comparable buckets.",
            f"- Requests after the boundary: up to 2s = {requests['within_2s']}, "
            f"2–5s = {requests['within_5s']}, after 5s = {requests['after_5s']}.",
            f"- Buckets without a clock boundary = {decisions['unknown_boundary']}. "
            f"Buckets already evaluated after the deadline = {decisions['evaluated_after_deadline']}.",
            "",
        ]
    lines += ["## Assessment", *[f"- {k}: **{v}**" for k,v in report["groups"].items()],
              "", "|Check|Expected|Actual|Status|Evidence|", "|---|---|---|---|---|"]
    detail = report["validation"]
    for c in detail["inputs"] + detail["checks"]:
        lines.append("|" + "|".join(str(c[k]).replace("|","&#124;") for k in
                     ("field","expected","actual","status","source")) + "|")
    return "\n".join(lines)


def run_docker_e2e(
    start_iso: str,
    duration_min: int,
    speed: float,
    *,
    fixture: str | None = None,
    extra_args: list[str] | None = None,
) -> Path | None:
    before = {p.name for p in RUNS_DIR.iterdir() if p.is_dir()} if RUNS_DIR.exists() else set()
    stop_event = threading.Event()
    temp_res = RUNS_DIR / f"_tmp_resources_{int(time.time())}.jsonl"
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    sampler = threading.Thread(target=sample_docker_resources, args=(temp_res, stop_event, 10.0), daemon=True)
    sampler.start()
    wall_seconds = duration_min * 60 / speed
    container = "taxi-benchmark-" + uuid4().hex[:12]
    cmd = [
        "docker", "compose", "run", "--rm", "--name", container, "e2e",
        "--start", start_iso,
        "--duration", str(wall_seconds),
        "--speed", str(speed),
        *(["--fixture", fixture] if fixture else []),
        *(extra_args or []),
    ]
    print(f"[benchmark] Running: {' '.join(cmd)}", flush=True)
    proc = None
    try:
        proc = subprocess.run(cmd, cwd=ROOT, check=False, timeout=wall_seconds + 1200)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        subprocess.run(["docker", "stop", container], cwd=ROOT, timeout=60, check=False)
        raise
    finally:
        stop_event.set()
        sampler.join(timeout=10)
    after = {p.name for p in RUNS_DIR.iterdir() if p.is_dir()} if RUNS_DIR.exists() else set()
    created = sorted(after - before)
    if not created:
        temp_res.unlink(missing_ok=True)
        return None
    if len(created) != 1:
        raise RuntimeError(f"Ambiguous run directories: {created}")
    run_dir = RUNS_DIR / created[0]
    if temp_res.exists():
        temp_res.replace(run_dir / "resources.jsonl")
    if proc is not None:
        (run_dir / "e2e_exit_code.txt").write_text(f"{proc.returncode}\n", encoding="utf-8")
        if proc.returncode != 0:
            print(f"[benchmark] e2e exited with non-zero code {proc.returncode}", file=sys.stderr)
    return run_dir


def main(argv=None):
    from benchmark.run import main as cli
    return cli(argv)


if __name__ == "__main__":
    raise SystemExit(main())
