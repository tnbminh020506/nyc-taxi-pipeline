"""Benchmark runner entry point inside benchmark/ folder."""
from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BENCH_DIR = Path(__file__).resolve().parent
RESULTS_DIR = BENCH_DIR / "results"
sys.path.insert(0, str(ROOT))

import yaml  # noqa: E402
from scripts import run_benchmark as RB  # noqa: E402


def _save_to_results(run_dir: Path, tag: str) -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    for fname in ("benchmark_result.json", "benchmark_report.md"):
        src = run_dir / fname
        if src.exists():
            shutil.copy2(src, RESULTS_DIR / f"{tag}_{fname}")


def main(argv: list[str] | None = None) -> int:
    cfg = yaml.safe_load((BENCH_DIR / "workloads.yaml").read_text(encoding="utf-8"))
    workloads = cfg["workloads"]

    parser = argparse.ArgumentParser(description="Run or analyze NYC Taxi V2 benchmarks.")
    parser.add_argument("--workload", choices=sorted(workloads), help="Workload ID from benchmark/workloads.yaml")
    parser.add_argument("--speed", type=float, help="Override replay speed (default from workloads.yaml)")
    parser.add_argument("--duration", type=int, help="Override duration in minutes")
    parser.add_argument("--analyze", type=Path, help="Analyze an existing run directory and copy report to benchmark/results/")
    parser.add_argument("--compare", type=Path, help="Optional baseline benchmark_result.json for delta comparison")
    args = parser.parse_args(argv)

    if args.analyze:
        report = RB.evaluate_run(args.analyze, compare_path=args.compare)
        _save_to_results(args.analyze, args.analyze.name)
        print(RB.render_markdown(report))
        print(f"Copied results to: {RESULTS_DIR}")
        return 0 if report["overall_status"] == "PASS" else 1

    if args.workload:
        w = workloads[args.workload]
        speed = args.speed if args.speed is not None else w["speed"]
        duration = args.duration if args.duration is not None else w["duration_minutes"]
        fixture = w.get("fixture")
        run_dir = RB.run_docker_e2e(w["start"], duration, speed, fixture=fixture)
        if run_dir is None:
            print("[benchmark] No new run directory detected.", file=sys.stderr)
            return 1
        expected = (ROOT / fixture / "expected.json") if fixture else None
        report = RB.evaluate_run(run_dir, expected_path=expected, compare_path=args.compare)
        _save_to_results(run_dir, f"{args.workload}_{run_dir.name}")
        print(RB.render_markdown(report))
        print(f"Copied results to: {RESULTS_DIR}")
        return 0 if report["overall_status"] == "PASS" else 1

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
