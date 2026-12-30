"""Run individual workloads, durable suites or offline validation."""
import argparse
import csv
import json
import math
import platform
import shutil
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import yaml

BENCH = Path(__file__).resolve().parent
ROOT = BENCH.parent
RESULTS = BENCH / "results"
sys.path.insert(0, str(ROOT))

from benchmark.validation import validate
from scripts import run_benchmark as rb
from scripts.fixture_inputs import history_windows


def save(path, data):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf8")
    tmp.replace(path)


def read(path):
    return json.loads(path.read_text(encoding="utf8"))


def coverage(folder):
    history_windows(folder)
    for name in ["events.jsonl"] + (["late_after_final.jsonl"] if folder.name == "case-02" else []):
        if not (folder / name).stat().st_size:
            raise ValueError(f"Empty {folder / name}")
    expected = read(folder / "expected.json")
    if expected["case"] != folder.name:
        raise ValueError(f"Wrong fixture identity: {folder}")
    checks = validate(expected, {})
    result = {state: sorted({c["field"] for c in checks if c["status"] == state})
              for state in ("UNSUPPORTED","SKIPPED","METADATA","INCOMPLETE")}
    result["MAPPED"] = result.pop("INCOMPLETE")
    return result


def environment():
    result = {"python": platform.python_version(), "platform": platform.platform()}
    for key, cmd in [("commit", ["git","rev-parse","HEAD"]), ("docker", ["docker","--version"]),
                     ("engine", ["docker","info","--format","{{.NCPU}} CPUs {{.MemTotal}} bytes"])]:
        try:
            result[key] = subprocess.check_output(cmd, cwd=ROOT, text=True, timeout=10,
                                                   stderr=subprocess.DEVNULL).strip()
        except (OSError, subprocess.SubprocessError):
            result[key] = None
    return result


def execute(job, dest, compare):
    if job.get("fixture"):
        folder = ROOT/job["fixture"]
        coverage(folder)
        if not (folder/"expected.json").is_file():
            raise ValueError("Missing expected.json")
    run = rb.run_docker_e2e(job["start"], job["duration_minutes"], job["speed"], fixture=job.get("fixture"))
    if not run:
        raise RuntimeError("E2E created no run")
    dest.mkdir(parents=True, exist_ok=True)
    save(dest / "run_reference.json", {"directory": str(run.relative_to(ROOT))})
    report = rb.evaluate_run(run, compare_path=compare)
    if job.get("fixture") and report["groups"]["correctness"] == "N/A":
        raise RuntimeError("Missing fixture configuration in E2E output")
    for name in ("config.yaml","actual.json","validation.json","benchmark_result.json",
                 "benchmark_report.md","serving.jsonl","fixture-manifest.json"):
        if (run/name).exists():
            shutil.copy2(run/name, dest/name)
    if job.get("fixture"):
        snapshot = run/"inputs"/Path(job["fixture"]).name/"expected.json"
        if snapshot.exists():
            shutil.copy2(snapshot, dest/"expected.json")
    save(dest/"metrics.json", report["dimensions"])
    save(dest/"coverage.json", report["validation"].get("coverage", {}))
    return report


def summarize(directory, state):
    save(directory/"suite_summary.json", state)
    columns = ["name","status","execution","input_integrity","correctness","consistency",
               "performance","reliability","coverage","replay_id","error"]
    lines = ["# Benchmark " + directory.name, "", "|"+"|".join(columns)+"|", "|"+"---|"*len(columns)]
    with (directory/"suite_summary.csv").open("w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        for name in state["jobs"]:
            row = dict(name=name, **state["results"].get(name, {"status":"PENDING"}))
            writer.writerow(row)
            lines.append("|"+"|".join(str(row.get(k,"")).replace("|","/").replace("\n"," ") for k in columns)+"|")
    (directory/"suite_report.md").write_text("\n".join(lines)+"\n", encoding="utf8")


def suite(args, jobs):
    if args.resume:
        if Path(args.resume).name != args.resume or not args.resume.startswith("suite-"):
            raise ValueError("Expected a suite ID")
        directory = RESULTS / args.resume
        state = read(directory/"suite_summary.json")
    else:
        if args.failed_only:
            previous = sorted(RESULTS.glob("suite-*/suite_summary.json"), key=lambda p:p.stat().st_mtime, reverse=True)
            old = next((s for p in previous if (s:=read(p))["suite"] == args.suite), None)
            if not old:
                raise ValueError("No earlier suite of this type")
            jobs = {n:j for n,j in old["jobs"].items() if old["results"].get(n,{}).get("status")
                    in ("ERROR","FAIL","INCOMPLETE")}
            if not jobs:
                print("No failed workloads")
                return 0
        directory = RESULTS / (datetime.now().strftime("suite-%Y%m%d-%H%M%S-")+uuid4().hex[:6])
        directory.mkdir(parents=True)
        state = dict(suite=args.suite, jobs=jobs, results={})
        save(directory/"environment.json", environment())
        save(directory/"coverage.json", {n:coverage(ROOT/j["fixture"]) for n,j in jobs.items() if j.get("fixture")})
    print(directory, flush=True)
    summarize(directory,state)
    for name, job in state["jobs"].items():
        if name in state["results"]:
            continue
        print(f"Starting {name}", flush=True)
        try:
            report = execute(job, directory/name, args.compare)
            ratio = report.get("validation",{}).get("coverage",{}).get("percent")
            outcome = dict(status=report["overall_status"], replay_id=report["replay_id"],
                           coverage="N/A" if ratio is None else f"{ratio}%", **report["groups"])
        except Exception as exc:
            outcome = dict(status="ERROR", error=str(exc))
        state["results"][name] = outcome
        summarize(directory,state)
        print(name, outcome, flush=True)
    return int(any(r["status"] != "PASS" for r in state["results"].values()))


def main(argv=None):
    workloads = yaml.safe_load((BENCH/"workloads.yaml").read_text(encoding="utf8"))["workloads"]
    fixtures = dict(sorted((Path(w["fixture"]).name, w) for w in workloads.values() if w.get("fixture")))
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--workload", choices=workloads)
    mode.add_argument("--case", help="01..09 or data/fixtures/case-XX")
    mode.add_argument("--suite", choices=["fixtures","overnight"])
    mode.add_argument("--analyze", type=Path)
    mode.add_argument("--resume")
    mode.add_argument("--check-coverage", action="store_true")
    mode.add_argument("--tlc", action="store_true")
    parser.add_argument("--failed-only", action="store_true")
    parser.add_argument("--compare", type=Path)
    parser.add_argument("--duration", type=int, help="Simulation minutes")
    parser.add_argument("--tlc-duration", type=int, default=300)
    parser.add_argument("--speed", type=float)
    parser.add_argument("--start", help="ISO timestamp for --tlc")
    args = parser.parse_args(argv)
    if args.failed_only and not args.suite:
        parser.error("--failed-only requires --suite")
    if args.compare and not args.compare.is_file():
        parser.error("Missing comparison JSON")
    if args.speed is not None and (not math.isfinite(args.speed) or args.speed <= 0):
        parser.error("Speed must be positive and finite")
    if args.duration is not None and (args.duration <= 0 or args.suite):
        parser.error("--duration applies to a single positive-length run")
    if args.tlc_duration <= 0:
        parser.error("--tlc-duration must be positive")
    if args.start and not args.tlc:
        parser.error("--start requires --tlc")
    if args.check_coverage:
        unsupported = set()
        for n,j in fixtures.items():
            c = coverage(ROOT/j["fixture"])
            unsupported.update(c["UNSUPPORTED"])
            print(n, "mapped",len(c["MAPPED"]), "skipped",len(c["SKIPPED"]), "unsupported", c["UNSUPPORTED"])
        return int(bool(unsupported) or len(fixtures)!=9)
    if args.suite or args.resume:
        jobs = {n:dict(w,speed=args.speed or w["speed"]) for n,w in fixtures.items()}
        if args.suite == "overnight":
            jobs["tlc-soak"] = dict(workloads["tlc-90m"], duration_minutes=args.tlc_duration, speed=args.speed or 1)
        return suite(args,jobs)
    RESULTS.mkdir(parents=True, exist_ok=True)
    if args.analyze:
        if not (args.analyze/"summary.json").is_file():
            parser.error("Missing summary.json")
        dest = RESULTS / ("analysis-"+args.analyze.name+"-"+uuid4().hex[:6])
        dest.mkdir()
        report = rb.evaluate_run(args.analyze, compare_path=args.compare, output_dir=dest)
    else:
        if args.case:
            num = Path(args.case).name.removeprefix("case-").zfill(2)
            label = "case-"+num
            if label not in fixtures:
                parser.error("Unknown case")
            job = dict(fixtures[label])
        elif args.tlc:
            label = "tlc"
            job = dict(workloads["tlc-90m"], speed=1)
            if args.start:
                job["start"] = args.start
        else:
            label = args.workload
            job = dict(workloads[label])
        job.update(speed=args.speed or job["speed"], duration_minutes=args.duration or job["duration_minutes"])
        dest = RESULTS / (label+"-"+datetime.now().strftime("%Y%m%d-%H%M%S")+"-"+uuid4().hex[:6])
        report = execute(job,dest,args.compare)
        for name in ("benchmark_result.json","benchmark_report.md"):
            shutil.copy2(dest/name, RESULTS/f"{label}_{report['replay_id']}_{name}")
    print(rb.render_markdown(report))
    print("Results:", dest)
    return int(report["overall_status"] != "PASS")


if __name__ == "__main__":
    raise SystemExit(main())
