"""Smoke-test the default supervisor, Replay and Batch publication at --until."""
import argparse
import json
import subprocess
import sys
import tempfile
import time
import requests
from pathlib import Path
from uuid import uuid4

import yaml
from e2e_replay import fixture_config,source_server
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.hdfs_store.manifest import publish_datasets
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore,rows


def test_clock_controls():
    from datetime import datetime, timedelta, timezone
    import pytest
    from nyc_taxi_pipeline.shared.clock import transition, _at
    wall = datetime.now(timezone.utc)
    start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
    state = dict(status="WARMING_UP", speed=60, simulation_at=start.isoformat())
    with pytest.raises(RuntimeError):
        transition(state, "start", wall)
    running = transition(dict(state, status="READY"), "start", wall)
    limit = start + timedelta(minutes=15)
    assert _at(dict(running, until=limit.isoformat()), wall + timedelta(minutes=2)) == limit
    paused = transition(running, "pause", wall + timedelta(seconds=2))
    later = wall + timedelta(minutes=1)
    assert _at(paused, later) == start + timedelta(minutes=2)
    resumed = transition(paused, "resume", later)
    changed = transition(resumed, "speed", later + timedelta(seconds=1), 2)
    stopped = transition(changed, "stop", later + timedelta(seconds=4))
    assert _at(stopped, later + timedelta(hours=1)) == start + timedelta(seconds=186)
    for speed in (0, -1, True, float("nan")):
        with pytest.raises(ValueError):
            transition(running, "speed", wall, speed)


def test_tlc_cli_creates_isolated_runs_after_ready(tmp_path, monkeypatch):
    from datetime import timedelta
    from scripts import run_mvp, parallel_runtime
    from nyc_taxi_pipeline.ingestion.config import dataset_ranges

    base = run_mvp.ROOT / "configs/parallel.example.yaml"
    monkeypatch.setattr(run_mvp, "ROOT", tmp_path)
    launches = []

    def capture(config, path, start, manifest, until, *, auto_start):
        assert auto_start and manifest is None and load_config(path) == config
        assert path.parent.name == config["replay"]["replay_id"] == config["replay"]["scope_id"]
        assert config["source"]["kind"] == "tlc_parquet"
        assert (start, until) == dataset_ranges(config)["replay"]
        launches.append(config)

    monkeypatch.setattr(parallel_runtime, "run", capture)
    args = ["--e2e", "--config", str(base)]
    run_mvp.main(args)
    run_mvp.main(args + ["--start", "2025-03-15T08:00:00-04:00", "--speed", "30", "--duration", "300"])
    default, other = launches
    assert default["clock"]["speed"] == 60
    assert dataset_ranges(default) == dataset_ranges(load_config(base))
    assert default["baseline_scope_id"] != other["baseline_scope_id"]
    assert other["q1"]["checkpoint"] is None
    assert default["archive"]["group_id"] != other["archive"]["group_id"]
    for key in ("topic", "accepted_topic", "state_topic", "alerts_topic"):
        assert default["kafka"][key] != other["kafka"][key]
    ranges = dataset_ranges(other)
    assert other["clock"]["speed"] == 30
    assert ranges["replay"][1] - ranges["replay"][0] == timedelta(hours=2, minutes=30)
    # 08:00 in New York lies on different sides of DST for history and replay.
    assert ranges["history"][0].isoformat() == "2025-03-01T13:00:00+00:00"
    assert ranges["replay"][0].isoformat() == "2025-03-15T12:00:00+00:00"
    assert other["source"]["source_version"] == "2025-03"


def test_tlc_cli_rejects_invalid_timing_before_launch():
    import pytest
    from scripts.run_mvp import main

    for args in (["--speed", "nan"], ["--duration", "-1"], ["--speed", "0"],
                 ["--start", "2025-03-15T08:00:00"], ["--until", "2025-03-15T09:00:00-04:00"]):
        with pytest.raises(SystemExit) as exc:
            main(["--e2e", *args])
        assert exc.value.code == 2


def test_only_whole_windows_are_published():
    from datetime import datetime, timedelta, timezone
    from scripts.parallel_runtime import coverage_start, floor_window

    start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
    assert coverage_start(start) == start
    assert coverage_start(start + timedelta(minutes=1)) == start + timedelta(minutes=15)
    assert floor_window(start + timedelta(minutes=44)) == start + timedelta(minutes=30)


def test_report_skips_partial_windows_and_uses_published_global_counts(monkeypatch, capsys):
    from datetime import datetime, timedelta, timezone
    from types import SimpleNamespace
    from scripts import run_report as report

    start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
    ends = list(report.cutoffs(start + timedelta(minutes=1), start + timedelta(minutes=44)))
    assert ends == [start + timedelta(minutes=30)]
    assert not list(report.cutoffs(start, start + timedelta(minutes=14)))
    assert len(list(report.cutoffs(start, start + timedelta(hours=2)))) == 8
    counts = {side + k: 0 for side in ("batch_", "stream_") for k in report.MINUTE_COUNTS}
    counts.update(batch_completed_trip_count=1, stream_completed_trip_count=1, reconciliation_status="equal")
    evidence = {"global": counts, "rows": [dict(counts, zone_id=z) for z in (161, 230)]}
    monkeypatch.setattr(report.StreamRepository, "read_reconciliation", lambda *_: evidence)
    store = SimpleNamespace(scope_id="demo")
    report.reconcile(store, ends, None)
    output = capsys.readouterr().out
    assert "1/1" in output and "2/2" not in output
    report.reconcile(store, ends, 161)
    assert "1/1" in capsys.readouterr().out
    report.reconcile(store, ends, 1)
    assert "pending" in capsys.readouterr().out

    # A missing zero row must remain visible even when the global counts agree.
    evidence["rows"].append({"zone_id": 265, "reconciliation_status": "mismatch",
                             "reconciliation_reason": "missing_stream_row"})
    report.reconcile(store, ends, None)
    output = " ".join(capsys.readouterr().out.split())
    assert "equal" in output and "265 mismatch missing_stream_row" in output

    # Opposing differences in two windows cannot cancel out the mismatch.
    def comparison(self, scope, lo):
        pair = dict(counts, batch_request_count=2, stream_request_count=1 if lo == start else 3,
                    reconciliation_status="mismatch")
        return {"global": pair, "rows": []}

    monkeypatch.setattr(report.StreamRepository, "read_reconciliation", comparison)
    report.reconcile(store, [start + report.WINDOW, start + 2 * report.WINDOW], None)
    total = capsys.readouterr().out.splitlines()[-1]
    assert "4/4" in total and "mismatch" in total


def test_report_shows_worker_peaks_separately_from_latest_samples(tmp_path, capsys):
    from scripts.run_report import worker_backlogs

    (tmp_path / "q2.log").write_text('INFO started\n{"at":1,"lag":17}\n{"at":2,"lag":0}\n{"at":3,"lag":')
    (tmp_path / "archive_events.log").write_text('{"kind":"events"}\n{"at":1,"archive_raw_backlog":9}\n')
    worker_backlogs(tmp_path)
    output = " ".join(capsys.readouterr().out.split())
    assert "q2 Kafka lag 17 0" in output
    assert "archive_events Chờ xử lý 9 9" in output


def main(manual_stop=False):
    config=load_config("configs/parallel.example.yaml")
    tag=uuid4().hex[:12]
    with tempfile.TemporaryDirectory() as folder,source_server() as server:
        root=Path(folder)
        fixture_config(config,server,root,tag)
        config.pop("_root",None)
        config["api"].update(host="127.0.0.1",port=8097)
        config["replay"].update(scope_id=tag,replay_id=tag)
        config["baseline_scope_id"]="history-"+tag
        config["clock"].update(speed=12)
        config["spark"].update(master="local[2]")
        config["spark"]["conf"].update({"spark.sql.shuffle.partitions":"2","spark.driver.memory":"512m"})
        config["kafka"].update(accepted_topic="accepted."+tag,state_topic="state."+tag,partitions=2)
        config["archive"]["group_id"]="archive."+tag
        path=root/"config.yaml"
        path.write_text(yaml.safe_dump(config),encoding="utf8")
        manifest=publish_datasets(load_config(path))["manifest_uri"]
        base = "http://127.0.0.1:8097/simulation/"
        with subprocess.Popen([sys.executable,"scripts/run_mvp.py","--config",str(path),"--manifest",manifest,
                               "--until","2025-01-20T08:15:00-05:00"]) as supervisor:
            try:
                deadline = time.monotonic() + 300
                info = {}
                while time.monotonic() < deadline and supervisor.poll() is None:
                    try:
                        info = requests.get(base+"status",timeout=3).json()
                    except requests.ConnectionError:
                        time.sleep(1)
                        continue
                    if info["status"] == "READY":
                        break
                    time.sleep(1)
                assert info.get("status") == "READY" and info["ready"] == info["workers"], info
                ops=ReplayStateStore.from_config(config)
                assert not ops.select("admission") and not ops.select("admission_final")
                assert requests.post(base+"start",timeout=5).ok
                assert requests.post(base+"start",timeout=5).status_code == 409
                paused = requests.post(base+"pause",timeout=5).json()
                assert requests.post(base+"speed",json={"speed":10},timeout=5).ok
                assert requests.get(base+"status",timeout=5).json()["now"] == paused["simulation_at"]
                assert requests.post(base+"resume",timeout=5).ok
                if manual_stop:
                    deadline = time.monotonic() + 60
                    while not ops.get("run","replay_done") and time.monotonic() < deadline:
                        time.sleep(0.2)
                    assert ops.get("run","replay_done")["request_count"] == 5
                    stopped = requests.post(base+"stop",timeout=5).json()
                    assert stopped["status"] == "STOPPING", stopped
                assert supervisor.wait(timeout=450) == 0
                assert ops.get("run","simulation")["status"] == "STOPPED"
                expected = stopped["simulation_at"] if manual_stop else "2025-01-20T13:15:00+00:00"
                assert ops.get("run","simulation")["simulation_at"] == expected
            finally:
                if supervisor.poll() is None:
                    supervisor.terminate()
        db=ReplayStateStore.from_config(config,role="olap")
        with transaction(db.dsn) as conn:
            total=rows(conn,"SELECT sum(request_count) AS n FROM batch_window_counts WHERE scope_id=%s",(tag,))[0]["n"]
        logs = Path("output/runs") / tag
        report = json.loads((logs / "summary.json").read_text())
        console = subprocess.check_output([sys.executable, "scripts/run_report.py", "--config", str(path),
                                           "--replay-id", tag], encoding="utf-8")
        assert tag in console and "STOPPED" in console, console
        if manual_stop:
            assert "pending" in console, console
            assert total is None and not ops.select("admission_final")
            assert sum(r["total"] for r in report["requests"]) == 5, report
            assert not report["restarts"], report
            print("PASS: Stop drained accepted requests without closing a partial window")
            return
        assert total==5,total
        assert "5/5" in console and "equal" in console, console
        assert report["last_window"]["global"]["reconciliation_status"] == "equal", report
        assert report["last_window"]["global"]["stream_request_count"] == 5
        assert any(r["status"] == "completed" for r in report["trips"]), report
        assert not report["restarts"], report
        for stream in ("admission", "q1"):
            batches = [json.loads(line) for line in (logs / (stream + ".jsonl")).read_text().splitlines()]
            assert sum(b["numInputRows"] for b in batches) >= 5, batches
        print("PASS: default supervisor published five replay requests and stopped after --until")


if __name__=="__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manual-stop", action="store_true")
    main(**vars(parser.parse_args()))
