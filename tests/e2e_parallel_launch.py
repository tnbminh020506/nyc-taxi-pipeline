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
        if manual_stop:
            assert total is None and not ops.select("admission_final")
            assert sum(r["total"] for r in report["requests"]) == 5, report
            assert not report["restarts"], report
            print("PASS: Stop drained accepted requests without closing a partial window")
            return
        assert total==5,total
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
