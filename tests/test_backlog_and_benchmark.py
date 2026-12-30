import json
from contextlib import nullcontext
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from nyc_taxi_pipeline.pipeline.service import api
from nyc_taxi_pipeline.warehouse import connection, replay_state, stream_repository

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def score(tmp_path, monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    from scripts.run_benchmark import evaluate_run

    def evaluate(case, summary):
        (tmp_path / "summary.json").write_text(json.dumps(summary), encoding="utf-8")
        expected = ROOT / "data" / "fixtures" / case / "expected.json"
        return evaluate_run(tmp_path, expected_path=expected, exit_code=0)

    return evaluate


def test_dashboard_backlog_uses_dispatch_scope_and_pickup_replay(monkeypatch):
    store = SimpleNamespace(dsn="db", scope_id="scope-A")
    server = SimpleNamespace(dispatch_repository=SimpleNamespace(store=store))
    monkeypatch.setattr(connection, "transaction", lambda dsn: nullcontext())

    def rows(conn, sql, params):
        if "dispatch_state_outbox" in sql:
            assert sql.split(" WHERE ")[1] == "scope_id = %s"
            assert params == ("scope-A",)
            return [{"total": 7}]
        if "pickup_outbox" in sql:
            assert "replay_id = %s" in sql and "status <> 'acked'" in sql
            assert params == ("run-B",)
            return [{"total": 3}]
        return []

    monkeypatch.setattr(replay_state, "rows", rows)
    assert api._oltp_snapshot(server, "run-B")["backlog"] == {"state_outbox": 7, "pickups": 3}


@pytest.mark.parametrize("change", ["correct", "wrong", "missing", "empty"])
def test_required_global_counts(score, change):
    counts = dict(stream_request_count=400, stream_pickup_trip_count=400,
                  stream_dropoff_request_count=400, stream_completed_trip_count=400,
                  stream_shared_trip_count=0)
    if change == "wrong":
        counts["stream_request_count"] = 399
    elif change == "missing":
        del counts["stream_shared_trip_count"]
    elif change == "empty":
        counts.clear()
    report = score("case-04", {"last_window": {"reconciliation_status": "equal", "global": counts}})
    assert report["slo_checks"]["ground_truth_match"] is (None if change == "correct" else False)
    assert report["overall_status"] == ("INCOMPLETE" if change == "correct" else "FAIL")


@pytest.mark.parametrize("case,n", [("case-05", 6), ("case-06", 2), ("case-08", 4), ("case-09", 4)])
@pytest.mark.parametrize("change", ["complete", "one", "duplicate", "mismatch", "missing", "staging"])
def test_all_published_windows(score, case, n, change):
    batches = [dict(cutoff=f"t{i}", publication_status="published", reconciliation_status="equal")
               for i in range(n)]
    if change == "one":
        batches = batches[-1:]
    elif change == "duplicate":
        batches[0] = batches[-1].copy()
    elif change == "mismatch":
        batches[0]["reconciliation_status"] = "mismatch"
    elif change == "missing":
        del batches[0]["reconciliation_status"]
    elif change == "staging":
        batches[0]["publication_status"] = "staging"
    report = score(case, {"batches": batches, "last_window": {"reconciliation_status": "equal"}})
    assert report["slo_checks"]["ground_truth_match"] is (None if change == "complete" else False)
    assert report["overall_status"] == ("INCOMPLETE" if change == "complete" else "FAIL")


def test_summary_retains_earlier_mismatch(tmp_path, monkeypatch, score):
    from scripts import parallel_runtime as runtime

    ops = SimpleNamespace(dsn="db", replay_id="run", scope_id="scope")
    first = datetime(2025, 1, 20, 13, 15, tzinfo=timezone.utc)
    batches = [dict(cutoff=t, publication_status="published")
               for t in (first, first, first + runtime.WINDOW)]
    monkeypatch.setattr(runtime, "transaction", lambda dsn: nullcontext())
    monkeypatch.setattr(runtime, "rows", Mock(side_effect=[[], [], [], [{}], batches]))
    read = Mock(side_effect=[
        {"window_start": first - runtime.WINDOW, "reconciliation_status": "mismatch", "global": {}},
        {"window_start": first, "reconciliation_status": "equal", "global": {}},
    ])
    monkeypatch.setattr(stream_repository.StreamRepository, "read_reconciliation", read)
    runtime.write_summary(tmp_path, ops, ops, None, {}, 1)
    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert read.call_count == 2
    assert [b["reconciliation_status"] for b in summary["batches"]] == ["mismatch", "mismatch", "equal"]
    assert summary["last_window"]["reconciliation_status"] == "equal"
    assert score("case-06", summary)["overall_status"] == "FAIL"
