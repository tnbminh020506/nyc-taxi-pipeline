"""Offline tests for the Level 1 sustained high-volume stress fixture (case-09 / W7)."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json

from benchmark import run
from benchmark.validation import grading, validate
from nyc_taxi_pipeline.pipeline.batch.window_summary import (
    COUNT_COLUMNS,
    WindowCountConfig,
    compute_window_counts_local,
)
from scripts.fixture_inputs import history_windows

FIXTURE = run.ROOT / "data" / "fixtures" / "case-09"
WINDOW_SECONDS = 900


def _load_fixture_events():
    lines = (FIXTURE / "events.jsonl").read_text(encoding="utf-8").splitlines()
    return [json.loads(line) for line in lines]


def _build_actual_from_local(events, expected):
    events_by_kind = defaultdict(list)
    for ev in events:
        events_by_kind[ev["event_type"]].append(ev)

    start = datetime.fromisoformat(expected["range"]["start"])
    start_utc = start.astimezone(timezone.utc)
    windows_count = expected["windows_count"]
    zones = list(range(161, 181))
    windows = []

    for i in range(windows_count):
        w_start = start + timedelta(seconds=i * WINDOW_SECONDS)
        cutoff_utc = start_utc + timedelta(seconds=(i + 1) * WINDOW_SECONDS)
        covered = [
            int((start_utc + timedelta(seconds=j * WINDOW_SECONDS)).timestamp())
            for j in range(i + 1)
        ]
        result = compute_window_counts_local(
            events_by_kind,
            covered,
            scope_id="case-09",
            replay_id="case-09",
            config=WindowCountConfig(
                scope_id="case-09",
                batch_version=f"test-w{i}",
                cutoff=cutoff_utc,
                range_start=start_utc,
                only_latest=True,
            ),
            zones=zones,
        )
        assert result.global_counts is not None
        global_entry = {
            f"{side}_{col}": int(result.global_counts[col])
            for side in ("batch", "stream")
            for col in COUNT_COLUMNS
        }
        rows = []
        for row in result.staged_rows:
            rows.append(
                {
                    "zone_id": row["zone_id"],
                    **{
                        f"{side}_{col}": int(row[col])
                        for side in ("batch", "stream")
                        for col in COUNT_COLUMNS
                    },
                }
            )
        windows.append(
            {
                "window_start": w_start.isoformat(),
                "reconciliation_status": "equal",
                "global": global_entry,
                "rows": rows,
            }
        )

    return {
        "case": "case-09",
        "total_events": len(events),
        "windows": windows,
    }


def test_check_coverage_passes_all_nine_fixtures():
    assert run.main(["--check-coverage"]) == 0


def test_case09_local_window_counts_match_expected_and_grade_pass():
    expected = run.read(FIXTURE / "expected.json")
    events = _load_fixture_events()
    actual = _build_actual_from_local(events, expected)

    checks = validate(expected, actual)
    assert grading(checks) == "PASS"
    assert not any(c["status"] in ("FAIL", "INCOMPLETE", "UNSUPPORTED") for c in checks)

    # Mutating a single count in w2 must fail grading.
    actual["windows"][2]["global"]["stream_request_count"] -= 1
    assert grading(validate(expected, actual)) == "FAIL"


def test_case09_sustained_pacing_and_shape_invariants():
    expected = run.read(FIXTURE / "expected.json")
    events = _load_fixture_events()
    assert len(events) == expected["total_events"]
    assert len(events) >= 20_000

    # Strictly non-decreasing event_at order for _publish_fixture_replay.
    timestamps = [datetime.fromisoformat(e["event_at"]) for e in events]
    assert all(timestamps[i] <= timestamps[i + 1] for i in range(len(timestamps) - 1))

    start = datetime.fromisoformat(expected["range"]["start"])
    windows_count = expected["windows_count"]
    counts_by_window = [0] * windows_count
    active_seconds = [set() for _ in range(windows_count)]
    start_epoch = int(start.timestamp())
    end_epoch = start_epoch + windows_count * WINDOW_SECONDS

    for ev, dt in zip(events, timestamps):
        ep = int(dt.timestamp())
        if start_epoch <= ep < end_epoch:
            idx = (ep - start_epoch) // WINDOW_SECONDS
            counts_by_window[idx] += 1
            active_seconds[idx].add(ep)

    for idx in range(windows_count):
        assert counts_by_window[idx] >= 5_000, (idx, counts_by_window[idx])
        assert len(active_seconds[idx]) >= 840, (idx, len(active_seconds[idx]))

    # Cross-window trips: w0 sends pickups whose dropoffs settle in w1; w3 receives from w2 and sends none out.
    gw = expected["global_by_window"]
    assert gw["w0"]["completed_trip_count"] < gw["w0"]["pickup_trip_count"]
    assert gw["w3"]["completed_trip_count"] > gw["w3"]["pickup_trip_count"]

    # Simultaneous multi-zone shared dropoff ties: sum of zone completed trips exceeds global completed trips.
    actual = _build_actual_from_local(events, expected)
    assert any(
        sum(r["batch_completed_trip_count"] for r in w["rows"])
        > w["global"]["batch_completed_trip_count"]
        for w in actual["windows"]
    )

    # History baseline covers all 4 slots (08:00..09:00) for all 20 zones.
    hist = history_windows(FIXTURE)
    assert len(hist) == windows_count
    for recs in hist.values():
        assert len({int(r["pulocationid"]) for r in recs}) == 20
