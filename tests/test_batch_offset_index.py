import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace

from nyc_taxi_pipeline.pipeline.batch import offset_index, window_summary
from nyc_taxi_pipeline.pipeline.batch.offset_index import OffsetIndex, _SCHEMA, _source, difference


def test_range_difference_keeps_holes_and_coalesces_repeated_ranges():
    assert list(difference([(0, 15), (8, 20)], [(0, 4), (6, 9), (10, 22)])) == [(4, 6), (9, 10)]
    assert list(difference([(9, 10)], [(0, 4), (6, 9), (10, 22)])) == [(9, 10)]


def test_out_of_order_snapshot_reads_trip_history_without_future_offsets():
    with sqlite3.connect(":memory:") as conn:
        conn.executescript(_SCHEMA)
        conn.executemany("INSERT INTO event VALUES (?,?,?,?,?,?,?,?,?,?)", [
            ("f", "raw", 0, 0, "pickup_completed", 30, "pickup", "trip", "trip", "pickup"),
            ("f", "raw", 0, 1, "dropoff_completed", 960, "drop-one", "trip-a", "trip", "first drop"),
            ("f", "raw", 0, 2, "dropoff_completed", 1860, "drop-two", "trip-b", "trip", "future drop"),
            ("f", "raw", 1, 0, "dropoff_completed", 970, "drop-one", "trip-a", "trip", "duplicate"),
            ("f", "raw", 1, 1, "ride_requested", 120, "request", "request", None, "unrelated old request"),
        ])
        OffsetIndex._select_snapshot(conn, [("f", "raw", 0, 0, 2), ("f", "raw", 1, 0, 2)])
        assert {body for _, body in OffsetIndex._window(conn, 900, 1800)} == {"pickup", "first drop"}


def test_approved_late_source_is_scoped_to_the_corrected_manifest():
    with sqlite3.connect(":memory:") as conn:
        conn.executescript(_SCHEMA)
        conn.execute("INSERT INTO late VALUES (?,?,?,?,?,?,?,?,?,?)",
                     ("f", "raw", 1, 4, "ride_requested", 960, "late", "a", None, "late"))
        conn.execute("INSERT INTO late VALUES (?,?,?,?,?,?,?,?,?,?)",
                     ("f", "raw", 1, 5, "ride_requested", 961, "other", "b", None, "other"))
        OffsetIndex._select_snapshot(conn, [("f", "raw", 1, 4, 5)],
                                     approved=[("f", "raw", 1, 4), ("f", "raw", 1, 5)])
        assert list(OffsetIndex._window(conn, 900, 1800)) == [("ride_requested", "late")]


def test_correction_plan_approves_13_pickups_and_keeps_duplicate_and_wrong_member_evidence(tmp_path, monkeypatch):
    index = OffsetIndex(tmp_path, None)
    receipt = dict(kind="events", hdfs_path="hdfs://raw/segment", sha256="check",
                   topic="raw", partition=0, offset_start=0, offset_end=16)
    snapshot = SimpleNamespace(scope_id="scope", replay_id="replay", admission_policy_version="policy",
                               receipts=[receipt], archive_offset_ranges=[receipt],
                               cutoff=datetime.fromtimestamp(1800, timezone.utc))
    origin = _source(receipt)
    monkeypatch.setattr(offset_index.P, "ensure_business_timezone", lambda spark: None)
    with index._database(snapshot) as conn:
        conn.executescript(_SCHEMA)
        conn.execute("INSERT INTO spans VALUES (?,0,16)", (origin,))
        conn.execute("INSERT INTO event VALUES (?,?,?,?,?,?,?,?,?,?)", (
            origin, "raw", 0, 0, "pickup_completed", 100, "pickup", "existing", "existing",
            '{"picked_up_at":"1970-01-01T00:01:40+00:00","request_ids":["member"]}',
        ))
        pickups = [(origin, "raw", 0, pos, "pickup_completed", 950, f"eid{pos}", f"trip{pos}", f"trip{pos}", "{}")
                   for pos in range(1, 14)]
        conn.executemany("INSERT INTO late VALUES (?,?,?,?,?,?,?,?,?,?)", pickups + [
            (origin, "raw", 0, 14, "pickup_completed", 950, "pickup", "existing", "existing", "{}"),
            (origin, "raw", 0, 15, "dropoff_completed", 950, "drop", "wrong", "existing",
             '{"request_id":"not-a-member","completed_at":"1970-01-01T00:15:50+00:00"}'),
        ])
    approved, decisions, affected = index.correction_plan(None, snapshot, 0, 1800)
    assert len(approved) == 13
    assert {entry["offset"]: entry["reason"] for entry in decisions if entry["reason"] != "approved"} == {
        14: "duplicate", 15: "no_pickup_or_wrong_member",
    }
    assert affected == [900]


def test_local_window_counts_match_batch_semantics():
    start = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    cutoff = datetime(2025, 1, 20, 13, 15, tzinfo=timezone.utc)
    events = {
        "ride_requested": [
            dict(replay_id="r", request_id="a", requested_at="2025-01-20T13:01:00+00:00", pickup_zone_id=100),
            # Duplicate business key: earlier time / lower zone wins.
            dict(replay_id="r", request_id="a", requested_at="2025-01-20T13:02:00+00:00", pickup_zone_id=200),
            # Unlisted zone inside counted window -> extra row added.
            dict(replay_id="r", request_id="b", requested_at="2025-01-20T13:03:00+00:00", pickup_zone_id=300),
            # Outside window -> before_range (zone 400 must not emit a row in [13:00, 13:15)).
            dict(replay_id="r", request_id="old", requested_at="2025-01-20T12:55:00+00:00", pickup_zone_id=400),
        ],
        "pickup_completed": [
            # Shared trip picked up before window, completed simultaneously in zones 100 & 200.
            dict(replay_id="r", trip_id="t-shared", request_ids=["a", "b"], trip_mode="shared",
                 dropoff_ordered=False, picked_up_at="2025-01-20T12:50:00+00:00", pickup_zone_id=100),
            # Solo trip with trip_mode mismatch (declared shared but 1 member).
            dict(replay_id="r", trip_id="t-mismatch", request_ids=["c"], trip_mode="shared",
                 dropoff_ordered=False, picked_up_at="2025-01-20T13:04:00+00:00", pickup_zone_id=100),
            # Ordered dropoff trip where last member finishes earlier than first member.
            dict(replay_id="r", trip_id="t-ordered", request_ids=["m1", "m2"], trip_mode="shared",
                 dropoff_ordered=True, picked_up_at="2025-01-20T13:00:00+00:00", pickup_zone_id=100),
            # Trip whose pickup is >= 24h after dropoff (expired).
            dict(replay_id="r", trip_id="t-expired", request_ids=["e"], trip_mode="solo",
                 dropoff_ordered=False, picked_up_at="2025-01-21T13:10:00+00:00", pickup_zone_id=100),
        ],
        "dropoff_completed": [
            dict(replay_id="r", trip_id="t-shared", request_id="a",
                 completed_at="2025-01-20T13:05:00+00:00", dropoff_zone_id=100),
            dict(replay_id="r", trip_id="t-shared", request_id="b",
                 completed_at="2025-01-20T13:05:00+00:00", dropoff_zone_id=200),
            dict(replay_id="r", trip_id="t-ordered", request_id="m1",
                 completed_at="2025-01-20T13:10:00+00:00", dropoff_zone_id=100),
            dict(replay_id="r", trip_id="t-ordered", request_id="m2",
                 completed_at="2025-01-20T13:06:00+00:00", dropoff_zone_id=200),
            dict(replay_id="r", trip_id="t-expired", request_id="e",
                 completed_at="2025-01-20T13:05:00+00:00", dropoff_zone_id=100),
            dict(replay_id="r", trip_id="t-missing", request_id="x",
                 completed_at="2025-01-20T13:05:00+00:00", dropoff_zone_id=100),
            dict(replay_id="r", trip_id="t-mismatch", request_id="wrong",
                 completed_at="2025-01-20T13:05:00+00:00", dropoff_zone_id=100),
        ],
    }
    config = window_summary.WindowCountConfig("scope", "v1", cutoff, start, only_latest=True)
    result = window_summary.compute_window_counts_local(
        events, [int(start.timestamp())], scope_id="scope", replay_id="r", config=config, zones=[100, 200],
    )
    assert result.status == "succeeded"
    assert result.global_counts == {
        "request_count": 2,
        "pickup_trip_count": 2,
        "dropoff_request_count": 4,
        "completed_trip_count": 2,
        "shared_trip_count": 1,
    }
    by_zone = {r["zone_id"]: r for r in window_summary.staging_rows(result)}
    assert sorted(by_zone) == [100, 200, 300]
    assert (by_zone[100]["request_count"], by_zone[100]["pickup_trip_count"],
            by_zone[100]["dropoff_request_count"], by_zone[100]["completed_trip_count"],
            by_zone[100]["shared_trip_count"]) == (1, 2, 2, 1, 1)
    assert (by_zone[200]["request_count"], by_zone[200]["pickup_trip_count"],
            by_zone[200]["dropoff_request_count"], by_zone[200]["completed_trip_count"],
            by_zone[200]["shared_trip_count"]) == (0, 0, 2, 2, 0)
    assert by_zone[300]["request_count"] == 1 and by_zone[300]["window_start"] == start
    assert by_zone[100]["cutoff"] == cutoff and by_zone[100]["coverage"] == "confirmed"
    assert result.quality["dropoffs_without_pickup"] == 1
    assert result.quality["dropoffs_not_in_trip"] == 1
    assert result.quality["trip_mode_mismatches"] == 1
    assert result.quality["zones_not_listed"] == 2
    assert result.quality["events"]["request_count"]["before_range"] == 1


def test_local_window_counts_pending_coverage():
    start = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    cutoff = datetime(2025, 1, 20, 13, 15, tzinfo=timezone.utc)
    config = window_summary.WindowCountConfig("scope", "v1", cutoff, start, only_latest=True)
    result = window_summary.compute_window_counts_local(
        {"ride_requested": [dict(replay_id="r", request_id="a", requested_at="2025-01-20T13:01:00+00:00", pickup_zone_id=100)]},
        [], scope_id="scope", replay_id="r", config=config, zones=[100],
    )
    assert result.status == "insufficient_data"
    assert result.global_counts is None
    [row] = window_summary.staging_rows(result)
    assert row["coverage"] == "pending" and row["is_final"] is False
    assert all(row[col] is None for col in window_summary.COUNT_COLUMNS)


def test_read_window_events_loads_from_sqlite_without_spark(tmp_path):
    import json

    index = OffsetIndex(tmp_path, None)
    receipt = dict(kind="events", hdfs_path="hdfs://raw/segment", sha256="check",
                   topic="raw", partition=0, offset_start=0, offset_end=2)
    start = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    cutoff = datetime(2025, 1, 20, 13, 15, tzinfo=timezone.utc)
    snapshot = SimpleNamespace(
        scope_id="scope", replay_id="r", admission_policy_version="policy",
        input_snapshot_id="snap-1",
        coverage={"status": "confirmed", "range_start": start.isoformat(), "range_end": cutoff.isoformat()},
        receipts=[receipt], archive_offset_ranges=[receipt], cutoff=cutoff,
    )
    origin = _source(receipt)
    pickup_body = json.dumps(dict(replay_id="r", trip_id="t1", request_ids=["a"], trip_mode="solo",
                                  dropoff_ordered=False, picked_up_at="2025-01-20T12:55:00+00:00", pickup_zone_id=100))
    drop_body = json.dumps(dict(replay_id="r", trip_id="t1", request_id="a",
                                completed_at="2025-01-20T13:05:00+00:00", dropoff_zone_id=200))
    with index._database(snapshot) as conn:
        conn.executescript(_SCHEMA)
        conn.execute("INSERT INTO spans VALUES (?,0,2)", (origin,))
        conn.executemany("INSERT INTO event VALUES (?,?,?,?,?,?,?,?,?,?)", [
            (origin, "raw", 0, 0, "pickup_completed", int(datetime(2025, 1, 20, 12, 55, tzinfo=timezone.utc).timestamp()),
             "e1", "b1", "t1", pickup_body),
            (origin, "raw", 0, 1, "dropoff_completed", int(datetime(2025, 1, 20, 13, 5, tzinfo=timezone.utc).timestamp()),
             "e2", "b2", "t1", drop_body),
        ])
    loaded = index.read_window_events(None, snapshot, cutoff)
    assert loaded.quality["offsets_new"] == 0
    assert loaded.quality["events_selected"] == 2
    counts = window_summary.compute_window_counts_local(
        loaded.events, loaded.covered_window_epochs,
        scope_id=loaded.scope_id, replay_id=loaded.replay_id,
        config=window_summary.WindowCountConfig("scope", "v1", cutoff, start, only_latest=True),
        zones=[100, 200],
    )
    assert counts.global_counts["completed_trip_count"] == 1
    assert counts.global_counts["dropoff_request_count"] == 1
    assert counts.global_counts["pickup_trip_count"] == 0
