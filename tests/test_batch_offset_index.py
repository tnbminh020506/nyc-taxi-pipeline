import sqlite3
from datetime import datetime, timezone
from types import SimpleNamespace

from nyc_taxi_pipeline.pipeline.batch import offset_index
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
