"""Exercise the V2 independent S1/S2 Spark partition processors, Serving View 60m and cutoff against PostgreSQL."""
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.parallel_cutoff import freeze_projection, writers_ready
from nyc_taxi_pipeline.pipeline.stream import q1_worker as q1
from nyc_taxi_pipeline.warehouse.connection import read_sql, transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows


def main():
    config = load_config(Path("configs/parallel.example.yaml"))
    scope = "verify-" + uuid4().hex
    config["replay"] = {"scope_id": scope, "replay_id": scope}
    ops = ReplayStateStore.from_config(config)
    db = ReplayStateStore.from_config(config, role="olap")
    assert ops.dsn != db.dsn
    ops.initialize()
    db.initialize()
    with transaction(db.dsn) as conn:
        execute(conn, read_sql("q1.sql"))
    start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
    cutoff = start + timedelta(minutes=15)
    events = []

    def add(kind, minute, **fields):
        events.append(dict(
            scope_id=scope, replay_id=scope, event_type=kind, raw_topic="raw", raw_partition=0,
            raw_offset=len(events), event_time=(start + timedelta(minutes=minute)).isoformat(),
            pickup_zone_id=1, dropoff_zone_id=1, **fields,
        ))

    for r in "abcde":
        add("ride_requested", 0, request_id=r)
    for members in ("ab", "c", "d", "e"):
        for r in members:
            add("dropoff_completed", 2, trip_id=members, request_id=r)
    add("dropoff_completed", 2, trip_id="ab", request_id="outside")

    q1.process_s2_events(db, events)

    def outage(_):
        raise TimeoutError("alert broker offline")

    try:
        q1.process_s1_events(db, config, events, outage)
    except TimeoutError:
        pass

    for members in ("ab", "c", "d", "e"):
        add("pickup_completed", 1, trip_id=members, request_ids=list(members))
    q1.process_s2_events(db, events)

    with transaction(db.dsn) as conn:
        win = rows(conn, "SELECT * FROM stream_window_counts WHERE scope_id=%s AND zone_id=1", (scope,))[0]
        assert (win["pickup_trip_count"], win["dropoff_request_count"], win["completed_trip_count"], win["shared_trip_count"]) == (4, 5, 4, 1)
        assert rows(conn, "SELECT status FROM q1_dropoff WHERE scope_id=%s AND request_id='outside'", (scope,))[0]["status"] == "wrong_member"
        serving = rows(conn, "SELECT sum(pickup_trip_count) AS p FROM stream_serving_60m WHERE scope_id=%s", (scope,))[0]
        assert serving["p"] == 4

    for e in events:
        i = e["raw_offset"]
        ops.put("admission", [(("raw", 0, i), dict(topic="raw", partition=0, offset=i, decision="accepted", policy_version="v1"), None, None)])
    with transaction(ops.dsn) as conn:
        execute(conn, "UPDATE mvp_state SET archived=true WHERE scope_id=%s", (scope,))
    spans = [dict(topic="raw", partition=0, offset_start=0, offset_end=len(events))]
    assert not writers_ready(ops, db, spans, "v1")

    q1.process_s1_events(db, config, events, lambda _: None)
    assert writers_ready(ops, db, spans, "v1")

    with transaction(db.dsn) as conn:
        assert freeze_projection(conn, db, cutoff, dict(archive_offset_ranges=spans, input_snapshot_id="snap",
                                                        admission_policy_version="v1"), [1, 2])
        totals = rows(conn, "SELECT global_counts FROM q1_publication WHERE scope_id=%s", (scope,))[0]
        assert totals["global_counts"]["completed_trip_count"] == 4
        assert rows(conn, "SELECT count(*) n FROM q1_final_trip WHERE scope_id=%s", (scope,))[0]["n"] == 4
    from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
    from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository
    api = StreamRepository(db, PostgresBatchRepository(db, "history"))
    assert api.read_reconciliation(scope, start)["reconciliation_status"] == "pending"
    with transaction(db.dsn) as conn:
        execute(conn, """INSERT INTO batch_runs(scope_id,replay_id,batch_version,input_snapshot_id,cutoff,
            archive_offset_ranges,admission_policy_version,coverage,publication_status,b1_status,b2_status,b3_status)
            VALUES (%s,%s,'v','snap',%s,%s::jsonb,'v1','{"status":"confirmed"}','published','staged','staged','staged')""",
            (scope, scope, cutoff, json.dumps(spans)))
    mismatch = api.read_reconciliation(scope, start)
    assert mismatch["reconciliation_status"] == "mismatch"
    assert mismatch["global"]["reconciliation_status"] == "pending"
    assert {r["reconciliation_reason"] for r in mismatch["rows"]} == {"missing_batch_row"}
    print("PASS: V2 parallel S1/S2 (0 DB queue), Serving View 60m, S1 outage isolation, both writer receipts")


if __name__ == "__main__":
    main()
