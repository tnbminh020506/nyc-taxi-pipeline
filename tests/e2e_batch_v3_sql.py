"""Check real PostgreSQL lease fencing, B3 and atomic versioned publication."""
from datetime import datetime, timedelta, timezone
from os import environ
from uuid import uuid4

from nyc_taxi_pipeline.pipeline.batch.corrections import _publish
from nyc_taxi_pipeline.warehouse.batch_daily_work import refresh_one
from nyc_taxi_pipeline.warehouse.batch_lease import BatchLease, LostBatchLease
from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, json_value, rows
from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository


def main():
    scope = f"v3-test-{uuid4().hex}"
    store = ReplayStateStore(environ["POSTGRES_OLAP_DSN"], scope, scope)
    store.role = "olap"
    store.initialize()
    end = datetime(2025, 3, 9, 7, 0, tzinfo=timezone.utc)
    start = end - timedelta(minutes=15)
    coverage = {"status": "confirmed", "range_start": start.isoformat(), "range_end": end.isoformat()}
    with transaction(store.dsn) as conn:
        execute(conn, "INSERT INTO batch_cutoff_work(scope_id,cutoff) VALUES (%s,%s)", (scope, end))
        execute(conn, """
            INSERT INTO mvp_cutoffs(scope_id,cutoff,snapshot_spec,snapshot_uri) VALUES(%s,%s,%s,%s)
        """, (scope, end, json_value({"input_snapshot_id": "original"}), "hdfs:///original.json"))

    old = BatchLease.claim(store.dsn, scope, end)
    assert old and BatchLease.claim(store.dsn, scope, end) is None
    with transaction(store.dsn) as conn:
        execute(conn, "UPDATE batch_cutoff_work SET lease_until=now()-interval '1 second' WHERE scope_id=%s", (scope,))
    lease = BatchLease.claim(store.dsn, scope, end)
    assert lease and lease.attempt == 2 and lease.renew()
    try:
        with transaction(store.dsn) as conn:
            old.fence(conn)
    except LostBatchLease:
        pass
    else:
        raise AssertionError("Expired attempt was allowed to publish")

    repository = PostgresBatchRepository(store, None, lease=lease)
    original = dict(input_snapshot_id="original", cutoff=end, snapshot_cutoff=end, archive_offset_ranges=[],
                    admission_policy_version="v1", coverage=coverage)
    repository.begin_batch_run(scope, "v1", original)
    repository.stage_baselines(scope, "v1", [])
    repository.stage_gradients(scope, "v1", [], [])
    repository.stage_daily_pickups(scope, "v1", [])
    lease.staged()
    counts = dict(request_count=0, pickup_trip_count=0, dropoff_request_count=0, completed_trip_count=0,
                  shared_trip_count=0)
    window = dict(zone_id=1, window_start=start, window_end=end, coverage="confirmed", is_final=True, **counts)
    repository.publish_batch_run(scope, "v1", dict.fromkeys(("B1", "B2", "B3"), "insufficient_data"),
                                 [window], global_counts=counts, defer_daily=True)
    assert refresh_one(store.dsn, scope, [1])
    with transaction(store.dsn) as conn:
        work = rows(conn, "SELECT status FROM batch_cutoff_work WHERE scope_id=%s", (scope,))[0]
        assert work["status"] == "published"
    _, daily = repository.latest_daily_pickups(scope, start.date())
    assert daily[0]["active_window_count"] == 0 and daily[0]["average_pickup_trips"] is None

    class VerifiedSnapshot:
        archive_offset_ranges = ()
        admission_policy_version = "v1"

    snapshot = VerifiedSnapshot()
    snapshot.coverage = coverage
    change = {**window, "pickup_trip_count": 13}
    totals = {**counts, "pickup_trip_count": 13}
    manifest = dict(cutoff=end.isoformat(), parent_version="v1")
    with store.locked("batch") as conn:
        _publish(conn, store, snapshot,
                 [(manifest, "corrected", "v2", [change], totals, "hdfs:///corrected.json")], "final", {})
    reconciliation = StreamRepository(store, repository).read_reconciliation(scope, start)
    assert reconciliation["batch_version"] == "v1"
    assert reconciliation["correction"]["global"]["delta_pickup_trip_count"] == 13
    assert reconciliation["correction"]["rows"][0]["current_pickup_trip_count"] == 13
    assert refresh_one(store.dsn, scope, [1])
    run, daily = repository.latest_daily_pickups(scope, start.date())
    assert run["batch_version"] == "v2"
    assert daily[0]["pickup_trip_sum"] == 13 and daily[0]["active_window_count"] == 1
    assert daily[0]["expected_window_count"] == 8
    print("PASS Batch V3 SQL: fencing, atomic correction, original reconciliation, and B3 zero to positive")


if __name__ == "__main__":
    main()
