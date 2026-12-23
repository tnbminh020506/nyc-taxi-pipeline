"""Unit & Integration tests cho Data Warehouse v2 (Bước 3.1–3.3 | Bảo).

- Nhóm 1 (luôn chạy không cần DB): kiểm tra hợp đồng DDL, đủ 16 file SQL, parse CSV/GeoJSON/CRS,
  kiểm tra Protocol khớp với Chính (PickupRepository/DropoffRepository) và kiểm tra validate tham số.
- Nhóm 2 (tự động chạy khi có biến môi trường POSTGRES_DSN kết nối được PostgreSQL/PostGIS):
  chạy end-to-end thật trên DB: init_schema, 3 Batch + publish barrier, dual-writer S1/S2,
  minute counts chống version cũ, PostGIS ST_DWithin 500m, commit_dispatch + outbox gate + complete_request,
  retention HDFS guard và đối soát 5/4/5/4/1.
"""
from __future__ import annotations

import json
import os
import sys
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = REPO_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from nyc_taxi_pipeline.warehouse import (  # noqa: E402
    ScheduleRepository,
    acknowledge_dropoff,
    acknowledge_pickup,
    begin_batch_run,
    claim_dropoff,
    claim_pickup,
    cleanup_operational_data,
    commit_dispatch,
    complete_request,
    connect_postgres,
    expire_requests,
    extend_request,
    finalize_stream_window,
    find_candidates,
    init_schema,
    load_zone_lookup,
    parse_iso_timestamp,
    parse_zone_boundaries_geojson,
    parse_zone_lookup_rows,
    publish_batch_run,
    read_baseline_pair,
    read_latest_trend,
    read_rolling_60m_pickups,
    read_sql,
    record_archive_receipt,
    register_ride_request,
    reject_pair,
    reserve_pair,
    stage_baselines,
    stage_daily_pickups,
    stage_gradients,
    start_solo,
    upsert_minute_total,
    upsert_stream_lifecycle_totals,
    upsert_stream_request_total,
)

EXPECTED_SQL_FILES = [
    "schema.sql",
    "load/zone_lookup.sql",
    "load/baseline.sql",
    "load/gradients.sql",
    "load/daily_pickups.sql",
    "load/batch_windows.sql",
    "load/demand_windows.sql",
    "load/minute_counts.sql",
    "operations/matching.sql",
    "operations/lifecycle.sql",
    "operations/retention.sql",
    "queries/compare_pickup_demand.sql",
    "queries/demand_trends.sql",
    "queries/traffic_dashboard.sql",
    "queries/ride_lifecycle.sql",
    "queries/reconcile_views.sql",
]

EXPECTED_TABLES = [
    "taxi_zones",
    "batch_runs",
    "batch_window_counts",
    "stream_window_counts",
    "stream_minute_counts",
    "historical_baseline",
    "demand_gradients",
    "daily_pickup_averages",
    "ride_requests",
    "match_proposals",
    "rejected_pairs",
    "trips",
    "trip_requests",
    "pickup_outbox",
    "scheduled_events",
    "dedup_ledger",
    "transition_journal",
    "archive_receipts",
]


def _can_connect_postgres() -> bool:
    dsn = os.environ.get("POSTGRES_DSN", "").strip()
    if not dsn:
        return False
    try:
        conn = connect_postgres(dsn)
        conn.close()
        return True
    except Exception:
        return False


class TestWarehouseContractsOffline(unittest.TestCase):
    """Kiểm thử hợp đồng offline (không phụ thuộc kết nối DB)."""

    def test_all_16_sql_files_exist_and_non_todo(self) -> None:
        for rel in EXPECTED_SQL_FILES:
            content = read_sql(rel)
            self.assertNotIn("-- TODO:", content, f"File SQL chưa được triển khai: {rel}")
            self.assertGreater(len(content.strip()), 100, f"File SQL quá ngắn: {rel}")

    def test_schema_defines_postgis_and_all_18_tables(self) -> None:
        ddl = read_sql("schema.sql")
        self.assertIn("CREATE EXTENSION IF NOT EXISTS postgis", ddl)
        for tbl in EXPECTED_TABLES:
            self.assertIn(f"CREATE TABLE IF NOT EXISTS {tbl}", ddl, f"Thiếu bảng {tbl} trong schema.sql")

    def test_parse_iso_timestamp_requires_timezone(self) -> None:
        dt = parse_iso_timestamp("2025-01-20T08:00:00Z")
        self.assertIsNotNone(dt.tzinfo)
        with self.assertRaises(ValueError):
            parse_iso_timestamp("2025-01-20T08:00:00")

    def test_zone_lookup_and_geojson_validation(self) -> None:
        valid, errs = parse_zone_lookup_rows(
            [
                {"LocationID": "161", "Zone": "Midtown Center", "Borough": "Manhattan", "service_zone": "Yellow Zone"},
                {"LocationID": "0", "Zone": "Invalid", "Borough": "Manhattan"},
                {"LocationID": "264", "Zone": "N/A", "Borough": "Unknown"},
                {"LocationID": "265", "Zone": "Outside of NYC", "Borough": "N/A"},
                {"LocationID": "266", "Zone": "", "Borough": "Manhattan"},
            ]
        )
        self.assertEqual(sorted(valid.keys()), [161, 264, 265])
        self.assertEqual(len(errs), 2)

        geoms, crs, berrs = parse_zone_boundaries_geojson(
            {
                "type": "FeatureCollection",
                "features": [
                    {
                        "type": "Feature",
                        "properties": {"LocationID": 161},
                        "geometry": {
                            "type": "Polygon",
                            "coordinates": [[[-73.98, 40.75], [-73.97, 40.75], [-73.97, 40.76], [-73.98, 40.75]]],
                        },
                    }
                ],
            }
        )
        self.assertIn(161, geoms)
        self.assertEqual(crs, "EPSG:4326")
        self.assertEqual(len(berrs), 0)

        with self.assertRaises(ValueError):
            parse_zone_boundaries_geojson(
                {"type": "FeatureCollection", "crs": {"properties": {"name": "EPSG:3857"}}, "features": []}
            )

    def test_schedule_repository_matches_ingestion_protocols(self) -> None:
        repo = ScheduleRepository()
        for method in ("claim_pickup", "acknowledge_pickup", "claim_dropoff", "acknowledge_dropoff", "quarantine_dropoff"):
            self.assertTrue(callable(getattr(repo, method, None)), f"Thiếu method {method}")

    def test_reconcile_query_has_full_outer_join_and_5_counts(self) -> None:
        sql = read_sql("queries/reconcile_views.sql")
        self.assertIn("FULL OUTER JOIN", sql)
        for col in (
            "delta_request_count",
            "delta_pickup_trip_count",
            "delta_dropoff_request_count",
            "delta_completed_trip_count",
            "delta_shared_trip_count",
            "reconciliation_status",
        ):
            self.assertIn(col, sql)


@unittest.skipUnless(_can_connect_postgres(), "Đặt POSTGRES_DSN trỏ tới PostgreSQL/PostGIS để chạy integration test")
class TestWarehousePostgresIntegration(unittest.TestCase):
    """Kiểm thử end-to-end thật trên PostgreSQL/PostGIS."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.dsn = os.environ["POSTGRES_DSN"]
        init_schema(cls.dsn)

    def test_pending_counts_stay_unpublished_as_final(self) -> None:
        from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, rows
        from nyc_taxi_pipeline.warehouse.connection import transaction

        scope = uuid.uuid4().hex
        store = ReplayStateStore(self.dsn, scope, scope)
        store.initialize()
        repo = PostgresBatchRepository(store, scope)
        end = datetime(2025, 1, 20, 13, 15, tzinfo=timezone.utc)
        repo.begin_batch_run(scope, "v1", dict(input_snapshot_id="s", cutoff=end, snapshot_cutoff=end,
                             archive_offset_ranges=[], admission_policy_version="v1", coverage={"status":"pending"}))
        repo.stage_baselines(scope, "v1", [])
        repo.stage_gradients(scope, "v1", [], [])
        repo.stage_daily_pickups(scope, "v1", [])
        metrics = ("request_count", "pickup_trip_count", "dropoff_request_count", "completed_trip_count", "shared_trip_count")
        window = dict(zone_id=161, window_start=end-timedelta(minutes=15), window_end=end,
                      coverage="pending", is_final=False, **dict.fromkeys(metrics))
        repo.publish_batch_run(scope, "v1", dict.fromkeys(("B1", "B2", "B3"), "insufficient_data"), [window])
        with transaction(self.dsn) as conn:
            data = rows(conn, "SELECT * FROM batch_window_counts WHERE scope_id=%s", (scope,))[0]
        self.assertEqual((data["coverage_status"], data["is_final"]), ("pending", False))
        self.assertTrue(all(data[k] is None for k in metrics))

    def test_multiple_features_per_zone(self) -> None:
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import rows

        def polygon(x):
            return [[[x, 40], [x+0.1, 40], [x+0.1, 40.1], [x, 40.1], [x, 40]]]

        features = [
            dict(type="Feature", properties={"LocationID": 99161}, geometry=geometry)
            for geometry in [dict(type="Polygon", coordinates=polygon(-74)),
                             dict(type="MultiPolygon", coordinates=[polygon(-73), polygon(-72)])]
        ]
        load_zone_lookup(self.dsn, source=[dict(LocationID=99161, Zone="Test", Borough="Test")],
                         boundaries_source=dict(type="FeatureCollection", features=features))
        with transaction(self.dsn) as conn:
            result = rows(conn, """
                SELECT ST_Covers(geom, ST_SetSRID(ST_Point(x, 40.05), 4326)) AS inside
                FROM taxi_zones CROSS JOIN unnest(ARRAY[-73.95,-73.5,-72.95,-71.95]) AS p(x)
                WHERE zone_id=99161 ORDER BY x
            """)
        self.assertEqual([r["inside"] for r in result], [True, False, True, True])

    def _pair(self):
        replay = uuid.uuid4().hex
        now = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
        for request in ("a", "b"):
            register_ride_request(self.dsn, replay_id=replay, scope_id=replay, request_id=request,
                                  requested_at=now, pickup_zone_id=161, dropoff_zone_id=230,
                                  pickup_lat=40.75, pickup_lon=-73.98, dropoff_lat=40.76, dropoff_lon=-73.97,
                                  source_duration_seconds=60)
        proposal = reserve_pair(self.dsn, replay_id=replay, request_a_id="a", request_b_id="b", now=now)
        return dict(replay_id=replay, proposal_id=proposal["proposal_id"], consent_a_ref="A",
                    consent_b_ref="B", now=now, idempotency_key="dispatch")

    def _dispatch_pair(self):
        from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

        args = self._pair()
        replay = args["replay_id"]
        store = ReplayStateStore(self.dsn, replay, replay)
        store.role = "oltp"
        store.initialize()
        return DispatchRepository(store, target=True), replay, args["proposal_id"], args["now"]

    def test_reserved_solo_releases_partner_and_preserves_deadline(self) -> None:
        from nyc_taxi_pipeline.pipeline.stream.ride_matching import DispatchError

        repo, replay, pid, now = self._dispatch_pair()
        partner = repo.submit_consent(replay, "b", "B", now, 2, "b-consent")["request"]
        trip = repo.start_solo(replay, "a", "A", now, 2, "a-solo")
        self.assertEqual(trip["request_ids"], ["a"])
        self.assertEqual(repo.start_solo(replay, "a", "A", now, 2, "a-solo"), trip)
        self.assertEqual(repo.get_proposal(replay, pid)["state"], "cancelled")
        released = repo.get_request(replay, "b")
        self.assertEqual(released["state"], "waiting")
        self.assertFalse(released["has_consent"])
        self.assertEqual(released["deadline"], partner["deadline"])
        with self.assertRaises(DispatchError):
            repo.start_solo(replay, "b", "solo", now, partner["version"] - 1, "stale")

    def test_simultaneous_solo_decisions_create_two_distinct_trips(self) -> None:
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        repo, replay, pid, now = self._dispatch_pair()
        barrier = Barrier(2, timeout=10)

        def start(rid):
            barrier.wait()
            return repo.start_solo(replay, rid, rid, now, 2, "solo-" + rid)

        with ThreadPoolExecutor(2) as executor:
            a, b = executor.map(start, ["a", "b"])
        self.assertEqual([a["request_ids"], b["request_ids"]], [["a"], ["b"]])
        self.assertNotEqual(a["trip_id"], b["trip_id"])
        self.assertEqual(repo.get_proposal(replay, pid)["state"], "cancelled")

    def test_solo_priority_is_inclusive_and_never_emits_shared_pickup(self) -> None:
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import rows

        repo, replay, pid, now = self._dispatch_pair()
        repo.submit_consent(replay, "a", "A", now, 2, "a-consent")
        pending = repo.submit_consent(replay, "b", "B", now, 2, "b-consent")
        until = now + timedelta(seconds=1)
        self.assertEqual(datetime.fromisoformat(pending["proposal"]["solo_until"]), until)
        self.assertIsNone(pending["trip"])
        self.assertEqual(repo.finalize_ready(replay, until), 0)
        # The passenger sent solo with the version visible before the concurrent consent.
        repo.start_solo(replay, "b", "solo", until, 2, "b-solo")
        self.assertEqual(repo.finalize_ready(replay, until + timedelta(seconds=1)), 0)
        self.assertEqual(repo.get_proposal(replay, pid)["state"], "cancelled")
        self.assertEqual(repo.get_request(replay, "a")["state"], "waiting")
        with transaction(self.dsn) as conn:
            pickups = rows(conn, "SELECT payload FROM pickup_outbox WHERE replay_id=%s", (replay,))
        self.assertEqual([p["payload"]["request_ids"] for p in pickups], [["b"]])

    def test_approved_pair_survives_expiry_restart_and_competing_finalizers(self) -> None:
        from concurrent.futures import ThreadPoolExecutor
        from nyc_taxi_pipeline.pipeline.stream.ride_matching import DispatchError
        from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository

        repo, replay, pid, now = self._dispatch_pair()
        approved = now + timedelta(seconds=179.5)
        args = (replay, pid, approved, 1, "both", {"a": "A", "b": "B"})
        self.assertIsNone(repo.commit_dispatch(*args))
        self.assertIsNone(repo.commit_dispatch(*args))
        self.assertTrue(repo.get_request(replay, "b")["has_consent"])
        self.assertEqual(repo.expire_requests(replay, now + timedelta(seconds=180)), [])
        after = approved + timedelta(seconds=1, microseconds=1)
        with self.assertRaises(DispatchError):
            repo.start_solo(replay, "a", "solo", after, 2, "late")
        restarted = DispatchRepository(repo.store, target=True)
        with ThreadPoolExecutor(2) as pool:
            settled = list(pool.map(lambda worker: worker.finalize_ready(replay, after), [repo, restarted]))
        self.assertEqual(sorted(settled), [0, 1])
        trip = repo.get_proposal(replay, pid)["trip_id"]
        self.assertEqual(repo.get_trip(replay, trip)["trip_mode"], "shared")
        self.assertEqual(repo.finalize_ready(replay, after), 0)

    def test_live_completion_uses_pickup_evidence_and_all_tied_zones(self) -> None:
        for ordered, gap, expected in ((False, 0, [161, 230]), (False, 2, [161]), (True, 2, [230])):
            repo, replay, pid, now = self._dispatch_pair()
            repo.commit_dispatch(replay, pid, now, 1, "both", {"a": "A", "b": "B"})
            repo.finalize_ready(replay, now + timedelta(seconds=2))
            trip = repo.get_proposal(replay, pid)["trip_id"]
            end = now + timedelta(minutes=2)
            repo.record_dropoff(replay, trip, "b", end, zone=230, event_id="early")
            repo.record_pickup(replay, trip, ["a", "b"], now, dropoff_ordered=ordered)
            repo.record_dropoff(replay, trip, "a", end + timedelta(seconds=gap), zone=161)
            self.assertEqual(repo.get_trip(replay, trip)["completed_zone_ids"], expected)

    def test_direct_dispatch_retry_survives_retention(self) -> None:
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import execute

        args = self._pair()
        result = commit_dispatch(self.dsn, **args)
        self.assertTrue(result["ok"])
        other = start_solo(self.dsn, replay_id=args["replay_id"], request_id="another",
                           idempotency_key=args["idempotency_key"], now=args["now"])
        self.assertEqual(other["conflict_reason"], "idempotency_conflict")
        changed = commit_dispatch(self.dsn, **dict(args, consent_a_ref="other"))
        self.assertEqual(changed["conflict_reason"], "idempotency_conflict")
        with transaction(self.dsn) as conn:
            execute(conn, "DELETE FROM trips WHERE trip_id=%s", (result["trip_id"],))
        retry = commit_dispatch(self.dsn, **dict(args, now=args["now"] + timedelta(hours=1)))
        self.assertEqual(retry, dict(result, idempotent_replay=True))

    def test_commit_and_expiry_do_not_deadlock(self) -> None:
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import execute, rows

        args = self._pair()
        replay = args["replay_id"]
        deadline = args["now"] + timedelta(seconds=180)
        barrier = Barrier(2, timeout=10)

        def compete(commit):
            with transaction(self.dsn) as conn:
                execute(conn, "SET LOCAL statement_timeout='10s'")
                if commit:
                    execute(conn, "SELECT 1 FROM match_proposals WHERE proposal_id=%s FOR UPDATE",
                            (args["proposal_id"],))
                else:
                    execute(conn, "SELECT 1 FROM ride_requests WHERE replay_id=%s AND request_id='a' FOR UPDATE",
                            (replay,))
                barrier.wait()
                if commit:
                    return commit_dispatch(conn, **dict(args, now=deadline-timedelta(seconds=1)))
                return expire_requests(conn, replay_id=replay, now=deadline)

        with ThreadPoolExecutor(2) as pool:
            committed, expired = pool.map(compete, [True, False])
        self.assertTrue(committed["ok"])
        self.assertFalse(expired["expired_requests"])
        with transaction(self.dsn) as conn:
            members = rows(conn, "SELECT status FROM ride_requests WHERE replay_id=%s", (replay,))
        self.assertEqual([m["status"] for m in members], ["matched", "matched"])

        other = self._pair()
        expired = expire_requests(self.dsn, replay_id=other["replay_id"], now=deadline)
        self.assertEqual(expired["expired_requests"], ["a", "b"])
        self.assertEqual(expired["expired_proposals"], [other["proposal_id"]])
        self.assertFalse(commit_dispatch(self.dsn, **other)["ok"])

    def test_reconciliation_waits_for_the_same_snapshot(self) -> None:
        from nyc_taxi_pipeline.ingestion.config import load_config
        from nyc_taxi_pipeline.replay_coordinator import ReplayCutoffs
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute
        from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

        scope = uuid.uuid4().hex
        store = ReplayStateStore(self.dsn, scope, scope)
        store.initialize()
        start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
        end = start + timedelta(minutes=15)
        spans = [dict(topic="raw", partition=0, offset_start=0, offset_end=5)]
        snapshot = dict(input_snapshot_id="snap", archive_offset_ranges=spans, admission_policy_version="v1")
        begin_batch_run(self.dsn, scope_id=scope, replay_id=scope, batch_version="v1",
                        cutoff=end, coverage={"status": "confirmed"}, **snapshot)
        repo = StreamRepository(store, None)
        config = load_config(REPO_ROOT / "configs/replay.example.yaml")
        with transaction(self.dsn) as conn:
            execute(conn, "UPDATE batch_runs SET publication_status='published' WHERE scope_id=%s", (scope,))
            execute(conn, """
                INSERT INTO batch_window_counts(scope_id,replay_id,batch_version,zone_id,window_start,window_end,
                                                request_count,is_final,coverage_status)
                VALUES (%s,%s,'v1',161,%s,%s,5,true,'confirmed')
            """, (scope, scope, start, end))
            execute(conn, """
                INSERT INTO stream_window_counts(scope_id,replay_id,zone_id,window_start,window_end,request_count,
                    is_final,request_is_final,lifecycle_is_final,request_coverage_status,lifecycle_coverage_status)
                VALUES (%s,%s,161,%s,%s,6,true,true,true,'confirmed','confirmed')
            """, (scope, scope, start, end))
            ReplayCutoffs(config, store, start)._record_publication(conn, end, snapshot)

        def status():
            return repo.read_reconciliation(scope, start)["reconciliation_status"]

        self.assertEqual(status(), "mismatch")
        for field, different, original in (
            ("input_snapshot_id", "other", "snap"),
            ("archive_offset_ranges", "[]", json.dumps(spans)),
            ("admission_policy_version", "v2", "v1"),
            ("coverage", '{"status":"pending"}', '{"status":"confirmed"}'),
        ):
            with transaction(self.dsn) as conn:
                execute(conn, f"UPDATE batch_runs SET {field}=%s WHERE scope_id=%s", (different, scope))
            self.assertEqual(status(), "pending", field)
            with transaction(self.dsn) as conn:
                execute(conn, f"UPDATE batch_runs SET {field}=%s WHERE scope_id=%s", (original, scope))
        with transaction(self.dsn) as conn:
            execute(conn, "UPDATE batch_window_counts SET request_count=6 WHERE scope_id=%s", (scope,))
        self.assertEqual(status(), "equal")

    def test_retention_needs_proof_for_each_trip(self) -> None:
        from nyc_taxi_pipeline.ingestion.config import load_config
        from nyc_taxi_pipeline.replay_coordinator import ReplayCutoffs
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows
        from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

        scope = uuid.uuid4().hex
        store = ReplayStateStore(self.dsn, scope, scope)
        store.initialize()
        start = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
        completed = start + timedelta(minutes=1)
        end = start + timedelta(minutes=15)
        trips = []
        for name in ("a", "b"):
            register_ride_request(self.dsn, replay_id=scope, scope_id=scope, request_id=name,
                                  requested_at=start, pickup_zone_id=161, dropoff_zone_id=230,
                                  source_duration_seconds=60)
            trip = start_solo(self.dsn, replay_id=scope, request_id=name, now=start,
                              idempotency_key=name)["trip_id"]
            trips.append(trip)
            complete_request(self.dsn, replay_id=scope, request_id=name, trip_id=trip, completed_at=completed)
            with transaction(self.dsn) as conn:
                ids = []
                for table in ("pickup_outbox", "scheduled_events"):
                    ids += rows(conn, f"UPDATE {table} SET status='acked' WHERE trip_id=%s RETURNING event_id", (trip,))
            record_archive_receipt(self.dsn, dict(scope_id=scope, replay_id=scope, archive_id=trip, kind="events",
                                   hdfs_path="hdfs:///events", covered_ids=[r["event_id"] for r in ids]))

        snapshot = dict(input_snapshot_id="snap", admission_policy_version="v1", archive_offset_ranges=[])
        begin_batch_run(self.dsn, scope_id=scope, replay_id=scope, batch_version="v1",
                        cutoff=end, coverage={"status": "confirmed"}, **snapshot)
        with transaction(self.dsn) as conn:
            execute(conn, "UPDATE batch_runs SET publication_status='published' WHERE scope_id=%s", (scope,))
            execute(conn, """
                INSERT INTO batch_window_counts(scope_id,replay_id,batch_version,zone_id,window_start,window_end,
                                                completed_trip_count,is_final,coverage_status)
                VALUES (%s,%s,'v1',230,%s,%s,1,true,'confirmed')
            """, (scope, scope, start, end))
            execute(conn, """
                INSERT INTO stream_window_counts(scope_id,replay_id,zone_id,window_start,window_end,
                                                 completed_trip_count,is_final,request_is_final,lifecycle_is_final)
                VALUES (%s,%s,230,%s,%s,1,true,true,true)
            """, (scope, scope, start, end))
        def eligible(analytics_dsn=None):
            return cleanup_operational_data(self.dsn, scope_id=scope, replay_id=scope, cutoff=end,
                                            analytics_dsn=analytics_dsn,
                                            dry_run=True, require_journal_receipt=False)["eligible_trip_ids"]
        self.assertEqual(eligible(), [])
        StreamRepository(store, None).record_completed_trips(scope, [
            dict(scope_id=scope, trip_id=trips[0], zone_id=230, completed_at=completed)
        ])
        config = load_config(REPO_ROOT / "configs/replay.example.yaml")
        with transaction(self.dsn) as conn:
            ReplayCutoffs(config, store, start)._record_publication(conn, end, snapshot)
        self.assertEqual(eligible(), trips[:1])
        self.assertEqual(eligible(self.dsn), trips[:1])
        with transaction(self.dsn) as conn:
            execute(conn, "UPDATE trips SET completed_zone_ids=ARRAY[161,230] WHERE trip_id=%s", (trips[0],))
        self.assertEqual(eligible(), [])
        self.assertEqual(eligible(self.dsn), [])

    def test_full_warehouse_v2_flow(self) -> None:
        run_tag = uuid.uuid4().hex[:8]
        scope = f"test-scope-{run_tag}"
        replay = f"test-replay-{run_tag}"
        ver = f"v2-test-{run_tag}"
        ws = "2025-01-20T08:00:00-05:00"
        we = "2025-01-20T08:15:00-05:00"

        # 1. Zone lookup
        res_z = load_zone_lookup(
            self.dsn,
            source=[
                {"LocationID": "161", "Zone": "Midtown Center", "Borough": "Manhattan"},
                {"LocationID": "230", "Zone": "Times Sq/Theatre District", "Borough": "Manhattan"},
            ],
            source_version="test-v1",
        )
        self.assertEqual(res_z["loaded_rows"], 2)

        # 2. Batch 1/2/3 + atomic publish + reconcile 5/4/5/4/1
        begin_batch_run(
            self.dsn,
            scope_id=scope,
            batch_version=ver,
            input_snapshot_id="snap-001",
            cutoff=we,
            admission_policy_version="policy-v1",
            replay_id=replay,
        )
        stage_baselines(
            self.dsn,
            scope_id=scope,
            batch_version=ver,
            rows=[
                {
                    "baseline_type": "all_days",
                    "zone_id": 161,
                    "slot_15m": 32,
                    "weekday_key": 0,
                    "applies_on": "2025-01-20",
                    "request_sum": 100,
                    "reference_windows": 5,
                    "baseline_value": "20.0",
                    "history_start": "2025-01-01T00:00:00-05:00",
                    "history_end": "2025-01-19T23:59:59-05:00",
                    "cutoff": we,
                },
                {
                    "baseline_type": "same_weekday",
                    "zone_id": 161,
                    "slot_15m": 32,
                    "weekday_key": 1,
                    "applies_on": "2025-01-20",
                    "request_sum": 50,
                    "reference_windows": 2,
                    "baseline_value": "25.0",
                    "history_start": "2025-01-01T00:00:00-05:00",
                    "history_end": "2025-01-19T23:59:59-05:00",
                    "cutoff": we,
                },
            ],
        )
        stage_gradients(self.dsn, scope_id=scope, batch_version=ver, rows=[], status="insufficient_data")
        stage_daily_pickups(
            self.dsn,
            scope_id=scope,
            batch_version=ver,
            rows=[
                {
                    "zone_id": 161,
                    "business_date": "2025-01-20",
                    "cutoff": we,
                    "pickup_trip_sum": 12,
                    "active_window_count": 3,
                    "average_pickup_trips": "4.0",
                    "is_day_final": False,
                }
            ],
        )
        pub = publish_batch_run(
            self.dsn,
            scope_id=scope,
            batch_version=ver,
            window_counts=[
                {
                    "replay_id": replay,
                    "zone_id": 161,
                    "window_start": ws,
                    "window_end": we,
                    "request_count": 5,
                    "pickup_trip_count": 4,
                    "dropoff_request_count": 5,
                    "completed_trip_count": 4,
                    "shared_trip_count": 1,
                    "coverage_status": "confirmed",
                    "is_final": True,
                }
            ],
        )
        self.assertEqual(pub["publication_status"], "published")

        pair = read_baseline_pair(self.dsn, scope_id=scope, zone_id=161, window_start=ws, batch_version=ver)
        self.assertEqual(float(pair["all_days"]["baseline_value"]), 20.0)
        self.assertEqual(float(pair["same_weekday"]["baseline_value"]), 25.0)

        # 3. Stream S1 + S2 dual-writer + minute counts anti-stale
        upsert_stream_request_total(
            self.dsn,
            scope_id=scope,
            replay_id=replay,
            zone_id=161,
            window_start=ws,
            window_end=we,
            request_count=5,
            update_version=2,
            baseline_snapshot=pair,
            coverage_status="confirmed",
        )
        stale = upsert_stream_request_total(
            self.dsn,
            scope_id=scope,
            replay_id=replay,
            zone_id=161,
            window_start=ws,
            window_end=we,
            request_count=1,
            update_version=1,
        )
        self.assertFalse(stale["applied"])
        upsert_stream_lifecycle_totals(
            self.dsn,
            scope_id=scope,
            replay_id=replay,
            zone_id=161,
            window_start=ws,
            window_end=we,
            pickup_trip_count=4,
            dropoff_request_count=5,
            completed_trip_count=4,
            shared_trip_count=1,
            update_version=1,
            coverage_status="confirmed",
        )
        finalize_stream_window(self.dsn, scope_id=scope, zone_id=161, window_start=ws, writer="request")
        fin = finalize_stream_window(self.dsn, scope_id=scope, zone_id=161, window_start=ws, writer="lifecycle")
        self.assertTrue(fin["is_final"])

        # 4. Minute totals 2 -> 3 -> 6 -> 8 + stale retry ignored
        for v, total in ((1, 2), (2, 3), (3, 6), (4, 8)):
            upsert_minute_total(
                self.dsn,
                replay_id=replay,
                zone_id=161,
                minute_start="2025-01-20T08:00:00-05:00",
                minute_end="2025-01-20T08:01:00-05:00",
                totals={"pickup_trip_count": total, "request_count": total},
                update_version=v,
            )
        stale_min = upsert_minute_total(
            self.dsn,
            replay_id=replay,
            zone_id=161,
            minute_start="2025-01-20T08:00:00-05:00",
            minute_end="2025-01-20T08:01:00-05:00",
            totals={"pickup_trip_count": 2},
            update_version=1,
        )
        self.assertFalse(stale_min["applied"])
        rolling = read_rolling_60m_pickups(self.dsn, replay_id=replay, as_of="2025-01-20T08:15:00-05:00")
        self.assertEqual(rolling[0]["pickup_trip_count_60m"], 8)

        # 5. PostGIS 500m matching + outbox pickup gate + complete_request + retention HDFS guard
        t0 = "2025-01-20T08:00:00-05:00"
        t1 = "2025-01-20T08:01:00-05:00"
        t_due = "2025-01-20T08:11:00-05:00"
        register_ride_request(
            self.dsn,
            replay_id=replay,
            scope_id=scope,
            request_id="req-A",
            requested_at=t0,
            pickup_zone_id=161,
            dropoff_zone_id=230,
            pickup_lat=40.7580,
            pickup_lon=-73.9855,
            dropoff_lat=40.7614,
            dropoff_lon=-73.9776,
            source_duration_seconds=600,
        )
        register_ride_request(
            self.dsn,
            replay_id=replay,
            scope_id=scope,
            request_id="req-B",
            requested_at=t0,
            pickup_zone_id=230,  # Khác zone nhưng cách ~110m -> vẫn phải ghép được!
            dropoff_zone_id=161,
            pickup_lat=40.7588,
            pickup_lon=-73.9850,
            dropoff_lat=40.7620,
            dropoff_lon=-73.9770,
            source_duration_seconds=600,
        )
        cands = find_candidates(self.dsn, replay_id=replay, request_id="req-A", now=t1)
        self.assertTrue(any(c["candidate_request_id"] == "req-B" for c in cands))

        prop = reserve_pair(self.dsn, replay_id=replay, request_a_id="req-A", request_b_id="req-B", now=t1)
        self.assertTrue(prop["ok"])
        disp = commit_dispatch(
            self.dsn,
            replay_id=replay,
            proposal_id=prop["proposal_id"],
            consent_a_ref="consent-A",
            consent_b_ref="consent-B",
            now=t1,
            idempotency_key="idem-shared-1",
        )
        self.assertTrue(disp["ok"])

        # Trước khi pickup ack, claim_dropoff PHẢI trả None
        self.assertIsNone(claim_dropoff(self.dsn, now=t_due, scope_id=scope))
        pl = claim_pickup(self.dsn, now=t1, scope_id=scope)
        self.assertIsNotNone(pl)
        acknowledge_pickup(self.dsn, pl.event["outbox_id"], pl.lease_token, {"topic": "taxi-events", "partition": 0, "offset": 1})

        # Sau khi pickup ack, mới claim được 2 dropoff
        dl1 = claim_dropoff(self.dsn, now=t_due, scope_id=scope)
        self.assertIsNotNone(dl1)
        self.assertIsNone(claim_dropoff(self.dsn, now=t_due, scope_id=scope))
        # A jump in demo time cannot steal a worker's real-time lease.
        self.assertIsNone(claim_dropoff(self.dsn, now="2025-01-21T08:11:00-05:00", scope_id=scope))
        acknowledge_dropoff(self.dsn, dl1.event["scheduled_event_id"], dl1.lease_token, {"topic": "taxi-events", "partition": 0, "offset": 2})
        dl2 = claim_dropoff(self.dsn, now=t_due, scope_id=scope)
        self.assertIsNotNone(dl2)
        acknowledge_dropoff(self.dsn, dl2.event["scheduled_event_id"], dl2.lease_token, {"topic": "taxi-events", "partition": 0, "offset": 3})

        # Trả 1 người chưa đóng trip ghép; trả người thứ 2 mới đóng
        c1 = complete_request(self.dsn, replay_id=replay, trip_id=disp["trip_id"], request_id="req-A", completed_at=t_due)
        self.assertFalse(c1["trip_completed"])
        c2 = complete_request(self.dsn, replay_id=replay, trip_id=disp["trip_id"], request_id="req-B", completed_at=t_due)
        self.assertTrue(c2["trip_completed"])

        # Retention bị chặn khi chưa có HDFS archive receipt
        blocked = cleanup_operational_data(self.dsn, scope_id=scope, replay_id=replay, cutoff="2025-01-20T09:00:00-05:00")
        self.assertFalse(blocked["executed"])
        self.assertEqual(blocked["blocked_reason"], "missing_committed_events_archive_receipt")

        # Receipt ở cấp phiên chưa chứng minh trip cụ thể đã archive và tổng hợp.
        record_archive_receipt(self.dsn, {"archive_id": f"arc-evt-{run_tag}", "kind": "events", "status": "committed", "scope_id": scope, "replay_id": replay, "hdfs_path": "hdfs:///events.jsonl"})
        record_archive_receipt(self.dsn, {"archive_id": f"arc-jrn-{run_tag}", "kind": "journal", "status": "committed", "scope_id": scope, "replay_id": replay, "hdfs_path": "hdfs:///journal.jsonl"})
        preview = cleanup_operational_data(
            self.dsn, scope_id=scope, replay_id=replay, cutoff="2025-01-20T09:00:00-05:00", dry_run=True,
        )
        self.assertNotIn(disp["trip_id"], preview["eligible_trip_ids"])


if __name__ == "__main__":
    unittest.main()
