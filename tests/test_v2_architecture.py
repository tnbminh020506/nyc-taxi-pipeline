"""Unit & architectural contract tests for the V2 high-throughput architecture."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from nyc_taxi_pipeline.ingestion.dropoff_simulator.wheel import InMemoryDropoffWheel
from nyc_taxi_pipeline.warehouse.connection import read_sql
from nyc_taxi_pipeline.warehouse.matching_repository import haversine_meters

ROOT = Path(__file__).resolve().parents[1]


def test_oltp_schema_and_compose_have_zero_postgis():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "image: postgres:16-alpine" in compose
    assert "image: postgis/postgis:16-3.7" in compose  # OLAP analytics keeps PostGIS for taxi_zones

    _, oltp_sql = read_sql("schema.sql").split("-- @oltp", 1)
    assert "geography(" not in oltp_sql
    assert "USING GIST" not in oltp_sql
    assert "haversine_meters" in oltp_sql

    matching_sql = read_sql("operations/matching.sql")
    assert "ST_DWithin" not in matching_sql
    assert "ST_Distance" not in matching_sql
    assert "haversine_meters" in matching_sql

    target_sql = "\n".join(
        ln for ln in read_sql("dispatch_target.sql").splitlines() if not ln.lstrip().startswith("--")
    )
    assert "q2_request_state" not in target_sql
    assert "q2_match_work" not in target_sql
    assert "geography(" not in target_sql
    assert "dispatch_pair_rejected" in target_sql


def test_q1_schema_has_zero_db_queue_and_has_serving_60m():
    q1_sql = read_sql("q1.sql")
    assert "CREATE TABLE IF NOT EXISTS q1_work" not in q1_sql
    assert "CREATE TABLE IF NOT EXISTS q1_delivery" not in q1_sql
    assert "CREATE TABLE IF NOT EXISTS q1_s1_stage" not in q1_sql
    assert "CREATE TABLE IF NOT EXISTS q1_offset_receipt" in q1_sql
    assert "CREATE TABLE IF NOT EXISTS stream_serving_60m" in q1_sql


def test_haversine_accuracy():
    assert haversine_meters(40.7580, -73.9855, 40.7580, -73.9855) == 0.0
    # ~100m apart in Midtown Manhattan
    d_near = haversine_meters(40.7580, -73.9855, 40.7588, -73.9850)
    assert 90.0 < d_near < 110.0
    # > 1km apart
    d_far = haversine_meters(40.7580, -73.9855, 40.7700, -73.9855)
    assert d_far > 1200.0


def test_in_memory_h3_matcher_matches_evicts_and_respects_rejections():
    from nyc_taxi_pipeline.pipeline.stream.h3_matching import InMemoryH3Matcher

    t0 = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    t_exp = t0 + timedelta(minutes=3)
    matcher = InMemoryH3Matcher("scope-1", "replay-1")
    matcher.apply_states([
        dict(type="request_state", scope_id="scope-1", request_id="a", version=1, status="waiting",
             match_eligible=True, requested_at=t0.isoformat(), expires_at=t_exp.isoformat(),
             pickup_lat=40.7580, pickup_lon=-73.9855, dropoff_lat=40.7614, dropoff_lon=-73.9776),
        dict(type="request_state", scope_id="scope-1", request_id="b", version=1, status="waiting",
             match_eligible=True, requested_at=(t0 + timedelta(seconds=5)).isoformat(), expires_at=t_exp.isoformat(),
             pickup_lat=40.7588, pickup_lon=-73.9850, dropoff_lat=40.7620, dropoff_lon=-73.9770),
        dict(type="request_state", scope_id="scope-1", request_id="far", version=1, status="waiting",
             match_eligible=True, requested_at=t0.isoformat(), expires_at=t_exp.isoformat(),
             pickup_lat=40.7900, pickup_lon=-73.9700, dropoff_lat=40.7614, dropoff_lon=-73.9776),
    ])
    assert matcher.active_count == 3
    partner = matcher.find_partner("a", t0 + timedelta(seconds=10))
    assert partner is not None and partner["request_id"] == "b"

    # Simulate HTTP propose_one
    calls = []

    class FakeSession:
        def post(self, url, json=None, timeout=None):
            calls.append((url, json))
            return SimpleNamespace(status_code=200, raise_for_status=lambda: None)

    assert matcher.propose_one("http://127.0.0.1:8080", t0 + timedelta(seconds=10), FakeSession())
    assert len(calls) == 1
    assert calls[0][1]["partner_id"] == "b"

    # Pair rejection via state topic prevents re-proposing (a, b)
    matcher.apply_states([dict(type="pair_rejected", scope_id="scope-1", request_low_id="a", request_high_id="b")])
    assert matcher.find_partner("a", t0 + timedelta(seconds=10)) is None

    # State transition out of waiting immediately evicts from RAM
    matcher.apply_states([
        dict(type="request_state", scope_id="scope-1", request_id="a", version=2, status="matched",
             match_eligible=True, requested_at=t0.isoformat(), expires_at=t_exp.isoformat(),
             pickup_lat=40.7580, pickup_lon=-73.9855, dropoff_lat=40.7614, dropoff_lon=-73.9776),
    ])
    assert "a" not in matcher.requests
    assert matcher.active_count == 2


def test_in_memory_dropoff_wheel_arms_emits_and_dedups_without_db():
    t0 = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    t_due_1 = t0 + timedelta(seconds=30)
    t_due_2 = t0 + timedelta(seconds=90)
    plan = {
        "trip_id": "trip-1",
        "picked_up_at": t0.isoformat(),
        "demo_plan": [
            {
                "duration": 30,
                "event": {
                    "scheduled_event_id": "se-1", "event_id": "evt-drop-1",
                    "replay_id": "r1", "scope_id": "s1", "trip_id": "trip-1", "request_id": "a",
                    "dropoff_zone_id": 161, "dropoff_lat": 40.7614, "dropoff_lon": -73.9776,
                    "completed_at": t_due_1.isoformat(),
                },
            },
            {
                "duration": 90,
                "event": {
                    "scheduled_event_id": "se-2", "event_id": "evt-drop-2",
                    "replay_id": "r1", "scope_id": "s1", "trip_id": "trip-1", "request_id": "b",
                    "dropoff_zone_id": 230, "dropoff_lat": 40.7580, "dropoff_lon": -73.9855,
                    "completed_at": t_due_2.isoformat(),
                },
            },
        ],
    }

    wheel = InMemoryDropoffWheel()
    # Pickup ack arrives BEFORE dispatch_committed plan (out-of-order resilient)
    assert wheel.confirm_pickup({"trip_id": "trip-1"}) == 0
    assert wheel.register_committed(plan) == 2
    assert wheel.pending_count == 2

    published = []
    pub = SimpleNamespace(publish=published.append)
    # Before first due time -> 0 emitted
    assert wheel.emit_due(t0 + timedelta(seconds=10), pub) == 0
    # At 45s -> only se-1 emitted
    assert wheel.emit_due(t0 + timedelta(seconds=45), pub) == 1
    assert [e["event_id"] for e in published] == ["evt-drop-1"]
    assert wheel.pending_count == 1

    # Simulated restart: new wheel replays kafka state/raw + already emitted drop-1 -> emits only drop-2
    restarted = InMemoryDropoffWheel()
    restarted.mark_emitted("evt-drop-1")
    restarted.register_committed(plan)
    restarted.confirm_pickup({"trip_id": "trip-1"})
    assert restarted.pending_count == 1
    published2 = []
    assert restarted.emit_due(t0 + timedelta(seconds=120), SimpleNamespace(publish=published2.append)) == 1
    assert [e["event_id"] for e in published2] == ["evt-drop-2"]


def test_mermaid_diagram_edge_and_linkstyle_counts_match():
    import re

    md = (ROOT / "docs/guide/giao-viec-demo-taxi.md").read_text(encoding="utf-8")
    mermaid = md.split("```mermaid", 1)[1].split("```", 1)[0]
    edges = [ln for ln in mermaid.splitlines() if "-->" in ln or "-.->" in ln]
    styled = []
    for m in re.finditer(r"linkStyle\s+([0-9,]+)\s+", mermaid):
        styled.extend(int(i) for i in m.group(1).split(","))
    assert sorted(styled) == list(range(len(edges))), (len(edges), styled)


def test_closewise_dashboard_assets_and_overview_endpoint():
    import json
    from urllib.request import ProxyHandler, build_opener

    from nyc_taxi_pipeline.pipeline.service.api import start_server

    server, thread = start_server(None, host="127.0.0.1", port=0, reads=None)
    base = f"http://127.0.0.1:{server.server_address[1]}"
    opener = build_opener(ProxyHandler({}))
    try:
        for path, ctype in (
            ("/", "text/html"),
            ("/dashboard/", "text/html"),
            ("/dashboard/styles.css", "text/css"),
            ("/styles.css", "text/css"),
            ("/dashboard/app.js", "javascript"),
            ("/app.js", "javascript"),
        ):
            with opener.open(f"{base}{path}", timeout=5) as resp:
                assert resp.status == 200
                assert ctype in resp.headers["Content-Type"]
                assert resp.headers.get("Cache-Control") == "no-cache"
                body = resp.read().decode("utf-8")
                if ctype == "text/html":
                    assert "TaxiFlow V2" in body and "Pipeline Trends" in body
                    assert "onerror=" not in body
        # Query string on overview endpoint must not 404
        with opener.open(f"{base}/api/dashboard/overview?t=123", timeout=5) as resp:
            assert resp.status == 200
            payload = json.loads(resp.read().decode("utf-8"))
            assert payload["architecture"] == "v2-parallel"
            assert payload["mode"] == "offline"
            assert payload["live"] is None
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_dashboard_overview_wires_live_read_service_and_clock():
    import json
    from urllib.request import ProxyHandler, Request, build_opener

    from nyc_taxi_pipeline.pipeline.service.api import ReadService, start_server

    ws = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    we = ws + timedelta(minutes=15)

    class FakeLiveRepo:
        def replay_scopes(self, replay_id):
            return ["scope-live"] if replay_id == "replay-live-1" else []

        def published_scopes(self):
            return ["scope-live"]

        def published_batch_runs(self, scope_id):
            return [{
                "scope_id": scope_id,
                "batch_version": "b-001",
                "cutoff": we,
                "created_at": we,
                "published_at": we + timedelta(seconds=12),
                "publication_status": "published",
                "b1_status": "staged",
                "b2_status": "insufficient_data",
                "b3_status": "staged",
                "coverage": {"status": "confirmed"},
                "global_counts": {
                    "request_count": 12,
                    "pickup_trip_count": 5,
                    "dropoff_request_count": 4,
                    "completed_trip_count": 3,
                    "shared_trip_count": 1,
                },
            }]

        def read_minute_counts(self, replay_id):
            return [
                {
                    "zone_id": 161,
                    "minute_start": ws + timedelta(minutes=1),
                    "request_count": 7,
                    "pickup_trip_count": 3,
                    "dropoff_request_count": 2,
                    "completed_trip_count": 2,
                    "shared_trip_count": 1,
                    "coverage": "confirmed",
                    "is_final": True,
                },
                {
                    "zone_id": 230,
                    "minute_start": ws + timedelta(minutes=2),
                    "request_count": 5,
                    "pickup_trip_count": 2,
                    "dropoff_request_count": 2,
                    "completed_trip_count": 1,
                    "shared_trip_count": 0,
                    "coverage": "confirmed",
                    "is_final": True,
                },
            ]

        def read_reconciliation(self, scope_id, start):
            return {
                "scope_id": scope_id,
                "window_start": start,
                "batch_version": "b-001",
                "reconciliation_status": "equal",
                "global": {
                    "batch_request_count": 12,
                    "stream_request_count": 12,
                    "delta_request_count": 0,
                    "batch_pickup_trip_count": 5,
                    "stream_pickup_trip_count": 5,
                    "delta_pickup_trip_count": 0,
                    "batch_dropoff_request_count": 4,
                    "stream_dropoff_request_count": 4,
                    "delta_dropoff_request_count": 0,
                    "batch_completed_trip_count": 3,
                    "stream_completed_trip_count": 3,
                    "delta_completed_trip_count": 0,
                    "batch_shared_trip_count": 1,
                    "stream_shared_trip_count": 1,
                    "delta_shared_trip_count": 0,
                    "reconciliation_status": "equal",
                    "reconciliation_reason": "exact_match",
                },
                "rows": [
                    {
                        "zone_id": 161,
                        "zone_name": "Midtown Center",
                        "borough": "Manhattan",
                        "batch_request_count": 7,
                        "stream_request_count": 7,
                        "delta_request_count": 0,
                        "batch_pickup_trip_count": 3,
                        "stream_pickup_trip_count": 3,
                        "delta_pickup_trip_count": 0,
                        "batch_dropoff_request_count": 2,
                        "stream_dropoff_request_count": 2,
                        "delta_dropoff_request_count": 0,
                        "batch_completed_trip_count": 2,
                        "stream_completed_trip_count": 2,
                        "delta_completed_trip_count": 0,
                        "batch_shared_trip_count": 1,
                        "stream_shared_trip_count": 1,
                        "delta_shared_trip_count": 0,
                        "reconciliation_status": "equal",
                        "reconciliation_reason": "exact_match",
                    },
                    {
                        "zone_id": 230,
                        "zone_name": "Times Sq/Theatre District",
                        "borough": "Manhattan",
                        "batch_request_count": 5,
                        "stream_request_count": 5,
                        "delta_request_count": 0,
                        "batch_pickup_trip_count": 2,
                        "stream_pickup_trip_count": 2,
                        "delta_pickup_trip_count": 0,
                        "batch_dropoff_request_count": 2,
                        "stream_dropoff_request_count": 2,
                        "delta_dropoff_request_count": 0,
                        "batch_completed_trip_count": 1,
                        "stream_completed_trip_count": 1,
                        "delta_completed_trip_count": 0,
                        "batch_shared_trip_count": 0,
                        "stream_shared_trip_count": 0,
                        "delta_shared_trip_count": 0,
                        "reconciliation_status": "equal",
                        "reconciliation_reason": "exact_match",
                    },
                ],
            }

        def read_baseline_pair(self, scope_id, keys):
            return {
                (161, keys[0][1]): {"all_days_baseline_value": 4.5, "all_days_reference_windows": 3},
                # Zone 230 deliberately has NULL baseline (no reference windows)
                (230, keys[0][1]): {"all_days_baseline_value": None, "all_days_reference_windows": 0},
            }

        def read_alerts(self, replay_id, since):
            return [{
                "alert_id": "a-1",
                "alert_type": "demand_spike_15s",
                "zone_id": 161,
                "bucket_start": (ws + timedelta(minutes=1)).isoformat(),
                "bucket_end": (ws + timedelta(minutes=1, seconds=15)).isoformat(),
                "previous_count": 2,
                "current_count": 6,
                "ratio": 3.0,
                "reason": "ratio_threshold",
            }]

        def latest_daily_pickups(self, scope_id, day):
            return (
                {"batch_version": "b-001", "cutoff": we, "b3_status": "staged", "coverage": {"status": "confirmed"}},
                [{"zone_id": 161, "average_pickup_trips": 3.0, "active_window_count": 1, "pickup_trip_sum": 3}],
            )

    class FakeClock:
        def __init__(self):
            self._state = {
                "status": "READY",
                "replay_id": "replay-live-1",
                "speed": 10.0,
                "simulation_at": we.isoformat(),
                "now": we.isoformat(),
            }

        def status(self):
            return dict(self._state)

        def state(self):
            return dict(self._state)

        def command(self, action, **params):
            if action == "speed":
                self._state["speed"] = params["speed"]
            elif action == "start":
                self._state["status"] = "RUNNING"
            return dict(self._state)

    reads = ReadService(FakeLiveRepo(), replay_id="replay-live-1", scope_id="scope-live", live=True)
    server, thread = start_server(None, host="127.0.0.1", port=0, reads=reads)
    server.simulation = FakeClock()
    base = f"http://127.0.0.1:{server.server_address[1]}"
    opener = build_opener(ProxyHandler({}))
    try:
        with opener.open(f"{base}/api/dashboard/overview?window_start=2025-01-20T13:00:00%2B00:00", timeout=5) as resp:
            assert resp.status == 200
            payload = json.loads(resp.read().decode("utf-8"))
        assert payload["mode"] == "live"
        # Must NOT leak unrelated disk summary.json into live replay
        assert payload["latest_summary"] is None
        live = payload["live"]
        assert live["replay_id"] == "replay-live-1"
        assert live["scope_id"] == "scope-live"
        assert len(live["minutes_60m"]) == 2
        assert live["traffic"]["zones"][0]["pickup_trip_count_60m"] == 3
        assert live["reconciliation"]["reconciliation_status"] == "equal"
        assert live["reconciliation"]["global"]["stream_request_count"] == 12
        assert live["baselines"]["161"]["all_days"] == 4.5
        assert live["baselines"]["230"]["all_days"] is None
        assert len(live["alerts"]) == 1
        assert live["daily_pickups"]["status"] == "available"
        assert len(live["windows"]) == 1 and live["windows"][0]["seconds"] == 12.0

        # Simulation endpoints work with query params too
        req = Request(f"{base}/simulation/speed?src=ui", data=json.dumps({"speed": 20}).encode(),
                      headers={"Content-Type": "application/json"}, method="POST")
        with opener.open(req, timeout=5) as resp:
            assert resp.status == 200
            assert json.loads(resp.read().decode("utf-8"))["speed"] == 20
        with opener.open(f"{base}/simulation/status?t=1", timeout=5) as resp:
            assert resp.status == 200
            assert json.loads(resp.read().decode("utf-8"))["speed"] == 20
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_overview_avoids_duplicate_minute_read_and_supports_etag():
    from urllib.error import HTTPError
    from urllib.request import ProxyHandler, Request, build_opener

    from nyc_taxi_pipeline.pipeline.service.api import ReadService, start_server

    ws = datetime(2025, 1, 20, 13, 0, tzinfo=timezone.utc)
    calls = {"minutes": 0}

    class CountingRepo:
        def replay_scopes(self, replay_id):
            return ["scope-1"]

        def published_scopes(self):
            return ["scope-1"]

        def published_batch_runs(self, scope_id):
            return []

        def read_traffic_minutes(self, replay_id, as_of):
            calls["minutes"] += 1
            return [{
                "zone_id": 161,
                "minute_start": ws,
                "request_count": 4,
                "pickup_trip_count": 2,
                "dropoff_request_count": 1,
                "completed_trip_count": 1,
                "shared_trip_count": 0,
                "coverage": "provisional",
                "is_final": False,
            }]

        def read_reconciliation(self, scope_id, start):
            return {"scope_id": scope_id, "window_start": start, "reconciliation_status": "pending", "rows": []}

        def read_alerts(self, replay_id, since):
            return []

        def latest_daily_pickups(self, scope_id, day):
            return None

    reads = ReadService(CountingRepo(), replay_id="replay-1", scope_id="scope-1", live=True)
    server, thread = start_server(None, host="127.0.0.1", port=0, reads=reads)
    base = f"http://127.0.0.1:{server.server_address[1]}"
    opener = build_opener(ProxyHandler({}))
    url = f"{base}/api/dashboard/overview?as_of=2025-01-20T13:05:00%2B00:00&window_start=2025-01-20T13:00:00%2B00:00"
    try:
        with opener.open(url, timeout=5) as resp:
            assert resp.status == 200
            etag = resp.headers.get("ETag")
            assert etag
            resp.read()
        # Must read traffic minutes once (reused for both series and serving view)
        assert calls["minutes"] == 1

        req = Request(url, headers={"If-None-Match": etag})
        try:
            opener.open(req, timeout=5)
            raise AssertionError("Expected HTTP 304 Not Modified")
        except HTTPError as err:
            assert err.code == 304
            assert err.headers.get("ETag") == etag
            assert err.read() == b""
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_read_baseline_pair_filters_slot_15m_in_sql(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace

    from nyc_taxi_pipeline.warehouse import batch_repository

    captured = {}
    monkeypatch.setattr(batch_repository, "transaction", lambda dsn: nullcontext())

    def fake_rows(conn, sql, params):
        captured["sql"] = sql
        captured["params"] = params
        return []

    monkeypatch.setattr(batch_repository, "rows", fake_rows)
    repo = batch_repository.PostgresBatchRepository(
        SimpleNamespace(dsn="db", scope_id="scope-1"), history_scope="hist-1"
    )
    t1 = datetime(2025, 1, 20, 8, 15, tzinfo=timezone.utc)
    t2 = datetime(2025, 1, 20, 9, 0, tzinfo=timezone.utc)
    repo.read_baseline_pair("scope-1", [(161, t1), (230, t2)])

    assert "h.slot_15m = ANY(%s)" in captured["sql"]
    assert "b.cutoff <= %s" in captured["sql"]
    scopes, zones, dates, slots, max_start = captured["params"]
    assert scopes == ["scope-1", "hist-1"]
    assert zones == [161, 230]
    assert dates == [t1.date()]
    assert slots == [33, 36]
    assert max_start == t2

