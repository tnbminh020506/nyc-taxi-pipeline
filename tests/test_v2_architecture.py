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
        with opener.open(f"{base}/", timeout=5) as resp:
            assert resp.status == 200
            assert "text/html" in resp.headers["Content-Type"]
            html = resp.read().decode("utf-8")
            assert "TaxiFlow V2" in html and "Pipeline Trends" in html
        with opener.open(f"{base}/dashboard/styles.css", timeout=5) as resp:
            assert resp.status == 200 and "text/css" in resp.headers["Content-Type"]
        with opener.open(f"{base}/dashboard/app.js", timeout=5) as resp:
            assert resp.status == 200 and "javascript" in resp.headers["Content-Type"]
        with opener.open(f"{base}/api/dashboard/overview", timeout=5) as resp:
            assert resp.status == 200
            payload = json.loads(resp.read().decode("utf-8"))
            assert payload["architecture"] == "v2-parallel"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

