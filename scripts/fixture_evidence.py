"""Read scoped, published evidence while the fixture databases are still available."""
import json
from datetime import datetime, timedelta
from pathlib import Path

from nyc_taxi_pipeline.warehouse.connection import transaction
from nyc_taxi_pipeline.warehouse.replay_state import rows
from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository


def observe_serving(directory, store, now):
    path = directory / "serving.jsonl"
    if path.exists():
        last = json.loads(path.read_text().splitlines()[-1])
        if now - datetime.fromisoformat(last["at"]) < timedelta(minutes=1):
            return
    with transaction(store.dsn) as db:
        sample = rows(db, """SELECT min(minute_start) AS oldest, max(minute_start) AS newest,
            count(*) AS n FROM stream_serving_60m WHERE scope_id=%s""", (store.scope_id,))[0]
    with path.open("a") as f:
        print(json.dumps(dict(sample, at=now), default=str), file=f)


def matching(events, scope):
    """Exercise the production H3 search separately. Fixture pickups bypass live Q2."""
    from nyc_taxi_pipeline.pipeline.stream.h3_matching import InMemoryH3Matcher, haversine_meters
    matcher = InMemoryH3Matcher(scope, scope)
    pairs, outside = [], []
    first = None
    for event in sorted(events, key=lambda r: r.get("requested_at", "")):
        if event.get("event_type") != "ride_requested" or not event.get("match_eligible"):
            continue
        now = datetime.fromisoformat(event["requested_at"])
        rid = event["request_id"]
        matcher.apply_states([dict(event, scope_id=scope, replay_id=scope, type="request_state",
                                   status="waiting", version=1, expires_at=now + timedelta(seconds=150))])
        if rid not in matcher.requests:
            raise ValueError(f"H3 did not register {rid}")
        partner = matcher.find_partner(rid, now)
        if partner:
            other = partner["request_id"]
            pairs.append(sorted([rid, other]))
            matcher._evict(other)
            matcher._evict(rid)
        elif first and haversine_meters(first["pickup_lat"], first["pickup_lon"],
                                       event["pickup_lat"], event["pickup_lon"]) > 500:
            outside.append(rid)
        first = first or event
    return dict(matched_pairs=pairs, unmatched_due_to_radius_gt_500m=outside)


def collect(directory, ops, analytics, config):
    scope = ops.scope_id
    summary = json.loads((directory / "summary.json").read_text())
    folder = Path(config["replay"]["fixture_path"])
    evidence = dict(case=folder.name, replay_id=ops.replay_id,
                    inputs=json.loads((directory / "fixture-manifest.json").read_text())["inputs"],
                    total_events=(ops.get("run", "replay_done") or {}).get("request_count"),
                    late_sent=ops.get("run", "late_sent"), windows=[])
    repo = StreamRepository(analytics, None)
    for batch in summary["batches"]:
        if batch["publication_status"] == "published":
            start = datetime.fromisoformat(batch["cutoff"]) - timedelta(minutes=15)
            evidence["windows"].append(repo.read_reconciliation(scope, start))
    with transaction(ops.dsn) as db:
        admissions = rows(db, """SELECT payload FROM mvp_state
            WHERE scope_id=%s AND kind='admission'""", (scope,))
        evidence["admissions"] = [{k: r["payload"].get(k) for k in ("decision","reason","event_id")}
                                  for r in admissions]
    if folder.name == "case-01":
        try:
            evidence["h3_matching"] = matching([r["payload"].get("accepted_payload") or {}
                                                 for r in admissions], scope)
        except Exception as exc:
            evidence["matching_error"] = str(exc)
    with transaction(analytics.dsn) as db:
        def query(sql):
            return rows(db, sql, (scope,))
        evidence["baseline"] = rows(db, """SELECT h.* FROM historical_baseline h
            JOIN batch_runs b USING(scope_id,batch_version)
            WHERE h.scope_id=%s AND b.publication_status='published' AND zone_id=161""",
            (config["baseline_scope_id"],))
        evidence["alerts"] = [r["payload"] for r in query(
            "SELECT payload FROM mvp_state WHERE scope_id=%s AND kind='alert'")]
        evidence["gradients"] = query("""SELECT g.* FROM demand_gradients g
            JOIN batch_runs b USING(scope_id,batch_version)
            WHERE g.scope_id=%s AND zone_id=161 AND b.publication_status='published' ORDER BY pair_index""")
        evidence["days"] = query("""SELECT DISTINCT b.cutoff, b.b3_status, a.business_date
            FROM batch_runs b LEFT JOIN daily_pickup_averages a USING(scope_id,batch_version)
            WHERE b.scope_id=%s AND b.publication_status='published'""")
        evidence["wrong_member_dropoffs"] = [r["request_id"] for r in query(
            "SELECT request_id FROM q1_dropoff WHERE scope_id=%s AND status='wrong_member' ORDER BY request_id")]
        evidence["trips"] = query("""SELECT p.trip_id,p.event_time,c.completed_at,c.primary_zone_id
            FROM q1_pickup p JOIN q1_completed_trip c USING(scope_id,replay_id,trip_id) WHERE p.scope_id=%s""")
        evidence["serving"] = query("""SELECT sum(pickup_trip_count) AS pickups
            FROM stream_serving_60m WHERE scope_id=%s AND zone_id=161""")[0]
        evidence["requests"] = query("""SELECT window_start, request_count FROM stream_window_counts
            WHERE scope_id=%s AND zone_id=161""")
    quality = directory / "batch-quality.jsonl"
    if quality.exists():
        evidence["batch_quality"] = [json.loads(line) for line in quality.read_text().splitlines()]
    observations = directory / "serving.jsonl"
    if observations.exists():
        evidence["samples"] = [json.loads(line) for line in observations.read_text().splitlines()]
    (directory / "actual.json").write_text(json.dumps(evidence, indent=2, default=str), encoding="utf8")
