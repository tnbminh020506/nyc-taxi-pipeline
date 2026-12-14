"""Partitioned Q2 consumers share an indexed H3 home-cell projection in PostgreSQL."""
import hashlib
import json
import math
from requests import RequestException
from urllib.parse import quote

from ...warehouse.connection import transaction
from ...warehouse.replay_state import execute, rows


def covered_cells(lat, lon):
    """Cover the entire 500m disk, including cells cut by its boundary (NYC TLC)."""
    import h3
    # A spherical cap is inside this lat/lon bounding box. Inflate by 1% to
    # accommodate the radius used by PostGIS spherical geography.
    delta = 505 / 6_370_000
    dy = math.degrees(delta)
    dx = math.degrees(math.asin(math.sin(delta) / math.cos(math.radians(lat))))
    box = h3.LatLngPoly([(lat-dy, lon-dx), (lat-dy, lon+dx),
                          (lat+dy, lon+dx), (lat+dy, lon-dx)])
    return list(h3.h3shape_to_cells_experimental(box, 9, contain="overlap"))


def apply_state(conn, state):
    import h3
    coordinates = [state.get(field) for field in ("pickup_lon", "pickup_lat", "dropoff_lon", "dropoff_lat")]
    waiting = state["status"] == "waiting" and state.get("match_eligible") and None not in coordinates
    cell = h3.latlng_to_cell(coordinates[1], coordinates[0], 9) if waiting else None
    changed = execute(conn, """
        INSERT INTO q2_request_state AS q(scope_id,request_id,version,home,requested_at,expires_at,pickup,dropoff)
        VALUES (%s,%s,%s,%s,%s,%s,ST_SetSRID(ST_MakePoint(%s,%s),4326),ST_SetSRID(ST_MakePoint(%s,%s),4326))
        ON CONFLICT(scope_id,request_id) DO UPDATE SET version=excluded.version,home=excluded.home,
          expires_at=excluded.expires_at,pickup=excluded.pickup,dropoff=excluded.dropoff
        WHERE q.version < excluded.version
    """, (state["scope_id"],state["request_id"],state["version"],cell,state["requested_at"],state["expires_at"],*coordinates))
    if changed and waiting:
        execute(conn, """INSERT INTO q2_match_work(scope_id,request_id,version) VALUES (%s,%s,%s)
            ON CONFLICT(scope_id,request_id) DO UPDATE SET version=excluded.version,available_at=now()""",
            (state["scope_id"],state["request_id"],state["version"]))


def propose_one(store, api, now, session):
    # Work is committed together with the projection update. If a worker dies
    # after the API call its successor submits the same pair/version identity.
    with transaction(store.dsn) as conn:
        jobs = rows(conn, """SELECT w.*,q.home,ST_Y(q.pickup::geometry) lat,ST_X(q.pickup::geometry) lon
            FROM q2_match_work w JOIN q2_request_state q USING(scope_id,request_id)
            WHERE w.scope_id=%s AND w.available_at<=now() ORDER BY w.available_at,w.request_id LIMIT 1 FOR UPDATE OF w SKIP LOCKED""", (store.scope_id,))
        if not jobs:
            return False
        job = jobs[0]
        if job["home"]:
            matches = rows(conn, """SELECT b.request_id,b.version FROM q2_request_state a JOIN q2_request_state b
                ON a.scope_id=b.scope_id AND b.home=ANY(%s) AND a.request_id<>b.request_id
                WHERE a.scope_id=%s AND a.request_id=%s AND a.version=%s AND a.home IS NOT NULL
                AND greatest(a.requested_at,b.requested_at)<=%s AND least(a.expires_at,b.expires_at)>%s
                AND ST_DWithin(a.pickup,b.pickup,500,false) AND ST_DWithin(a.dropoff,b.dropoff,500,false)
                AND NOT EXISTS (SELECT FROM rejected_pairs r WHERE r.replay_id=%s
                    AND r.request_low_id=least(a.request_id,b.request_id) AND r.request_high_id=greatest(a.request_id,b.request_id))
                ORDER BY b.requested_at,ST_Distance(a.pickup,b.pickup,false),ST_Distance(a.dropoff,b.dropoff,false),b.request_id LIMIT 1""",
                (covered_cells(job["lat"],job["lon"]),store.scope_id,job["request_id"],job["version"],now,now,store.replay_id))
            if matches:
                partner = matches[0]
                versions = {job["request_id"]:job["version"],partner["request_id"]:partner["version"]}
                identity = hashlib.sha256(json.dumps(versions,sort_keys=True).encode()).hexdigest()
                path = f"/replays/{quote(store.replay_id,safe='')}/requests/{quote(job['request_id'],safe='')}/reserve"
                try:
                    response = session.post(api.rstrip("/") + path, json={"partner_id":partner["request_id"],
                        "versions":versions,"idempotency_key":"q2:"+identity}, timeout=10)
                except RequestException:
                    response = None
                if response is None or response.status_code == 404 or response.status_code >= 500:
                    execute(conn, """UPDATE q2_match_work SET available_at=now()+interval '1 second'
                        WHERE scope_id=%s AND request_id=%s""",(store.scope_id,job["request_id"]))
                    return True
                if response.status_code not in (409,422):
                    response.raise_for_status()
        execute(conn,"DELETE FROM q2_match_work WHERE scope_id=%s AND request_id=%s AND version=%s",
                (store.scope_id,job["request_id"],job["version"]))
        return True
