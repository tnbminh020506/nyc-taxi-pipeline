"""Bước 3.2 | Bảo | Giao dịch PostGIS ghép xe 1-1, điều phối, gia hạn và pickup outbox.

Tasks thực hiện (docs/guide/warehouse/):
- Task 05 (05-matching-transactions.md): 3.2 · Giao dịch điều phối và pickup outbox (ST_DWithin 500m, reserve_pair, commit_dispatch, start_solo, reject_pair, extend_request, expire_requests).
- Task 06 (06-schedule-retention.md): Sơ đồ · Tạo đồng thời pickup_outbox, scheduled_events và transition_journal trong cùng transaction chốt trip.
"""
from __future__ import annotations

import json
import math
import logging
import uuid
from datetime import timedelta
from hashlib import sha256
from typing import Any, Dict, List, Optional, Tuple, Union

from nyc_taxi_pipeline.warehouse.connection import (
    managed_connection,
    parse_iso_timestamp,
    read_sql,
    transaction,
)

log = logging.getLogger(__name__)


EARTH_RADIUS_M = 6_371_008.8


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Spherical Haversine distance in meters (0 PostGIS, matches PostGIS sphere)."""
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp * 0.5) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl * 0.5) ** 2
    return 2.0 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))


def _j(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, default=str)


def _write_journal(
    cur: Any,
    *,
    replay_id: str,
    entity_type: str,
    entity_id: str,
    action: str,
    from_status: Optional[str],
    to_status: Optional[str],
    idempotency_key: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
    occurred_at: Optional[str] = None,
) -> None:
    cur.execute(
        """
        INSERT INTO transition_journal (
            replay_id, entity_type, entity_id, action,
            from_status, to_status, idempotency_key, details, occurred_at
        )
        VALUES (
            %(replay_id)s, %(entity_type)s, %(entity_id)s, %(action)s,
            %(from_status)s, %(to_status)s, %(idempotency_key)s, %(details)s::jsonb,
            COALESCE(%(occurred_at)s::TIMESTAMPTZ, NOW())
        )
        """,
        {
            "replay_id": replay_id,
            "entity_type": entity_type,
            "entity_id": entity_id,
            "action": action,
            "from_status": from_status,
            "to_status": to_status,
            "idempotency_key": idempotency_key,
            "details": _j(details or {}),
            "occurred_at": occurred_at,
        },
    )


def register_ride_request(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    request_id: str,
    requested_at: Any,
    pickup_zone_id: int,
    dropoff_zone_id: Optional[int] = None,
    pickup_lat: Optional[float] = None,
    pickup_lon: Optional[float] = None,
    dropoff_lat: Optional[float] = None,
    dropoff_lon: Optional[float] = None,
    source_duration_seconds: Optional[float] = None,
    initial_wait_seconds: int = 180,
    scope_id: Optional[str] = None,
    source_file: Optional[str] = None,
    source_record_id: Optional[str] = None,
    coordinates_simulated: bool = False,
    match_eligible: bool = True,
    ineligible_reason: Optional[str] = None,
    consent_reference: Optional[str] = None,
) -> Dict[str, Any]:
    """Đăng ký yêu cầu đặt xe mới vào ride_requests (idempotent theo (replay_id, request_id))."""
    req_dt = parse_iso_timestamp(requested_at)
    exp_dt = req_dt + timedelta(seconds=int(initial_wait_seconds))
    has_pickup_pt = pickup_lat is not None and pickup_lon is not None
    has_dropoff_pt = dropoff_lat is not None and dropoff_lon is not None

    sql = """
    INSERT INTO ride_requests (
        replay_id, request_id, scope_id, source_file, source_record_id,
        requested_at, pickup_zone_id, dropoff_zone_id,
        pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
        coordinates_simulated, source_duration_seconds,
        match_eligible, ineligible_reason,
        status, expires_at, consent_reference
    )
    VALUES (
        %(replay_id)s, %(request_id)s, %(scope_id)s, %(source_file)s, %(source_record_id)s,
        %(requested_at)s, %(pickup_zone_id)s, %(dropoff_zone_id)s,
        %(pickup_lat)s, %(pickup_lon)s, %(dropoff_lat)s, %(dropoff_lon)s,
        %(coordinates_simulated)s, %(source_duration_seconds)s,
        %(match_eligible)s, %(ineligible_reason)s,
        'waiting', %(expires_at)s, %(consent_reference)s
    )
    ON CONFLICT (replay_id, request_id) DO NOTHING
    RETURNING status, version, expires_at;
    """
    params = {
        "replay_id": replay_id.strip(),
        "request_id": request_id.strip(),
        "scope_id": scope_id.strip() if scope_id else None,
        "source_file": source_file,
        "source_record_id": source_record_id,
        "requested_at": req_dt.isoformat(),
        "pickup_zone_id": int(pickup_zone_id),
        "dropoff_zone_id": int(dropoff_zone_id) if dropoff_zone_id is not None else None,
        "pickup_lat": float(pickup_lat) if pickup_lat is not None else None,
        "pickup_lon": float(pickup_lon) if pickup_lon is not None else None,
        "dropoff_lat": float(dropoff_lat) if dropoff_lat is not None else None,
        "dropoff_lon": float(dropoff_lon) if dropoff_lon is not None else None,
        "has_pickup_pt": has_pickup_pt,
        "has_dropoff_pt": has_dropoff_pt,
        "coordinates_simulated": bool(coordinates_simulated),
        "source_duration_seconds": float(source_duration_seconds) if source_duration_seconds is not None else None,
        "match_eligible": bool(match_eligible and has_pickup_pt and has_dropoff_pt
                               and source_duration_seconds is not None
                               and math.isfinite(float(source_duration_seconds))
                               and float(source_duration_seconds) >= 0),
        "ineligible_reason": ineligible_reason,
        "expires_at": exp_dt.isoformat(),
        "consent_reference": consent_reference,
    }

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            if row is not None:
                _write_journal(
                    cur,
                    replay_id=params["replay_id"],
                    entity_type="ride_request",
                    entity_id=params["request_id"],
                    action="registered",
                    from_status=None,
                    to_status="waiting",
                    occurred_at=req_dt.isoformat(),
                )
                return {
                    "replay_id": params["replay_id"],
                    "request_id": params["request_id"],
                    "status": row[0],
                    "version": int(row[1]),
                    "expires_at": row[2].isoformat(),
                    "created": True,
                }
            cur.execute(
                "SELECT status, version, expires_at FROM ride_requests WHERE replay_id = %s AND request_id = %s",
                (params["replay_id"], params["request_id"]),
            )
            existing = cur.fetchone()
            if existing is None:
                return {"replay_id": replay_id, "request_id": request_id, "status":"retired", "created":False}
            return {
                "replay_id": params["replay_id"],
                "request_id": params["request_id"],
                "status": existing[0],
                "version": int(existing[1]),
                "expires_at": existing[2].isoformat(),
                "created": False,
            }


def find_candidates(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    request_id: str,
    now: Any,
    pickup_radius_m: float = 500.0,
    dropoff_radius_m: float = 500.0,
    limit: int = 20,
) -> List[Dict[str, Any]]:
    """Tìm danh sách ứng viên ghép 1-1 bằng PostGIS ST_DWithin (đón & đến <= 500m, không lọc theo zone)."""
    sql = read_sql("operations/matching.sql")
    now_iso = parse_iso_timestamp(now).isoformat()
    with managed_connection(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "replay_id": replay_id.strip(),
                    "request_id": request_id.strip(),
                    "now": now_iso,
                    "pickup_radius_m": float(pickup_radius_m),
                    "dropoff_radius_m": float(dropoff_radius_m),
                    "limit": int(limit),
                },
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]


def reserve_pair(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    request_a_id: str,
    request_b_id: str,
    now: Any,
    proposal_id: Optional[str] = None,
    expected_version_a: Optional[int] = None,
    expected_version_b: Optional[int] = None,
    pickup_radius_m: float = 500.0,
    dropoff_radius_m: float = 500.0,
) -> Dict[str, Any]:
    """Khóa hai request theo thứ tự ID ổn định, kiểm tra bán kính 500m & hạn rồi tạo đề xuất pending."""
    rid = replay_id.strip()
    ra = request_a_id.strip()
    rb = request_b_id.strip()
    if ra == rb:
        raise ValueError("Không thể ghép một request với chính nó")
    now_dt = parse_iso_timestamp(now)
    now_iso = now_dt.isoformat()
    low_id, high_id = (ra, rb) if ra < rb else (rb, ra)
    pid = proposal_id or f"prop-{uuid.uuid4().hex[:12]}"

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            # Khóa 2 dòng theo thứ tự ID tăng dần để chống deadlock (thuần B-Tree, 0 PostGIS)
            cur.execute(
                """
                SELECT request_id, status, expires_at, version, match_eligible,
                       scope_id, requested_at, pickup_lat, pickup_lon, dropoff_lat, dropoff_lon
                FROM ride_requests
                WHERE replay_id = %s AND request_id IN (%s, %s)
                ORDER BY request_id ASC
                FOR UPDATE
                """,
                (rid, low_id, high_id),
            )
            fetched = {
                r[0]: {
                    "status": r[1],
                    "expires_at": r[2],
                    "version": int(r[3]),
                    "eligible": bool(r[4]),
                    "scope_id": r[5],
                    "requested_at": r[6],
                    "pickup_lat": r[7],
                    "pickup_lon": r[8],
                    "dropoff_lat": r[9],
                    "dropoff_lon": r[10],
                }
                for r in cur.fetchall()
            }
            locked = {
                k: {"status": v["status"], "expires_at": v["expires_at"], "version": v["version"], "eligible": v["eligible"]}
                for k, v in fetched.items()
            }
            if ra not in locked or rb not in locked:
                return {"ok": False, "conflict_reason": "request_not_found", "states": locked}

            if expected_version_a is not None and locked[ra]["version"] != expected_version_a:
                return {"ok": False, "conflict_reason": "version_mismatch", "states": locked}
            if expected_version_b is not None and locked[rb]["version"] != expected_version_b:
                return {"ok": False, "conflict_reason": "version_mismatch", "states": locked}

            for req_key in (ra, rb):
                st = locked[req_key]
                if st["status"] != "waiting" or not st["eligible"] or st["expires_at"] <= now_dt:
                    return {"ok": False, "conflict_reason": "request_not_available", "states": locked}

            cur.execute(
                "SELECT 1 FROM rejected_pairs WHERE replay_id = %s AND request_low_id = %s AND request_high_id = %s",
                (rid, low_id, high_id),
            )
            if cur.fetchone() is not None:
                return {"ok": False, "conflict_reason": "pair_previously_rejected", "states": locked}

            fa, fb = fetched[ra], fetched[rb]
            coords = (
                fa["pickup_lat"], fa["pickup_lon"], fa["dropoff_lat"], fa["dropoff_lon"],
                fb["pickup_lat"], fb["pickup_lon"], fb["dropoff_lat"], fb["dropoff_lon"],
            )
            if (
                fa["scope_id"] != fb["scope_id"]
                or max(fa["requested_at"], fb["requested_at"]) > now_dt
                or any(v is None for v in coords)
            ):
                return {"ok": False, "conflict_reason": "missing_coordinates", "states": locked}
            p_dist = haversine_meters(fa["pickup_lat"], fa["pickup_lon"], fb["pickup_lat"], fb["pickup_lon"])
            d_dist = haversine_meters(fa["dropoff_lat"], fa["dropoff_lon"], fb["dropoff_lat"], fb["dropoff_lon"])
            if p_dist > pickup_radius_m or d_dist > dropoff_radius_m:
                return {
                    "ok": False,
                    "conflict_reason": "distance_exceeded",
                    "pickup_distance_m": p_dist,
                    "dropoff_distance_m": d_dist,
                }

            cur.execute(
                """
                INSERT INTO match_proposals (
                    proposal_id, replay_id, request_a_id, request_b_id,
                    pickup_distance_m, dropoff_distance_m, status, version
                )
                VALUES (%s, %s, %s, %s, %s, %s, 'pending', 1)
                """,
                (pid, rid, ra, rb, p_dist, d_dist),
            )
            cur.execute(
                """
                UPDATE ride_requests
                SET status = 'reserved', version = version + 1, updated_at = NOW()
                WHERE replay_id = %s AND request_id IN (%s, %s)
                """,
                (rid, low_id, high_id),
            )
            _write_journal(
                cur,
                replay_id=rid,
                entity_type="match_proposal",
                entity_id=pid,
                action="reserved",
                from_status=None,
                to_status="pending",
                details={"request_a_id": ra, "request_b_id": rb, "pickup_distance_m": p_dist, "dropoff_distance_m": d_dist},
                occurred_at=now_iso,
            )

    return {
        "ok": True,
        "proposal_id": pid,
        "replay_id": rid,
        "request_a_id": ra,
        "request_b_id": rb,
        "pickup_distance_m": p_dist,
        "dropoff_distance_m": d_dist,
        "status": "pending",
        "version": 1,
    }


def _create_trip_outbox_and_schedules(
    cur: Any,
    *,
    replay_id: str,
    scope_id: Optional[str],
    trip_mode: str,
    proposal_id: Optional[str],
    members: List[Dict[str, Any]],
    started_at: Any,
    idempotency_key: str,
    defer_schedule: bool = False,
) -> Dict[str, Any]:
    """Tạo trips, trip_requests, 1 pickup_outbox và N scheduled_events trong cùng transaction."""
    trip_id = f"trip-{uuid.uuid4().hex[:12]}"
    outbox_id = f"outbox-{uuid.uuid4().hex[:12]}"
    pickup_event_id = f"evt-pickup-{trip_id}"
    start_dt = parse_iso_timestamp(started_at)
    start_iso = start_dt.isoformat()

    # Thứ tự phục vụ ổn định: requested_at ASC, request_id ASC
    first = min(members, key=lambda m: (m["requested_at"], m["request_id"]))
    for member in members:
        duration = member["source_duration_seconds"]
        if duration is None or not math.isfinite(float(duration)) or float(duration) < 0:
            raise ValueError(f"source_duration_seconds không hợp lệ cho request {member['request_id']}")
    ordered = sorted(members, key=lambda m: (m["source_duration_seconds"], m["request_id"]))
    has_pt = first["pickup_lat"] is not None and first["pickup_lon"] is not None

    cur.execute(
        """
        INSERT INTO trips (
            trip_id, replay_id, scope_id, trip_mode, proposal_id,
            pickup_zone_id, pickup_lat, pickup_lon,
            trip_started_at, status, idempotency_key
        )
        VALUES (
            %(trip_id)s, %(replay_id)s, %(scope_id)s, %(trip_mode)s, %(proposal_id)s,
            %(pickup_zone_id)s, %(pickup_lat)s, %(pickup_lon)s,
            %(trip_started_at)s, 'active', %(idempotency_key)s
        )
        """,
        {
            "trip_id": trip_id,
            "replay_id": replay_id,
            "scope_id": scope_id,
            "trip_mode": trip_mode,
            "proposal_id": proposal_id,
            "pickup_zone_id": first["pickup_zone_id"],
            "pickup_lat": first["pickup_lat"],
            "pickup_lon": first["pickup_lon"],
            "has_pt": has_pt,
            "trip_started_at": start_iso,
            "idempotency_key": idempotency_key,
        },
    )

    request_ids: List[str] = []
    scheduled_ids: List[str] = []
    plan = []
    for idx, mem in enumerate(ordered, start=1):
        duration = float(mem["source_duration_seconds"])
        due_dt = start_dt + timedelta(seconds=duration)
        due_iso = due_dt.isoformat()
        sched_id = f"sched-{trip_id}-{idx}"
        drop_event_id = f"evt-dropoff-{trip_id}-{mem['request_id']}"
        request_ids.append(mem["request_id"])
        scheduled_ids.append(sched_id)

        cur.execute(
            """
            INSERT INTO trip_requests (
                replay_id, request_id, trip_id, member_order, consent_reference,
                dropoff_zone_id, dropoff_lat, dropoff_lon, source_duration_seconds, status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, 'in_progress')
            """,
            (
                replay_id,
                mem["request_id"],
                trip_id,
                idx,
                mem.get("consent_reference"),
                mem.get("dropoff_zone_id"),
                mem.get("dropoff_lat"),
                mem.get("dropoff_lon"),
                duration,
            ),
        )

        dropoff_payload = {
            "schema_version": 2,
            "event_type": "dropoff_completed",
            "event_id": drop_event_id,
            "replay_id": replay_id,
            "scope_id": scope_id or replay_id,
            "source_kind": "simulator",
            "trip_id": trip_id,
            "request_id": mem["request_id"],
            "scheduled_event_id": sched_id,
            "dropoff_zone_id": mem.get("dropoff_zone_id"),
            "dropoff_lat": mem.get("dropoff_lat"),
            "dropoff_lon": mem.get("dropoff_lon"),
            "event_at": due_iso,
            "completed_at": due_iso,
        }
        if defer_schedule:
            plan.append({"duration": duration, "event": dropoff_payload})
            continue
        cur.execute(
            """
            INSERT INTO scheduled_events (
                scheduled_event_id, event_id, replay_id, scope_id,
                trip_id, request_id, trip_started_at, due_at,
                source_duration_seconds, payload, status
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, 'pending')
            """,
            (
                sched_id,
                drop_event_id,
                replay_id,
                scope_id,
                trip_id,
                mem["request_id"],
                start_iso,
                due_iso,
                duration,
                _j(dropoff_payload),
            ),
        )

    pickup_payload = {
        "schema_version": 2,
        "event_type": "pickup_completed",
        "event_id": pickup_event_id,
        "outbox_id": outbox_id,
        "replay_id": replay_id,
        "scope_id": scope_id or replay_id,
        "source_kind": "dispatch",
        "trip_id": trip_id,
        "request_ids": request_ids,
        "dropoff_ordered": True,
        "trip_mode": trip_mode,
        "pickup_zone_id": first["pickup_zone_id"],
        "pickup_lat": first["pickup_lat"],
        "pickup_lon": first["pickup_lon"],
        "event_at": start_iso,
        "picked_up_at": start_iso,
    }
    if defer_schedule:
        pickup_payload["demo_plan"] = plan
    cur.execute(
        """
        INSERT INTO pickup_outbox (
            outbox_id, event_id, replay_id, scope_id, trip_id, picked_up_at, payload, status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, 'pending')
        """,
        (outbox_id, pickup_event_id, replay_id, scope_id, trip_id, start_iso, _j(pickup_payload)),
    )

    return {
        "trip_id": trip_id,
        "trip_mode": trip_mode,
        "outbox_id": outbox_id,
        "scheduled_event_ids": scheduled_ids,
        "request_ids": request_ids,
    }


def lock_dispatch_key(cur, replay, key):
    cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (_j(["trip", replay, key]),))


def _dispatch_retry(cur, replay, key, identity):
    """Serialize first use of one key, even when the two calls target different requests."""
    if not key:
        raise ValueError("idempotency_key must not be empty")
    signature = sha256(_j(identity).encode()).hexdigest()
    lock_dispatch_key(cur, replay, key)
    cur.execute("""
        SELECT result_payload FROM dedup_ledger
        WHERE replay_id=%s AND dedup_kind='idempotency' AND dedup_key=%s
    """, (replay, key))
    row = cur.fetchone()
    if row is None:
        return signature, None
    saved = dict(row[0] or {})
    if saved.pop("signature", None) != signature:
        return signature, {"ok": False, "conflict_reason": "idempotency_conflict"}
    return signature, {"ok": True, "idempotent_replay": True, **saved}


def _record_dispatch(cur, replay, key, signature, created):
    cur.execute("""
        INSERT INTO dedup_ledger (replay_id, dedup_kind, dedup_key, result_ref, result_payload)
        VALUES (%s, 'idempotency', %s, %s, %s::jsonb)
    """, (replay, key, created["trip_id"], _j(dict(created, signature=signature))))


def commit_dispatch(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    proposal_id: str,
    consent_a_ref: str,
    consent_b_ref: str,
    now: Any,
    idempotency_key: str,
    expected_version: Optional[int] = None,
    defer_schedule: bool = False,
    solo_priority_window_seconds: float = 0,
) -> Dict[str, Any]:
    """Giữ cặp đã đồng ý trong thời gian ưu tiên đi riêng, sau đó mới tạo chuyến và outbox."""
    rid = replay_id.strip()
    pid = proposal_id.strip()
    ikey = idempotency_key.strip()
    if not consent_a_ref or not consent_a_ref.strip() or not consent_b_ref or not consent_b_ref.strip():
        raise ValueError("Bắt buộc phải có đủ hai bằng chứng đồng ý (consent_a_ref và consent_b_ref)")
    now_dt = parse_iso_timestamp(now)

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            identity = ("commit_dispatch", pid, consent_a_ref.strip(), consent_b_ref.strip(), expected_version)
            signature, retry = _dispatch_retry(cur, rid, ikey, identity)
            if retry is not None:
                return retry

            cur.execute(
                """
                SELECT request_a_id, request_b_id, status, version, solo_until, consent_a_ref, consent_b_ref
                FROM match_proposals
                WHERE proposal_id = %s AND replay_id = %s
                FOR UPDATE
                """,
                (pid, rid),
            )
            prop = cur.fetchone()
            if prop is None:
                return {"ok": False, "conflict_reason": "proposal_not_found"}

            ra, rb, prop_status, prop_ver = prop[0], prop[1], prop[2], int(prop[3])
            if expected_version is not None and prop_ver != expected_version:
                return {"ok": False, "conflict_reason": "version_mismatch", "current_status": prop_status, "current_version": prop_ver}
            if prop_status != "pending":
                return {"ok": False, "conflict_reason": "proposal_not_pending", "current_status": prop_status, "current_version": prop_ver}

            solo_until = prop[4]
            if solo_until is not None:
                if (consent_a_ref.strip(), consent_b_ref.strip()) != prop[5:7]:
                    return {"ok": False, "conflict_reason": "invalid_consent"}
                if now_dt <= solo_until:
                    return {"ok": True, "trip_id": None, "solo_until": solo_until.isoformat()}

            low_id, high_id = (ra, rb) if ra < rb else (rb, ra)
            cur.execute(
                """
                SELECT
                    request_id, scope_id, requested_at, pickup_zone_id, dropoff_zone_id,
                    pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
                    source_duration_seconds, status, expires_at, version, consent_reference
                FROM ride_requests
                WHERE replay_id = %s AND request_id IN (%s, %s)
                ORDER BY request_id ASC
                FOR UPDATE
                """,
                (rid, low_id, high_id),
            )
            req_rows = {}
            for r in cur.fetchall():
                req_rows[r[0]] = {
                    "request_id": r[0],
                    "scope_id": r[1],
                    "requested_at": r[2],
                    "pickup_zone_id": r[3],
                    "dropoff_zone_id": r[4],
                    "pickup_lat": r[5],
                    "pickup_lon": r[6],
                    "dropoff_lat": r[7],
                    "dropoff_lon": r[8],
                    "source_duration_seconds": r[9],
                    "status": r[10],
                    "expires_at": r[11],
                    "version": int(r[12]),
                    "consent_reference": r[13],
                }

            for req_key, consent in ((ra, consent_a_ref.strip()), (rb, consent_b_ref.strip())):
                st = req_rows.get(req_key)
                # The wait deadline applies to the decision, not to the worker that
                # commits an already-approved pair after its priority interval.
                if st is None or st["status"] != "reserved" or (solo_until is None and st["expires_at"] <= now_dt):
                    return {"ok": False, "conflict_reason": "request_expired_or_invalid", "states": {k: v["status"] for k, v in req_rows.items()}}
                if st["consent_reference"] and st["consent_reference"] != consent:
                    return {"ok": False, "conflict_reason": "invalid_consent"}

            req_rows[ra]["consent_reference"] = consent_a_ref.strip()
            req_rows[rb]["consent_reference"] = consent_b_ref.strip()

            if solo_until is None and solo_priority_window_seconds > 0:
                solo_until = now_dt + timedelta(seconds=solo_priority_window_seconds)
                cur.execute("""
                    UPDATE match_proposals SET solo_until=%s, consent_a_ref=%s, consent_b_ref=%s,
                        version=version+1, updated_at=now()
                    WHERE proposal_id=%s
                """, (solo_until, consent_a_ref.strip(), consent_b_ref.strip(), pid))
                _write_journal(cur, replay_id=rid, entity_type="match_proposal", entity_id=pid,
                               action="both_consented", from_status="pending", to_status="pending",
                               occurred_at=now_dt.isoformat(), details={"solo_until": solo_until.isoformat()})
                return {"ok": True, "trip_id": None, "solo_until": solo_until.isoformat()}

            created = _create_trip_outbox_and_schedules(
                cur,
                replay_id=rid,
                scope_id=req_rows[ra]["scope_id"] or req_rows[rb]["scope_id"],
                trip_mode="shared",
                proposal_id=pid,
                members=[req_rows[ra], req_rows[rb]],
                started_at=now_dt,
                defer_schedule=defer_schedule,
                idempotency_key=ikey,
            )

            _record_dispatch(cur, rid, ikey, signature, created)
            cur.execute(
                """
                UPDATE match_proposals
                SET status = 'confirmed', consent_a_ref = %s, consent_b_ref = %s,
                    version = version + 1, updated_at = NOW()
                WHERE proposal_id = %s
                """,
                (consent_a_ref.strip(), consent_b_ref.strip(), pid),
            )
            cur.execute(
                """
                UPDATE ride_requests
                SET status = 'matched', version = version + 1, updated_at = NOW()
                WHERE replay_id = %s AND request_id IN (%s, %s)
                """,
                (rid, low_id, high_id),
            )
            _write_journal(
                cur,
                replay_id=rid,
                entity_type="trip",
                entity_id=created["trip_id"],
                action="commit_dispatch",
                from_status="pending",
                to_status="active",
                idempotency_key=ikey,
                details={"proposal_id": pid, "request_ids": created["request_ids"]},
                occurred_at=now_dt.isoformat(),
            )

    return {"ok": True, "idempotent_replay": False, **created}


def start_solo(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    request_id: str,
    now: Any,
    idempotency_key: str,
    expected_version: Optional[int] = None,
    consent_reference: Optional[str] = None,
    defer_schedule: bool = False,
) -> Dict[str, Any]:
    """Khách chốt đi riêng: giải phóng đề xuất đang pending (nếu có) và tạo trip solo + outbox + 1 lịch trả."""
    rid = replay_id.strip()
    req_id = request_id.strip()
    ikey = idempotency_key.strip()
    now_dt = parse_iso_timestamp(now)

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            identity = ("start_solo", req_id, consent_reference, expected_version)
            signature, retry = _dispatch_retry(cur, rid, ikey, identity)
            if retry is not None:
                return retry

            # Lock a pending proposal before either member, as in commit_dispatch.
            cur.execute("""
                SELECT proposal_id, request_a_id, request_b_id, solo_until FROM match_proposals
                WHERE replay_id = %s AND status = 'pending' AND %s IN (request_a_id, request_b_id)
                ORDER BY proposal_id FOR UPDATE
            """, (rid, req_id))
            proposals = cur.fetchall()
            if any(until and now_dt > until for _, _, _, until in proposals):
                return {"ok": False, "conflict_reason": "solo_window_closed"}
            members = [req_id] + [member for _, a, b, _ in proposals for member in (a, b) if member != req_id]
            cur.execute(
                """
                SELECT
                    request_id, scope_id, requested_at, pickup_zone_id, dropoff_zone_id,
                    pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
                    source_duration_seconds, status, expires_at, version, consent_reference
                FROM ride_requests
                WHERE replay_id = %s AND request_id = ANY(%s)
                ORDER BY request_id FOR UPDATE
                """,
                (rid, members),
            )
            r = next((row for row in cur.fetchall() if row[0] == req_id), None)
            if r is None:
                return {"ok": False, "conflict_reason": "request_not_found"}
            status, ver = r[10], int(r[12])
            if expected_version is not None and ver != expected_version:
                # A solo request can race either the same passenger's consent or
                # the partner's solo action. Accept only that specific transition.
                allowed = {"waiting": "partner_started_solo", "awaiting_extension": "partner_started_solo",
                           "reserved": "consented"}
                cur.execute("""
                    SELECT 1 FROM transition_journal
                    WHERE replay_id=%s AND entity_type='ride_request' AND entity_id=%s
                      AND action=%s AND details->>'version'=%s
                """, (rid, req_id, allowed.get(status), str(ver)))
                if ver != expected_version + 1 or not cur.fetchone():
                    return {"ok": False, "conflict_reason": "version_mismatch", "current_status": status, "current_version": ver}
            if status not in ("waiting", "reserved", "awaiting_extension"):
                return {"ok": False, "conflict_reason": "invalid_request_status", "current_status": status, "current_version": ver}

            if status == "reserved" and not proposals:
                return {"ok": False, "conflict_reason": "version_mismatch", "current_version": ver}
            for prop_id, ra, rb, _ in proposals:
                partner_id = rb if ra == req_id else ra
                cur.execute(
                    "UPDATE match_proposals SET status = 'cancelled', version = version + 1, updated_at = NOW() WHERE proposal_id = %s",
                    (prop_id,),
                )
                cur.execute(
                    """
                    UPDATE ride_requests
                    SET status = CASE WHEN expires_at > %s::TIMESTAMPTZ THEN 'waiting' ELSE 'awaiting_extension' END,
                        consent_reference = NULL, version = version + 1, updated_at = NOW()
                    WHERE replay_id = %s AND request_id = %s AND status = 'reserved'
                    RETURNING status, version
                    """,
                    (now_dt.isoformat(), rid, partner_id),
                )
                released = cur.fetchone()
                if released:
                    _write_journal(cur, replay_id=rid, entity_type="ride_request", entity_id=partner_id,
                                   action="partner_started_solo", from_status="reserved", to_status=released[0],
                                   occurred_at=now_dt.isoformat(), details={"proposal_id": prop_id, "version": released[1]})

            mem = {
                "request_id": r[0],
                "scope_id": r[1],
                "requested_at": r[2],
                "pickup_zone_id": r[3],
                "dropoff_zone_id": r[4],
                "pickup_lat": r[5],
                "pickup_lon": r[6],
                "dropoff_lat": r[7],
                "dropoff_lon": r[8],
                "source_duration_seconds": r[9],
                "consent_reference": consent_reference or r[13],
            }
            created = _create_trip_outbox_and_schedules(
                cur,
                replay_id=rid,
                scope_id=mem["scope_id"],
                trip_mode="solo",
                proposal_id=None,
                members=[mem],
                started_at=now_dt,
                defer_schedule=defer_schedule,
                idempotency_key=ikey,
            )
            _record_dispatch(cur, rid, ikey, signature, created)
            cur.execute(
                """UPDATE ride_requests SET status='solo', consent_reference=%s, version=version+1, updated_at=NOW()
                   WHERE replay_id=%s AND request_id=%s""", (consent_reference, rid, req_id),
            )
            _write_journal(
                cur,
                replay_id=rid,
                entity_type="trip",
                entity_id=created["trip_id"],
                action="start_solo",
                from_status=status,
                to_status="active",
                idempotency_key=ikey,
                details={"request_id": req_id},
                occurred_at=now_dt.isoformat(),
            )

    return {"ok": True, "idempotent_replay": False, **created}


def reject_pair(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    proposal_id: str,
    rejected_by_request_id: Optional[str],
    now: Any,
    expected_version: Optional[int] = None,
) -> Dict[str, Any]:
    """Từ chối chủ động cặp ghép: hủy đề xuất, lưu cặp chuẩn hóa vào rejected_pairs (chặn cả B-A) và thả 2 khách."""
    rid = replay_id.strip()
    pid = proposal_id.strip()
    now_iso = parse_iso_timestamp(now).isoformat()

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT request_a_id, request_b_id, status, version, solo_until FROM match_proposals WHERE proposal_id = %s AND replay_id = %s FOR UPDATE",
                (pid, rid),
            )
            prop = cur.fetchone()
            if prop is None:
                return {"ok": False, "conflict_reason": "proposal_not_found"}
            ra, rb, status, ver = prop[0], prop[1], prop[2], int(prop[3])
            if expected_version is not None and ver != expected_version:
                return {"ok": False, "conflict_reason": "version_mismatch", "current_status": status, "current_version": ver}
            if status != "pending" or prop[4] is not None:
                return {"ok": False, "conflict_reason": "proposal_not_pending", "current_status": status, "current_version": ver}

            low_id, high_id = (ra, rb) if ra < rb else (rb, ra)
            cur.execute("""
                SELECT request_id FROM ride_requests WHERE replay_id=%s AND request_id IN (%s,%s)
                ORDER BY request_id FOR UPDATE
            """, (rid, low_id, high_id))
            cur.execute(
                "UPDATE match_proposals SET status = 'rejected', version = version + 1, updated_at = NOW() WHERE proposal_id = %s",
                (pid,),
            )
            cur.execute(
                """
                INSERT INTO rejected_pairs (replay_id, request_low_id, request_high_id, proposal_id, rejected_by_request_id, rejected_at)
                VALUES (%s, %s, %s, %s, %s, %s::TIMESTAMPTZ)
                ON CONFLICT (replay_id, request_low_id, request_high_id) DO NOTHING
                """,
                (rid, low_id, high_id, pid, rejected_by_request_id.strip() if rejected_by_request_id else None, now_iso),
            )
            cur.execute(
                """
                UPDATE ride_requests
                SET status = CASE WHEN expires_at > %s::TIMESTAMPTZ THEN 'waiting' ELSE 'awaiting_extension' END,
                    consent_reference = NULL, version = version + 1, updated_at = NOW()
                WHERE replay_id = %s AND request_id IN (%s, %s) AND status = 'reserved'
                """,
                (now_iso, rid, low_id, high_id),
            )
            _write_journal(
                cur,
                replay_id=rid,
                entity_type="match_proposal",
                entity_id=pid,
                action="rejected",
                from_status="pending",
                to_status="rejected",
                details={"rejected_by": rejected_by_request_id, "pair": [low_id, high_id]},
                occurred_at=now_iso,
            )

    return {"ok": True, "proposal_id": pid, "status": "rejected", "blocked_pair": [low_id, high_id]}


def extend_request(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    request_id: str,
    now: Any,
    extension_seconds: int,
    expected_version: Optional[int] = None,
) -> Dict[str, Any]:
    """Gia hạn thời gian chờ ghép (không giới hạn số lần; extension_seconds cấu hình trước demo)."""
    if extension_seconds <= 0:
        raise ValueError("extension_seconds phải > 0")
    rid = replay_id.strip()
    req_id = request_id.strip()
    now_dt = parse_iso_timestamp(now)

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT status, expires_at, extension_count, version FROM ride_requests WHERE replay_id = %s AND request_id = %s FOR UPDATE",
                (rid, req_id),
            )
            row = cur.fetchone()
            if row is None:
                return {"ok": False, "conflict_reason": "request_not_found"}
            status, old_exp, ext_cnt, ver = row[0], row[1], int(row[2]), int(row[3])
            if expected_version is not None and ver != expected_version:
                return {"ok": False, "conflict_reason": "version_mismatch", "current_status": status, "current_version": ver}
            if status not in ("awaiting_extension", "waiting"):
                return {"ok": False, "conflict_reason": "cannot_extend_status", "current_status": status, "current_version": ver}

            base_time = max(old_exp, now_dt)
            new_exp = base_time + timedelta(seconds=int(extension_seconds))
            cur.execute(
                """
                UPDATE ride_requests
                SET status = 'waiting',
                    expires_at = %s::TIMESTAMPTZ,
                    extension_count = extension_count + 1,
                    version = version + 1,
                    updated_at = NOW()
                WHERE replay_id = %s AND request_id = %s
                """,
                (new_exp.isoformat(), rid, req_id),
            )
            _write_journal(
                cur,
                replay_id=rid,
                entity_type="ride_request",
                entity_id=req_id,
                action="extended",
                from_status=status,
                to_status="waiting",
                details={"extension_seconds": int(extension_seconds), "new_expires_at": new_exp.isoformat()},
                occurred_at=now_dt.isoformat(),
            )

    return {
        "ok": True,
        "request_id": req_id,
        "status": "waiting",
        "expires_at": new_exp.isoformat(),
        "extension_count": ext_cnt + 1,
        "version": ver + 1,
    }


def expire_requests(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    now: Any,
) -> Dict[str, Any]:
    """Đánh dấu hết hạn chờ -> awaiting_extension (KHÔNG tự đi riêng, KHÔNG ghi rejected_pairs; thả đối tác còn hạn)."""
    rid = replay_id.strip()
    now_iso = parse_iso_timestamp(now).isoformat()
    expired_ids: List[str] = []
    expired_proposals: List[str] = []

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            # Commit, consent, solo and expiration all take proposals before members.
            # A busy pair stays intact for the next sweep if the other writer aborts.
            cur.execute("""
                SELECT p.proposal_id, p.request_a_id, p.request_b_id FROM match_proposals p
                WHERE p.replay_id=%s AND p.status='pending' AND p.solo_until IS NULL AND EXISTS (
                    SELECT 1 FROM ride_requests r WHERE r.replay_id=p.replay_id
                    AND r.request_id IN (p.request_a_id,p.request_b_id) AND r.status='reserved'
                    AND r.expires_at <= %s::timestamptz
                )
                ORDER BY p.proposal_id FOR UPDATE OF p SKIP LOCKED
            """, (rid, now_iso))
            proposals = cur.fetchall()
            members = [member for _, a, b in proposals for member in (a, b)]
            cur.execute("""
                SELECT request_id, status, expires_at <= %s::timestamptz
                FROM ride_requests WHERE replay_id=%s AND (
                    (status='waiting' AND expires_at <= %s::timestamptz)
                    OR (status='reserved' AND request_id=ANY(%s))
                ) ORDER BY request_id FOR UPDATE
            """, (now_iso, rid, now_iso, members))
            due_rows = [(req, state) for req, state, due in cur.fetchall() if due]
            if not due_rows:
                return {"expired_requests": [], "expired_proposals": []}

            expired_ids = [r[0] for r in due_rows]
            expired = set(expired_ids)
            for pid, ra, rb in proposals:
                if ra not in expired and rb not in expired:
                    continue
                expired_proposals.append(pid)
                cur.execute(
                    "UPDATE match_proposals SET status = 'expired', version = version + 1, updated_at = NOW() WHERE proposal_id = %s",
                    (pid,),
                )
                for partner in (ra, rb):
                    if partner not in expired:
                        cur.execute(
                            """
                            UPDATE ride_requests
                            SET status = 'waiting', consent_reference = NULL, version = version + 1, updated_at = NOW()
                            WHERE replay_id = %s AND request_id = %s AND status = 'reserved' AND expires_at > %s::TIMESTAMPTZ
                            """,
                            (rid, partner, now_iso),
                        )

            cur.execute(
                """
                UPDATE ride_requests
                SET status = 'awaiting_extension', consent_reference = NULL, version = version + 1, updated_at = NOW()
                WHERE replay_id = %s AND request_id = ANY(%s)
                """,
                (rid, expired_ids),
            )
            for req_id, old_status in due_rows:
                _write_journal(
                    cur,
                    replay_id=rid,
                    entity_type="ride_request",
                    entity_id=req_id,
                    action="expired_awaiting_extension",
                    from_status=old_status,
                    to_status="awaiting_extension",
                    occurred_at=now_iso,
                )

    return {"expired_requests": expired_ids, "expired_proposals": expired_proposals}


if __name__ == "__main__":
    import argparse
    import os

    parser = argparse.ArgumentParser(description="Smoke-test nhanh matching_repository PostGIS 500m (Task 05 & 06).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    assert "haversine_meters" in read_sql("operations/matching.sql")
    if not args.dsn:
        print("[PASS][offline] matching_repository: đã xác nhận operations/matching.sql (đặt POSTGRES_DSN để chạy smoke-test PostGIS thật).")
    else:
        tag = f"smoke-match-{uuid.uuid4().hex[:6]}"
        t0, t1 = "2025-01-20T08:00:00-05:00", "2025-01-20T08:01:00-05:00"
        register_ride_request(args.dsn, replay_id=tag, request_id="rA", requested_at=t0, pickup_zone_id=161, dropoff_zone_id=230, pickup_lat=40.7580, pickup_lon=-73.9855, dropoff_lat=40.7614, dropoff_lon=-73.9776, source_duration_seconds=300)
        register_ride_request(args.dsn, replay_id=tag, request_id="rB", requested_at=t0, pickup_zone_id=230, dropoff_zone_id=161, pickup_lat=40.7588, pickup_lon=-73.9850, dropoff_lat=40.7620, dropoff_lon=-73.9770, source_duration_seconds=300)
        cands = find_candidates(args.dsn, replay_id=tag, request_id="rA", now=t1)
        assert any(c["candidate_request_id"] == "rB" for c in cands)
        prop = reserve_pair(args.dsn, replay_id=tag, request_a_id="rA", request_b_id="rB", now=t1)
        disp = commit_dispatch(args.dsn, replay_id=tag, proposal_id=prop["proposal_id"], consent_a_ref="cA", consent_b_ref="cB", now=t1, idempotency_key=f"idem-{tag}")
        assert prop["ok"] and disp["ok"]
        with transaction(args.dsn) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM trips WHERE replay_id = %s", (tag,))
                cur.execute("DELETE FROM match_proposals WHERE replay_id = %s", (tag,))
                cur.execute("DELETE FROM ride_requests WHERE replay_id = %s", (tag,))
                cur.execute("DELETE FROM dedup_ledger WHERE replay_id = %s", (tag,))
                cur.execute("DELETE FROM transition_journal WHERE replay_id = %s", (tag,))
        print("[PASS][live] matching_repository: PostGIS 500m + reserve_pair + commit_dispatch + cleanup trip=", disp["trip_id"])
