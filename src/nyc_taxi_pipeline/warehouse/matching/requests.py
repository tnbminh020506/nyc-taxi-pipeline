"""OLTP 3A: Ride request registration, Haversine candidate lookup, extension and expiry."""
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
                               and dropoff_zone_id is not None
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
