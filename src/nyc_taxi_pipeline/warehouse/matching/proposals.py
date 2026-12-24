"""OLTP 3A: Match proposal reservation and pair rejection."""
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



from .requests import _write_journal, haversine_meters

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

