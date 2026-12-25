"""OLTP 3A: Trip commit (shared and solo), pickup outbox, and idempotent dispatch."""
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



from .requests import _j, _write_journal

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
                   WHERE replay_id=%s AND request_id=%s""", (mem["consent_reference"], rid, req_id),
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

