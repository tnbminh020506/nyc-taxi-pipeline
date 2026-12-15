"""Bước 3.2 | Bảo | Pickup Outbox, Lịch trả khách (khớp Chính's PickupRepository/DropoffRepository) & Hoàn tất chuyến.

Tasks thực hiện (docs/guide/warehouse/):
- Task 05 (05-matching-transactions.md): 3.2 · Bàn giao claim_pickup / acknowledge_pickup cho pickup outbox.
- Task 06 (06-schedule-retention.md): Sơ đồ · Outbox, lịch trả khách (claim_dropoff, acknowledge_dropoff, quarantine_dropoff) và complete_request.
"""
from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, Mapping, Optional, Union

from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp, read_sql, transaction

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class PickupLease:
    lease_token: str
    event: Dict[str, Any]


@dataclass(frozen=True)
class DropoffLease:
    lease_token: str
    event: Dict[str, Any]
    trip_started_at: datetime
    due_at: datetime
    source_duration_seconds: float
    pickup_acked: bool


def _extract_ack(ack: Any) -> Dict[str, Any]:
    if isinstance(ack, Mapping):
        return {
            "topic": str(ack["topic"]),
            "partition": int(ack["partition"]),
            "offset": int(ack["offset"]),
        }
    return {
        "topic": str(ack.topic),
        "partition": int(ack.partition),
        "offset": int(ack.offset),
    }


def claim_pickup(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    now: Any,
    scope_id: Optional[str] = None,
    lease_seconds: int = 90,
) -> Optional[PickupLease]:
    """Claim một bản ghi pickup_outbox đã đến hạn (hỗ trợ thu hồi lease hết hạn khi worker crash)."""
    now_dt = parse_iso_timestamp(now)
    lease_until = now_dt + timedelta(seconds=int(lease_seconds))
    token = f"lease-pickup-{uuid.uuid4().hex[:12]}"

    sql = """
    WITH candidate AS (
        SELECT outbox_id
        FROM pickup_outbox
        WHERE picked_up_at <= %(now)s::TIMESTAMPTZ
          AND (%(scope_id)s IS NULL OR scope_id = %(scope_id)s)
          AND (
              status = 'pending'
              OR (status = 'claimed' AND lease_expires_at <= %(now)s::TIMESTAMPTZ)
          )
        ORDER BY picked_up_at ASC, outbox_id ASC
        FOR UPDATE SKIP LOCKED
        LIMIT 1
    )
    UPDATE pickup_outbox po
    SET status           = 'claimed',
        lease_token      = %(lease_token)s,
        lease_expires_at = %(lease_expires_at)s::TIMESTAMPTZ
    FROM candidate c
    WHERE po.outbox_id = c.outbox_id
    RETURNING po.lease_token, po.payload;
    """
    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "now": now_dt.isoformat(),
                    "scope_id": scope_id,
                    "lease_token": token,
                    "lease_expires_at": lease_until.isoformat(),
                },
            )
            row = cur.fetchone()
            if row is None:
                return None
            payload = row[1] if isinstance(row[1], dict) else json.loads(row[1])
            return PickupLease(lease_token=str(row[0]), event=payload)


def acknowledge_pickup(
    conn_or_dsn: Optional[Union[str, Any]],
    outbox_id: str,
    lease_token: str,
    ack: Any,
) -> None:
    """Ghi nhận Kafka ack cho pickup_outbox (mở khóa điều kiện để simulator được phát dropoff)."""
    meta = _extract_ack(ack)
    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE pickup_outbox
                SET status          = 'acked',
                    kafka_topic     = %(topic)s,
                    kafka_partition = %(partition)s,
                    kafka_offset    = %(offset)s,
                    acked_at        = NOW()
                WHERE outbox_id = %(outbox_id)s
                  AND (lease_token = %(lease_token)s OR status = 'acked')
                """,
                {
                    "outbox_id": outbox_id.strip(),
                    "lease_token": lease_token.strip(),
                    **meta,
                },
            )
            if cur.rowcount != 1:
                raise ValueError(f"Không thể ack pickup_outbox={outbox_id!r} với lease_token={lease_token!r}")


def claim_dropoff(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    now: Any,
    scope_id: Optional[str] = None,
    lease_seconds: int = 90,
) -> Optional[DropoffLease]:
    """Claim một lịch dropoff đến hạn — CHỈ khi pickup_outbox của trip đã ở trạng thái acked."""
    now_dt = parse_iso_timestamp(now)
    lease_until = now_dt + timedelta(seconds=int(lease_seconds))
    token = f"lease-dropoff-{uuid.uuid4().hex[:12]}"
    sql = read_sql("operations/lifecycle.sql")

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "now": now_dt.isoformat(),
                    "scope_id": scope_id,
                    "lease_token": token,
                    "lease_expires_at": lease_until.isoformat(),
                },
            )
            row = cur.fetchone()
            if row is None:
                return None
            payload = row[7] if isinstance(row[7], dict) else json.loads(row[7])
            return DropoffLease(
                lease_token=str(row[8]),
                event=payload,
                trip_started_at=row[4],
                due_at=row[5],
                source_duration_seconds=float(row[6]),
                pickup_acked=bool(row[9]),
            )


def acknowledge_dropoff(
    conn_or_dsn: Optional[Union[str, Any]],
    scheduled_event_id: str,
    lease_token: str,
    ack: Any,
) -> None:
    """Ghi nhận Kafka ack cho lịch trả khách (không đóng trip — chờ consumer nhận dropoff_completed)."""
    meta = _extract_ack(ack)
    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE scheduled_events
                SET status          = 'acked',
                    kafka_topic     = %(topic)s,
                    kafka_partition = %(partition)s,
                    kafka_offset    = %(offset)s,
                    acked_at        = NOW()
                WHERE scheduled_event_id = %(scheduled_event_id)s
                  AND (lease_token = %(lease_token)s OR status = 'acked')
                """,
                {
                    "scheduled_event_id": scheduled_event_id.strip(),
                    "lease_token": lease_token.strip(),
                    **meta,
                },
            )
            if cur.rowcount != 1:
                raise ValueError(
                    f"Không thể ack scheduled_event_id={scheduled_event_id!r} với lease_token={lease_token!r}"
                )


def quarantine_dropoff(
    conn_or_dsn: Optional[Union[str, Any]],
    scheduled_event_id: Optional[str],
    lease_token: str,
    reason: str,
) -> None:
    """Cách ly lịch trả khách lỗi dữ liệu (thời lượng âm/payload lỗi) để tránh kẹt vòng lặp simulator."""
    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE scheduled_events
                SET status            = 'quarantined',
                    quarantine_reason = %(reason)s
                WHERE lease_token = %(lease_token)s
                  AND (%(scheduled_event_id)s IS NULL OR scheduled_event_id = %(scheduled_event_id)s)
                """,
                {
                    "scheduled_event_id": scheduled_event_id.strip() if scheduled_event_id else None,
                    "lease_token": lease_token.strip(),
                    "reason": str(reason),
                },
            )


def complete_request(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    trip_id: str,
    request_id: str,
    completed_at: Any,
    dropoff_zone_id: Optional[int] = None,
    event_id: Optional[str] = None,
    dropoff_order: Optional[list[str]] = None,
) -> Dict[str, Any]:
    """Cập nhật trả khách cho từng thành viên; trip ghép CHỈ đóng 'completed' khi đủ tất cả thành viên."""
    rid = replay_id.strip()
    tid = trip_id.strip()
    req_id = request_id.strip()
    comp_dt = parse_iso_timestamp(completed_at)
    comp_iso = comp_dt.isoformat()
    dedup_key = event_id.strip() if event_id else f"{tid}:{req_id}"

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT t.status, member.status
                FROM trips t
                JOIN trip_requests member ON member.trip_id = t.trip_id AND member.replay_id = t.replay_id
                WHERE t.replay_id = %s AND t.trip_id = %s AND member.request_id = %s
                FOR UPDATE OF t
                """,
                (rid, tid, req_id),
            )
            membership = cur.fetchone()
            if membership is None:
                return {"idempotent_replay": False, "trip_id": tid, "request_id": req_id, "trip_found": False}
            if membership[1] == "completed":
                return {"idempotent_replay": True, "trip_id": tid, "request_id": req_id,
                        "trip_status": membership[0], "trip_completed": membership[0] == "completed"}
            cur.execute(
                """
                INSERT INTO dedup_ledger (replay_id, dedup_kind, dedup_key, result_ref)
                VALUES (%s, 'dropoff', %s, %s)
                ON CONFLICT (replay_id, dedup_kind, dedup_key) DO NOTHING
                RETURNING dedup_key
                """,
                (rid, dedup_key, tid),
            )
            if cur.fetchone() is None:
                cur.execute("SELECT status, completed_at FROM trips WHERE trip_id = %s", (tid,))
                trow = cur.fetchone()
                return {
                    "idempotent_replay": True,
                    "trip_id": tid,
                    "request_id": req_id,
                    "trip_status": trow[0] if trow else "completed",
                    "trip_completed": (trow[0] == "completed") if trow else True,
                }

            cur.execute(
                """
                UPDATE trip_requests
                SET status = 'completed',
                    dropoff_completed_at = %s::TIMESTAMPTZ,
                    dropoff_zone_id = COALESCE(%s, dropoff_zone_id)
                WHERE replay_id = %s AND trip_id = %s AND request_id = %s
                """,
                (comp_iso, dropoff_zone_id, rid, tid, req_id),
            )
            cur.execute(
                """
                UPDATE ride_requests
                SET status = 'completed', version = version + 1, updated_at = NOW()
                WHERE replay_id = %s AND request_id = %s
                """,
                (rid, req_id),
            )

            # Kiểm tra xem toàn bộ thành viên trong trip đã hoàn tất hết chưa
            cur.execute(
                """
                SELECT
                    COUNT(*) FILTER (WHERE status <> 'completed') AS remaining
                FROM trip_requests
                WHERE trip_id = %s
                """,
                (tid,),
            )
            (remaining,) = cur.fetchone()
            trip_completed = int(remaining) == 0

            if trip_completed:
                cur.execute(
                    """
                    SELECT dropoff_zone_id, dropoff_completed_at
                    FROM trip_requests tr
                    JOIN pickup_outbox po USING (trip_id)
                    WHERE tr.trip_id = %(trip)s
                    ORDER BY CASE
                        WHEN %(order)s::text[] IS NOT NULL THEN array_position(%(order)s::text[], tr.request_id)
                        WHEN po.payload->>'dropoff_ordered' = 'true' THEN tr.member_order END DESC,
                             tr.dropoff_completed_at DESC, tr.request_id ASC
                    """,
                    {"trip": tid, "order": dropoff_order},
                )
                members = cur.fetchall()
                last_zone, last_at = members[0]
                # The scalar remains available to legacy clients. Every distinct
                # zone at the final instant counts, regardless of arrival order.
                zones = sorted({zone for zone, at in members if at == last_at and zone is not None})
                cur.execute(
                    """
                    UPDATE trips
                    SET status = 'completed',
                        completed_at = %s,
                        completed_zone_id = %s,
                        completed_zone_ids = %s,
                        updated_at = NOW()
                    WHERE trip_id = %s
                    """,
                    (last_at, last_zone, zones, tid),
                )

    return {
        "idempotent_replay": False,
        "trip_id": tid,
        "request_id": req_id,
        "remaining_members": int(remaining),
        "trip_completed": trip_completed,
        "trip_status": "completed" if trip_completed else "active",
    }


class ScheduleRepository:
    """Adapter hướng đối tượng khớp trực tiếp với PickupRepository & DropoffRepository của Chính."""

    def __init__(self, conn_or_dsn: Optional[Union[str, Any]] = None, *, scope_id=None) -> None:
        self.scope_id = scope_id
        self.conn_or_dsn = conn_or_dsn

    def claim_pickup(self, *, now: datetime, lease_seconds: int = 90) -> Optional[PickupLease]:
        return claim_pickup(self.conn_or_dsn, now=now, lease_seconds=lease_seconds, scope_id=self.scope_id)

    def acknowledge_pickup(self, outbox_id: str, lease_token: str, ack: Any) -> None:
        acknowledge_pickup(self.conn_or_dsn, outbox_id, lease_token, ack)

    def claim_dropoff(self, *, now: datetime, lease_seconds: int = 90) -> Optional[DropoffLease]:
        return claim_dropoff(self.conn_or_dsn, now=now, lease_seconds=lease_seconds, scope_id=self.scope_id)

    def acknowledge_dropoff(self, scheduled_event_id: str, lease_token: str, ack: Any) -> None:
        acknowledge_dropoff(self.conn_or_dsn, scheduled_event_id, lease_token, ack)

    def quarantine_dropoff(self, scheduled_event_id: Optional[str], lease_token: str, reason: str) -> None:
        quarantine_dropoff(self.conn_or_dsn, scheduled_event_id, lease_token, reason)


if __name__ == "__main__":
    import argparse
    import os

    parser = argparse.ArgumentParser(description="Smoke-test nhanh schedule_repository (Task 05 & 06).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    assert "pickup_outbox" in read_sql("operations/lifecycle.sql")
    repo = ScheduleRepository(args.dsn)
    for m in ("claim_pickup", "acknowledge_pickup", "claim_dropoff", "acknowledge_dropoff", "quarantine_dropoff"):
        assert callable(getattr(repo, m))
    if not args.dsn:
        print("[PASS][offline] schedule_repository: đủ 5 hàm Protocol + lifecycle.sql (đặt POSTGRES_DSN để test DB thật).")
    else:
        t_now = parse_iso_timestamp("2025-01-20T08:00:00-05:00")
        p = repo.claim_pickup(now=t_now, lease_seconds=30)
        d = repo.claim_dropoff(now=t_now, lease_seconds=30)
        print("[PASS][live] schedule_repository: kết nối & claim_pickup/claim_dropoff OK (pickup=", bool(p), ", dropoff=", bool(d), ").")
