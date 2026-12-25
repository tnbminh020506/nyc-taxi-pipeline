"""Sơ đồ | Bảo | Dọn chi tiết vận hành có điều kiện (tuyệt đối không xóa dữ liệu phân tích & dedup đang bảo vệ).

Tasks thực hiện (docs/guide/warehouse/):
- Task 06 (06-schedule-retention.md): Sơ đồ · Outbox, hoàn tất và retention vận hành (cleanup_operational_data).
"""
from __future__ import annotations

import json
import logging
from datetime import timedelta
from typing import Any, Dict, List, Optional, Union

from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp, read_sql, transaction

log = logging.getLogger(__name__)


def cleanup_operational_data(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    replay_id: str,
    cutoff: Any,
    min_trip_age_seconds: int = 0,
    require_journal_receipt: bool = True,
    dry_run: bool = False,
    analytics_dsn: Optional[str] = None,
) -> Dict[str, Any]:
    """Dọn trips/trip_requests/proposals/outbox/schedules đã kết thúc khi thỏa ĐỦ điều kiện archive HDFS.

    Tuyệt đối KHÔNG xóa:
    - ride_requests đang ở trạng thái waiting / reserved / awaiting_extension
    - dedup_ledger (vẫn giữ để ngăn retry hồi sinh trip hoặc đếm lại)
    - stream_minute_counts, batch_window_counts, stream_window_counts và các bảng baseline/gradient/daily_pickups
    """
    sid = scope_id.strip()
    rid = replay_id.strip()
    cutoff_dt = parse_iso_timestamp(cutoff)
    eligible_before = cutoff_dt - timedelta(seconds=max(0, int(min_trip_age_seconds)))
    eligible_sql = read_sql("operations/retention.sql")

    if analytics_dsn:
        eligible_sql, publication_proof = eligible_sql.split("-- @publication_proof")

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            # 1. Kiểm tra xác nhận archive HDFS (events và journal)
            cur.execute(
                """
                SELECT kind, COUNT(*)
                FROM archive_receipts
                WHERE scope_id = %s AND replay_id = %s AND status = 'committed'
                GROUP BY kind
                """,
                (sid, rid),
            )
            committed_kinds = {r[0]: int(r[1]) for r in cur.fetchall()}
            if committed_kinds.get("events", 0) == 0:
                return {
                    "executed": False,
                    "blocked_reason": "missing_committed_events_archive_receipt",
                    "deleted_trips": 0,
                    "deleted_requests": 0,
                    "deleted_proposals": 0,
                }
            if require_journal_receipt and committed_kinds.get("journal", 0) == 0:
                return {
                    "executed": False,
                    "blocked_reason": "missing_committed_journal_archive_receipt",
                    "deleted_trips": 0,
                    "deleted_requests": 0,
                    "deleted_proposals": 0,
                }

            # 2. Lấy danh sách trips thỏa toàn bộ điều kiện dọn
            cur.execute(
                eligible_sql,
                {"scope_id": sid, "replay_id": rid, "eligible_before": eligible_before.isoformat(),
                 "require_journal_receipt": require_journal_receipt},
            )
            trip_ids: List[str] = []
            if analytics_dsn:
                # Check the same snapshot and every completion zone in both deployments.
                with transaction(analytics_dsn) as analytics, analytics.cursor() as proof:
                    while candidates := cur.fetchmany(1000):
                        payload = [
                            dict(trip_id=trip, completed_at=at, completed_zone_ids=zones, status=status, replay_id=rid)
                            for trip, at, zones, status in candidates
                        ]
                        proof.execute("""
                            SELECT t.trip_id FROM jsonb_to_recordset(%(payload)s::jsonb)
                            AS t(trip_id text, completed_at timestamptz, completed_zone_ids int[],
                                 completed_zone_id int, status text, replay_id text) WHERE true
                        """ + publication_proof, {"scope_id": sid, "payload": json.dumps(payload, default=str)})
                        trip_ids.extend(row[0] for row in proof.fetchall())
            else:
                trip_ids = [r[0] for r in cur.fetchall()]
            if not trip_ids or dry_run:
                return {
                    "executed": not dry_run,
                    "dry_run": dry_run,
                    "blocked_reason": None,
                    "eligible_trip_ids": trip_ids,
                    "deleted_trips": 0 if dry_run else len(trip_ids),
                    "deleted_requests": 0,
                    "deleted_proposals": 0,
                }

            # Thu thập các request_id và proposal_id gắn với các trip đủ điều kiện
            cur.execute("SELECT request_id FROM trip_requests WHERE trip_id = ANY(%s)", (trip_ids,))
            req_ids = [r[0] for r in cur.fetchall()]

            cur.execute("SELECT proposal_id FROM trips WHERE trip_id = ANY(%s) AND proposal_id IS NOT NULL", (trip_ids,))
            prop_ids = [r[0] for r in cur.fetchall()]

            # Xóa theo quan hệ (ON DELETE CASCADE trên trip_requests, pickup_outbox, scheduled_events)
            cur.execute("DELETE FROM trips WHERE trip_id = ANY(%s)", (trip_ids,))
            deleted_trips = int(cur.rowcount)

            deleted_proposals = 0
            if prop_ids:
                cur.execute(
                    "DELETE FROM match_proposals WHERE proposal_id = ANY(%s) AND status <> 'pending'",
                    (prop_ids,),
                )
                deleted_proposals = int(cur.rowcount)

            deleted_requests = 0
            if req_ids:
                cur.execute(
                    """
                    DELETE FROM ride_requests
                    WHERE replay_id = %s
                      AND request_id = ANY(%s)
                      AND status IN ('completed', 'cancelled')
                    """,
                    (rid, req_ids),
                )
                deleted_requests = int(cur.rowcount)

    log.info(
        "Retention vận hành hoàn tất cho (%s, %s): xóa %d trips, %d proposals, %d requests",
        sid,
        rid,
        deleted_trips,
        deleted_proposals,
        deleted_requests,
    )
    return {
        "executed": True,
        "dry_run": False,
        "blocked_reason": None,
        "eligible_trip_ids": trip_ids,
        "deleted_trips": deleted_trips,
        "deleted_proposals": deleted_proposals,
        "deleted_requests": deleted_requests,
    }


def cleanup_olap_state(
    analytics_dsn: str,
    *,
    scope_id: str,
    replay_id: str,
    retain_before: Any,
) -> Dict[str, int]:
    """Prune expired intermediate S1/S2 operational state tables in Kho 3B OLAP.

    Never deletes analytical history (stream_minute_counts, stream_window_counts, batch_*).
    """
    sid = scope_id.strip()
    rid = replay_id.strip()
    cutoff_dt = parse_iso_timestamp(retain_before)
    deleted: Dict[str, int] = {}
    with transaction(analytics_dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "DELETE FROM q1_spike_bucket WHERE scope_id = %s AND replay_id = %s AND start_at < %s",
            (sid, rid, cutoff_dt),
        )
        deleted["q1_spike_bucket"] = int(cur.rowcount)
        cur.execute(
            """
            DELETE FROM q1_dropoff d
            WHERE d.scope_id = %s AND d.replay_id = %s AND d.event_time < %s
              AND (
                  d.status = 'pickup_timeout'
                  OR (
                      d.status IN ('valid', 'wrong_member')
                      AND EXISTS (
                          SELECT 1 FROM q1_pickup p
                          WHERE (p.scope_id, p.replay_id, p.trip_id) = (d.scope_id, d.replay_id, d.trip_id)
                            AND p.completed = true
                      )
                  )
              )
            """,
            (sid, rid, cutoff_dt),
        )
        deleted["q1_dropoff"] = int(cur.rowcount)
        cur.execute(
            """
            DELETE FROM q1_pickup p
            WHERE p.scope_id = %s AND p.replay_id = %s AND p.completed = true AND p.event_time < %s
              AND NOT EXISTS (
                  SELECT 1 FROM q1_dropoff d
                  WHERE (d.scope_id, d.replay_id, d.trip_id) = (p.scope_id, p.replay_id, p.trip_id)
              )
            """,
            (sid, rid, cutoff_dt),
        )
        deleted["q1_pickup"] = int(cur.rowcount)
    return deleted


if __name__ == "__main__":
    import argparse
    import os
    import uuid

    parser = argparse.ArgumentParser(description="Smoke-test nhanh retention (Task 06).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    assert "pickup_outbox" in read_sql("operations/retention.sql")
    if not args.dsn:
        print("[PASS][offline] retention: đã xác nhận operations/retention.sql (đặt POSTGRES_DSN để test guard HDFS thật).")
    else:
        tag = f"smoke-ret-{uuid.uuid4().hex[:6]}"
        res = cleanup_operational_data(args.dsn, scope_id=tag, replay_id=tag, cutoff="2025-01-20T09:00:00-05:00", dry_run=True)
        assert not res["executed"] and res["blocked_reason"] == "missing_committed_events_archive_receipt"
        print("[PASS][live] retention: guard chặn dọn khi thiếu HDFS receipt hoạt động đúng (", res["blocked_reason"], ").")
