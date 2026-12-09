"""Bước 3.2 | Bảo | Lưu lịch sử theo phút (stream_minute_counts) và truy vấn rolling 60 phút.

Tasks thực hiện (docs/guide/warehouse/):
- Task 04 (04-demand-storage.md): 3.2 · Stream counts, phút và serving view (upsert_minute_total, read_rolling_60m_pickups).
- Task 07 (07-reconciliation.md): 3.3 · Cung cấp dữ liệu phút và rolling 60 phút cho traffic_dashboard.sql.
"""
from __future__ import annotations

import json
import logging
from typing import Any, Dict, List, Mapping, Optional, Union

from nyc_taxi_pipeline.warehouse.connection import (
    managed_connection,
    parse_iso_timestamp,
    read_sql,
    transaction,
)

log = logging.getLogger(__name__)


def upsert_minute_total(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    zone_id: int,
    minute_start: Any,
    minute_end: Any,
    totals: Mapping[str, int],
    update_version: int,
    scope_id: Optional[str] = None,
    coverage_status: str = "provisional",
    coverage: Optional[Mapping[str, Any]] = None,
    is_final: bool = False,
) -> Dict[str, Any]:
    """Gán tổng tuyệt đối của 1 bucket phút (vd 2, 3, 6, 8); bỏ qua version cũ để retry không sai tổng."""
    ms = parse_iso_timestamp(minute_start)
    me = parse_iso_timestamp(minute_end)
    if me <= ms:
        raise ValueError("minute_end phải > minute_start")
    if update_version <= 0:
        raise ValueError("update_version phải > 0")

    counts = {
        "request_count": int(totals.get("request_count", 0)),
        "pickup_trip_count": int(totals.get("pickup_trip_count", 0)),
        "dropoff_request_count": int(totals.get("dropoff_request_count", 0)),
        "completed_trip_count": int(totals.get("completed_trip_count", 0)),
        "shared_trip_count": int(totals.get("shared_trip_count", 0)),
    }
    if any(v < 0 for v in counts.values()):
        raise ValueError("Tất cả số đếm trong bucket phút phải >= 0")

    sql = read_sql("load/minute_counts.sql")
    params = {
        "replay_id": replay_id.strip(),
        "scope_id": scope_id.strip() if scope_id else None,
        "zone_id": int(zone_id),
        "minute_start": ms.isoformat(),
        "minute_end": me.isoformat(),
        **counts,
        "update_version": int(update_version),
        "coverage_status": coverage_status,
        "coverage": json.dumps(coverage or {}, ensure_ascii=False),
        "is_final": bool(is_final),
    }

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            applied = cur.rowcount > 0

    return {
        "replay_id": params["replay_id"],
        "zone_id": params["zone_id"],
        "minute_start": params["minute_start"],
        "update_version": params["update_version"],
        "applied": applied,
    }


def read_rolling_60m_pickups(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    replay_id: str,
    as_of: Any,
) -> List[Dict[str, Any]]:
    """Tính tổng lượt trip đón trong khoảng [as_of - 60 phút, as_of) theo từng zone (không xóa lịch sử cũ)."""
    as_of_iso = parse_iso_timestamp(as_of).isoformat()
    sql = """
    SELECT
        m.zone_id,
        COALESCE(NULLIF(btrim(z.zone_name), ''), m.zone_id::TEXT) AS zone_name,
        COALESCE(NULLIF(btrim(z.borough), ''), 'Unknown') AS borough,
        SUM(m.pickup_trip_count) AS pickup_trip_count_60m,
        SUM(m.request_count) AS request_count_60m,
        COUNT(*) AS bucket_count,
        COUNT(*) FILTER (WHERE m.coverage_status = 'provisional') AS provisional_buckets,
        COUNT(*) FILTER (WHERE m.coverage_status = 'missing') AS missing_buckets,
        MIN(m.minute_start) AS window_from,
        MAX(m.minute_end) AS window_to
    FROM stream_minute_counts m
    LEFT JOIN taxi_zones z
        ON z.zone_id = m.zone_id
    WHERE m.replay_id = %(replay_id)s
      AND m.minute_start >= (%(as_of)s::TIMESTAMPTZ - INTERVAL '60 minutes')
      AND m.minute_start < %(as_of)s::TIMESTAMPTZ
    GROUP BY m.zone_id, z.zone_name, z.borough
    ORDER BY pickup_trip_count_60m DESC, m.zone_id ASC;
    """
    with managed_connection(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, {"replay_id": replay_id.strip(), "as_of": as_of_iso})
            cols = [desc[0] for desc in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]


if __name__ == "__main__":
    import argparse
    import os
    import uuid

    parser = argparse.ArgumentParser(description="Smoke-test nhanh minute_repository (Task 04 & 07).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    assert len(read_sql("load/minute_counts.sql").strip()) > 50
    if not args.dsn:
        print("[PASS][offline] minute_repository: đã xác nhận minute_counts.sql (đặt POSTGRES_DSN để chạy smoke-test DB thật).")
    else:
        tag = f"smoke-m-{uuid.uuid4().hex[:6]}"
        ms, me = "2025-01-20T08:00:00-05:00", "2025-01-20T08:01:00-05:00"
        for ver, total in ((1, 2), (2, 3), (3, 6), (4, 8)):
            upsert_minute_total(args.dsn, replay_id=tag, zone_id=161, minute_start=ms, minute_end=me, totals={"pickup_trip_count": total}, update_version=ver)
        stale = upsert_minute_total(args.dsn, replay_id=tag, zone_id=161, minute_start=ms, minute_end=me, totals={"pickup_trip_count": 2}, update_version=1)
        rolling = read_rolling_60m_pickups(args.dsn, replay_id=tag, as_of="2025-01-20T08:15:00-05:00")
        assert not stale["applied"] and rolling[0]["pickup_trip_count_60m"] == 8
        print("[PASS][live] minute_repository: chuỗi 2->3->6->8 + anti-stale + rolling 60m = 8 OK.")
