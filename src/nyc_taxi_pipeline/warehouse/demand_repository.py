"""Bước 3.2 | Bảo | Ghi stream_window_counts (tách writer S1 request và writer S2 lifecycle).

Tasks thực hiện (docs/guide/warehouse/):
- Task 04 (04-demand-storage.md): 3.2 · Stream counts, phút và serving view (upsert & chốt cửa sổ 15 phút).
- Task 07 (07-reconciliation.md): 3.3 · Cung cấp dữ liệu stream_window_counts cho đối soát Batch–Stream.
"""
from __future__ import annotations

import json
import logging
from decimal import Decimal
from typing import Any, Dict, Mapping, Optional, Union

from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp, read_sql, transaction

log = logging.getLogger(__name__)

UPSERT_LIFECYCLE_SQL = """
INSERT INTO stream_window_counts (
    scope_id,
    replay_id,
    zone_id,
    window_start,
    window_end,
    pickup_trip_count,
    dropoff_request_count,
    completed_trip_count,
    shared_trip_count,
    lifecycle_update_version,
    lifecycle_coverage_status,
    coverage,
    updated_at
)
VALUES (
    %(scope_id)s,
    %(replay_id)s,
    %(zone_id)s,
    %(window_start)s,
    %(window_end)s,
    %(pickup_trip_count)s,
    %(dropoff_request_count)s,
    %(completed_trip_count)s,
    %(shared_trip_count)s,
    %(update_version)s,
    %(coverage_status)s,
    %(coverage)s::jsonb,
    NOW()
)
ON CONFLICT (scope_id, zone_id, window_start)
DO UPDATE SET
    replay_id                 = COALESCE(stream_window_counts.replay_id, EXCLUDED.replay_id),
    window_end                = EXCLUDED.window_end,
    pickup_trip_count         = EXCLUDED.pickup_trip_count,
    dropoff_request_count     = EXCLUDED.dropoff_request_count,
    completed_trip_count      = EXCLUDED.completed_trip_count,
    shared_trip_count         = EXCLUDED.shared_trip_count,
    lifecycle_update_version  = EXCLUDED.lifecycle_update_version,
    lifecycle_coverage_status = EXCLUDED.lifecycle_coverage_status,
    coverage                  = stream_window_counts.coverage || EXCLUDED.coverage,
    updated_at                = NOW()
WHERE stream_window_counts.lifecycle_is_final = FALSE
  AND EXCLUDED.lifecycle_update_version > stream_window_counts.lifecycle_update_version;
"""


def _to_json(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, str):
        json.loads(value)
        return value
    return json.dumps(value, ensure_ascii=False, default=str)


def _to_dec(value: Any) -> Optional[Decimal]:
    if value is None or str(value).strip() == "":
        return None
    return Decimal(str(value))


def upsert_stream_request_total(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    zone_id: int,
    window_start: Any,
    window_end: Any,
    request_count: int,
    update_version: int,
    replay_id: Optional[str] = None,
    baseline_snapshot: Optional[Mapping[str, Any]] = None,
    coverage_status: str = "pending",
    coverage: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Writer S1: ghi request_count và giữ nguyên snapshot hai baseline lúc mở cửa sổ."""
    ws = parse_iso_timestamp(window_start)
    we = parse_iso_timestamp(window_end)
    if we <= ws:
        raise ValueError("window_end phải > window_start")
    if request_count < 0 or update_version <= 0:
        raise ValueError("request_count phải >= 0 và update_version phải > 0")

    snap = dict(baseline_snapshot) if baseline_snapshot else None
    all_days = snap.get("all_days") if isinstance(snap, Mapping) else None
    same_wk = snap.get("same_weekday") if isinstance(snap, Mapping) else None

    sql = read_sql("load/demand_windows.sql")
    params = {
        "scope_id": scope_id.strip(),
        "replay_id": replay_id.strip() if replay_id else None,
        "zone_id": int(zone_id),
        "window_start": ws.isoformat(),
        "window_end": we.isoformat(),
        "request_count": int(request_count),
        "update_version": int(update_version),
        "coverage_status": coverage_status,
        "baseline_publication_version": snap.get("publication_version") if snap else None,
        "baseline_all_days_value": _to_dec(all_days.get("baseline_value")) if isinstance(all_days, Mapping) else None,
        "baseline_all_days_ref_windows": int(all_days["reference_windows"])
        if isinstance(all_days, Mapping) and all_days.get("reference_windows") is not None
        else None,
        "baseline_same_weekday_value": _to_dec(same_wk.get("baseline_value"))
        if isinstance(same_wk, Mapping)
        else None,
        "baseline_same_weekday_ref_windows": int(same_wk["reference_windows"])
        if isinstance(same_wk, Mapping) and same_wk.get("reference_windows") is not None
        else None,
        "baseline_snapshot": _to_json(snap) if snap is not None else None,
        "coverage": _to_json(coverage or {}),
    }

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            applied = cur.rowcount > 0

    return {
        "writer": "request",
        "scope_id": params["scope_id"],
        "zone_id": params["zone_id"],
        "window_start": params["window_start"],
        "update_version": params["update_version"],
        "applied": applied,
    }


def upsert_stream_lifecycle_totals(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    zone_id: int,
    window_start: Any,
    window_end: Any,
    pickup_trip_count: int,
    dropoff_request_count: int,
    completed_trip_count: int,
    shared_trip_count: int,
    update_version: int,
    replay_id: Optional[str] = None,
    coverage_status: str = "pending",
    coverage: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Writer S2: ghi 4 chỉ số vòng đời (pickup/dropoff/completed/shared), không ghi đè request_count."""
    ws = parse_iso_timestamp(window_start)
    we = parse_iso_timestamp(window_end)
    if we <= ws:
        raise ValueError("window_end phải > window_start")
    if min(pickup_trip_count, dropoff_request_count, completed_trip_count, shared_trip_count) < 0:
        raise ValueError("Các chỉ số đếm vòng đời phải >= 0")
    if update_version <= 0:
        raise ValueError("update_version phải > 0")

    params = {
        "scope_id": scope_id.strip(),
        "replay_id": replay_id.strip() if replay_id else None,
        "zone_id": int(zone_id),
        "window_start": ws.isoformat(),
        "window_end": we.isoformat(),
        "pickup_trip_count": int(pickup_trip_count),
        "dropoff_request_count": int(dropoff_request_count),
        "completed_trip_count": int(completed_trip_count),
        "shared_trip_count": int(shared_trip_count),
        "update_version": int(update_version),
        "coverage_status": coverage_status,
        "coverage": _to_json(coverage or {}),
    }

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(UPSERT_LIFECYCLE_SQL, params)
            applied = cur.rowcount > 0

    return {
        "writer": "lifecycle",
        "scope_id": params["scope_id"],
        "zone_id": params["zone_id"],
        "window_start": params["window_start"],
        "update_version": params["update_version"],
        "applied": applied,
    }


def finalize_stream_window(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    zone_id: int,
    window_start: Any,
    writer: str,
    coverage_status: str = "confirmed",
    coverage: Optional[Mapping[str, Any]] = None,
) -> Dict[str, Any]:
    """Chốt cờ final riêng cho từng writer ('request' hoặc 'lifecycle'); is_final chỉ TRUE khi cả hai xong."""
    if writer not in ("request", "lifecycle"):
        raise ValueError("writer phải là 'request' hoặc 'lifecycle'")

    ws_iso = parse_iso_timestamp(window_start).isoformat()
    if writer == "request":
        sql = """
        UPDATE stream_window_counts
        SET request_is_final        = TRUE,
            request_coverage_status = %(coverage_status)s,
            coverage                = coverage || %(coverage)s::jsonb,
            is_final                = (TRUE AND lifecycle_is_final),
            updated_at              = NOW()
        WHERE scope_id = %(scope_id)s
          AND zone_id = %(zone_id)s
          AND window_start = %(window_start)s::TIMESTAMPTZ
        RETURNING request_is_final, lifecycle_is_final, is_final;
        """
    else:
        sql = """
        UPDATE stream_window_counts
        SET lifecycle_is_final        = TRUE,
            lifecycle_coverage_status = %(coverage_status)s,
            coverage                  = coverage || %(coverage)s::jsonb,
            is_final                  = (request_is_final AND TRUE),
            updated_at                = NOW()
        WHERE scope_id = %(scope_id)s
          AND zone_id = %(zone_id)s
          AND window_start = %(window_start)s::TIMESTAMPTZ
        RETURNING request_is_final, lifecycle_is_final, is_final;
        """

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "scope_id": scope_id.strip(),
                    "zone_id": int(zone_id),
                    "window_start": ws_iso,
                    "coverage_status": coverage_status,
                    "coverage": _to_json(coverage or {}),
                },
            )
            row = cur.fetchone()
            if row is None:
                raise ValueError(f"Không tìm thấy stream_window_counts cho ({scope_id!r}, {zone_id}, {ws_iso})")

    return {
        "scope_id": scope_id.strip(),
        "zone_id": int(zone_id),
        "window_start": ws_iso,
        "request_is_final": bool(row[0]),
        "lifecycle_is_final": bool(row[1]),
        "is_final": bool(row[2]),
    }


if __name__ == "__main__":
    import argparse
    import os
    import uuid

    parser = argparse.ArgumentParser(description="Smoke-test nhanh demand_repository (Task 04 & 07).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    assert len(read_sql("load/demand_windows.sql").strip()) > 50
    if not args.dsn:
        print("[PASS][offline] demand_repository: đã xác nhận demand_windows.sql (đặt POSTGRES_DSN để chạy smoke-test DB thật).")
    else:
        tag = f"smoke-d-{uuid.uuid4().hex[:6]}"
        ws, we = "2025-01-20T08:00:00-05:00", "2025-01-20T08:15:00-05:00"
        r1 = upsert_stream_request_total(args.dsn, scope_id=tag, replay_id=tag, zone_id=161, window_start=ws, window_end=we, request_count=5, update_version=2, coverage_status="confirmed")
        r_stale = upsert_stream_request_total(args.dsn, scope_id=tag, replay_id=tag, zone_id=161, window_start=ws, window_end=we, request_count=1, update_version=1)
        r2 = upsert_stream_lifecycle_totals(args.dsn, scope_id=tag, replay_id=tag, zone_id=161, window_start=ws, window_end=we, pickup_trip_count=4, dropoff_request_count=5, completed_trip_count=4, shared_trip_count=1, update_version=1, coverage_status="confirmed")
        finalize_stream_window(args.dsn, scope_id=tag, zone_id=161, window_start=ws, writer="request")
        fin = finalize_stream_window(args.dsn, scope_id=tag, zone_id=161, window_start=ws, writer="lifecycle")
        assert r1["applied"] and not r_stale["applied"] and r2["applied"] and fin["is_final"]
        print("[PASS][live] demand_repository: dual-writer S1/S2 + anti-stale + is_final=True OK.")
