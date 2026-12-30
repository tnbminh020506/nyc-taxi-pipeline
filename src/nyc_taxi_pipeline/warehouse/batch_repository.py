"""Bước 3.2 | Bảo | Quản lý staging và công bố nguyên tử sau ba nhánh Batch (B1/B2/B3).

Tasks thực hiện (docs/guide/warehouse/):
- Task 03 (03-batch-publication.md): 3.2 · Công bố sau ba batch (begin_batch_run, stage_*, publish_batch_run).
- Task 04 (04-demand-storage.md): 3.2 · Cung cấp read_baseline_pair và read_latest_trend cho Stream 1.
"""
from __future__ import annotations

import json
from datetime import date
from nyc_taxi_pipeline.warehouse.replay_state import execute, rows
import logging
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Mapping, Optional, Union

from nyc_taxi_pipeline.warehouse.connection import (
    managed_connection,
    parse_iso_timestamp,
    read_sql,
    transaction,
)

log = logging.getLogger(__name__)

VALID_BRANCH_STATUSES = {"pending", "staged", "insufficient_data", "failed"}
PUBLISHABLE_BRANCH_STATUSES = {"staged", "insufficient_data"}


def _to_decimal_or_none(value: Any) -> Optional[Decimal]:
    if value is None or str(value).strip() == "":
        return None
    return Decimal(str(value))


def _to_json_str(value: Any) -> str:
    if value is None:
        return "{}"
    if isinstance(value, str):
        json.loads(value)
        return value
    return json.dumps(value, ensure_ascii=False)


def _upsert_many(cursor, statement, records):
    """Apply the existing row template and conflict rules in bounded multi-row INSERTs."""
    from psycopg2.extras import execute_values

    head, values = statement.split("\nVALUES ", 1)
    template, conflict = values.split("\nON CONFLICT", 1)
    execute_values(cursor, head + "\nVALUES %s\nON CONFLICT" + conflict,
                   records, template=template.strip(), page_size=500)


def _can_stage(cursor, scope_id, batch_version):
    cursor.execute(
        "SELECT publication_status FROM batch_runs WHERE scope_id = %s AND batch_version = %s FOR UPDATE",
        (scope_id.strip(), batch_version.strip()),
    )
    row = cursor.fetchone()
    if row is None:
        raise ValueError(f"Không tìm thấy batch_runs cho ({scope_id!r}, {batch_version!r})")
    return row[0] != "published"


def begin_batch_run(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    batch_version: str,
    input_snapshot_id: str,
    cutoff: Any,
    admission_policy_version: str,
    archive_offset_ranges: Optional[Mapping[str, Any]] = None,
    coverage: Optional[Mapping[str, Any]] = None,
    replay_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Khởi tạo bản ghi batch_runs (idempotent nếu cùng scope_id, batch_version, input_snapshot_id)."""
    cutoff_dt = parse_iso_timestamp(cutoff)
    sql = """
    INSERT INTO batch_runs (
        scope_id, batch_version, replay_id, input_snapshot_id, cutoff,
        archive_offset_ranges, admission_policy_version, coverage
    )
    VALUES (
        %(scope_id)s, %(batch_version)s, %(replay_id)s, %(input_snapshot_id)s, %(cutoff)s,
        %(archive_offset_ranges)s::jsonb, %(admission_policy_version)s, %(coverage)s::jsonb
    )
    ON CONFLICT (scope_id, batch_version) DO NOTHING
    RETURNING scope_id, batch_version, input_snapshot_id, publication_status;
    """
    params = {
        "scope_id": scope_id.strip(),
        "batch_version": batch_version.strip(),
        "replay_id": replay_id.strip() if replay_id else None,
        "input_snapshot_id": input_snapshot_id.strip(),
        "cutoff": cutoff_dt.isoformat(),
        "archive_offset_ranges": _to_json_str(archive_offset_ranges if archive_offset_ranges is not None else {}),
        "admission_policy_version": admission_policy_version.strip(),
        "coverage": _to_json_str(coverage or {}),
    }

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            if row is None:
                cur.execute(
                    """
                    SELECT scope_id, batch_version, input_snapshot_id, publication_status
                    FROM batch_runs
                    WHERE scope_id = %(scope_id)s AND batch_version = %(batch_version)s
                    """,
                    {"scope_id": params["scope_id"], "batch_version": params["batch_version"]},
                )
                existing = cur.fetchone()
                if existing is None:
                    raise RuntimeError("Không thể khởi tạo hoặc đọc lại batch_runs")
                if existing[2] != params["input_snapshot_id"]:
                    raise ValueError(
                        f"batch_version {batch_version!r} đã tồn tại với input_snapshot_id khác "
                        f"({existing[2]!r} != {params['input_snapshot_id']!r})"
                    )
                return {
                    "scope_id": existing[0],
                    "batch_version": existing[1],
                    "input_snapshot_id": existing[2],
                    "publication_status": existing[3],
                    "created": False,
                }
            return {
                "scope_id": row[0],
                "batch_version": row[1],
                "input_snapshot_id": row[2],
                "publication_status": row[3],
                "created": True,
            }


def stage_baselines(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    batch_version: str,
    rows: Iterable[Mapping[str, Any]],
    status: str = "staged",
) -> Dict[str, Any]:
    """Nạp staging Batch 1 (hai loại baseline: all_days & same_weekday) và cập nhật b1_status."""
    if status not in VALID_BRANCH_STATUSES:
        raise ValueError(f"Trạng thái B1 không hợp lệ: {status!r}")

    upsert_sql = read_sql("load/baseline.sql")
    normalized: List[Dict[str, Any]] = []
    seen_keys = set()

    for idx, r in enumerate(rows, start=1):
        btype = str(r["baseline_type"]).strip()
        if btype not in ("all_days", "same_weekday"):
            raise ValueError(f"Dòng baseline #{idx}: baseline_type không hợp lệ: {btype!r}")
        zone_id = int(r["zone_id"])
        slot_15m = int(r["slot_15m"])
        weekday_key = int(r.get("weekday_key", 0 if btype == "all_days" else r.get("iso_weekday", 0)))
        if btype == "all_days" and weekday_key != 0:
            raise ValueError(f"Dòng baseline #{idx}: all_days phải có weekday_key = 0")
        if btype == "same_weekday" and not (1 <= weekday_key <= 7):
            raise ValueError(f"Dòng baseline #{idx}: same_weekday phải có weekday_key trong 1..7")

        applies_on = str(r["applies_on"]).strip()
        ref_windows = int(r["reference_windows"])
        req_sum = int(r["request_sum"])
        bval = _to_decimal_or_none(r.get("baseline_value"))
        if ref_windows == 0 and bval is not None:
            raise ValueError(f"Dòng baseline #{idx}: reference_windows=0 thì baseline_value phải là NULL")
        if ref_windows > 0 and (bval is None or bval < 0):
            raise ValueError(f"Dòng baseline #{idx}: reference_windows>0 cần baseline_value >= 0")

        key = (btype, zone_id, slot_15m, weekday_key, applies_on)
        if key in seen_keys:
            raise ValueError(f"Trùng khóa baseline trong cùng lần stage: {key}")
        seen_keys.add(key)

        normalized.append(
            {
                "scope_id": scope_id.strip(),
                "batch_version": batch_version.strip(),
                "baseline_type": btype,
                "zone_id": zone_id,
                "slot_15m": slot_15m,
                "weekday_key": weekday_key,
                "applies_on": applies_on,
                "request_sum": req_sum,
                "reference_windows": ref_windows,
                "baseline_value": bval,
                "history_start": parse_iso_timestamp(r["history_start"]).isoformat() if r["history_start"] else None,
                "history_end": parse_iso_timestamp(r["history_end"]).isoformat() if r["history_end"] else None,
                "cutoff": parse_iso_timestamp(r["cutoff"]).isoformat(),
            }
        )

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            if not _can_stage(cur, scope_id, batch_version):
                return {"branch": "B1", "status": "published", "staged_rows": 0}
            _upsert_many(cur, upsert_sql, normalized)
            cur.execute(
                """
                UPDATE batch_runs
                SET b1_status = %(status)s
                WHERE scope_id = %(scope_id)s AND batch_version = %(batch_version)s
                """,
                {"status": status, "scope_id": scope_id.strip(), "batch_version": batch_version.strip()},
            )
            if cur.rowcount != 1:
                raise ValueError(f"Không tìm thấy batch_runs cho ({scope_id!r}, {batch_version!r})")

    return {"branch": "B1", "status": status, "staged_rows": len(normalized)}


def stage_gradients(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    batch_version: str,
    rows: Iterable[Mapping[str, Any]],
    status: str = "staged",
) -> Dict[str, Any]:
    """Nạp staging Batch 2 (chuỗi gradient K khung liên tiếp trong ngày) và cập nhật b2_status."""
    if status not in VALID_BRANCH_STATUSES:
        raise ValueError(f"Trạng thái B2 không hợp lệ: {status!r}")

    upsert_sql = read_sql("load/gradients.sql")
    normalized: List[Dict[str, Any]] = []
    seen_keys = set()

    for idx, r in enumerate(rows, start=1):
        zone_id = int(r["zone_id"])
        business_date = str(r["business_date"]).strip()
        series_end = parse_iso_timestamp(r["series_end"]).isoformat()
        pair_index = int(r["pair_index"])
        k_val = int(r.get("trend_window_count", r.get("K", 4)))
        if k_val < 2 or not (1 <= pair_index < k_val):
            raise ValueError(f"Dòng gradient #{idx}: pair_index={pair_index} không hợp lệ với K={k_val}")

        prev_ws = parse_iso_timestamp(r["previous_window_start"])
        curr_ws = parse_iso_timestamp(r["current_window_start"])
        if curr_ws <= prev_ws:
            raise ValueError(f"Dòng gradient #{idx}: current_window_start phải > previous_window_start")

        key = (zone_id, business_date, series_end, pair_index)
        if key in seen_keys:
            raise ValueError(f"Trùng khóa gradient trong cùng lần stage: {key}")
        seen_keys.add(key)

        normalized.append(
            {
                "scope_id": scope_id.strip(),
                "batch_version": batch_version.strip(),
                "zone_id": zone_id,
                "business_date": business_date,
                "series_end": series_end,
                "pair_index": pair_index,
                "previous_window_start": prev_ws.isoformat(),
                "current_window_start": curr_ws.isoformat(),
                "previous_count": int(r["previous_count"]),
                "current_count": int(r["current_count"]),
                "gradient": Decimal(str(r["gradient"])),
                "trend_window_count": k_val,
                "cutoff": parse_iso_timestamp(r["cutoff"]).isoformat(),
            }
        )

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            if not _can_stage(cur, scope_id, batch_version):
                return {"branch": "B2", "status": "published", "staged_rows": 0}
            _upsert_many(cur, upsert_sql, normalized)
            cur.execute(
                """
                UPDATE batch_runs
                SET b2_status = %(status)s
                WHERE scope_id = %(scope_id)s AND batch_version = %(batch_version)s
                """,
                {"status": status, "scope_id": scope_id.strip(), "batch_version": batch_version.strip()},
            )
            if cur.rowcount != 1:
                raise ValueError(f"Không tìm thấy batch_runs cho ({scope_id!r}, {batch_version!r})")

    return {"branch": "B2", "status": status, "staged_rows": len(normalized)}


def stage_daily_pickups(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    batch_version: str,
    rows: Iterable[Mapping[str, Any]],
    status: str = "staged",
) -> Dict[str, Any]:
    """Nạp staging Batch 3 (trung bình lượt đón trong ngày chỉ trên khung P > 0) và cập nhật b3_status."""
    if status not in VALID_BRANCH_STATUSES:
        raise ValueError(f"Trạng thái B3 không hợp lệ: {status!r}")

    upsert_sql = read_sql("load/daily_pickups.sql")
    normalized: List[Dict[str, Any]] = []
    seen_keys = set()

    for idx, r in enumerate(rows, start=1):
        zone_id = int(r["zone_id"])
        business_date = str(r["business_date"]).strip()
        active_windows = int(r["active_window_count"])
        pickup_sum = int(r["pickup_trip_sum"])
        avg_val = _to_decimal_or_none(r.get("average_pickup_trips"))
        if active_windows == 0 and avg_val is not None:
            raise ValueError(f"Dòng daily_pickups #{idx}: active_window_count=0 thì average_pickup_trips phải NULL")
        if active_windows > 0 and (avg_val is None or avg_val < 0):
            raise ValueError(f"Dòng daily_pickups #{idx}: active_window_count>0 cần average_pickup_trips >= 0")

        key = (zone_id, business_date)
        if key in seen_keys:
            raise ValueError(f"Trùng khóa daily_pickups trong cùng lần stage: {key}")
        seen_keys.add(key)

        normalized.append(
            {
                "scope_id": scope_id.strip(),
                "batch_version": batch_version.strip(),
                "zone_id": zone_id,
                "business_date": business_date,
                "cutoff": parse_iso_timestamp(r["cutoff"]).isoformat(),
                "pickup_trip_sum": pickup_sum,
                "active_window_count": active_windows,
                "average_pickup_trips": avg_val,
                "is_day_final": bool(r.get("is_day_final", False)),
            }
        )

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            if not _can_stage(cur, scope_id, batch_version):
                return {"branch": "B3", "status": "published", "staged_rows": 0}
            _upsert_many(cur, upsert_sql, normalized)
            cur.execute(
                """
                UPDATE batch_runs
                SET b3_status = %(status)s
                WHERE scope_id = %(scope_id)s AND batch_version = %(batch_version)s
                """,
                {"status": status, "scope_id": scope_id.strip(), "batch_version": batch_version.strip()},
            )
            if cur.rowcount != 1:
                raise ValueError(f"Không tìm thấy batch_runs cho ({scope_id!r}, {batch_version!r})")

    return {"branch": "B3", "status": status, "staged_rows": len(normalized)}


def publish_batch_run(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    batch_version: str,
    window_counts: Iterable[Mapping[str, Any]] = (),
    global_counts: Optional[Mapping[str, int]] = None,
) -> Dict[str, Any]:
    """Công bố nguyên tử toàn bộ batch_run sau khi cả B1, B2 và B3 đã hoàn tất (staged / insufficient_data)."""
    upsert_win_sql = read_sql("load/batch_windows.sql")
    normalized_wins: List[Dict[str, Any]] = []

    for r in window_counts:
        ws = parse_iso_timestamp(r["window_start"])
        we = parse_iso_timestamp(r["window_end"])
        if we <= ws:
            raise ValueError("window_end phải > window_start trong batch_window_counts")
        normalized_wins.append(
            {
                "scope_id": scope_id.strip(),
                "batch_version": batch_version.strip(),
                "replay_id": r.get("replay_id"),
                "zone_id": int(r["zone_id"]),
                "window_start": ws.isoformat(),
                "window_end": we.isoformat(),
                **{key: None if r.get(key, 0) is None else int(r.get(key, 0)) for key in (
                    "request_count", "pickup_trip_count", "dropoff_request_count",
                    "completed_trip_count", "shared_trip_count",
                )},
                "coverage_status": str(r.get("coverage_status", "confirmed")),
                "coverage": _to_json_str(r.get("coverage") or {}),
                "is_final": bool(r.get("is_final", True)),
            }
        )

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT b1_status, b2_status, b3_status, publication_status
                FROM batch_runs
                WHERE scope_id = %(scope_id)s AND batch_version = %(batch_version)s
                FOR UPDATE
                """,
                {"scope_id": scope_id.strip(), "batch_version": batch_version.strip()},
            )
            row = cur.fetchone()
            if row is None:
                raise ValueError(f"Không tìm thấy batch_runs cho ({scope_id!r}, {batch_version!r})")

            b1, b2, b3, pub_status = row
            if pub_status == "published":
                return {
                    "scope_id": scope_id.strip(),
                    "publication_version": batch_version.strip(),
                    "publication_status": "published",
                    "published_windows": len(normalized_wins),
                    "idempotent_replay": True,
                }

            for name, st in (("B1", b1), ("B2", b2), ("B3", b3)):
                if st not in PUBLISHABLE_BRANCH_STATUSES:
                    raise ValueError(
                        f"Không thể công bố batch_version={batch_version!r}: nhánh {name} đang ở trạng thái {st!r}"
                    )

            # Preserve last-write semantics for callers supplying the same window twice.
            by_window = {(r["zone_id"], parse_iso_timestamp(r["window_start"])): r for r in normalized_wins}
            _upsert_many(cur, upsert_win_sql, list(by_window.values()))

            cur.execute(
                """
                UPDATE batch_runs
                SET publication_status = 'published',
                    global_counts = %(global_counts)s::jsonb,
                    published_at = NOW()
                WHERE scope_id = %(scope_id)s AND batch_version = %(batch_version)s
                """,
                {"scope_id": scope_id.strip(), "batch_version": batch_version.strip(),
                 "global_counts": _to_json_str(global_counts) if global_counts is not None else None},
            )

    return {
        "scope_id": scope_id.strip(),
        "publication_version": batch_version.strip(),
        "publication_status": "published",
        "published_windows": len(normalized_wins),
        "idempotent_replay": False,
    }


def read_baseline_pair(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    zone_id: int,
    window_start: Any,
    batch_version: Optional[str] = None,
) -> Dict[str, Any]:
    """Đọc cặp baseline (all_days + same_weekday) thuộc cùng một phiên bản đã công bố cho cửa sổ."""
    ws_iso = parse_iso_timestamp(window_start).isoformat()
    sql = """
    WITH target_ctx AS (
        SELECT
            (%(window_start)s::TIMESTAMPTZ AT TIME ZONE 'America/New_York')::DATE AS applies_on,
            EXTRACT(ISODOW FROM (%(window_start)s::TIMESTAMPTZ AT TIME ZONE 'America/New_York'))::INTEGER AS iso_weekday,
            (
                EXTRACT(HOUR FROM (%(window_start)s::TIMESTAMPTZ AT TIME ZONE 'America/New_York'))::INTEGER * 4
                + FLOOR(EXTRACT(MINUTE FROM (%(window_start)s::TIMESTAMPTZ AT TIME ZONE 'America/New_York')) / 15.0)::INTEGER
            ) AS slot_15m
    ),
    chosen_run AS (
        SELECT br.batch_version, br.cutoff
        FROM batch_runs br
        WHERE br.scope_id = %(scope_id)s
          AND br.publication_status = 'published'
          AND (
              (%(batch_version)s IS NOT NULL AND br.batch_version = %(batch_version)s)
              OR (%(batch_version)s IS NULL AND br.cutoff <= %(window_start)s::TIMESTAMPTZ)
          )
        ORDER BY br.cutoff DESC, br.published_at DESC NULLS LAST
        LIMIT 1
    )
    SELECT
        cr.batch_version,
        hb.baseline_type,
        hb.baseline_value,
        hb.reference_windows,
        hb.request_sum,
        hb.history_start,
        hb.history_end,
        hb.cutoff
    FROM chosen_run cr
    CROSS JOIN target_ctx tc
    LEFT JOIN historical_baseline hb
        ON hb.scope_id = %(scope_id)s
       AND hb.batch_version = cr.batch_version
       AND hb.zone_id = %(zone_id)s
       AND hb.slot_15m = tc.slot_15m
       AND hb.applies_on = tc.applies_on
       AND (
           (hb.baseline_type = 'all_days' AND hb.weekday_key = 0)
           OR (hb.baseline_type = 'same_weekday' AND hb.weekday_key = tc.iso_weekday)
       );
    """
    with managed_connection(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "scope_id": scope_id.strip(),
                    "zone_id": int(zone_id),
                    "window_start": ws_iso,
                    "batch_version": batch_version.strip() if batch_version else None,
                },
            )
            rows = cur.fetchall()

    result: Dict[str, Any] = {
        "scope_id": scope_id.strip(),
        "zone_id": int(zone_id),
        "window_start": ws_iso,
        "publication_version": rows[0][0] if rows else None,
        "all_days": None,
        "same_weekday": None,
    }
    for row in rows:
        btype = row[1]
        if btype in ("all_days", "same_weekday"):
            result[btype] = {
                "baseline_type": btype,
                "baseline_value": row[2],
                "reference_windows": row[3],
                "request_sum": row[4],
                "history_start": row[5].isoformat() if row[5] else None,
                "history_end": row[6].isoformat() if row[6] else None,
                "cutoff": row[7].isoformat() if row[7] else None,
            }
    return result


def read_latest_trend(
    conn_or_dsn: Optional[Union[str, Any]],
    *,
    scope_id: str,
    zone_id: int,
    as_of: Any,
    batch_version: Optional[str] = None,
) -> Dict[str, Any]:
    """Đọc chuỗi gradient gần nhất đã công bố (series_end <= as_of), trả đủ K số đếm và K-1 gradient."""
    as_of_iso = parse_iso_timestamp(as_of).isoformat()
    sql = """
    WITH chosen_series AS (
        SELECT dg.batch_version, dg.business_date, dg.series_end
        FROM demand_gradients dg
        INNER JOIN batch_runs br
            ON br.scope_id = dg.scope_id AND br.batch_version = dg.batch_version
        WHERE dg.scope_id = %(scope_id)s
          AND dg.zone_id = %(zone_id)s
          AND br.publication_status = 'published'
          AND dg.series_end <= %(as_of)s::TIMESTAMPTZ
          AND (%(batch_version)s IS NULL OR dg.batch_version = %(batch_version)s)
        ORDER BY dg.series_end DESC, br.cutoff DESC
        LIMIT 1
    )
    SELECT
        dg.batch_version,
        dg.business_date,
        dg.series_end,
        dg.trend_window_count,
        dg.pair_index,
        dg.previous_window_start,
        dg.current_window_start,
        dg.previous_count,
        dg.current_count,
        dg.gradient
    FROM chosen_series cs
    INNER JOIN demand_gradients dg
        ON dg.scope_id = %(scope_id)s
       AND dg.batch_version = cs.batch_version
       AND dg.zone_id = %(zone_id)s
       AND dg.business_date = cs.business_date
       AND dg.series_end = cs.series_end
    ORDER BY dg.pair_index ASC;
    """
    with managed_connection(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql,
                {
                    "scope_id": scope_id.strip(),
                    "zone_id": int(zone_id),
                    "as_of": as_of_iso,
                    "batch_version": batch_version.strip() if batch_version else None,
                },
            )
            rows = cur.fetchall()

    if not rows:
        return {
            "scope_id": scope_id.strip(),
            "zone_id": int(zone_id),
            "as_of": as_of_iso,
            "publication_version": None,
            "series_end": None,
            "trend_window_count": None,
            "counts": [],
            "gradients": [],
            "trend_unavailable_reason": "no_published_gradient",
        }

    counts: List[int] = [int(rows[0][7])]
    gradients: List[Decimal] = []
    for row in rows:
        counts.append(int(row[8]))
        gradients.append(Decimal(str(row[9])))

    return {
        "scope_id": scope_id.strip(),
        "zone_id": int(zone_id),
        "as_of": as_of_iso,
        "publication_version": rows[0][0],
        "business_date": str(rows[0][1]),
        "series_end": rows[0][2].isoformat() if rows[0][2] else None,
        "trend_window_count": int(rows[0][3]),
        "counts": counts,
        "gradients": gradients,
        "trend_unavailable_reason": None,
    }


class PostgresBatchRepository:
    def __init__(self, store, history_scope, *, lease=None):
        self.store = store
        self.history_scope = history_scope
        self.staged = {}
        self.lease = lease

    def begin_batch_run(self, scope, version, run):
        with self.store.locked("batch") as conn:
            if self.lease is not None:
                self.lease.fence(conn)
            result = begin_batch_run(
                conn, scope_id=scope, batch_version=version, input_snapshot_id=run["input_snapshot_id"],
                cutoff=run["cutoff"], archive_offset_ranges=run["archive_offset_ranges"],
                admission_policy_version=run["admission_policy_version"], coverage=run["coverage"],
                replay_id=self.store.replay_id if scope == self.store.scope_id else None,
            )
            if result["publication_status"] == "published":
                return "published"
            execute(conn, """
                UPDATE batch_runs SET snapshot_cutoff = %s, publication_status = 'staging',
                    b1_status = 'pending', b2_status = 'pending', b3_status = 'pending', failed_branch = NULL, error = NULL
                WHERE scope_id = %s AND batch_version = %s
            """, (run["snapshot_cutoff"], scope, version))
        self.staged[(scope, version)] = {}
        return "new" if result["created"] else ("failed" if result["publication_status"] == "failed" else "running")

    def stage_baselines(self, scope, version, data):
        self.staged[(scope, version)]["B1"] = data

    def stage_gradients(self, scope, version, data, statuses):
        self.staged[(scope, version)].update(B2=data, series=statuses)

    def stage_daily_pickups(self, scope, version, data):
        self.staged[(scope, version)]["B3"] = data

    def mark_batch_failed(self, scope, version, branch, error):
        self.staged.pop((scope, version), None)
        with self.store.locked("batch") as conn:
            if self.lease is not None:
                self.lease.fence(conn)
            execute(conn, """
                UPDATE batch_runs SET publication_status = 'failed', failed_branch = %s, error = %s
                WHERE scope_id = %s AND batch_version = %s AND publication_status <> 'published'
            """, (branch, error, scope, version))

    def batch_run(self, scope, version):
        with transaction(self.store.dsn) as conn:
            run = rows(conn, "SELECT * FROM batch_runs WHERE scope_id = %s AND batch_version = %s", (scope, version))
        if not run:
            raise KeyError((scope, version))
        run = run[0]
        run["snapshot_cutoff"] = run["snapshot_cutoff"] or run["cutoff"]
        return run

    def publish_batch_run(self, scope, version, statuses, window_counts, *, global_counts=None, defer_daily=False):
        staged = self.staged.pop((scope, version))
        with self.store.locked("batch") as conn:
            if self.lease is not None:
                self.lease.fence(conn)
            run = rows(conn, "SELECT publication_status FROM batch_runs WHERE scope_id = %s AND batch_version = %s",
                       (scope, version))[0]
            if run["publication_status"] == "published":
                if self.lease is not None:
                    self.lease.published(conn)
                return True
            for table in ("historical_baseline", "demand_gradients", "batch_series_status", "daily_pickup_averages"):
                execute(conn, f"DELETE FROM {table} WHERE scope_id = %s AND batch_version = %s", (scope, version))
            for branch, save in (("B1", stage_baselines), ("B2", stage_gradients),
                                 ("B3", stage_daily_pickups)):
                status = "insufficient_data" if statuses[branch] == "insufficient_data" else "staged"
                save(conn, scope_id=scope, batch_version=version, rows=staged[branch], status=status)
            with conn.cursor() as cursor:
                cursor.executemany("""
                    INSERT INTO batch_series_status
                    (scope_id, batch_version, zone_id, series_end, trend_window_count, status, reason)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                """, [(scope, version, r["zone_id"], r["series_end"], r["K"], r["status"], r["reason"])
                      for r in staged["series"]])
                cursor.executemany("""
                    UPDATE daily_pickup_averages SET covered_window_count = %s, expected_window_count = %s,
                        coverage_status = %s
                    WHERE scope_id = %s AND batch_version = %s AND zone_id = %s AND business_date = %s
                """, [(r["covered_window_count"], r["expected_window_count"], r["coverage_status"],
                       scope, version, r["zone_id"], r["business_date"]) for r in staged["B3"]])
            publish_batch_run(
                conn, scope_id=scope, batch_version=version, global_counts=global_counts,
                window_counts=[{**r, "replay_id": self.store.replay_id,
                                "coverage_status": r["coverage"], "coverage": {}, "is_final": r["is_final"]}
                               for r in window_counts],
            )
            if defer_daily:
                execute(conn, """
                    INSERT INTO batch_daily_work(scope_id,business_date)
                    SELECT DISTINCT scope_id, (window_start AT TIME ZONE 'America/New_York')::date
                    FROM batch_window_counts WHERE scope_id=%s AND batch_version=%s
                    ON CONFLICT(scope_id,business_date) DO UPDATE SET requested_at=clock_timestamp()
                """, (scope, version))
            if self.lease is not None:
                self.lease.published(conn)
        return False

    def has_published_baseline(self, scope: str, day: date) -> bool:
        """Return True if a published baseline already exists for (scope or history_scope, applies_on=day)."""
        scopes = [scope, self.history_scope] if scope == self.store.scope_id else [scope]
        with transaction(self.store.dsn) as conn:
            found = rows(
                conn,
                """
                SELECT 1 FROM historical_baseline h
                JOIN batch_runs b USING (scope_id, batch_version)
                WHERE h.scope_id = ANY(%s)
                  AND b.publication_status = 'published'
                  AND h.applies_on = %s
                LIMIT 1
                """,
                (scopes, day),
            )
        return bool(found)

    def read_baseline_pair(self, scope, keys):
        if not keys:
            return {}
        scopes = [scope, self.history_scope] if scope == self.store.scope_id else [scope]
        zones = sorted({int(z) for z, _ in keys})
        dates = sorted({at.date() for _, at in keys})
        slots = sorted({at.hour * 4 + at.minute // 15 for _, at in keys})
        params = [scopes, zones, dates, slots]
        cutoff_clause = ""
        if all(at.tzinfo is not None for _, at in keys):
            cutoff_clause = " AND b.cutoff <= %s"
            params.append(max(at for _, at in keys))
        with transaction(self.store.dsn) as conn:
            candidates = rows(conn, f"""
                SELECT h.*, b.cutoff AS version_cutoff
                FROM historical_baseline h JOIN batch_runs b USING (scope_id, batch_version)
                WHERE h.scope_id = ANY(%s) AND b.publication_status = 'published'
                  AND h.zone_id = ANY(%s) AND h.applies_on = ANY(%s)
                  AND h.slot_15m = ANY(%s){cutoff_clause}
                ORDER BY b.cutoff DESC, b.published_at DESC NULLS LAST, b.batch_version DESC
            """, tuple(params))
        by_slot = {}
        for row in candidates:
            key = (row["scope_id"], row["zone_id"], row["applies_on"], row["slot_15m"])
            versions = by_slot.setdefault(key, {})
            versions.setdefault((row["version_cutoff"], row["batch_version"]), []).append(row)
        found = {}
        for zone, start in keys:
            slot = start.hour * 4 + start.minute // 15
            for owner in scopes:
                versions = by_slot.get((owner, zone, start.date(), slot), {})
                eligible = next((data for (cutoff, _), data in versions.items()
                                 if cutoff <= start and any(row["baseline_value"] is not None for row in data)), None)
                if eligible is not None:
                    found[(zone, start)] = {
                        f"{r['baseline_type']}_{field}": (
                            float(r[field]) if field == "baseline_value" and r[field] is not None else r[field]
                        )
                        for r in eligible for field in ("baseline_value", "reference_windows", "batch_version")
                    }
                    break
        return found

    def read_latest_trend(self, scope, zone, as_of):
        with transaction(self.store.dsn) as conn:
            status = rows(conn, """
                WITH chosen AS (
                    SELECT b.scope_id, b.batch_version
                    FROM batch_runs b WHERE b.scope_id = %s AND b.publication_status = 'published'
                      AND b.cutoff <= %s
                      AND EXISTS (SELECT 1 FROM batch_series_status s
                                  WHERE s.scope_id = b.scope_id AND s.batch_version = b.batch_version)
                    ORDER BY b.cutoff DESC, b.published_at DESC NULLS LAST, b.batch_version DESC LIMIT 1
                )
                SELECT s.* FROM chosen JOIN batch_series_status s USING (scope_id, batch_version)
                WHERE s.zone_id = %s
            """, (scope, as_of, zone))
            if not status:
                return None
            state = status[0]
            trend = {"K": state["trend_window_count"], "batch_version": state["batch_version"],
                     "series_end": state["series_end"].isoformat()}
            if state["status"] != "ok":
                return {**trend, "status": state["status"], "reason": state["reason"]}
            pairs = rows(conn, """
                SELECT previous_window_start, previous_count, current_window_start, current_count, gradient
                FROM demand_gradients
                WHERE scope_id = %s AND batch_version = %s AND zone_id = %s ORDER BY pair_index
            """, (scope, state["batch_version"], zone))
        return {**trend, "pairs": [
            {**r, "previous_window_start": r["previous_window_start"].isoformat(),
             "current_window_start": r["current_window_start"].isoformat(), "gradient": float(r["gradient"])}
            for r in pairs
        ]}

    def published_batch_runs(self, scope):
        with transaction(self.store.dsn) as conn:
            return rows(conn, """
                SELECT * FROM batch_runs WHERE scope_id = %s AND publication_status = 'published'
                ORDER BY cutoff, published_at
            """, (scope,))

    def published_scopes(self):
        with transaction(self.store.dsn) as conn:
            return [r["scope_id"] for r in rows(conn, """
                SELECT DISTINCT scope_id FROM batch_runs WHERE publication_status = 'published'
            """)]

    def latest_daily_pickups(self, scope, day: date):
        with transaction(self.store.dsn) as conn:
            runs = rows(conn, """
                SELECT b.*, work.refreshed_at AS daily_refreshed_at, work.requested_at AS daily_requested_at
                FROM batch_runs b LEFT JOIN batch_daily_work work
                  ON work.scope_id=b.scope_id AND work.business_date=%s
                WHERE b.scope_id = %s AND b.publication_status = 'published'
                AND EXISTS (SELECT 1 FROM daily_pickup_averages d WHERE d.scope_id = b.scope_id
                            AND d.batch_version = b.batch_version AND d.business_date = %s)
                ORDER BY b.cutoff DESC, b.published_at DESC NULLS LAST, b.batch_version DESC LIMIT 1
            """, (day, scope, day))
            if not runs:
                return None
            run = runs[0]
            return run, rows(conn, """
                SELECT * FROM daily_pickup_averages
                WHERE scope_id = %s AND batch_version = %s AND business_date = %s ORDER BY zone_id
            """, (scope, run["batch_version"], day))


if __name__ == "__main__":
    import argparse
    import os
    import uuid

    parser = argparse.ArgumentParser(description="Smoke-test nhanh batch_repository (Task 03 & 04).")
    parser.add_argument("--dsn", default=os.environ.get("POSTGRES_DSN"), help="Chuỗi kết nối PostgreSQL/PostGIS.")
    args = parser.parse_args()
    for rel in ("load/baseline.sql", "load/gradients.sql", "load/daily_pickups.sql", "load/batch_windows.sql"):
        assert len(read_sql(rel).strip()) > 50, rel
    if not args.dsn:
        print("[PASS][offline] batch_repository: đã xác nhận 4 file SQL load (đặt POSTGRES_DSN để chạy smoke-test DB thật).")
    else:
        tag = f"smoke-b-{uuid.uuid4().hex[:6]}"
        ws, we = "2025-01-20T08:00:00-05:00", "2025-01-20T08:15:00-05:00"
        begin_batch_run(args.dsn, scope_id=tag, batch_version=tag, input_snapshot_id=f"snap-{tag}", cutoff=we, admission_policy_version="v1")
        stage_baselines(args.dsn, scope_id=tag, batch_version=tag, rows=[{
            "baseline_type": "all_days", "zone_id": 161, "slot_15m": 32, "weekday_key": 0, "applies_on": "2025-01-20",
            "request_sum": 100, "reference_windows": 5, "baseline_value": "20.0",
            "history_start": "2025-01-01T00:00:00-05:00", "history_end": "2025-01-19T23:59:59-05:00", "cutoff": we,
        }])
        stage_gradients(args.dsn, scope_id=tag, batch_version=tag, rows=[], status="insufficient_data")
        stage_daily_pickups(args.dsn, scope_id=tag, batch_version=tag, rows=[], status="insufficient_data")
        pub = publish_batch_run(args.dsn, scope_id=tag, batch_version=tag, window_counts=[])
        pair = read_baseline_pair(args.dsn, scope_id=tag, zone_id=161, window_start=ws, batch_version=tag)
        print("[PASS][live] batch_repository:", pub["publication_status"], "| all_days=", pair["all_days"]["baseline_value"])
