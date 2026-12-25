"""Spark Stream 2 (S2): Traffic Counts, Trip Lifecycle & Rolling 60m Serving View.

Completely isolated from Kafka ``taxi-alerts``. Each Spark Executor partition owns a disjoint
set of ``trip_id``s:
1. Deduplicate incoming accepted events against ``q1_offset_receipt``.
2. Resolve pickup + dropoff completions (including out-of-order dropoffs & multi-zone ties).
3. Aggregate compressed minute & 15m lifecycle deltas in Executor RAM.
4. Bulk-upsert into ``stream_minute_counts``, ``stream_window_counts`` (S2 columns only),
   and ``stream_serving_60m`` (auto-evicting buckets > 60m).
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Iterable

from ...warehouse.connection import parse_iso_timestamp, transaction
from ...warehouse.replay_state import ReplayStateStore, execute, rows
from .stream_s1_alerts import _floor_bin, filter_new_offsets, record_receipts

WAIT_POLICY = "pickup_wait_v1"
WAIT_INTERVAL = timedelta(hours=24)
SERVING_WINDOW = timedelta(minutes=60)


def _floor_minute(instant: datetime) -> datetime:
    return instant.astimezone(timezone.utc).replace(second=0, microsecond=0)


def expire_pending(conn, scope: str, replay: str, watermark: datetime) -> int:
    """Mark pending dropoffs older than WAIT_INTERVAL behind watermark as pickup_timeout."""
    return execute(
        conn,
        """
        UPDATE q1_dropoff SET status = 'pickup_timeout'
        WHERE scope_id = %s AND replay_id = %s AND status = 'pending'
          AND policy_version = %s AND event_time <= %s
        """,
        (scope, replay, WAIT_POLICY, watermark - WAIT_INTERVAL),
    )


def _resolve_trip_completions(conn, store: ReplayStateStore, touched_trips: list[str], add_metric) -> None:
    """Resolve pending dropoffs and newly completed trips for this partition's trip_ids."""
    from psycopg2.extras import execute_values

    resolved = rows(
        conn,
        """
        UPDATE q1_dropoff d
        SET status = CASE
            WHEN p.event_time >= d.event_time + interval '24 hours' THEN 'pickup_timeout'
            WHEN d.request_id = ANY(p.members) THEN 'valid'
            ELSE 'wrong_member'
        END
        FROM q1_pickup p
        WHERE (d.scope_id, d.replay_id, d.trip_id) = (p.scope_id, p.replay_id, p.trip_id)
          AND p.scope_id = %s AND p.replay_id = %s
          AND p.trip_id = ANY(%s) AND d.status = 'pending'
        RETURNING d.trip_id, d.request_id, d.event_time, d.zone_id, d.status
        """,
        (store.scope_id, store.replay_id, touched_trips),
    )
    for r in resolved:
        if r["status"] == "valid":
            add_metric(int(r["zone_id"]), r["event_time"], d=1)

    completed_trips = rows(
        conn,
        """
        UPDATE q1_pickup p SET completed = true
        WHERE p.scope_id = %s AND p.replay_id = %s AND p.trip_id = ANY(%s) AND NOT p.completed
          AND NOT EXISTS (
            SELECT 1 FROM unnest(p.members) member
            WHERE NOT EXISTS (
                SELECT 1 FROM q1_dropoff d
                WHERE (d.scope_id, d.replay_id, d.trip_id) = (p.scope_id, p.replay_id, p.trip_id)
                  AND d.request_id = member AND d.status = 'valid'
            )
          )
        RETURNING p.trip_id, p.members, p.ordered
        """,
        (store.scope_id, store.replay_id, touched_trips),
    )
    if not completed_trips:
        return

    comp_ids = [c["trip_id"] for c in completed_trips]
    valid_dropoffs = rows(
        conn,
        """
        SELECT trip_id, request_id, event_time, zone_id
        FROM q1_dropoff
        WHERE scope_id = %s AND replay_id = %s AND trip_id = ANY(%s) AND status = 'valid'
        """,
        (store.scope_id, store.replay_id, comp_ids),
    )
    by_trip: dict[str, list[dict]] = defaultdict(list)
    for vd in valid_dropoffs:
        by_trip[vd["trip_id"]].append(vd)

    completed_records = []
    for trip in completed_trips:
        tid = trip["trip_id"]
        last_member = trip["members"][-1]
        ordered = bool(trip["ordered"])
        drops = by_trip[tid]
        primary = max(
            drops,
            key=lambda x: (1 if (ordered and x["request_id"] == last_member) else 0, x["event_time"], x["request_id"]),
        )
        tied_zones = sorted({int(x["zone_id"]) for x in drops if x["event_time"] == primary["event_time"]})
        for zid in tied_zones:
            add_metric(zid, primary["event_time"], c=1)
        completed_records.append(
            (store.scope_id, store.replay_id, tid, primary["event_time"], int(primary["zone_id"]), tied_zones)
        )
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO q1_completed_trip(scope_id, replay_id, trip_id, completed_at, primary_zone_id, zone_ids)
            VALUES %s ON CONFLICT DO NOTHING
            """,
            completed_records,
            page_size=1000,
        )


def _upsert_minutes_and_serving_60m(conn, store: ReplayStateStore, minute_deltas: dict) -> None:
    """Bulk-upsert OLAP minute history and rolling 60m Serving View (eviction runs once per micro-batch)."""
    from psycopg2.extras import execute_values

    if not minute_deltas:
        return
    minute_rows = [
        (
            store.scope_id, store.replay_id, z, mstart, mstart + timedelta(minutes=1),
            vals[0], vals[1], vals[2], vals[3], vals[4], 1,
        )
        for (z, mstart), vals in sorted(minute_deltas.items())
    ]
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO stream_minute_counts(
                scope_id, replay_id, zone_id, minute_start, minute_end,
                request_count, pickup_trip_count, dropoff_request_count,
                completed_trip_count, shared_trip_count, update_version
            )
            VALUES %s
            ON CONFLICT (replay_id, zone_id, minute_start) DO UPDATE SET
                request_count = stream_minute_counts.request_count + excluded.request_count,
                pickup_trip_count = stream_minute_counts.pickup_trip_count + excluded.pickup_trip_count,
                dropoff_request_count = stream_minute_counts.dropoff_request_count + excluded.dropoff_request_count,
                completed_trip_count = stream_minute_counts.completed_trip_count + excluded.completed_trip_count,
                shared_trip_count = stream_minute_counts.shared_trip_count + excluded.shared_trip_count,
                update_version = stream_minute_counts.update_version + 1,
                updated_at = now()
            WHERE NOT stream_minute_counts.is_final
            """,
            minute_rows,
            page_size=1000,
        )
        execute_values(
            cur,
            """
            INSERT INTO stream_serving_60m(
                scope_id, replay_id, zone_id, minute_start, minute_end,
                request_count, pickup_trip_count, dropoff_request_count,
                completed_trip_count, shared_trip_count
            )
            VALUES %s
            ON CONFLICT (replay_id, zone_id, minute_start) DO UPDATE SET
                request_count = stream_serving_60m.request_count + excluded.request_count,
                pickup_trip_count = stream_serving_60m.pickup_trip_count + excluded.pickup_trip_count,
                dropoff_request_count = stream_serving_60m.dropoff_request_count + excluded.dropoff_request_count,
                completed_trip_count = stream_serving_60m.completed_trip_count + excluded.completed_trip_count,
                shared_trip_count = stream_serving_60m.shared_trip_count + excluded.shared_trip_count,
                updated_at = now()
            WHERE NOT stream_serving_60m.is_final
            """,
            [row[:10] for row in minute_rows],
            page_size=1000,
        )


def evict_serving_60m(dsn: str, scope: str, replay: str) -> int:
    """Single post-batch global eviction for stream_serving_60m (avoids cross-partition deadlocks)."""
    with transaction(dsn) as conn:
        execute(
            conn,
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"{scope}:{replay}:s2:serving_evict",),
        )
        bounds = rows(
            conn,
            "SELECT max(minute_start) AS newest FROM stream_serving_60m WHERE scope_id = %s AND replay_id = %s",
            (scope, replay),
        )
        newest = bounds[0]["newest"] if bounds else None
        if newest is None:
            return 0
        # Keep 61 minutes so live queries at as_of = newest - 1m still see a complete 60-minute window.
        evict_before = _floor_minute(newest) - SERVING_WINDOW - timedelta(minutes=1)
        return execute(
            conn,
            "DELETE FROM stream_serving_60m WHERE scope_id = %s AND replay_id = %s AND minute_start < %s",
            (scope, replay, evict_before),
        )


def _upsert_lifecycle_windows(conn, store: ReplayStateStore, window_deltas: dict) -> None:
    """Bulk-upsert S2's 4 lifecycle columns into stream_window_counts (never touches S1 columns)."""
    from psycopg2.extras import execute_values

    if not window_deltas:
        return
    window_rows = [
        (
            store.scope_id, store.replay_id, z, wstart, wstart + timedelta(minutes=15),
            vals[0], vals[1], vals[2], vals[3], 1,
        )
        for (z, wstart), vals in sorted(window_deltas.items())
    ]
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO stream_window_counts(
                scope_id, replay_id, zone_id, window_start, window_end,
                pickup_trip_count, dropoff_request_count, completed_trip_count,
                shared_trip_count, lifecycle_update_version
            )
            VALUES %s
            ON CONFLICT (scope_id, zone_id, window_start) DO UPDATE SET
                pickup_trip_count = stream_window_counts.pickup_trip_count + excluded.pickup_trip_count,
                dropoff_request_count = stream_window_counts.dropoff_request_count + excluded.dropoff_request_count,
                completed_trip_count = stream_window_counts.completed_trip_count + excluded.completed_trip_count,
                shared_trip_count = stream_window_counts.shared_trip_count + excluded.shared_trip_count,
                lifecycle_update_version = stream_window_counts.lifecycle_update_version + 1,
                updated_at = now()
            WHERE NOT stream_window_counts.lifecycle_is_final
            """,
            window_rows,
            page_size=1000,
        )


def process_s2_events(store: ReplayStateStore, events: list[dict]) -> int:
    """Process one trip-partitioned micro-batch for Stream 2."""
    from psycopg2.extras import execute_values

    scoped = [
        ev for ev in events
        if ev.get("scope_id") == store.scope_id and ev.get("replay_id") == store.replay_id
    ]
    if not scoped:
        return 0

    with transaction(store.dsn) as conn:
        # Lock touched trips and request zones BEFORE checking q1_offset_receipt to prevent retry double-counting.
        lock_keys = sorted(
            {f"t:{ev['trip_id']}" for ev in scoped if ev.get("trip_id")}
            | {
                f"z:{int(ev['pickup_zone_id'])}"
                for ev in scoped
                if not ev.get("trip_id") and ev.get("pickup_zone_id") is not None
            }
        )
        if lock_keys:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT pg_advisory_xact_lock(hashtextextended(%s || ':s2:' || k, 0))
                    FROM unnest(%s::text[]) AS x(k) ORDER BY k
                    """,
                    (f"{store.scope_id}:{store.replay_id}", lock_keys),
                )

        fresh = filter_new_offsets(conn, store.scope_id, store.replay_id, "s2", scoped)
        if not fresh:
            return 0

        touched_trips = sorted({ev["trip_id"] for ev in fresh if ev.get("trip_id")})

        minute_deltas: dict[tuple[int, datetime], list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0])
        window_deltas: dict[tuple[int, datetime], list[int]] = defaultdict(lambda: [0, 0, 0, 0])

        def add_metric(zone_id: int, at: datetime, *, r=0, p=0, d=0, c=0, s=0):
            m = minute_deltas[(zone_id, _floor_minute(at))]
            m[0] += r
            m[1] += p
            m[2] += d
            m[3] += c
            m[4] += s
            if p or d or c or s:
                w = window_deltas[(zone_id, _floor_bin(at, 900))]
                w[0] += p
                w[1] += d
                w[2] += c
                w[3] += s

        pickups_in, dropoffs_in = [], []
        for ev in fresh:
            kind = ev["event_type"]
            at = parse_iso_timestamp(ev["event_time"])
            if kind == "ride_requested":
                add_metric(int(ev["pickup_zone_id"]), at, r=1)
            elif kind == "pickup_completed":
                pickups_in.append((ev, at))
            elif kind == "dropoff_completed":
                dropoffs_in.append((ev, at))

        if pickups_in:
            with conn.cursor() as cur:
                inserted = execute_values(
                    cur,
                    """
                    INSERT INTO q1_pickup(scope_id, replay_id, trip_id, members, ordered, event_time,
                                          raw_topic, raw_partition, raw_offset)
                    VALUES %s ON CONFLICT (scope_id, replay_id, trip_id) DO NOTHING
                    RETURNING trip_id, cardinality(members) AS passengers
                    """,
                    [
                        (store.scope_id, store.replay_id, ev["trip_id"], list(ev["request_ids"]),
                         bool(ev.get("dropoff_ordered", False)), at,
                         str(ev["raw_topic"]), int(ev["raw_partition"]), int(ev["raw_offset"]))
                        for ev, at in pickups_in
                    ],
                    fetch=True,
                )
            inserted_map = {r[0]: int(r[1]) for r in inserted}
            for ev, at in pickups_in:
                if ev["trip_id"] in inserted_map:
                    passengers = inserted_map.pop(ev["trip_id"])
                    add_metric(int(ev["pickup_zone_id"]), at, p=1, s=(1 if passengers > 1 else 0))

        if dropoffs_in:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO q1_dropoff(scope_id, replay_id, trip_id, request_id, event_time, zone_id,
                                           raw_topic, raw_partition, raw_offset)
                    VALUES %s ON CONFLICT (scope_id, replay_id, trip_id, request_id) DO NOTHING
                    """,
                    [
                        (store.scope_id, store.replay_id, ev["trip_id"], ev["request_id"], at,
                         int(ev["dropoff_zone_id"]),
                         str(ev["raw_topic"]), int(ev["raw_partition"]), int(ev["raw_offset"]))
                        for ev, at in dropoffs_in
                    ],
                    page_size=1000,
                )

        if touched_trips:
            _resolve_trip_completions(conn, store, touched_trips, add_metric)

        _upsert_minutes_and_serving_60m(conn, store, minute_deltas)
        _upsert_lifecycle_windows(conn, store, window_deltas)
        record_receipts(conn, store.scope_id, store.replay_id, "s2", fresh)
        return len(fresh)


def run_s2_partition(records: Iterable, dsn: str, scope: str, replay: str) -> None:
    """Spark foreachPartition entry point for Stream 2."""
    events = [json.loads(r.value) for r in records]
    if not events:
        return
    process_s2_events(ReplayStateStore(dsn, scope, replay), events)
