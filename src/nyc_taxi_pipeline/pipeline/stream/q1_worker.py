"""Parallel Spark Structured Streaming partition processors for S1 (Baseline + Spike) and S2 (Traffic + Serving 60m).

No DB queue (q1_work/q1_delivery) and no global pg_advisory_xact_lock:
- S1 runs on Spark Executors repartitioned by zone_id, evaluates both 15m baseline alerts
  and 15s spike alerts, publishes to Kafka taxi-alerts, and bulk-upserts S1 columns via execute_values.
- S2 runs on Spark Executors repartitioned by trip_id/request_id, resolves trip lifecycle
  completions in parallel, bulk-upserts compressed minute & 15m lifecycle totals via execute_values,
  and maintains the rolling 60-minute Serving View (evicting buckets > 60m while preserving OLAP history).
"""
from __future__ import annotations

import json
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

from ...warehouse.connection import parse_iso_timestamp, transaction
from ...warehouse.replay_state import ReplayStateStore, execute, json_value, rows

WAIT_POLICY = "pickup_wait_v1"
WAIT_INTERVAL = timedelta(hours=24)
SERVING_WINDOW = timedelta(minutes=60)
_EPOCH_2000 = datetime(2000, 1, 1, tzinfo=timezone.utc)


def _floor_bin(instant: datetime, seconds: int) -> datetime:
    utc = instant.astimezone(timezone.utc)
    delta = int((utc - _EPOCH_2000).total_seconds())
    floored = delta - (delta % seconds)
    return _EPOCH_2000 + timedelta(seconds=floored)


def _floor_minute(instant: datetime) -> datetime:
    utc = instant.astimezone(timezone.utc)
    return utc.replace(second=0, microsecond=0)


def _floor_15m(instant: datetime) -> datetime:
    return _floor_bin(instant, 900)


def _floor_15s(instant: datetime) -> datetime:
    return _floor_bin(instant, 15)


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


def _filter_new_offsets(conn, scope: str, replay: str, branch: str, events: list[dict]) -> list[dict]:
    """Return only events whose (raw_topic, raw_partition, raw_offset) has not been receipted yet."""
    if not events:
        return []
    seen_local = set()
    unique = []
    for ev in events:
        origin = (str(ev["raw_topic"]), int(ev["raw_partition"]), int(ev["raw_offset"]))
        if origin not in seen_local:
            seen_local.add(origin)
            unique.append((origin, ev))
    existing_rows = rows(
        conn,
        """
        SELECT r.raw_topic, r.raw_partition, r.raw_offset
        FROM q1_offset_receipt r
        JOIN jsonb_to_recordset(%s::jsonb) AS v(raw_topic text, raw_partition int, raw_offset bigint)
          ON (r.raw_topic, r.raw_partition, r.raw_offset) = (v.raw_topic, v.raw_partition, v.raw_offset)
        WHERE r.scope_id = %s AND r.replay_id = %s AND r.branch = %s
        """,
        (
            json_value([{"raw_topic": o[0], "raw_partition": o[1], "raw_offset": o[2]} for o, _ in unique]),
            scope,
            replay,
            branch,
        ),
    )
    known = {(r["raw_topic"], int(r["raw_partition"]), int(r["raw_offset"])) for r in existing_rows}
    return [ev for origin, ev in unique if origin not in known]


def _record_receipts(conn, scope: str, replay: str, branch: str, events: list[dict]) -> None:
    if not events:
        return
    from psycopg2.extras import execute_values

    values = [
        (scope, replay, branch, str(ev["raw_topic"]), int(ev["raw_partition"]), int(ev["raw_offset"]))
        for ev in events
    ]
    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO q1_offset_receipt(scope_id, replay_id, branch, raw_topic, raw_partition, raw_offset)
            VALUES %s ON CONFLICT DO NOTHING
            """,
            values,
            page_size=1000,
        )


def process_s1_events(
    store: ReplayStateStore,
    config: dict,
    events: list[dict],
    publish: Callable[[list[dict]], None],
) -> int:
    """Process one zone-partitioned micro-batch for Stream 1 (Baseline alerts + Spike 15s alerts).

    Runs in parallel per zone partition on Spark Executors without any global advisory lock.
    Publishes all alerts to Kafka (awaiting broker ack) BEFORE committing S1 totals and receipts.
    """
    from psycopg2.extras import execute_values
    from . import demand_alerts as alerts_mod
    from . import demand_spikes as spikes_mod
    from ...warehouse.batch_repository import PostgresBatchRepository
    from ...warehouse.stream_repository import baseline_snapshot

    scoped = [
        ev for ev in events
        if ev.get("scope_id") == store.scope_id and ev.get("replay_id") == store.replay_id
    ]
    if not scoped:
        return 0

    with transaction(store.dsn) as conn:
        fresh = _filter_new_offsets(conn, store.scope_id, store.replay_id, "s1", scoped)
        if not fresh:
            return 0
        requests = [ev for ev in fresh if ev.get("event_type") == "ride_requested"]
        if not requests:
            _record_receipts(conn, store.scope_id, store.replay_id, "s1", fresh)
            return len(fresh)

        # Aggregate on Executor RAM: 15m windows (for baseline) and 15s buckets (for spikes).
        win_deltas: dict[tuple[int, datetime], int] = defaultdict(int)
        spike_deltas: dict[tuple[int, datetime], int] = defaultdict(int)
        zones_touched: set[int] = set()
        for ev in requests:
            zone_id = int(ev["pickup_zone_id"])
            at = parse_iso_timestamp(ev["event_time"])
            zones_touched.add(zone_id)
            win_deltas[(zone_id, _floor_15m(at))] += 1
            spike_deltas[(zone_id, _floor_15s(at))] += 1

        # Partition-local lock per zone (allows full parallelism across zones, zero global lock).
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_advisory_xact_lock(hashtextextended(%s || ':s1:' || z::text, 0))
                FROM unnest(%s::int[]) AS t(z) ORDER BY z
                """,
                (f"{store.scope_id}:{store.replay_id}", sorted(zones_touched)),
            )

        # 1) Evaluate 15-minute baseline crossings
        repo = PostgresBatchRepository(store, config["baseline_scope_id"])
        existing_windows = rows(
            conn,
            """
            SELECT zone_id, window_start, request_count, baseline_snapshot, request_is_final
            FROM stream_window_counts
            WHERE scope_id = %s AND zone_id = ANY(%s) AND window_start = ANY(%s)
            """,
            (store.scope_id, list(zones_touched), list({w for _, w in win_deltas})),
        )
        win_map = {(int(r["zone_id"]), r["window_start"]): r for r in existing_windows}

        need_baseline = []
        cell_locals = {}
        for (zone_id, wstart), delta in sorted(win_deltas.items()):
            prev_row = win_map.get((zone_id, wstart))
            if prev_row and prev_row["request_is_final"]:
                continue
            local_start = alerts_mod.new_york_time(wstart)
            cell_locals[(zone_id, wstart)] = local_start
            if not prev_row or prev_row["baseline_snapshot"] is None:
                need_baseline.append((zone_id, local_start))
        baselines = repo.read_baseline_pair(store.scope_id, need_baseline) if need_baseline else {}

        window_upserts = []
        alert_messages: list[dict] = []
        for (zone_id, wstart), local_start in cell_locals.items():
            prev_row = win_map.get((zone_id, wstart))
            prev_count = int(prev_row["request_count"]) if prev_row else 0
            new_count = prev_count + win_deltas[(zone_id, wstart)]
            snapshot = (
                prev_row["baseline_snapshot"]
                if prev_row and prev_row["baseline_snapshot"] is not None
                else baseline_snapshot(baselines.get((zone_id, local_start), {}))
            )
            local_end = (local_start.astimezone(timezone.utc) + timedelta(minutes=15)).astimezone(local_start.tzinfo)
            conditions = alerts_mod.crossed_conditions(
                store.replay_id, zone_id, local_start, prev_count, new_count, snapshot
            )
            if conditions:
                alert_messages.append(
                    dict(
                        schema_version=1,
                        alert_type=alerts_mod.ALERT_TYPE,
                        replay_id=store.replay_id,
                        scope_id=store.scope_id,
                        zone_id=zone_id,
                        window_start=local_start,
                        window_end=local_end,
                        previous_count=prev_count,
                        request_count=new_count,
                        conditions=conditions,
                        message_id=alerts_mod.message_id([c["alert_id"] for c in conditions]),
                        trend=alerts_mod._trend_payload(repo.read_latest_trend(store.scope_id, zone_id, local_end)),
                        evaluated_at=datetime.now(timezone.utc),
                    )
                )
            window_upserts.append((zone_id, local_start, new_count, snapshot))

        # 2) Evaluate 15-second spike alerts (owned by S1 -> isolates S2 from Kafka!)
        hyper = config["hyperparameters"]
        tick = timedelta(seconds=15)
        grace = timedelta(seconds=hyper.get("spike_grace_seconds", 15))
        spike_k = float(hyper["spike_k"])
        spike_m = int(hyper["spike_m"])

        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO q1_spike_bucket(scope_id, replay_id, zone_id, start_at, requests)
                VALUES %s
                ON CONFLICT (scope_id, replay_id, zone_id, start_at) DO UPDATE
                SET requests = q1_spike_bucket.requests + excluded.requests
                """,
                [(store.scope_id, store.replay_id, z, at, n) for (z, at), n in sorted(spike_deltas.items())],
                page_size=1000,
            )

        # Advance per-zone spike progress and evaluate newly eligible buckets
        zone_bounds: dict[int, tuple[datetime, datetime]] = {}
        for z, at in spike_deltas:
            if z not in zone_bounds:
                zone_bounds[z] = (at, at + tick)
            else:
                lo, hi = zone_bounds[z]
                zone_bounds[z] = (min(lo, at), max(hi, at + tick))

        old_prog = {
            int(r["zone_id"]): r["through_time"]
            for r in rows(
                conn,
                "SELECT zone_id, through_time FROM q1_spike_progress WHERE scope_id=%s AND replay_id=%s AND zone_id=ANY(%s)",
                (store.scope_id, store.replay_id, list(zones_touched)),
            )
        }
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO q1_spike_progress(scope_id, replay_id, zone_id, first_start, through_time)
                VALUES %s
                ON CONFLICT (scope_id, replay_id, zone_id) DO UPDATE
                SET first_start = least(q1_spike_progress.first_start, excluded.first_start),
                    through_time = greatest(q1_spike_progress.through_time, excluded.through_time)
                """,
                [(store.scope_id, store.replay_id, z, lo, hi) for z, (lo, hi) in sorted(zone_bounds.items())],
                page_size=1000,
            )
        new_prog = {
            int(r["zone_id"]): (r["first_start"], r["through_time"])
            for r in rows(
                conn,
                "SELECT zone_id, first_start, through_time FROM q1_spike_progress WHERE scope_id=%s AND replay_id=%s AND zone_id=ANY(%s)",
                (store.scope_id, store.replay_id, list(zones_touched)),
            )
        }

        alerted_buckets: list[tuple[int, datetime]] = []
        for z in sorted(zones_touched):
            first_start, through_time = new_prog[z]
            latest = through_time - tick - grace
            if latest < first_start + tick:
                continue
            affected = sorted({at + shift for (zz, at) in spike_deltas if zz == z for shift in (timedelta(0), tick)})
            old_cutoff = old_prog[z] - tick - grace if z in old_prog else first_start - tick
            candidates = rows(
                conn,
                """
                SELECT b.zone_id, b.start_at, b.requests, coalesce(p.requests, 0) AS previous
                FROM q1_spike_bucket b
                LEFT JOIN q1_spike_bucket p
                  ON (p.scope_id, p.replay_id, p.zone_id) = (b.scope_id, b.replay_id, b.zone_id)
                 AND p.start_at = b.start_at - interval '15 seconds'
                WHERE b.scope_id = %s AND b.replay_id = %s AND b.zone_id = %s
                  AND NOT b.alerted AND b.start_at BETWEEN %s AND %s
                  AND (b.start_at = ANY(%s) OR b.start_at > %s)
                  AND b.requests > %s AND b.requests > coalesce(p.requests, 0) * %s::numeric
                """,
                (store.scope_id, store.replay_id, z, first_start + tick, latest, affected, old_cutoff, spike_m, str(spike_k)),
            )
            for r in candidates:
                at, current, prev = r["start_at"], int(r["requests"]), int(r["previous"])
                alert_messages.append(
                    dict(
                        schema_version=1,
                        alert_type=spikes_mod.ALERT_TYPE,
                        alert_id=spikes_mod.alert_id(store.replay_id, z, at),
                        scope_id=store.scope_id,
                        replay_id=store.replay_id,
                        zone_id=z,
                        current_interval_start=at,
                        current_interval_end=at + tick,
                        previous_interval_start=at - tick,
                        previous_interval_end=at,
                        current_count=current,
                        previous_count=prev,
                        k=spike_k,
                        M=spike_m,
                        ratio=(current / prev) if prev else None,
                        reason=spikes_mod.REASON_RATIO if prev else spikes_mod.REASON_FROM_ZERO,
                        evaluated_at=datetime.now(timezone.utc),
                        input_cutoff=through_time,
                    )
                )
                alerted_buckets.append((z, at))

        # 3) Kafka ack MUST succeed before committing S1 totals & receipts!
        if alert_messages:
            publish(alert_messages)

        # 4) Commit alerted spike flags, compressed S1 window totals, and offset receipts
        if alerted_buckets:
            execute(
                conn,
                """
                UPDATE q1_spike_bucket b SET alerted = true
                FROM jsonb_to_recordset(%s::jsonb) AS v(zone_id int, start_at timestamptz)
                WHERE b.scope_id = %s AND b.replay_id = %s AND (b.zone_id, b.start_at) = (v.zone_id, v.start_at)
                """,
                (json_value([{"zone_id": z, "start_at": at} for z, at in alerted_buckets]), store.scope_id, store.replay_id),
            )
        if window_upserts:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO stream_window_counts(
                        scope_id, replay_id, zone_id, window_start, window_end,
                        request_count, request_update_version, baseline_snapshot,
                        baseline_publication_version, baseline_all_days_value,
                        baseline_same_weekday_value, baseline_all_days_ref_windows,
                        baseline_same_weekday_ref_windows
                    )
                    VALUES %s
                    ON CONFLICT (scope_id, zone_id, window_start) DO UPDATE SET
                        request_count = excluded.request_count,
                        request_update_version = stream_window_counts.request_update_version + 1,
                        baseline_snapshot = excluded.baseline_snapshot,
                        baseline_publication_version = excluded.baseline_publication_version,
                        baseline_all_days_value = excluded.baseline_all_days_value,
                        baseline_same_weekday_value = excluded.baseline_same_weekday_value,
                        baseline_all_days_ref_windows = excluded.baseline_all_days_ref_windows,
                        baseline_same_weekday_ref_windows = excluded.baseline_same_weekday_ref_windows,
                        updated_at = now()
                    WHERE NOT stream_window_counts.request_is_final
                    """,
                    [
                        (
                            store.scope_id,
                            store.replay_id,
                            z,
                            at,
                            at + timedelta(minutes=15),
                            cnt,
                            1,
                            json_value(snap),
                            snap.get("publication_version"),
                            snap.get("all_days_baseline_value"),
                            snap.get("same_weekday_baseline_value"),
                            snap.get("all_days_reference_windows"),
                            snap.get("same_weekday_reference_windows"),
                        )
                        for z, at, cnt, snap in window_upserts
                    ],
                    page_size=1000,
                )
        _record_receipts(conn, store.scope_id, store.replay_id, "s1", fresh)
        return len(fresh)


def process_s2_events(store: ReplayStateStore, events: list[dict]) -> int:
    """Process one trip-partitioned micro-batch for Stream 2 (Traffic, Lifecycle & Serving View 60m).

    Runs in parallel across Spark Executor partitions with zero Kafka dependency and zero global lock.
    Aggregates compressed minute & 15m deltas in Python, bulk-upserts via execute_values, and maintains
    the rolling 60m Serving View (evicting buckets > 60m while preserving full OLAP minute history).
    """
    from psycopg2.extras import execute_values

    scoped = [
        ev for ev in events
        if ev.get("scope_id") == store.scope_id and ev.get("replay_id") == store.replay_id
    ]
    if not scoped:
        return 0

    with transaction(store.dsn) as conn:
        fresh = _filter_new_offsets(conn, store.scope_id, store.replay_id, "s2", scoped)
        if not fresh:
            return 0

        # Lock only touched trip_ids in deterministic order (parallel across partitions, 0 global lock).
        touched_trips = sorted({ev["trip_id"] for ev in fresh if ev.get("trip_id")})
        if touched_trips:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT pg_advisory_xact_lock(hashtextextended(%s || ':s2:' || t, 0))
                    FROM unnest(%s::text[]) AS x(t) ORDER BY t
                    """,
                    (f"{store.scope_id}:{store.replay_id}", touched_trips),
                )

        # Accumulate compressed counts in Executor memory: [req, pickup, dropoff, completed, shared]
        minute_deltas: dict[tuple[int, datetime], list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0])
        window_deltas: dict[tuple[int, datetime], list[int]] = defaultdict(lambda: [0, 0, 0, 0])  # p, d, c, s
        latest_event_time: datetime | None = None

        def add_metric(zone_id: int, at: datetime, *, r=0, p=0, d=0, c=0, s=0):
            nonlocal latest_event_time
            if latest_event_time is None or at > latest_event_time:
                latest_event_time = at
            m = minute_deltas[(zone_id, _floor_minute(at))]
            m[0] += r
            m[1] += p
            m[2] += d
            m[3] += c
            m[4] += s
            if p or d or c or s:
                w = window_deltas[(zone_id, _floor_15m(at))]
                w[0] += p
                w[1] += d
                w[2] += c
                w[3] += s

        pickups_in = []
        dropoffs_in = []
        for ev in fresh:
            kind = ev["event_type"]
            at = parse_iso_timestamp(ev["event_time"])
            if kind == "ride_requested":
                add_metric(int(ev["pickup_zone_id"]), at, r=1)
            elif kind == "pickup_completed":
                pickups_in.append((ev, at))
            elif kind == "dropoff_completed":
                dropoffs_in.append((ev, at))

        # Insert newly arrived pickups & emit pickup/shared metrics for truly new trip_ids
        if pickups_in:
            with conn.cursor() as cur:
                inserted_pickups = execute_values(
                    cur,
                    """
                    INSERT INTO q1_pickup(scope_id, replay_id, trip_id, members, ordered, event_time,
                                          raw_topic, raw_partition, raw_offset)
                    VALUES %s
                    ON CONFLICT (scope_id, replay_id, trip_id) DO NOTHING
                    RETURNING trip_id, cardinality(members) AS passengers
                    """,
                    [
                        (
                            store.scope_id,
                            store.replay_id,
                            ev["trip_id"],
                            list(ev["request_ids"]),
                            bool(ev.get("dropoff_ordered", False)),
                            at,
                            str(ev["raw_topic"]),
                            int(ev["raw_partition"]),
                            int(ev["raw_offset"]),
                        )
                        for ev, at in pickups_in
                    ],
                    fetch=True,
                )
            inserted_map = {r[0]: int(r[1]) for r in inserted_pickups}
            for ev, at in pickups_in:
                tid = ev["trip_id"]
                if tid in inserted_map:
                    passengers = inserted_map.pop(tid)
                    add_metric(int(ev["pickup_zone_id"]), at, p=1, s=(1 if passengers > 1 else 0))

        # Insert newly arrived dropoffs (initially pending until correlated with pickup)
        if dropoffs_in:
            with conn.cursor() as cur:
                execute_values(
                    cur,
                    """
                    INSERT INTO q1_dropoff(scope_id, replay_id, trip_id, request_id, event_time, zone_id,
                                           raw_topic, raw_partition, raw_offset)
                    VALUES %s
                    ON CONFLICT (scope_id, replay_id, trip_id, request_id) DO NOTHING
                    """,
                    [
                        (
                            store.scope_id,
                            store.replay_id,
                            ev["trip_id"],
                            ev["request_id"],
                            at,
                            int(ev["dropoff_zone_id"]),
                            str(ev["raw_topic"]),
                            int(ev["raw_partition"]),
                            int(ev["raw_offset"]),
                        )
                        for ev, at in dropoffs_in
                    ],
                    page_size=1000,
                )

        # Resolve pending dropoffs & completed trips for touched trips in this partition
        if touched_trips:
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
            if completed_trips:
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
                    members = trip["members"]
                    ordered = bool(trip["ordered"])
                    last_member = members[-1]
                    drops = by_trip[tid]
                    # Primary final dropoff (matches W09 & batch/window_summary.py tie-breaking exactly)
                    primary = max(
                        drops,
                        key=lambda x: (
                            1 if (ordered and x["request_id"] == last_member) else 0,
                            x["event_time"],
                            x["request_id"],
                        ),
                    )
                    tied_zones = sorted({
                        int(x["zone_id"]) for x in drops if x["event_time"] == primary["event_time"]
                    })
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

        # Bulk-upsert compressed minute counts into Kho 3B (full OLAP history) + Serving View 60m!
        if minute_deltas:
            minute_rows = [
                (
                    store.scope_id,
                    store.replay_id,
                    z,
                    mstart,
                    mstart + timedelta(minutes=1),
                    vals[0],
                    vals[1],
                    vals[2],
                    vals[3],
                    vals[4],
                    1,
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
                # Update dedicated rolling 60-minute Serving View and evict expired buckets (> 60m)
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
                    """,
                    [row[:10] for row in minute_rows],
                    page_size=1000,
                )
            if latest_event_time is not None:
                evict_before = _floor_minute(latest_event_time) - SERVING_WINDOW
                execute(
                    conn,
                    """
                    DELETE FROM stream_serving_60m
                    WHERE scope_id = %s AND replay_id = %s AND minute_start < %s
                    """,
                    (store.scope_id, store.replay_id, evict_before),
                )

        # Bulk-upsert compressed 4 lifecycle columns into stream_window_counts (never touches S1 columns!)
        if window_deltas:
            window_rows = [
                (
                    store.scope_id,
                    store.replay_id,
                    z,
                    wstart,
                    wstart + timedelta(minutes=15),
                    vals[0],
                    vals[1],
                    vals[2],
                    vals[3],
                    1,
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

        _record_receipts(conn, store.scope_id, store.replay_id, "s2", fresh)
        return len(fresh)


def run_s1_partition(records: Iterable, dsn: str, scope: str, replay: str, config: dict) -> None:
    """Spark foreachPartition entry point for Stream 1 (zone-partitioned parallel alerts + counts)."""
    from kafka import KafkaProducer

    events = [json.loads(r.value) for r in records]
    if not events:
        return
    store = ReplayStateStore(dsn, scope, replay)
    producer = None

    def publish(messages: list[dict]) -> None:
        nonlocal producer
        if not messages:
            return
        if producer is None:
            producer = KafkaProducer(
                bootstrap_servers=config["kafka"]["bootstrap_servers"],
                acks="all",
                linger_ms=5,
                key_serializer=str.encode,
                value_serializer=lambda m: json.dumps(m, default=str).encode(),
            )
        futures = [
            producer.send(
                config["kafka"]["alerts_topic"],
                value=m,
                key=f"{m['replay_id']}/{m['zone_id']}",
            )
            for m in messages
        ]
        timeout = config["kafka"].get("ack_timeout_seconds", 30)
        for future in futures:
            future.get(timeout=timeout)

    try:
        process_s1_events(store, config, events, publish)
    finally:
        if producer is not None:
            producer.close(timeout=5)


def run_s2_partition(records: Iterable, dsn: str, scope: str, replay: str) -> None:
    """Spark foreachPartition entry point for Stream 2 (trip-partitioned parallel lifecycle + Serving 60m)."""
    events = [json.loads(r.value) for r in records]
    if not events:
        return
    store = ReplayStateStore(dsn, scope, replay)
    process_s2_events(store, events)
