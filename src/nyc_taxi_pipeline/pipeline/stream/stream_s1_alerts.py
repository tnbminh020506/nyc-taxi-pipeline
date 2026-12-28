"""Spark Stream 1 (S1): 15-minute Baseline Alerts + 15-second Spike Alerts.

Each Spark Executor partition owns a disjoint set of zones:
1. Deduplicate incoming accepted events against ``q1_offset_receipt``.
2. Aggregate 15m window counts & 15s spike buckets in Executor RAM.
3. Evaluate Baseline crossings. The S1 driver evaluates spikes on the replay clock.
4. Publish ALL alerts to Kafka ``taxi-alerts`` (awaiting broker ack).
5. Batch-upsert compressed S1 totals into ``stream_window_counts`` and record receipts.
"""
from __future__ import annotations

import json
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Callable, Iterable

from ...warehouse.connection import parse_iso_timestamp, transaction
from ...warehouse.replay_state import ReplayStateStore, execute, json_value, rows

_EPOCH_2000 = datetime(2000, 1, 1, tzinfo=timezone.utc)


def _floor_bin(instant: datetime, seconds: int) -> datetime:
    utc = instant.astimezone(timezone.utc)
    delta = int((utc - _EPOCH_2000).total_seconds())
    return _EPOCH_2000 + timedelta(seconds=delta - (delta % seconds))


def filter_new_offsets(conn, scope: str, replay: str, branch: str, events: list[dict]) -> list[dict]:
    """Return only events whose (raw_topic, raw_partition, raw_offset) has not been processed yet."""
    if not events:
        return []
    seen_local = set()
    unique = []
    for ev in events:
        origin = (str(ev["raw_topic"]), int(ev["raw_partition"]), int(ev["raw_offset"]))
        if origin not in seen_local:
            seen_local.add(origin)
            unique.append((origin, ev))
    existing = rows(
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
    known = {(r["raw_topic"], int(r["raw_partition"]), int(r["raw_offset"])) for r in existing}
    return [ev for origin, ev in unique if origin not in known]


def record_receipts(conn, scope: str, replay: str, branch: str, events: list[dict]) -> None:
    """Bulk-insert processed raw offset receipts via execute_values."""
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


def _evaluate_baselines(conn, store: ReplayStateStore, config: dict, win_deltas: dict, zones: set[int]):
    """Check 15-minute baseline crossings and prepare compressed window upserts."""
    from . import demand_alerts as alerts_mod
    from ...warehouse.batch_repository import PostgresBatchRepository
    from ...warehouse.stream_repository import baseline_snapshot

    repo = PostgresBatchRepository(store, config["baseline_scope_id"])
    existing = rows(
        conn,
        """
        SELECT zone_id, window_start, request_count, baseline_snapshot, request_is_final
        FROM stream_window_counts
        WHERE scope_id = %s AND zone_id = ANY(%s) AND window_start = ANY(%s)
        """,
        (store.scope_id, list(zones), list({w for _, w in win_deltas})),
    )
    win_map = {(int(r["zone_id"]), r["window_start"]): r for r in existing}

    need_baseline = []
    cell_locals = {}
    for (zone_id, wstart), _delta in sorted(win_deltas.items()):
        prev_row = win_map.get((zone_id, wstart))
        if prev_row and prev_row["request_is_final"]:
            continue
        local_start = alerts_mod.new_york_time(wstart)
        cell_locals[(zone_id, wstart)] = local_start
        if not prev_row or prev_row["baseline_snapshot"] is None:
            need_baseline.append((zone_id, local_start))
    baselines = repo.read_baseline_pair(store.scope_id, need_baseline) if need_baseline else {}

    upserts, messages = [], []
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
            messages.append(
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
        upserts.append((zone_id, local_start, new_count, snapshot))
    return upserts, messages


def _commit_s1_totals(
    conn,
    store: ReplayStateStore,
    window_upserts: list,
    spike_deltas: dict,
    alerts: list[dict] = (),
    *,
    measure_spikes: bool = False,
) -> None:
    """Persist spike counts and the existing baseline results after Kafka ack."""
    from psycopg2.extras import execute_values

    if spike_deltas:
        from .spike_finalizer import record_spike_counts

        record_spike_counts(conn, store, spike_deltas, measure=measure_spikes)
    if alerts:
        store.put(
            "alert",
            [(a.get("message_id") or a["alert_id"], a, a["evaluated_at"], None) for a in alerts],
            conn=conn,
        )
    if not window_upserts:
        return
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


def _prewrite_baseline_snapshots(conn, store: ReplayStateStore, window_upserts: list) -> None:
    """Persist new window baseline_snapshots before Kafka alert publish so retries reuse the exact snapshot."""
    from psycopg2.extras import execute_values

    if not window_upserts:
        return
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
                baseline_snapshot = COALESCE(stream_window_counts.baseline_snapshot, excluded.baseline_snapshot),
                baseline_publication_version = COALESCE(
                    stream_window_counts.baseline_publication_version, excluded.baseline_publication_version
                ),
                baseline_all_days_value = COALESCE(
                    stream_window_counts.baseline_all_days_value, excluded.baseline_all_days_value
                ),
                baseline_same_weekday_value = COALESCE(
                    stream_window_counts.baseline_same_weekday_value, excluded.baseline_same_weekday_value
                ),
                baseline_all_days_ref_windows = COALESCE(
                    stream_window_counts.baseline_all_days_ref_windows, excluded.baseline_all_days_ref_windows
                ),
                baseline_same_weekday_ref_windows = COALESCE(
                    stream_window_counts.baseline_same_weekday_ref_windows, excluded.baseline_same_weekday_ref_windows
                )
            WHERE stream_window_counts.baseline_snapshot IS NULL AND NOT stream_window_counts.request_is_final
            """,
            [
                (
                    store.scope_id,
                    store.replay_id,
                    z,
                    at,
                    at + timedelta(minutes=15),
                    0,
                    0,
                    json_value(snap),
                    snap.get("publication_version"),
                    snap.get("all_days_baseline_value"),
                    snap.get("same_weekday_baseline_value"),
                    snap.get("all_days_reference_windows"),
                    snap.get("same_weekday_reference_windows"),
                )
                for z, at, _cnt, snap in window_upserts
            ],
            page_size=1000,
        )


def _lock_s1_zones(conn, store: ReplayStateStore, zones: set[int]) -> None:
    if not zones:
        return
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT pg_advisory_xact_lock(hashtextextended(%s || ':s1:' || z::text, 0))
            FROM unnest(%s::int[]) AS t(z) ORDER BY z
            """,
            (f"{store.scope_id}:{store.replay_id}", sorted(zones)),
        )


def process_s1_events(
    store: ReplayStateStore,
    config: dict,
    events: list[dict],
    publish: Callable[[list[dict]], None],
) -> int:
    """Process one zone-partitioned micro-batch for Stream 1 (Baseline + Spike 15s)."""
    from .spike_measurement import measurement_enabled

    measure_spikes = measurement_enabled(config)
    scoped = [
        ev for ev in events
        if ev.get("scope_id") == store.scope_id and ev.get("replay_id") == store.replay_id
    ]
    if not scoped:
        return 0

    scoped_zones = {
        int(ev["pickup_zone_id"])
        for ev in scoped
        if ev.get("event_type") == "ride_requested" and ev.get("pickup_zone_id") is not None
    }

    # Phase 1: lock zones BEFORE filtering offsets, evaluate alerts, and pre-write baseline snapshots.
    alerts: list[dict] = []
    window_upserts: list = []
    fresh: list[dict] = []
    with transaction(store.dsn) as conn:
        _lock_s1_zones(conn, store, scoped_zones)
        fresh = filter_new_offsets(conn, store.scope_id, store.replay_id, "s1", scoped)
        if not fresh:
            return 0
        requests = [ev for ev in fresh if ev.get("event_type") == "ride_requested"]
        if not requests:
            record_receipts(conn, store.scope_id, store.replay_id, "s1", fresh)
            return len(fresh)

        win_deltas: dict[tuple[int, datetime], int] = defaultdict(int)
        spike_deltas: dict[tuple[int, datetime], int] = defaultdict(int)
        zones: set[int] = set()
        for ev in requests:
            zone_id = int(ev["pickup_zone_id"])
            at = parse_iso_timestamp(ev["event_time"])
            zones.add(zone_id)
            win_deltas[(zone_id, _floor_bin(at, 900))] += 1
            spike_deltas[(zone_id, _floor_bin(at, 15))] += 1

        window_upserts, alerts = _evaluate_baselines(conn, store, config, win_deltas, zones)
        if alerts:
            # Persist new baseline snapshots before releasing DB locks to publish to Kafka.
            _prewrite_baseline_snapshots(conn, store, window_upserts)
        else:
            _commit_s1_totals(conn, store, window_upserts, spike_deltas, measure_spikes=measure_spikes)
            record_receipts(conn, store.scope_id, store.replay_id, "s1", fresh)
            return len(fresh)

    # Phase 2: publish alerts to Kafka WITHOUT holding PostgreSQL locks/connections.
    publish(alerts)

    # Phase 3: re-acquire zone locks, re-check offset receipts to guard against concurrent retries, and commit.
    with transaction(store.dsn) as conn:
        _lock_s1_zones(conn, store, scoped_zones)
        still_fresh = filter_new_offsets(conn, store.scope_id, store.replay_id, "s1", fresh)
        if not still_fresh:
            return 0
        if len(still_fresh) != len(fresh):
            # Partial overlap with a concurrent retry: recompute deltas only for uncommitted offsets.
            win_deltas_2: dict[tuple[int, datetime], int] = defaultdict(int)
            spike_deltas_2: dict[tuple[int, datetime], int] = defaultdict(int)
            zones_2: set[int] = set()
            for ev in still_fresh:
                if ev.get("event_type") == "ride_requested":
                    z = int(ev["pickup_zone_id"])
                    ev_at = parse_iso_timestamp(ev["event_time"])
                    zones_2.add(z)
                    win_deltas_2[(z, _floor_bin(ev_at, 900))] += 1
                    spike_deltas_2[(z, _floor_bin(ev_at, 15))] += 1
            window_upserts, _ = _evaluate_baselines(conn, store, config, win_deltas_2, zones_2) if win_deltas_2 else ([], [])
            spike_deltas = spike_deltas_2
        _commit_s1_totals(conn, store, window_upserts, spike_deltas, alerts=alerts, measure_spikes=measure_spikes)
        record_receipts(conn, store.scope_id, store.replay_id, "s1", still_fresh)
        return len(still_fresh)


@contextmanager
def s1_publisher(config):
    from kafka import KafkaProducer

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
            producer.send(config["kafka"]["alerts_topic"], value=m, key=f"{m['replay_id']}/{m['zone_id']}")
            for m in messages
        ]
        timeout = config["kafka"].get("ack_timeout_seconds", 30)
        for future in futures:
            future.get(timeout=timeout)

    try:
        yield publish
    finally:
        if producer is not None:
            producer.close(timeout=5)


def run_s1_partition(records: Iterable, dsn: str, scope: str, replay: str, config: dict) -> None:
    """Spark foreachPartition entry point for Stream 1."""
    events = [json.loads(row.value) for row in records]
    if events:
        store = ReplayStateStore(dsn, scope, replay)
        with s1_publisher(config) as publish:
            process_s1_events(store, config, events, publish)
