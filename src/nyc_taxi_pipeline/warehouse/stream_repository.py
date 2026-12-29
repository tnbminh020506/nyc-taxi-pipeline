"""Durable state and serving writes for the existing Stream processors."""

from collections import defaultdict
from datetime import timedelta

from . import demand_repository, minute_repository
from .connection import parse_iso_timestamp, read_sql, transaction
from .replay_state import execute, item_key, rows
from ..pipeline.stream import demand_alerts, traffic_view
from ..pipeline.stream.request_repository import SNAPSHOT_COLUMNS, SNAPSHOT_FIELDS
from ..shared.events import DROPOFF_COMPLETED, PICKUP_COMPLETED, RIDE_REQUESTED


def timed_payload(row, field):
    return {**row["payload"], field: row["event_at"]}


def _global_reconciliation(run):
    """Compare two independent per-cutoff totals. Never infer a trip total from zones."""
    batch, stream = run.get("batch_global"), run.get("stream_global")
    result = {}
    for name in traffic_view.MINUTE_COUNTS:
        left, right = (batch or {}).get(name), (stream or {}).get(name)
        result["batch_" + name], result["stream_" + name] = left, right
        result["delta_" + name] = None if left is None or right is None else right - left
    if any(result["delta_" + name] is None for name in traffic_view.MINUTE_COUNTS):
        return {**result, "reconciliation_status": "pending",
                "reconciliation_reason": "awaiting_global_evidence"}
    equal = all(result["delta_" + name] == 0 for name in traffic_view.MINUTE_COUNTS)
    return {**result, "reconciliation_status": "equal" if equal else "mismatch",
            "reconciliation_reason": "exact_match" if equal else "count_divergence"}


def _read_correction(conn, scope, cutoff, start):
    versions = rows(conn, """
        SELECT c.batch_version, c.parent_version, c.snapshot_uri, b.input_snapshot_id,
               b.published_at,b.global_counts AS current_counts,p.global_counts AS parent_counts
        FROM batch_corrections c JOIN batch_runs b USING(scope_id,batch_version)
        JOIN batch_runs p ON p.scope_id=c.scope_id AND p.batch_version=c.parent_version
        WHERE c.scope_id=%s AND c.cutoff=%s AND b.publication_status='published'
        ORDER BY b.published_at DESC,c.batch_version DESC
    """, (scope, cutoff))
    if not versions:
        return None
    current = versions[0]
    records = rows(conn, """
        SELECT w.*,z.zone_name,z.borough FROM batch_window_counts w LEFT JOIN taxi_zones z USING(zone_id)
        WHERE w.scope_id=%s AND w.window_start=%s AND w.batch_version IN (%s,%s)
        ORDER BY w.zone_id
    """, (scope, start, current["batch_version"], current["parent_version"]))
    by_side = defaultdict(dict)
    for record in records:
        by_side[record["batch_version"]][record["zone_id"]] = record

    def compare(left, right):
        values = {}
        for metric in traffic_view.MINUTE_COUNTS:
            before, after = left.get(metric), right.get(metric)
            values[f"parent_{metric}"] = before
            values[f"current_{metric}"] = after
            values[f"delta_{metric}"] = after - before if before is not None and after is not None else None
        return values

    old, new = by_side[current["parent_version"]], by_side[current["batch_version"]]
    metadata = ("batch_version", "parent_version", "snapshot_uri", "input_snapshot_id", "published_at")
    return {
        **{key: current[key] for key in metadata},
        "global": compare(current["parent_counts"] or {}, current["current_counts"] or {}),
        "rows": [
            {**{key: (new.get(zone) or old[zone])[key] for key in ("zone_id", "zone_name", "borough")},
             **compare(old.get(zone, {}), new.get(zone, {}))}
            for zone in sorted(old.keys() | new.keys())
        ],
        "history": [{key: version[key] for key in metadata} for version in versions],
    }


def baseline_snapshot(row):
    snapshot = {key: row.get(key) for key in SNAPSHOT_COLUMNS}
    for kind in ("all_days", "same_weekday"):
        snapshot[kind] = {field: snapshot[f"{kind}_{field}"] for field in SNAPSHOT_FIELDS}
    snapshot["publication_version"] = snapshot["all_days_batch_version"] or snapshot["same_weekday_batch_version"]
    return snapshot


class StreamRepository:
    def __init__(self, store, batch):
        self.store = store
        self.batch = batch

    def read_baseline_pair(self, scope, keys):
        return self.batch.read_baseline_pair(scope, keys)

    def read_latest_trend(self, scope, zone, as_of):
        return self.batch.read_latest_trend(scope, zone, as_of)

    def published_scopes(self):
        return self.batch.published_scopes()

    def published_batch_runs(self, scope):
        return self.batch.published_batch_runs(scope)

    def latest_daily_pickups(self, scope, day):
        return self.batch.latest_daily_pickups(scope, day)

    def replay_scopes(self, replay):
        return [self.store.scope_id] if replay == self.store.replay_id else []

    def read_request_windows(self, scope, keys):
        if not keys:
            return {}
        with transaction(self.store.dsn) as conn:
            result = rows(conn, """
                SELECT * FROM stream_window_counts
                WHERE scope_id = %s AND zone_id = ANY(%s) AND window_start = ANY(%s)
                  AND request_update_version > 0
            """, (scope, list({z for z, _ in keys}), list({at for _, at in keys})))
        found = {(r["zone_id"], r["window_start"]): {**r, **(r["baseline_snapshot"] or {})} for r in result}
        return {key: found[key] for key in keys if key in found}

    def upsert_stream_request_total(self, scope, data, update_version):
        with transaction(self.store.dsn) as conn:
            for row in data:
                demand_repository.upsert_stream_request_total(
                    conn, scope_id=scope, replay_id=self.store.replay_id, zone_id=row["zone_id"],
                    window_start=row["window_start"], window_end=row["window_end"],
                    request_count=row["request_count"], update_version=update_version,
                    baseline_snapshot=baseline_snapshot(row), coverage_status="pending",
                )

    def read_lifecycle_state(self, replay):
        with transaction(self.store.dsn) as conn:
            state = rows(conn, """
                SELECT min(event_at) AS earliest_event_time, max(event_at) AS latest_event_time
                FROM mvp_state WHERE scope_id = %s AND kind = 'event'
            """, (self.store.scope_id,))[0]
            closed = rows(conn, "SELECT max(cutoff) AS cutoff FROM mvp_cutoffs WHERE scope_id = %s",
                          (self.store.scope_id,))[0]["cutoff"]
        return {**state, "closed_through": closed, "scope_ids": self.replay_scopes(replay)}

    def find_lifecycle_events(self, replay, keys):
        result = self.store.select("event", " AND item_key = ANY(%s)", ([item_key(key) for key in keys],))
        events = [timed_payload(r, "event_time") for r in result]
        return {traffic_view.event_key(e): e for e in events}

    def record_lifecycle_events(self, replay, events):
        self.store.put("event", [(traffic_view.event_key(e), e, e["event_time"], e["trip_id"]) for e in events])

    def read_lifecycle_events(self, replay, start, end):
        found = self.store.select("event", " AND event_at >= %s AND event_at < %s", (start, end))
        return [timed_payload(r, "event_time") for r in found]

    def read_trip_members(self, replay, ids):
        members = defaultdict(lambda: {"pickup": None, "dropoffs": [], "completed": None})
        for row in self.store.select("event", " AND entity_id = ANY(%s)", (list(ids),)):
            event = timed_payload(row, "event_time")
            if event["event_type"] == PICKUP_COMPLETED:
                members[event["trip_id"]]["pickup"] = event
            elif event["event_type"] == DROPOFF_COMPLETED:
                members[event["trip_id"]]["dropoffs"].append(event)
        for row in self.store.select("completion", " AND entity_id = ANY(%s)", (list(ids),)):
            members[row["entity_id"]]["completed"] = timed_payload(row, "completed_at")
        return dict(members)

    def record_completed_trips(self, replay, trips):
        self.store.put("completion", [(r["trip_id"], r, r["completed_at"], r["trip_id"]) for r in trips])

    def read_completed_trips(self, replay, start, end):
        found = self.store.select("completion", " AND event_at >= %s AND event_at < %s", (start, end))
        return [timed_payload(r, "completed_at") for r in found]

    def commit_lifecycle_watermark(self, replay, watermark):
        # In integrated mode the coordinator persists closure together with the snapshot spec.
        return None

    def upsert_minute_total(self, replay, data, update_version):
        with transaction(self.store.dsn) as conn:
            for row in data:
                minute_repository.upsert_minute_total(
                    conn, replay_id=replay, scope_id=self.store.scope_id, zone_id=row["zone_id"],
                    minute_start=row["minute_start"], minute_end=row["minute_start"] + timedelta(minutes=1),
                    totals={key: row[key] for key in traffic_view.MINUTE_COUNTS}, update_version=update_version,
                    coverage_status=row["coverage"], is_final=row["is_final"],
                )

    def upsert_stream_lifecycle_totals(self, scope, data, update_version):
        with transaction(self.store.dsn) as conn:
            for row in data:
                demand_repository.upsert_stream_lifecycle_totals(
                    conn, scope_id=scope, replay_id=self.store.replay_id, zone_id=row["zone_id"],
                    window_start=row["window_start"], window_end=row["window_end"],
                    update_version=update_version,
                    coverage_status="confirmed" if row["lifecycle_is_final"] else "pending",
                    **{key: row[key] for key in traffic_view.LIFECYCLE_COUNTS},
                )

    def read_minute_counts(self, replay):
        with transaction(self.store.dsn) as conn:
            return rows(conn, """
                SELECT *, coverage_status AS coverage FROM stream_minute_counts
                WHERE replay_id = %s ORDER BY minute_start, zone_id
            """, (replay,))

    def rebuild_serving_60m(self, replay, as_of):
        """Rebuild the rolling 60-minute Serving View from durable OLAP minute history."""
        with transaction(self.store.dsn) as conn:
            execute(conn, "DELETE FROM stream_serving_60m WHERE scope_id = %s AND replay_id = %s",
                    (self.store.scope_id, replay))
            return execute(conn, """
                INSERT INTO stream_serving_60m(
                    scope_id, replay_id, zone_id, minute_start, minute_end,
                    request_count, pickup_trip_count, dropoff_request_count,
                    completed_trip_count, shared_trip_count, is_final
                )
                SELECT scope_id, replay_id, zone_id, minute_start, minute_end,
                       request_count, pickup_trip_count, dropoff_request_count,
                       completed_trip_count, shared_trip_count, is_final
                FROM stream_minute_counts
                WHERE replay_id = %s AND scope_id = %s
                  AND minute_start >= %s::timestamptz - interval '61 minutes'
                  AND minute_start <= %s::timestamptz
            """, (replay, self.store.scope_id, as_of, as_of))

    def read_traffic_minutes(self, replay, as_of):
        """Serve current rolling 60m from stream_serving_60m; fall back to stream_minute_counts for as_of history."""
        with transaction(self.store.dsn) as conn:
            has_serving = rows(
                conn,
                "SELECT to_regclass('stream_serving_60m') IS NOT NULL AS ok",
            )[0]["ok"]
            if has_serving:
                bounds = rows(
                    conn,
                    """
                    SELECT min(minute_start) AS oldest, max(minute_start) AS newest
                    FROM stream_serving_60m
                    WHERE replay_id = %s AND scope_id = %s
                    """,
                    (replay, self.store.scope_id),
                )[0]
                if bounds["newest"] is not None:
                    as_of_dt = parse_iso_timestamp(as_of)
                    # Live rolling window is served straight from the compact 60m Serving View.
                    if as_of_dt >= bounds["newest"] - timedelta(minutes=1):
                        return rows(
                            conn,
                            """
                            SELECT * FROM stream_serving_60m
                            WHERE replay_id = %s AND scope_id = %s
                              AND minute_start >= %s::timestamptz - interval '60 minutes'
                              AND minute_start <= %s::timestamptz
                            ORDER BY minute_start, zone_id
                            """,
                            (replay, self.store.scope_id, as_of, as_of),
                        )
            # Historical as_of or cold restart: rebuild/read from full OLAP minute history.
            return rows(conn, """
                SELECT * FROM stream_minute_counts WHERE replay_id=%s AND scope_id=%s
                AND minute_start >= %s::timestamptz - interval '60 minutes' AND minute_start <= %s
                ORDER BY minute_start,zone_id
            """, (replay, self.store.scope_id, as_of, as_of))

    def request_buckets(self, starts, width):
        if not starts:
            return []
        with transaction(self.store.dsn) as conn:
            return rows(conn, """
                SELECT date_bin(%s * interval '1 second', event_at, 'epoch'::timestamptz) AS starts_at,
                    (payload->>'zone_id')::integer AS zone_id, count(*) AS request_count
                FROM mvp_state
                WHERE scope_id = %s AND kind = 'event' AND payload->>'event_type' = %s
                  AND event_at >= %s AND event_at < %s + %s * interval '1 second'
                GROUP BY starts_at, zone_id HAVING date_bin(%s * interval '1 second', event_at,
                    'epoch'::timestamptz) = ANY(%s)
            """, (width, self.store.scope_id, RIDE_REQUESTED, min(starts), max(starts), width, width, list(starts)))

    def read_spike_buckets(self, replay, keys):
        found = self.store.select("spike", " AND item_key = ANY(%s)", ([item_key((z, int(t.timestamp())))
                                                                         for z, t in keys],))
        return {(r["payload"]["zone_id"], r["event_at"]): timed_payload(r, "bucket_start") for r in found}

    def read_spike_buckets_between(self, replay, after, until):
        found = self.store.select("spike", " AND event_at > %s AND event_at <= %s", (after, until))
        return {(r["payload"]["zone_id"], r["event_at"]): timed_payload(r, "bucket_start") for r in found}

    def upsert_spike_buckets(self, replay, data, update_version):
        existing = self.read_spike_buckets(replay, [(r["zone_id"], r["bucket_start"]) for r in data])
        entries = []
        for row in data:
            zone, at = row["zone_id"], row["bucket_start"]
            old = existing.get((zone, at), {})
            new = old if old.get("update_version", -1) > update_version else {**row, "update_version": update_version}
            new = {**new, "alert_id": old.get("alert_id") or row["alert_id"], "replay_id": replay}
            entries.append(((zone, int(at.timestamp())), new, at, None))
        self.store.put("spike", entries, replace=True)

    def read_spike_progress(self, replay):
        saved = self.store.get("progress", "spike") or {}
        return {key: parse_iso_timestamp(saved[key]) if key in saved else None
                for key in ("first_bucket_start", "progress")}

    def commit_spike_progress(self, replay, first_bucket_start, progress):
        old = self.read_spike_progress(replay)
        value = {"first_bucket_start": min(old["first_bucket_start"] or first_bucket_start, first_bucket_start),
                 "progress": max(old["progress"] or progress, progress)}
        self.store.put("progress", [("spike", value, None, None)], replace=True)

    def record_alerts(self, alerts):
        self.store.put("alert", [(a.get("message_id") or a["alert_id"], a, a["evaluated_at"], None) for a in alerts])

    def read_alerts(self, replay, since):
        return [r["payload"] for r in self.store.select("alert", " AND event_at >= %s ORDER BY event_at", (since,))]

    def read_reconciliation(self, scope, start):
        cutoff = start + timedelta(minutes=15)
        with transaction(self.store.dsn) as conn:
            state = rows(conn, """
                SELECT c.snapshot_uri, c.snapshot_spec->>'input_snapshot_id' AS committed_snapshot_id,
                       c.snapshot_spec->>'committed_at' AS committed_at, q.snapshot_id AS stream_snapshot_id,
                       q.frozen_at,
                       b.input_snapshot_id, b.batch_version, b.publication_status, b.published_at,
                       problem.payload->>'reason' AS reason, coalesce(work.status,job.payload->>'status') AS job_status,
                       observed.item_key AS observed, stream_wait.payload->>'reason' AS stream_wait,
                       stream_gap.payload->>'reason' AS stream_gap
                FROM (SELECT %s::text AS scope_id, %s::timestamptz AS cutoff) w
                LEFT JOIN mvp_cutoffs c USING (scope_id, cutoff)
                LEFT JOIN q1_publication q USING (scope_id, cutoff)
                LEFT JOIN batch_cutoff_work work USING (scope_id,cutoff)
                LEFT JOIN LATERAL (
                    SELECT * FROM batch_runs
                    WHERE scope_id=w.scope_id AND cutoff=w.cutoff AND NOT EXISTS (
                        SELECT 1 FROM batch_corrections c WHERE c.scope_id=batch_runs.scope_id
                          AND c.batch_version=batch_runs.batch_version
                    )
                    ORDER BY (publication_status='published') DESC, created_at DESC LIMIT 1
                ) b ON true
                LEFT JOIN mvp_state problem ON problem.scope_id=w.scope_id
                    AND problem.kind='batch_snapshot_pending' AND problem.event_at=w.cutoff
                LEFT JOIN mvp_state job ON job.scope_id=w.scope_id
                    AND job.kind='batch_job' AND job.event_at=w.cutoff
                LEFT JOIN mvp_state observed ON observed.scope_id=w.scope_id
                    AND observed.kind='batch_window_observed' AND observed.event_at=w.cutoff
                LEFT JOIN mvp_state stream_wait ON stream_wait.scope_id=w.scope_id
                    AND stream_wait.kind='batch_stream_pending' AND stream_wait.event_at=w.cutoff
                LEFT JOIN mvp_state stream_gap ON stream_gap.scope_id=w.scope_id
                    AND stream_gap.kind='batch_stream_incomparable' AND stream_gap.event_at=w.cutoff
            """, (scope, cutoff))[0]
            boundary = rows(conn, """
                SELECT payload FROM mvp_state WHERE scope_id=%s AND kind='run' AND item_key=%s
            """, (scope, item_key("batch_bounds")))
            if boundary:
                limits = boundary[0]["payload"]
                if start < parse_iso_timestamp(limits["first"]) or (
                    limits["end"] and cutoff > parse_iso_timestamp(limits["end"])
                ):
                    return {"outside_replay": True}
            runs = rows(conn, """
                SELECT b.batch_version, b.global_counts AS batch_global, q.global_counts AS stream_global
                FROM batch_runs b LEFT JOIN q1_publication q
                  ON (q.scope_id,q.cutoff,q.snapshot_id,q.policy_version,q.raw_ranges,q.replay_id)
                   = (b.scope_id,b.cutoff,b.input_snapshot_id,b.admission_policy_version,b.archive_offset_ranges,b.replay_id)
                 AND b.coverage->>'status'='confirmed'
                WHERE b.scope_id = %s AND b.cutoff = %s AND b.publication_status = 'published'
                  AND NOT EXISTS (SELECT 1 FROM batch_corrections c
                                  WHERE c.scope_id=b.scope_id AND c.batch_version=b.batch_version)
                ORDER BY b.published_at DESC NULLS LAST, b.batch_version DESC LIMIT 1
            """, (scope, cutoff))
            version = runs[0]["batch_version"] if runs else None
            result = rows(conn, read_sql("queries/reconcile_views.sql"), {
                "scope_id": scope, "batch_version": version, "window_start": start,
            })
            correction = _read_correction(conn, scope, cutoff, start)
        statuses = {r["reconciliation_status"] for r in result}
        status = ("pending" if not statuses or "pending" in statuses else
                  "mismatch" if "mismatch" in statuses else "equal")
        global_result = _global_reconciliation(runs[0] if runs else {})
        if global_result["reconciliation_status"] == "mismatch":
            status = "mismatch"
        elif global_result["reconciliation_status"] == "pending" and status == "equal":
            status = "pending"
        committed = bool(state["snapshot_uri"])
        snapshot_id = state["committed_snapshot_id"] or state["input_snapshot_id"] or state["stream_snapshot_id"]
        if committed and not snapshot_id:
            snapshot_id = state["snapshot_uri"].rsplit("/", 1)[-1].removesuffix(".json")
        if state["stream_snapshot_id"] and state["input_snapshot_id"] and (
            state["stream_snapshot_id"] != state["input_snapshot_id"] or
            (runs and runs[0]["stream_global"] is None)
        ):
            status = "incomparable"
            global_result["reconciliation_status"] = status
            global_result["reconciliation_reason"] = "snapshot_or_coverage_mismatch"
        if state["stream_gap"]:
            status = "incomparable"
            global_result["reconciliation_status"] = status
            global_result["reconciliation_reason"] = state["stream_gap"]
        batch_status = ("published" if state["publication_status"] == "published" else
                        state["job_status"] or ("queued" if committed else "waiting_for_snapshot"))
        return {"scope_id": scope, "window_start": start, "batch_version": version,
                "window_end": cutoff,
                "snapshot": {"status": "committed" if committed else
                             "pending" if state["observed"] or state["reason"] else "open",
                             "input_snapshot_id": snapshot_id, "committed_at": state["committed_at"],
                             "pending_reasons": [state["reason"]] if state["reason"] and not committed else []},
                "batch": {"status": batch_status, "batch_version": state["batch_version"],
                          "input_snapshot_id": state["input_snapshot_id"], "published_at": state["published_at"]},
                "stream": {"status": "frozen" if state["stream_snapshot_id"] else
                           "incomparable" if state["stream_gap"] else
                           "pending" if committed else "waiting_for_snapshot",
                           "input_snapshot_id": state["stream_snapshot_id"], "frozen_at": state["frozen_at"],
                           "pending_reason": (state["stream_gap"] or state["stream_wait"])
                           if not state["stream_snapshot_id"] else None},
                "correction": correction,
                "global": global_result,
                "reconciliation_status": status, "rows": result}

    def close_window(self, conn, cutoff, zones):
        """Finalize the scheduled bucket, including all zero zones, in the cutoff transaction."""
        scope, replay = self.store.scope_id, self.store.replay_id
        start = cutoff - timedelta(minutes=15)
        known = rows(conn, """
            SELECT DISTINCT zone_id FROM stream_window_counts WHERE scope_id = %s AND window_start < %s
        """, (scope, cutoff))
        zones = sorted(set(zones) | {r["zone_id"] for r in known})
        local = demand_alerts.new_york_time(start)
        keys = [(z, local) for z in zones]
        existing_rows = rows(
            conn,
            """
            SELECT zone_id, window_start FROM stream_window_counts
            WHERE scope_id = %s AND window_start = %s AND zone_id = ANY(%s)
            """,
            (scope, start, zones),
        )
        opened = {(int(r["zone_id"]), demand_alerts.new_york_time(r["window_start"])) for r in existing_rows}
        missing_keys = [key for key in keys if key not in opened]
        pairs = self.read_baseline_pair(scope, missing_keys) if missing_keys else {}
        for zone, at in keys:
            if (zone, at) not in opened:
                demand_repository.upsert_stream_request_total(
                    conn, scope_id=scope, replay_id=replay, zone_id=zone, window_start=start, window_end=cutoff,
                    request_count=0, update_version=1, baseline_snapshot=baseline_snapshot(pairs.get((zone, at), {})),
                    coverage_status="confirmed",
                )
        execute(conn, """
            UPDATE stream_window_counts SET request_is_final = TRUE, lifecycle_is_final = TRUE, is_final = TRUE,
                request_coverage_status = 'confirmed', lifecycle_coverage_status = 'confirmed'
            WHERE scope_id = %s AND window_start = %s
        """, (scope, start))
        execute(conn, """
            INSERT INTO stream_minute_counts (replay_id, scope_id, zone_id, minute_start, minute_end,
                                              is_final, coverage_status)
            SELECT %s, %s, zone_id, minute, minute + interval '1 minute', TRUE, 'confirmed'
            FROM unnest(%s::integer[]) AS zone_id
            CROSS JOIN generate_series(%s::timestamptz, %s::timestamptz - interval '1 minute', interval '1 minute') AS minute
            ON CONFLICT (replay_id, zone_id, minute_start)
            DO UPDATE SET is_final = TRUE, coverage_status = 'confirmed'
        """, (replay, scope, zones, start, cutoff))
