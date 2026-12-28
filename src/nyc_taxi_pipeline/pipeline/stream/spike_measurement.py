"""Measure a fixed five-second grace period without delaying production alerts."""
from collections import Counter, defaultdict
from datetime import timedelta
from fractions import Fraction
from statistics import median

from ...warehouse.connection import parse_iso_timestamp, transaction
from ...warehouse.replay_state import rows
from .spike_finalizer import RECOVERY_BUCKETS, REFERENCE_BUCKETS, STEP, exceeds

GRACE = timedelta(seconds=5)


def measurement_enabled(config):
    return config.get("q1", {}).get("spike_measurement", config.get("mode") == "demo")


def summarize(buckets, episodes, first_bucket, multiplier, minimum):
    """Keep the actual reference and prior episode state fixed for each comparison."""
    counts = {(row["zone_id"], row["bucket_start"]): row["at_evaluation"] for row in buckets}
    closed_or_open = defaultdict(list)
    for episode in episodes:
        if episode.get("alert_type") != "demand_spike":
            continue
        start = parse_iso_timestamp(episode["current_interval_start"])
        end = episode.get("ended_at")
        resumes = parse_iso_timestamp(end) + STEP * RECOVERY_BUCKETS if end else None
        closed_or_open[episode["zone_id"]].append((start, resumes))

    requests = Counter(before_boundary=0, within_2s=0, within_5s=0, after_5s=0, unknown_boundary=0)
    comparisons = Counter(compared=0, changed_to_spike=0, unchanged=0, unknown_boundary=0,
                          evaluated_after_deadline=0, already_in_episode=0, insufficient_reference=0)
    for row in buckets:
        zone, at = row["zone_id"], row["bucket_start"]
        due = row["due_at"]
        if due is None:
            requests["unknown_boundary"] += row["total"]
        else:
            requests["before_boundary"] += row["at_boundary"]
            requests["within_2s"] += row["at_2s"] - row["at_boundary"]
            requests["within_5s"] += row["at_5s"] - row["at_2s"]
            requests["after_5s"] += row["total"] - row["at_5s"]

        if at < first_bucket + STEP * REFERENCE_BUCKETS:
            comparisons["insufficient_reference"] += 1
        elif due is None:
            comparisons["unknown_boundary"] += 1
        elif row["evaluated_at"] > due + GRACE:
            comparisons["evaluated_after_deadline"] += 1
        elif any(start < at and (resumes is None or at < resumes) for start, resumes in closed_or_open[zone]):
            comparisons["already_in_episode"] += 1
        else:
            reference = Fraction(median(counts.get((zone, at - STEP * i), 0)
                                        for i in range(1, REFERENCE_BUCKETS + 1)))
            actual = exceeds(reference, row["at_evaluation"], multiplier, minimum)
            with_grace = exceeds(reference, row["at_5s"], multiplier, minimum)
            comparisons["compared"] += 1
            comparisons["changed_to_spike" if with_grace and not actual else "unchanged"] += 1
    return {"grace_wall_seconds": int(GRACE.total_seconds()), "observed_buckets": len(buckets),
            "requests": {key: int(value) for key, value in requests.items()},
            "decisions": dict(comparisons)}


def collect_spike_measurements(store, config):
    identity = store.scope_id, store.replay_id
    with transaction(store.dsn) as conn:
        seals = rows(conn, """
            SELECT min(start_at) AS first_bucket FROM q1_spike_seal_observations
            WHERE scope_id=%s AND replay_id=%s
        """, identity)
        first = seals[0]["first_bucket"]
        if first is None:
            return None
        buckets = rows(conn, """
            WITH observations AS (
                SELECT a.zone_id, a.bucket_start, a.request_count, a.recorded_at, s.evaluated_at,
                    CASE WHEN a.bucket_start + interval '15 seconds' >= s.simulation_anchor THEN
                        s.wall_anchor + (a.bucket_start + interval '15 seconds' - s.simulation_anchor) / s.speed
                    END AS due_at
                FROM q1_spike_arrival_observations a
                JOIN q1_spike_seal_observations s USING (scope_id, replay_id)
                WHERE a.scope_id=%s AND a.replay_id=%s
                  AND a.bucket_start >= s.start_at AND a.bucket_start < s.through_at
            )
            SELECT zone_id, bucket_start, due_at, evaluated_at, sum(request_count) AS total,
                coalesce(sum(request_count) FILTER (WHERE recorded_at <= evaluated_at), 0) AS at_evaluation,
                coalesce(sum(request_count) FILTER (WHERE recorded_at <= due_at), 0) AS at_boundary,
                coalesce(sum(request_count) FILTER (WHERE recorded_at <= due_at + interval '2 seconds'), 0) AS at_2s,
                coalesce(sum(request_count) FILTER (WHERE recorded_at <= due_at + interval '5 seconds'), 0) AS at_5s
            FROM observations
            GROUP BY zone_id, bucket_start, due_at, evaluated_at
        """, identity)
        episodes = [row["payload"] for row in store.select(
            "alert", " AND payload->>'replay_id'=%s AND payload->>'alert_type'='demand_spike'",
            (store.replay_id,), conn=conn,
        )]
    settings = config["hyperparameters"]
    return summarize(buckets, episodes, first, float(settings["spike_k"]), int(settings["spike_m"]))
