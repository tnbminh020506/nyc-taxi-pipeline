"""Close realtime spike buckets from the session clock independently of 15m reconciliation."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from math import isfinite
from statistics import median

from ...warehouse.connection import parse_iso_timestamp
from ...warehouse.replay_state import execute, rows
from .demand_spikes import ALERT_TYPE, REASON_FROM_ZERO, REASON_RATIO, alert_id, exceeds

STEP = timedelta(seconds=15)
REFERENCE_BUCKETS = 4
RECOVERY_BUCKETS = 4


def spike_boundary(instant):
    utc = instant.astimezone(timezone.utc)
    return utc.replace(second=utc.second // 15 * 15, microsecond=0)


def _lock_name(store):
    return f"spike-clock:{store.replay_id}"


def _state(store, conn):
    return store.get("spike_clock", store.replay_id, conn=conn)


def record_spike_counts(conn, store, deltas, *, measure=False):
    """Workers may write different zones concurrently, but cannot race the clock seal."""
    from psycopg2.extras import execute_values

    execute(conn, "SELECT pg_advisory_xact_lock_shared(hashtextextended(%s, 0))", (f"{_lock_name(store)}:{store.scope_id}",))
    state = _state(store, conn)
    cutoff = parse_iso_timestamp(state["cutoff"]) if state else None
    values = [(store.scope_id, store.replay_id, zone, at, count)
              for (zone, at), count in sorted(deltas.items()) if cutoff is None or at >= cutoff]
    if values:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO q1_spike_bucket(scope_id, replay_id, zone_id, start_at, requests)
                VALUES %s
                ON CONFLICT (scope_id, replay_id, zone_id, start_at) DO UPDATE
                SET requests = q1_spike_bucket.requests + excluded.requests
            """, values, page_size=1000)
    if measure:
        with conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO q1_spike_arrival_observations
                    (scope_id, replay_id, zone_id, bucket_start, request_count)
                VALUES %s
            """, [(store.scope_id, store.replay_id, zone, at, count)
                  for (zone, at), count in deltas.items()], page_size=1000)


def _open_alert(store, zone, at, count, reference, k, minimum, cutoff, evaluated_at):
    baseline = median(reference)
    return {
        "schema_version": 1,
        "alert_type": ALERT_TYPE,
        "alert_id": alert_id(store.replay_id, zone, at),
        "scope_id": store.scope_id,
        "replay_id": store.replay_id,
        "zone_id": zone,
        "current_interval_start": at.isoformat(),
        "current_interval_end": (at + STEP).isoformat(),
        "previous_interval_start": (at - STEP).isoformat(),
        "previous_interval_end": at.isoformat(),
        "previous_count": reference[-1],
        "current_count": count,
        "reference_count": baseline,
        "reference_counts": reference,
        "k": k,
        "M": minimum,
        "ratio": count / baseline if baseline else None,
        "reason": REASON_RATIO if baseline else REASON_FROM_ZERO,
        "evaluated_at": evaluated_at,
        "input_cutoff": cutoff.isoformat(),
        "ewma": baseline,
        "peak_count": count,
        "peak_at": at.isoformat(),
        "status": "open",
        "recovery_buckets": 0,
    }


def _update_episode(alert, at, count, alpha):
    alert["ewma"] = alpha * count + (1 - alpha) * alert["ewma"]
    alert["latest_bucket_start"] = at.isoformat()
    if count > alert["peak_count"]:
        alert["peak_count"] = count
        alert["peak_at"] = at.isoformat()
    threshold = max(alert["M"], alert["reference_count"])
    alert["recovery_buckets"] = alert["recovery_buckets"] + 1 if count <= threshold else 0
    if alert["recovery_buckets"] == RECOVERY_BUCKETS:
        alert["status"] = "closed"
        alert["ended_at"] = (at - STEP * (RECOVERY_BUCKETS - 1)).isoformat()


def _episode_entry(alert):
    return alert["alert_id"], alert, alert["evaluated_at"], None


def finalize_spikes(store, config, start, now, *, observe=False, clock_anchor=None):
    """Persist the cursor, episode views and Kafka notifications atomically."""
    cutoff = spike_boundary(now)
    first = spike_boundary(start)
    if first < start:
        first += STEP
    hyper = config["hyperparameters"]
    k, minimum = float(hyper["spike_k"]), int(hyper["spike_m"])
    alpha = float(hyper.get("spike_ewma_alpha", 0.5))
    if not isfinite(alpha) or not 0 < alpha <= 1:
        raise ValueError("spike_ewma_alpha must be in (0, 1]")

    with store.locked(_lock_name(store)) as conn:
        state = _state(store, conn)
        previous = parse_iso_timestamp(state["cutoff"]) if state else first
        if cutoff < first or (state and cutoff <= previous):
            return
        counts = defaultdict(dict)
        for row in rows(conn, """
            SELECT zone_id, start_at, requests FROM q1_spike_bucket
            WHERE scope_id=%s AND replay_id=%s AND start_at >= %s AND start_at < %s
            ORDER BY start_at
        """, (store.scope_id, store.replay_id, max(first, previous - STEP * REFERENCE_BUCKETS), cutoff)):
            counts[row["zone_id"]][row["start_at"]] = row["requests"]
        active = {row["payload"]["zone_id"]: row["payload"] for row in store.select(
            "spike_open", " AND payload->>'replay_id' = %s", (store.replay_id,), conn=conn,
        )}
        changed, opened = {}, []
        evaluated = datetime.now(timezone.utc).isoformat()
        if observe and previous < cutoff:
            execute(conn, """
                INSERT INTO q1_spike_seal_observations
                    (scope_id, replay_id, start_at, through_at, evaluated_at,
                     simulation_anchor, wall_anchor, speed)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """, (store.scope_id, store.replay_id, previous, cutoff, evaluated,
                  *(clock_anchor or (None, None, None))))
        for zone in counts.keys() | active.keys():
            alert = active.get(zone)
            zone_counts = counts[zone]
            cursor = previous
            for at in [key for key in zone_counts if key >= previous] + [cutoff]:
                while alert is not None and cursor < at:
                    _update_episode(alert, cursor, 0, alpha)
                    changed[alert["alert_id"]] = alert
                    if alert["status"] == "closed":
                        alert = None
                    cursor += STEP
                if at == cutoff:
                    break
                count = zone_counts[at]
                if alert is None and at >= first + STEP * REFERENCE_BUCKETS and count > minimum:
                    reference = [zone_counts.get(at - STEP * i, 0) for i in range(REFERENCE_BUCKETS, 0, -1)]
                    if exceeds(Fraction(median(reference)), count, k, minimum):
                        alert = _open_alert(store, zone, at, count, reference, k, minimum, cutoff, evaluated)
                        _update_episode(alert, at, count, alpha)
                        alert["opening_ewma"] = alert["ewma"]
                        opened.append(alert.copy())
                        changed[alert["alert_id"]] = alert
                        cursor = at + STEP
                        continue
                if alert is not None:
                    _update_episode(alert, at, count, alpha)
                    changed[alert["alert_id"]] = alert
                    if alert["status"] == "closed":
                        alert = None
                cursor = at + STEP
            if alert is not None:
                active[zone] = alert
            elif zone in active:
                del active[zone]
                execute(conn, "DELETE FROM mvp_state WHERE scope_id=%s AND kind='spike_open' AND entity_id=%s",
                        (store.scope_id, f"{store.replay_id}:{zone}"))
        store.put("alert", [_episode_entry(alert) for alert in changed.values()], conn=conn, replace=True)
        store.put("spike_open", [(f"{store.replay_id}:{zone}", alert, None, f"{store.replay_id}:{zone}")
                                 for zone, alert in active.items()], conn=conn, replace=True)
        store.put("spike_pending", [_episode_entry(alert) for alert in opened], conn=conn)
        store.put("spike_clock", [(store.replay_id, {"cutoff": cutoff.isoformat()}, None, None)],
                  conn=conn, replace=True)


def publish_pending_spikes(store, publish):
    """Retry with stable IDs if a worker stops after the SQL commit or Kafka ACK."""
    pending = store.select("spike_pending", " AND payload->>'replay_id' = %s ORDER BY event_at, item_key",
                           (store.replay_id,))
    if pending:
        publish([row["payload"] for row in pending])
        with store.locked(f"spike-publish:{store.replay_id}") as conn:
            execute(conn, "DELETE FROM mvp_state WHERE scope_id=%s AND kind='spike_pending' AND item_key=ANY(%s)",
                    (store.scope_id, [row["item_key"] for row in pending]))


def spikes_drained(store, start, now):
    cutoff = spike_boundary(now)
    if cutoff <= start:
        return True
    state = store.get("spike_clock", store.replay_id)
    return bool(state and parse_iso_timestamp(state["cutoff"]) >= cutoff and not store.select(
        "spike_pending", " AND payload->>'replay_id' = %s LIMIT 1", (store.replay_id,),
    ))
