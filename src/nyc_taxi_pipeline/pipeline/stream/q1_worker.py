"""Durable Q1 input and independently restartable OLAP writers."""

import json
from datetime import datetime, timedelta, timezone
from itertools import islice

from ...warehouse.connection import read_sql, transaction
from ...warehouse.replay_state import execute, json_value, rows

WAIT_POLICY = "pickup_wait_v1"
WAIT_INTERVAL = timedelta(hours=24)


def enqueue_partition(records, dsn, scope, replay, size):
    """The executor transaction fans out new raw identities before Spark checkpoints."""
    records = iter(records)
    for chunk in iter(lambda: list(islice(records, size)), []):
        data = [json.loads(r.value) for r in chunk]
        batch = [e for e in data if (e["scope_id"], e["replay_id"]) == (scope, replay)]
        if not batch:
            continue
        with transaction(dsn) as conn:
            execute(conn, """
                WITH added AS (
                  INSERT INTO q1_work(scope_id,replay_id,raw_topic,raw_partition,raw_offset,payload)
                  SELECT e->>'scope_id',e->>'replay_id',e->>'raw_topic',(e->>'raw_partition')::int,
                         (e->>'raw_offset')::bigint,e FROM jsonb_array_elements(%s::jsonb) e
                  ORDER BY 1,2,3,4,5 ON CONFLICT DO NOTHING RETURNING id
                )
                INSERT INTO q1_delivery(work_id,branch)
                SELECT id,b FROM added CROSS JOIN (VALUES ('s1'),('s2')) AS branches(b)
            """, (json_value(batch),))


def expire_pending(conn, scope, replay, watermark):
    """Caller proves S2 processed *all* accepted inputs through this event-time watermark."""
    return execute(conn, """
        UPDATE q1_dropoff SET status='pickup_timeout'
        WHERE scope_id=%s AND replay_id=%s AND status='pending' AND policy_version=%s
          AND event_time <= %s
    """, (scope, replay, WAIT_POLICY, watermark - WAIT_INTERVAL))


def _lock(conn, store, branch):
    key = json.dumps([store.scope_id, store.replay_id, branch])
    execute(conn, "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (key,))


def _input(conn, store, branch, limit):
    return execute(conn, """
        CREATE TEMP TABLE q1_input ON COMMIT DROP AS
        SELECT w.*,payload->>'event_type' AS kind,(payload->>'event_time')::timestamptz AS event_time,
               payload->>'trip_id' AS trip_id,
               (CASE WHEN payload->>'event_type'='dropoff_completed'
                     THEN payload->>'dropoff_zone_id' ELSE payload->>'pickup_zone_id' END)::int AS zone_id
        FROM q1_delivery d JOIN q1_work w ON w.id=d.work_id
        WHERE d.branch=%s AND NOT d.done AND w.scope_id=%s AND w.replay_id=%s
        ORDER BY w.id LIMIT %s
    """, (branch, store.scope_id, store.replay_id, limit))


def lifecycle_step(store, limit):
    with transaction(store.dsn) as conn:
        _lock(conn, store, "s2")
        count = _input(conn, store, "s2", limit)
        if count:
            execute(conn, read_sql("load/q1_lifecycle.sql"), {"scope": store.scope_id, "replay": store.replay_id})
            execute(conn, "UPDATE q1_delivery SET done=true FROM q1_input WHERE branch='s2' AND work_id=id")
        return count


def _spikes(conn, store, hyper):
    from . import demand_spikes as spikes

    key = (store.scope_id, store.replay_id)
    touched = rows(conn, """
        INSERT INTO q1_spike_bucket(scope_id,replay_id,zone_id,start_at,requests)
        SELECT scope_id,replay_id,zone_id,date_bin('15 seconds',event_time,timestamptz '2000-01-01 00:00Z'),count(*)
        FROM q1_input WHERE kind='ride_requested' GROUP BY 1,2,3,4
        ON CONFLICT(scope_id,replay_id,zone_id,start_at) DO UPDATE
        SET requests=q1_spike_bucket.requests+excluded.requests RETURNING zone_id,start_at
    """)
    if not touched:
        return []
    tick = timedelta(seconds=15)
    grace = timedelta(seconds=hyper.get("spike_grace_seconds", 15))
    old = rows(conn, "SELECT through_time FROM q1_spike_progress WHERE scope_id=%s AND replay_id=%s", key)
    first = min(r["start_at"] for r in touched)
    progress = rows(conn, """
        INSERT INTO q1_spike_progress VALUES (%s,%s,%s,%s)
        ON CONFLICT(scope_id,replay_id) DO UPDATE SET first_start=least(q1_spike_progress.first_start,excluded.first_start),
        through_time=greatest(q1_spike_progress.through_time,excluded.through_time) RETURNING first_start,through_time
    """, (*key, first, max(r["start_at"] for r in touched) + tick))[0]
    affected = sorted({r["start_at"] + shift for r in touched for shift in (timedelta(0), tick)})
    latest = progress["through_time"] - tick - grace
    candidates = rows(conn, """
        SELECT b.*,coalesce(p.requests,0) AS previous FROM q1_spike_bucket b
        LEFT JOIN q1_spike_bucket p ON (p.scope_id,p.replay_id,p.zone_id)=(b.scope_id,b.replay_id,b.zone_id)
          AND p.start_at=b.start_at-interval '15 seconds'
        WHERE b.scope_id=%s AND b.replay_id=%s AND NOT b.alerted AND b.start_at BETWEEN %s AND %s
          AND (b.start_at=ANY(%s) OR b.start_at>%s)
          AND b.requests>%s AND b.requests>coalesce(p.requests,0)*%s::numeric
    """, (*key, progress["first_start"] + tick, latest, affected,
          old[0]["through_time"] - tick - grace if old else first - tick,
          hyper["spike_m"], str(hyper["spike_k"])))
    alerts = []
    for r in candidates:
        at, current, prev = r["start_at"], r["requests"], r["previous"]
        alerts.append(dict(schema_version=1, alert_type=spikes.ALERT_TYPE,
                           alert_id=spikes.alert_id(store.replay_id, r["zone_id"], at),
                           scope_id=store.scope_id, replay_id=store.replay_id, zone_id=r["zone_id"],
                           current_interval_start=at, current_interval_end=at + tick,
                           previous_interval_start=at - tick, previous_interval_end=at, current_count=current,
                           previous_count=prev, k=hyper["spike_k"], M=hyper["spike_m"], ratio=current/prev if prev else None,
                           reason=spikes.REASON_RATIO if prev else spikes.REASON_FROM_ZERO,
                           evaluated_at=datetime.now(timezone.utc), input_cutoff=progress["through_time"]))
    if candidates:
        execute(conn, """
            UPDATE q1_spike_bucket b SET alerted=true FROM jsonb_to_recordset(%s::jsonb) AS v(zone_id int,start_at timestamptz)
            WHERE b.scope_id=%s AND b.replay_id=%s AND (b.zone_id,b.start_at)=(v.zone_id,v.start_at)
        """, (json_value(candidates), *key))
    return alerts


def _request_outputs(conn, store, config):
    from . import demand_alerts as alerts
    from ...warehouse.batch_repository import PostgresBatchRepository
    from ...warehouse.stream_repository import baseline_snapshot

    repo = PostgresBatchRepository(store, config["baseline_scope_id"])
    cells = rows(conn, """
        WITH counts AS (
          SELECT scope_id,replay_id,zone_id,date_bin('15 minutes',event_time,timestamptz '2000-01-01 00:00Z') AS start_at,count(*) AS n
          FROM q1_input WHERE kind='ride_requested' GROUP BY 1,2,3,4
        ) SELECT c.*,coalesce(w.request_count,0) AS previous,w.baseline_snapshot
        FROM counts c LEFT JOIN stream_window_counts w ON
          (w.scope_id,w.zone_id,w.window_start)=(c.scope_id,c.zone_id,c.start_at) WHERE NOT coalesce(w.request_is_final,false)
    """)
    for cell in cells:
        cell["local"] = alerts.new_york_time(cell["start_at"])
    keys = [(r["zone_id"], r["local"]) for r in cells if r["baseline_snapshot"] is None]
    baselines = repo.read_baseline_pair(store.scope_id, keys)
    outputs, messages = [], []
    for cell in cells:
        zone, at = cell["zone_id"], cell["local"]
        snapshot = cell["baseline_snapshot"] or baseline_snapshot(baselines.get((zone, at), {}))
        count = cell["previous"] + cell["n"]
        end = (at.astimezone(timezone.utc) + timedelta(minutes=15)).astimezone(at.tzinfo)
        conditions = alerts.crossed_conditions(store.replay_id, zone, at, cell["previous"], count, snapshot)
        if conditions:
            messages.append(dict(schema_version=1, alert_type=alerts.ALERT_TYPE, replay_id=store.replay_id,
                                 scope_id=store.scope_id, zone_id=zone, window_start=at, window_end=end,
                                 previous_count=cell["previous"], request_count=count, conditions=conditions,
                                 message_id=alerts.message_id([c["alert_id"] for c in conditions]),
                                 trend=alerts._trend_payload(repo.read_latest_trend(store.scope_id, zone, end)),
                                 evaluated_at=datetime.now(timezone.utc)))
        outputs.append(dict(zone_id=zone,start_at=at,request_count=count,snapshot=snapshot))
    return outputs, messages


def prepare_alerts(store, config, limit):
    with transaction(store.dsn) as conn:
        _lock(conn, store, "s1")
        key = (store.scope_id, store.replay_id)
        staged = rows(conn, "SELECT 1 FROM q1_s1_stage WHERE scope_id=%s AND replay_id=%s", key)
        if staged:
            return True
        if not _input(conn, store, "s1", limit):
            return False
        outputs, alerts = _request_outputs(conn, store, config)
        alerts.extend(_spikes(conn, store, config["hyperparameters"]))
        execute(conn, """
            INSERT INTO q1_s1_stage(scope_id,replay_id,work_ids,outputs,alerts)
            SELECT %s,%s,array_agg(id ORDER BY id),%s,%s FROM q1_input
        """, (*key, json_value(outputs), json_value(alerts)))
        return True


def deliver_alerts(store, publish):
    key = (store.scope_id, store.replay_id)
    with transaction(store.dsn) as conn:
        _lock(conn, store, "s1")
        staged = rows(conn, "SELECT * FROM q1_s1_stage WHERE scope_id=%s AND replay_id=%s", key)
        if not staged:
            return 0
        stage = staged[0]
        # No S2 locks or shared projection rows are held while Kafka is unavailable.
        publish(stage["alerts"])
        execute(conn, """
            INSERT INTO stream_window_counts(scope_id,replay_id,zone_id,window_start,window_end,request_count,
              request_update_version,baseline_snapshot,baseline_publication_version,baseline_all_days_value,
              baseline_same_weekday_value,baseline_all_days_ref_windows,baseline_same_weekday_ref_windows)
            SELECT %s,%s,zone_id,start_at,start_at+interval '15 minutes',request_count,1,snapshot,
              snapshot->>'publication_version',(snapshot->>'all_days_baseline_value')::numeric,
              (snapshot->>'same_weekday_baseline_value')::numeric,(snapshot->>'all_days_reference_windows')::int,
              (snapshot->>'same_weekday_reference_windows')::int
            FROM jsonb_to_recordset(%s::jsonb) AS r(zone_id int,start_at timestamptz,request_count bigint,snapshot jsonb)
            ORDER BY zone_id,start_at ON CONFLICT(scope_id,zone_id,window_start) DO UPDATE SET
              request_count=excluded.request_count,request_update_version=stream_window_counts.request_update_version+1,
              baseline_snapshot=excluded.baseline_snapshot,baseline_publication_version=excluded.baseline_publication_version,
              baseline_all_days_value=excluded.baseline_all_days_value,baseline_same_weekday_value=excluded.baseline_same_weekday_value,
              baseline_all_days_ref_windows=excluded.baseline_all_days_ref_windows,
              baseline_same_weekday_ref_windows=excluded.baseline_same_weekday_ref_windows,updated_at=now()
            WHERE NOT stream_window_counts.request_is_final
        """, (*key, json_value(stage["outputs"])))
        if stage["alerts"]:
            store.put("alert", [(a.get("message_id") or a["alert_id"], a, a["evaluated_at"], None)
                                for a in stage["alerts"]], conn=conn)
        execute(conn, "UPDATE q1_delivery SET done=true WHERE branch='s1' AND work_id=ANY(%s)", (stage["work_ids"],))
        execute(conn, "DELETE FROM q1_s1_stage WHERE scope_id=%s AND replay_id=%s", key)
        return len(stage["work_ids"])
