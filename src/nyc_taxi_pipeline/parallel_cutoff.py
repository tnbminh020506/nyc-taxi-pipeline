"""Prove raw-prefix coverage before freezing the two Q1 writers for Batch."""
from datetime import datetime, timedelta

from .ingestion.config import hdfs_root
from .ingestion.event_archive import publish_snapshot
from .ingestion.hdfs_store import WebHDFS
from .warehouse.archive_repository import PostgresArchiveRepository
from .warehouse.connection import transaction
from .warehouse.replay_state import ReplayStateStore, execute, item_key, json_value, rows


def initialize_final_windows(store, config):
    """Migrate earlier Q1 publications once, before resuming an existing scope."""
    policy = config["admission_policy_version"]
    version = ("admission_final", store.replay_id, policy)
    if store.get("progress", version):
        return
    if store.get("progress", "admission") or store.select("parallel_pin", " LIMIT 1"):
        analytics = ReplayStateStore.from_config(config, role="olap")
        with transaction(analytics.dsn) as conn:
            known = rows(conn, """
                SELECT q.cutoff, q.snapshot_id, c.snapshot_uri
                FROM q1_publication q JOIN mvp_cutoffs c USING (scope_id, cutoff)
                WHERE q.scope_id=%s AND q.replay_id=%s AND q.policy_version=%s
            """, (store.scope_id, store.replay_id, policy))
        store.put("admission_final", [
            ((store.replay_id, policy, int(r["cutoff"].timestamp())),
             {"input_snapshot_id": r["snapshot_id"], "snapshot_uri": r["snapshot_uri"]}, r["cutoff"], None)
            for r in known
        ])
    store.put("progress", [(version, {"initialized": True}, None, None)])


def read_final_windows(bound, policy, ends):
    """Read committed Admission cutoffs under shared locks until the chunk commits."""
    if not ends:
        return frozenset()
    execute(bound.dsn, """
        SELECT pg_advisory_xact_lock_shared(hashtextextended(k, 0))
        FROM unnest(%s::text[]) AS locks(k) ORDER BY k
    """, ([f"admission_cutoff:{end}:{bound.scope_id}" for end in ends],))
    keys = [item_key((bound.replay_id, policy, end)) for end in ends]
    closed = bound.select("admission_final", " AND item_key = ANY(%s)", (keys,))
    return frozenset(int(row["event_at"].timestamp()) for row in closed)


class _ExtendPin(Exception):
    """Roll back the tentative Q1 projection and retry with a larger Kafka prefix."""


def _seal_admission(store, cutoff, snapshot):
    """Seal the accepted input only after both writers and the snapshot are ready."""
    policy = snapshot["admission_policy_version"]
    ranges = snapshot["archive_offset_ranges"]
    end = int(cutoff.timestamp())
    key = (store.replay_id, policy, end)
    with store.locked(f"admission_cutoff:{end}") as conn:
        existing = store.get("admission_final", key, conn=conn)
        if existing:
            if existing["input_snapshot_id"] != snapshot["input_snapshot_id"]:
                raise _ExtendPin
            return
        # An offset beyond the original pin may have been accepted while waiting
        # for Archive or Q1. Its immutable decision must be included, never rewritten.
        extra = rows(conn, """
            SELECT 1 FROM mvp_state a
            WHERE a.scope_id = %s AND a.kind = 'admission'
              AND a.event_at >= %s AND a.event_at < %s
              AND a.payload->>'replay_id' = %s AND a.payload->>'policy_version' = %s
              AND a.payload->>'decision' = 'accepted'
              AND NOT EXISTS (
                SELECT 1 FROM jsonb_to_recordset(%s) AS r(
                    topic text, partition int, offset_start bigint, offset_end bigint)
                WHERE r.topic = a.payload->>'topic' AND r.partition = (a.payload->>'partition')::int
                  AND (a.payload->>'offset')::bigint >= r.offset_start
                  AND (a.payload->>'offset')::bigint < r.offset_end)
            LIMIT 1
        """, (store.scope_id, cutoff - timedelta(minutes=15), cutoff, store.replay_id, policy, json_value(ranges)))
        if extra:
            raise _ExtendPin
        pin = {k: snapshot[k] for k in ("input_snapshot_id", "snapshot_uri")}
        store.put("admission_final", [(key, pin, cutoff, None)], conn=conn)


def writer_evidence(operations, analytics, ranges, policy):
    """Check exact source offsets; gaps and entirely rejected partitions are explicit."""
    watermark = None
    with transaction(operations.dsn) as source, transaction(analytics.dsn) as target:
        for span in ranges:
            for start in range(span["offset_start"], span["offset_end"], 4096):
                end = min(start + 4096, span["offset_end"])
                args = (operations.scope_id, span["topic"], span["partition"], start, end)
                decisions = rows(source, """
                    SELECT (payload->>'offset')::bigint AS pos,payload->>'decision' AS decision,
                           (payload->>'watermark_at')::timestamptz AS watermark
                    FROM mvp_state WHERE scope_id=%s AND kind='admission' AND payload->>'topic'=%s
                    AND (payload->>'partition')::int=%s AND (payload->>'offset')::bigint >= %s
                    AND (payload->>'offset')::bigint < %s AND payload->>'policy_version'=%s
                    AND archived ORDER BY pos
                """, (*args, policy))
                if [d["pos"] for d in decisions] != list(range(start,end)):
                    return False, None
                for row in decisions:
                    if row["watermark"] and (watermark is None or row["watermark"] > watermark):
                        watermark = row["watermark"]
                expected = {d["pos"] for d in decisions if d["decision"] == "accepted"}
                delivered = rows(target, """
                    SELECT branch,raw_offset FROM q1_receipt WHERE scope_id=%s AND raw_topic=%s
                    AND raw_partition=%s AND raw_offset >= %s AND raw_offset < %s AND replay_id=%s
                """, (*args, analytics.replay_id))
                if any({d["raw_offset"] for d in delivered if d["branch"] == branch} != expected
                       for branch in ("s1","s2")):
                    return False, None
    return True, watermark


def writers_ready(operations, analytics, ranges, policy):
    return writer_evidence(operations, analytics, ranges, policy)[0]


def freeze_projection(conn, store, cutoff, snapshot, zones):
    start = cutoff - timedelta(minutes=15)
    identity = (store.scope_id, store.replay_id)
    ranges = snapshot["archive_offset_ranges"]
    execute(conn, """
        CREATE TEMP TABLE cutoff_ranges(topic text,partition int,offset_start bigint,offset_end bigint)
        ON COMMIT DROP
    """)
    execute(conn, """
        INSERT INTO cutoff_ranges SELECT * FROM jsonb_to_recordset(%s)
        AS s(topic text,partition int,offset_start bigint,offset_end bigint)
    """,(json_value(ranges),))
    execute(conn, """
        CREATE TEMP VIEW pinned_work AS SELECT w.id FROM q1_work w JOIN cutoff_ranges r
        ON w.raw_topic=r.topic AND w.raw_partition=r.partition
        AND w.raw_offset >= r.offset_start AND w.raw_offset < r.offset_end
    """)
    # An early dropoff can only become final against the pickup that settled it.
    # The caller retries with an extended prefix if that pickup lies outside this snapshot.
    unresolved = rows(conn, """
        SELECT 1 FROM q1_dropoff d JOIN pinned_work w ON w.id=d.work_id
        WHERE d.scope_id=%s AND d.replay_id=%s AND d.event_time < %s AND
        (d.status='pending' OR (d.status IN ('valid','wrong_member') AND NOT EXISTS (
          SELECT 1 FROM q1_work p JOIN pinned_work included ON included.id=p.id
          WHERE p.scope_id=d.scope_id AND p.replay_id=d.replay_id
          AND p.payload->>'event_type'='pickup_completed' AND p.payload->>'trip_id'=d.trip_id)))
        LIMIT 1
    """, (*identity, cutoff))
    if unresolved:
        execute(conn,"DROP VIEW pinned_work")
        return False
    sid = snapshot["input_snapshot_id"]
    execute(conn, """
        CREATE TEMP TABLE pinned_facts ON COMMIT DROP AS
        SELECT f.* FROM q1_fact f WHERE f.scope_id=%s AND f.replay_id=%s
        AND f.event_time >= %s AND f.event_time < %s
        AND NOT EXISTS (SELECT 1 FROM unnest(f.dependencies) dep(id)
                        WHERE NOT EXISTS (SELECT 1 FROM pinned_work w WHERE w.id=dep.id))
    """, (*identity,start,cutoff))
    execute(conn, """
        INSERT INTO q1_publication(scope_id,replay_id,cutoff,snapshot_id,policy_version,raw_ranges,global_counts)
        SELECT %s,%s,%s,%s,%s,%s,jsonb_build_object(
          'request_count',count(*) FILTER (WHERE measure='request_count'),
          'pickup_trip_count',count(*) FILTER (WHERE measure='pickup_trip_count'),
          'dropoff_request_count',count(*) FILTER (WHERE measure='dropoff_request_count'),
          'completed_trip_count',count(*) FILTER (WHERE measure='completed_trip_count'),
          'shared_trip_count',count(*) FILTER (WHERE measure='shared_trip_count'))
        FROM pinned_facts WHERE contributes_global
    """, (*identity,cutoff,sid,snapshot["admission_policy_version"],json_value(ranges)))
    execute(conn, """
        WITH zones AS (SELECT unnest(%s::int[]) AS zone_id UNION SELECT zone_id FROM pinned_facts)
        INSERT INTO q1_published_window
        SELECT %s,%s,%s,z.zone_id,jsonb_build_object(
          'scope_id',%s::text,'replay_id',%s::text,'zone_id',z.zone_id,'window_start',%s::timestamptz,
          'window_end',%s::timestamptz,'request_is_final',true,'lifecycle_is_final',true,'is_final',true,
          'request_coverage_status','confirmed','lifecycle_coverage_status','confirmed',
          'request_count',count(*) FILTER (WHERE measure='request_count'),
          'pickup_trip_count',count(*) FILTER (WHERE measure='pickup_trip_count'),
          'dropoff_request_count',count(*) FILTER (WHERE measure='dropoff_request_count'),
          'completed_trip_count',count(*) FILTER (WHERE measure='completed_trip_count'),
          'shared_trip_count',count(*) FILTER (WHERE measure='shared_trip_count'))
        FROM zones z LEFT JOIN pinned_facts f USING(zone_id) GROUP BY z.zone_id
    """, (list(zones),store.scope_id,cutoff,sid,*identity,start,cutoff))
    execute(conn, """
        INSERT INTO q1_final_trip
        SELECT f.scope_id,%s,%s,w.payload->>'trip_id' FROM pinned_facts f JOIN q1_work w ON w.id=f.work_id
        WHERE f.measure='completed_trip_count' AND f.contributes_global
    """, (cutoff,sid))
    execute(conn, """
        WITH zones AS (SELECT unnest(%s::int[]) AS zone_id UNION SELECT zone_id FROM pinned_facts),
        minutes AS (SELECT generate_series(%s::timestamptz,%s::timestamptz - interval '1 minute',interval '1 minute') AS at)
        INSERT INTO stream_minute_counts(scope_id,replay_id,zone_id,minute_start,minute_end,request_count,
          pickup_trip_count,dropoff_request_count,completed_trip_count,shared_trip_count,coverage_status,is_final)
        SELECT %s,%s,z.zone_id,m.at,m.at+interval '1 minute',
          count(*) FILTER (WHERE f.measure='request_count'),count(*) FILTER (WHERE f.measure='pickup_trip_count'),
          count(*) FILTER (WHERE f.measure='dropoff_request_count'),count(*) FILTER (WHERE f.measure='completed_trip_count'),
          count(*) FILTER (WHERE f.measure='shared_trip_count'),'confirmed',true
        FROM zones z CROSS JOIN minutes m LEFT JOIN pinned_facts f
          ON f.zone_id=z.zone_id AND date_trunc('minute',f.event_time)=m.at
        GROUP BY z.zone_id,m.at ORDER BY z.zone_id,m.at
        ON CONFLICT(replay_id,zone_id,minute_start) DO UPDATE SET request_count=excluded.request_count,
          pickup_trip_count=excluded.pickup_trip_count,dropoff_request_count=excluded.dropoff_request_count,
          completed_trip_count=excluded.completed_trip_count,shared_trip_count=excluded.shared_trip_count,
          is_final=true,coverage_status='confirmed',update_version=stream_minute_counts.update_version+1
        WHERE NOT stream_minute_counts.is_final
    """, (list(zones),start,cutoff,*identity))
    execute(conn,"DROP VIEW pinned_work")
    return True


def _prepare_snapshot(config, operational, analytical, start, cutoff, ranges):
    policy = config["admission_policy_version"]
    with transaction(analytical.dsn) as conn:
        prior = rows(conn, """
            SELECT q.raw_ranges,c.snapshot_spec FROM q1_publication q JOIN mvp_cutoffs c
              ON (q.scope_id,q.cutoff)=(c.scope_id,c.cutoff)
            WHERE q.scope_id=%s AND q.replay_id=%s AND q.policy_version=%s AND q.cutoff < %s
            ORDER BY q.cutoff DESC LIMIT 1
        """,(operational.scope_id,operational.replay_id,policy,cutoff))
    prior_ranges = {(r["topic"],r["partition"]): r for r in prior[0]["raw_ranges"]} if prior else {}
    remaining = []
    for span in ranges:
        before = prior_ranges.get((span["topic"],span["partition"]))
        first = span["offset_start"]
        if before and before["offset_start"] == first:
            first = max(first,before["offset_end"])
        if first < span["offset_end"]:
            remaining.append(dict(span,offset_start=first))
    ready, watermark = writer_evidence(operational, analytical, remaining, policy)
    if prior and prior[0]["snapshot_spec"].get("lifecycle_watermark"):
        previous = datetime.fromisoformat(prior[0]["snapshot_spec"]["lifecycle_watermark"])
        watermark = max(previous,watermark) if watermark else previous
    if not ready:
        return None
    receipts = PostgresArchiveRepository(operational).receipts()
    for span in ranges:
        cursor = span["offset_start"]
        for receipt in receipts:
            if (receipt["kind"] == "events" and receipt["topic"] == span["topic"]
                    and receipt["partition_id"] == span["partition"] and receipt["offset_start"] <= cursor):
                cursor = max(cursor,receipt["offset_end"])
        if cursor < span["offset_end"]:
            return None  # Archive still behind. Keep the current pin.
    uris = [r["receipt_uri"] for r in receipts if r["kind"] == "admission" or
            (r["kind"] == "events" and any(r["topic"] == s["topic"] and r["partition_id"] == s["partition"]
             and r["offset_start"] < s["offset_end"] and r["offset_end"] > s["offset_start"] for s in ranges))]
    spec = {"scope_id":operational.scope_id,"replay_id":operational.replay_id,"cutoff":cutoff.isoformat(),
            "coverage":{"status":"confirmed","range_start":start.isoformat(),"range_end":cutoff.isoformat()},
            "archive_offset_ranges":ranges,"receipt_uris":uris,"admission_policy_version":policy,
            "lifecycle_watermark":watermark.isoformat() if watermark else None}
    with WebHDFS(config) as hdfs:
        return publish_snapshot(hdfs,hdfs_root(config),spec)


def seal(config, operational, analytical, start, cutoff, ranges, zones):
    policy = config["admission_policy_version"]
    key = (operational.replay_id, policy, int(cutoff.timestamp()))
    pin = operational.get("admission_final", key)
    if pin:
        # Admission can commit just before the analytics transaction is interrupted.
        # Finish that exact publication even if more receipts have arrived since.
        with transaction(analytical.dsn) as conn:
            if rows(conn, "SELECT 1 FROM mvp_cutoffs WHERE scope_id=%s AND cutoff=%s",
                    (analytical.scope_id, cutoff)):
                return True
        with WebHDFS(config) as hdfs:
            snapshot = hdfs.json(pin["snapshot_uri"])
        if snapshot["input_snapshot_id"] != pin["input_snapshot_id"]:
            raise ValueError("Admission cutoff refers to a different snapshot")
        snapshot["snapshot_uri"] = pin["snapshot_uri"]
    else:
        snapshot = _prepare_snapshot(config, operational, analytical, start, cutoff, ranges)
        if snapshot is None:
            return None
    spec = {k: snapshot[k] for k in ("scope_id", "replay_id", "cutoff", "coverage", "archive_offset_ranges",
                                     "admission_policy_version", "lifecycle_watermark")}
    spec["receipt_uris"] = [r["receipt_uri"] for r in snapshot["receipts"]]
    watermark = spec["lifecycle_watermark"]
    try:
        with analytical.locked("cutoff") as conn:
            if rows(conn,"SELECT 1 FROM mvp_cutoffs WHERE scope_id=%s AND cutoff=%s",(analytical.scope_id,cutoff)):
                return True
            if watermark:
                from .pipeline.stream.q1_worker import expire_pending
                expire_pending(conn, analytical.scope_id, analytical.replay_id, datetime.fromisoformat(watermark))
            if not freeze_projection(conn,analytical,cutoff,snapshot,zones):
                return False
            execute(conn,"INSERT INTO mvp_cutoffs(scope_id,cutoff,snapshot_spec,snapshot_uri) VALUES (%s,%s,%s,%s)",
                    (analytical.scope_id,cutoff,json_value(spec),snapshot["snapshot_uri"]))
            if not pin:
                _seal_admission(operational, cutoff, snapshot)
    except _ExtendPin:
        return False
    return True
