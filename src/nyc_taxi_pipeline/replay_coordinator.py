"""Coordinate fixed 15-minute replay cutoffs and immutable archive snapshots."""

import logging
import time
from contextlib import closing
from datetime import timedelta

from kafka import KafkaConsumer, TopicPartition

from .ingestion.config import hdfs_root
from .ingestion.event_archive import archive_journal, publish_snapshot
from .ingestion.hdfs_store import WebHDFS
from .ingestion.kafka_publisher import wait_for_topic_partitions
from .warehouse.archive_repository import PostgresArchiveRepository
from .warehouse.connection import transaction
from .warehouse.replay_state import execute, json_value, rows

LOG = logging.getLogger(__name__)
WINDOW = timedelta(minutes=15)


def offset_ranges(receipts, limits=None):
    partitions = {}
    for receipt in receipts:
        if receipt["kind"] != "events":
            continue
        key = receipt["topic"], receipt["partition_id"]
        partitions.setdefault(key, []).append((receipt["offset_start"], receipt["offset_end"]))
    ranges = []
    for (topic, partition), intervals in sorted(partitions.items()):
        first = cursor = min(start for start, _ in intervals)
        end = max(end for _, end in intervals) if limits is None else limits[(topic, partition)]
        if end <= first:
            continue
        for left, right in sorted(intervals):
            if left > cursor:
                break
            cursor = max(cursor, right)
            if cursor >= end:
                ranges.append({"topic": topic, "partition": partition, "offset_start": first, "offset_end": end})
                break
        if cursor < end:
            raise ValueError(f"Archived Kafka offsets have a gap at {topic}/{partition}/{cursor}")
    return ranges


class ReplayCutoffs:
    def __init__(self, config, store, range_start):
        self.config = config
        self.store = store
        self.range_start = range_start
        self.archive = PostgresArchiveRepository(store)
        self.root = hdfs_root(config)

    def pending(self):
        with transaction(self.store.dsn) as conn:
            return rows(conn, """
                SELECT c.cutoff, c.snapshot_uri, c.snapshot_spec FROM mvp_cutoffs c
                LEFT JOIN batch_cutoff_work j USING(scope_id,cutoff)
                WHERE c.scope_id = %s
                  AND (j.status IS NULL OR (
                    j.status IN ('queued','retry_wait') AND j.available_at<=clock_timestamp()
                  ) OR (j.status='running' AND j.lease_until<=clock_timestamp()))
                  AND NOT EXISTS (
                    SELECT 1 FROM batch_runs b WHERE b.scope_id = c.scope_id AND b.cutoff = c.cutoff
                      AND b.publication_status = 'published'
                ) ORDER BY c.cutoff
            """, (self.store.scope_id,))

    def is_published(self, cutoff):
        with transaction(self.store.dsn) as conn:
            return bool(rows(conn, """
                SELECT 1 FROM batch_runs WHERE scope_id = %s AND cutoff = %s AND publication_status = 'published'
            """, (self.store.scope_id, cutoff)))

    def seal(self, stream, cutoff, start_offsets, end_offsets):
        """Pin the processed Kafka prefix at the scheduled cutoff, even on an empty window."""
        limits = {(p.topic, p.partition): offset for p, offset in end_offsets.items()}
        with stream.lock:
            receipts = self.archive.receipts()
            offsets = offset_ranges(receipts)
            committed = {(r["topic"], r["partition"]): r["offset_end"] for r in offsets}
            if any(committed.get(key, start_offsets[TopicPartition(*key)]) < end for key, end in limits.items()):
                return False
            spec = {
                "scope_id": self.store.scope_id, "replay_id": self.store.replay_id,
                "admission_policy_version": self.config["admission_policy_version"], "cutoff": cutoff.isoformat(),
                "coverage": {"status": "confirmed", "range_start": self.range_start.isoformat(),
                             "range_end": cutoff.isoformat()},
                # The integrated writer may have finished a larger micro-batch
                # since Kafka was sampled. Pin what actually went into its counts.
                "archive_offset_ranges": offsets,
            }
            with self.store.locked("cutoff") as conn:
                inserted = execute(conn, """
                    INSERT INTO mvp_cutoffs (scope_id, cutoff, snapshot_spec) VALUES (%s, %s, %s)
                    ON CONFLICT DO NOTHING
                """, (self.store.scope_id, cutoff, json_value(spec)))
                if inserted:
                    stream.repository.close_window(conn, cutoff, stream.zones)
            return True

    def pin_snapshot(self, run):
        if run["snapshot_uri"]:
            return run["snapshot_uri"]
        with self.store.locked("snapshot") as conn:
            current = rows(conn, """
                SELECT snapshot_uri, snapshot_spec FROM mvp_cutoffs WHERE scope_id = %s AND cutoff = %s
            """, (self.store.scope_id, run["cutoff"]))[0]
            if current["snapshot_uri"]:
                return current["snapshot_uri"]
            spec = current["snapshot_spec"]
            with WebHDFS(self.config) as hdfs:
                while archive_journal(self.archive, hdfs, self.root, limit=500, lease_seconds=90):
                    pass
                spec["receipt_uris"] = [r["receipt_uri"] for r in self.archive.receipts()]
                snapshot = publish_snapshot(hdfs, self.root, spec)
                uri = snapshot["snapshot_uri"]
            self._record_publication(conn, run["cutoff"], snapshot)
            execute(conn, """
                UPDATE mvp_cutoffs SET snapshot_uri = %s, snapshot_spec = %s WHERE scope_id = %s AND cutoff = %s
            """, (uri, json_value(spec), self.store.scope_id, run["cutoff"]))
            return uri

    def _record_publication(self, conn, cutoff, snapshot):
        """Bind the closed stream rows to the exact input read by Batch."""
        scope, replay = self.store.scope_id, self.store.replay_id
        sid = snapshot["input_snapshot_id"]
        execute(conn, """
            INSERT INTO q1_publication(scope_id,replay_id,cutoff,snapshot_id,policy_version,raw_ranges,global_counts)
            SELECT %s,%s,%s,%s,%s,%s,jsonb_build_object(
                'request_count',count(*) FILTER (WHERE payload->>'event_type'='ride_requested'),
                'pickup_trip_count',count(*) FILTER (WHERE payload->>'event_type'='pickup_completed'),
                'shared_trip_count',count(*) FILTER (WHERE payload->>'event_type'='pickup_completed'
                    AND payload->'request_ids'->1 IS NOT NULL),
                'dropoff_request_count',count(*) FILTER (WHERE payload->>'event_type'='dropoff_completed'),
                'completed_trip_count',count(*) FILTER (WHERE kind='completion'))
            FROM mvp_state WHERE scope_id=%s AND kind IN ('event','completion') AND event_at >= %s AND event_at < %s
        """, (scope, replay, cutoff, sid, snapshot["admission_policy_version"],
              json_value(snapshot["archive_offset_ranges"]), scope, cutoff - WINDOW, cutoff))
        execute(conn, """
            INSERT INTO q1_published_window(scope_id,cutoff,snapshot_id,zone_id,projection)
            SELECT scope_id,window_end,%s,zone_id,to_jsonb(w) FROM stream_window_counts w
            WHERE scope_id=%s AND replay_id=%s AND window_start=%s AND window_end=%s
        """, (sid, scope, replay, cutoff - WINDOW, cutoff))
        # Only retain per-trip proof for a complete set of stream completions.
        execute(conn, """
            WITH completed AS (
                SELECT entity_id AS trip_id, z.id::int AS zone_id, count(*) OVER (PARTITION BY z.id) AS total
                FROM mvp_state CROSS JOIN LATERAL jsonb_array_elements_text(
                    coalesce(payload->'zone_ids',jsonb_build_array(payload->'zone_id'))) z(id)
                WHERE scope_id=%s AND kind='completion' AND event_at >= %s AND event_at < %s
            )
            INSERT INTO q1_final_trip(scope_id,cutoff,snapshot_id,trip_id)
            SELECT %s, %s, %s, c.trip_id
            FROM completed c LEFT JOIN q1_published_window w ON w.zone_id=c.zone_id
                AND w.scope_id=%s AND w.cutoff=%s AND w.snapshot_id=%s
            GROUP BY c.trip_id
            HAVING bool_and(coalesce((w.projection->>'is_final')::boolean
              AND (w.projection->>'completed_trip_count')::bigint=c.total, false))
        """, (scope, cutoff - WINDOW, cutoff, scope, cutoff, sid, scope, cutoff, sid))


def follow_cutoffs(cutoffs, stream, clock, query, *, until=None, on_tick=None, finished=None, timeout=None):
    last = stream.repository.read_lifecycle_state(cutoffs.store.replay_id)["closed_through"]
    cutoff = (last or cutoffs.range_start) + WINDOW
    kafka = cutoffs.config["kafka"]
    topic = kafka["topic"]
    started = time.monotonic()
    with closing(KafkaConsumer(topic, bootstrap_servers=kafka["bootstrap_servers"], enable_auto_commit=False)) as consumer:
        topic_timeout = kafka.get("topic_ready_timeout_seconds", kafka.get("ack_timeout_seconds", 30))
        partitions = wait_for_topic_partitions(consumer, topic, timeout_seconds=topic_timeout)
        planned = None
        while True:
            if not query.isActive:
                query.awaitTermination()
                raise RuntimeError("Replay stream stopped")
            sealed = False
            if clock.now() >= cutoff and (until is None or cutoff <= until):
                if planned is None:
                    planned = (consumer.beginning_offsets(partitions), consumer.end_offsets(partitions))
                if cutoffs.seal(stream, cutoff, *planned):
                    LOG.info("Closed 15-minute window at %s", cutoff.isoformat())
                    cutoff += WINDOW
                    planned = None
                    sealed = True
            if on_tick:
                on_tick(sealed)
            if until is not None and cutoff > until and (finished is None or finished(until)):
                return
            if timeout is not None and time.monotonic() - started >= timeout:
                return
            time.sleep(0.5)
