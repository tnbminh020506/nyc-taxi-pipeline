"""Consume Kafka replay events in Spark and persist the stream results."""

import threading
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from kafka import TopicPartition
from pyspark.sql import functions as F

from . import admission, alert_publisher, demand_alerts, demand_spikes, ride_matching, router, traffic_view
from .writer_version import load_writer_generation
from ...ingestion.config import hdfs_root
from ...ingestion.event_archive import _contiguous, _event_segment
from ...ingestion.hdfs_store import WebHDFS
from ...shared import events
from ...warehouse.archive_repository import PostgresArchiveRepository
from ...warehouse.connection import parse_iso_timestamp, transaction
from ...warehouse.replay_state import rows
from ...warehouse.stream_repository import StreamRepository


class KafkaReplayConsumer:
    def __init__(self, spark, config, store, batch, matching, start, zones):
        self.spark, self.config, self.store = spark, config, store
        self.matching, self.range_start, self.zones = matching, start, zones
        self.repository = StreamRepository(store, batch)
        self.archive = PostgresArchiveRepository(store)
        self.root = hdfs_root(config)
        self.lock = threading.Lock()
        self.kafka = config["kafka"]
        self.checkpoint = f"{config['storage']['fs_uri']}{self.root}/checkpoints/{store.replay_id}"
        generation = load_writer_generation(spark, self.checkpoint)
        hyper = config["hyperparameters"]
        self.spikes = demand_spikes.SpikeConfig(generation, k=hyper["spike_k"], M=hyper["spike_m"])
        self.lifecycle = traffic_view.LifecycleConfig(generation, watermark_delay=None, zones=zones)
        self.alerts = demand_alerts.AlertConfig(generation)
        self.admission = admission.AdmissionConfig(
            config["admission_policy_version"], store.scope_id, timedelta(seconds=hyper["watermark_delay_seconds"]),
        )
        publisher = alert_publisher.KafkaAlertPublisher(
            spark, ",".join(self.kafka["bootstrap_servers"]), self.kafka["alerts_topic"],
        )
        self.publisher = alert_publisher.RecordingPublisher(publisher, self.repository)

    def start(self, *, available_now=False):
        raw = router.read_kafka_events(
            self.spark, ",".join(self.kafka["bootstrap_servers"]), self.kafka["topic"],
            max_offsets_per_trigger=self.kafka["max_offsets_per_trigger"], raw_records=True,
        )
        writer = raw.writeStream.option("checkpointLocation", self.checkpoint).foreachBatch(self.consume)
        if available_now:
            return writer.trigger(availableNow=True).start()
        return writer.trigger(processingTime=self.kafka["trigger"]).start()

    def consume(self, raw, batch_id):
        with self.lock:
            raw.persist()
            try:
                self._consume(raw, batch_id)
            finally:
                raw.unpersist()

    def _consume(self, raw, batch_id):
        replay, scope = self.store.replay_id, self.store.scope_id
        prepared = router.prepare_events(raw, replay).withColumn("session", F.lit(replay))
        inputs = [row.asDict() for row in prepared
                  .withColumn("event_time", F.date_format("event_time", admission._TIME_FORMAT))
                  .withColumn("kafka_timestamp", F.date_format("kafka_timestamp", admission._TIME_FORMAT)).collect()]
        if not inputs:
            return
        # ReplayCutoffs.seal uses the same stream lock. Only committed windows
        # are final, including after a checkpoint restart.
        ends = {admission.window_end_epoch(parse_iso_timestamp(r["event_time"])) for r in inputs
                if not r["reject_reason"] and not r["is_other_replay"] and r["scope_id"] == scope}
        with transaction(self.store.dsn) as conn:
            closed_windows = rows(conn, """
                SELECT cutoff FROM mvp_cutoffs WHERE scope_id=%s AND snapshot_spec->>'replay_id'=%s
                  AND snapshot_spec->>'admission_policy_version'=%s AND cutoff=ANY(%s)
            """, (scope, replay, self.admission.policy_version,
                  [datetime.fromtimestamp(end, timezone.utc) for end in ends]))
        final = frozenset(int(row["cutoff"].timestamp()) for row in closed_windows)
        admission.process_admission_batch(inputs, batch_id, self.archive, replace(self.admission, final_window_ends=final))
        offsets = [(r["kafka_topic"], r["kafka_partition"], r["kafka_offset"]) for r in inputs]
        decisions = self.archive.find_decided(replay, offsets)
        valid = [r for r, offset in zip(inputs, offsets) if decisions.get(offset, {}).get("decision") == "accepted"
                 and r["scope_id"] == scope and not r["is_other_replay"]]
        requests = [r for r in valid if r["event_type"] == events.RIDE_REQUESTED]
        self.matching.register_requests([
            {**{field: r.get(field) for field in ride_matching.REQUEST_FIELDS if field != "requested_at"},
             "requested_at": r["event_time"], "source_record_id": r.get("source_record_id"),
             "source_file": r.get("source_file"), "coordinates_simulated": r.get("coordinates_simulated") is True}
            for r in requests
        ], timedelta(seconds=self.config["hyperparameters"]["initial_wait_seconds"]))
        for event in valid:
            kind = event["event_type"]
            if kind == events.PICKUP_COMPLETED:
                self.matching.record_pickup(replay, event["trip_id"], event["request_ids"],
                                            parse_iso_timestamp(event["event_time"]),
                                            dropoff_ordered=event.get("dropoff_ordered"))
            elif kind == events.DROPOFF_COMPLETED:
                self.matching.record_dropoff(replay, event["trip_id"], event["request_id"],
                                             parse_iso_timestamp(event["event_time"]),
                                             zone=event["dropoff_zone_id"], event_id=event["event_id"])
        traffic_view.process_lifecycle_batch([
            {**{field: r.get(field) for field in traffic_view.LIFECYCLE_COLUMNS},
             "zone_id": r["dropoff_zone_id"] if r["event_type"] == events.DROPOFF_COMPLETED else r["pickup_zone_id"]}
            for r in valid
        ], batch_id, self.repository, self.lifecycle)
        closed = self.repository.read_lifecycle_state(replay)["closed_through"] or self.range_start
        request_times = [parse_iso_timestamp(r["event_time"]) for r in requests]
        self._counts([at for at in request_times if at >= closed], batch_id)
        self._archive_events(raw)

    def _counts(self, instants, batch_id):
        common = {"scope_id": self.store.scope_id, "replay_id": self.store.replay_id}
        for width, prefix, processing, config in (
            (900, "window", demand_alerts.process_request_batch, self.alerts),
            (15, "bucket", demand_spikes.process_spike_batch, self.spikes),
        ):
            starts = {datetime.fromtimestamp(int(at.timestamp()) // width * width, timezone.utc) for at in instants}
            data = []
            for row in self.repository.request_buckets(starts, width):
                at = demand_alerts.new_york_time(row.pop("starts_at"))
                end = demand_alerts.new_york_time(at.astimezone(timezone.utc) + timedelta(seconds=width))
                data.append({**row, **common, f"{prefix}_start": at.isoformat(), f"{prefix}_end": end.isoformat()})
            if data:
                processing(data, batch_id, self.repository, self.publisher, config)

    def _archive_events(self, raw):
        grouped = {}
        for row in raw.withColumn("kafka_timestamp_ms", F.unix_millis("timestamp")).collect():
            key = TopicPartition(row.topic, row.partition)
            grouped.setdefault(key, []).append(SimpleNamespace(
                topic=row.topic, partition=row.partition, offset=row.offset, timestamp=row.kafka_timestamp_ms,
                key=row.key, value=row.value, headers=[(h.key, h.value) for h in (row.headers or [])],
            ))
        with WebHDFS(self.config) as hdfs:
            receipts = [_event_segment(hdfs, self.root, partition, group)
                        for partition, records in grouped.items()
                        for group in _contiguous(sorted(records, key=lambda r: r.offset))]
        with transaction(self.store.dsn) as conn:
            for receipt in receipts:
                self.archive.record_event_archive(receipt, conn=conn)
