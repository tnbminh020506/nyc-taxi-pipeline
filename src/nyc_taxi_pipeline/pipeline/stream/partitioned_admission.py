"""Partitioned Admission with a durable decision log and retryable Kafka delivery."""
import json
import os
from datetime import datetime, timedelta, timezone
from functools import lru_cache, partial
from itertools import islice

from kafka import KafkaProducer
from pyspark.sql import functions as F

from . import admission as A, router
from ...ingestion.config import hdfs_root
from ...parallel_cutoff import initialize_final_windows, read_final_windows
from ...shared.events import EVENT_SCHEMA
from ...warehouse.archive_repository import PostgresArchiveRepository
from ...warehouse.connection import transaction
from ...warehouse.replay_state import ReplayStateStore, item_key


class DecisionTransaction(PostgresArchiveRepository):
    """Reuse the ledger algorithm under locks covering all competing identities."""

    def __init__(self, store, watermark):
        super().__init__(store)
        self.watermark = watermark
        self.decisions = {}

    def find_decided(self, replay, offsets):
        self.decisions.update(super().find_decided(replay, offsets))
        return self.decisions

    def read_admission_watermark(self, replay):
        return self.watermark, None

    def record_admissions(self, replay, entries, accepted_keys, latest_accepted):
        self.store.put("admission", [
            ((e["topic"], e["partition"], e["offset"]), e, e["event_at"], e["entry_id"]) for e in entries
        ])
        self.store.put("accepted", [(key, key, None, None) for key in set(accepted_keys)])
        self.decisions.update({(e["topic"],e["partition"],e["offset"]):e for e in entries})


def decide_chunk(store, inputs, policy, watermark, max_future_time=None):
    offsets = [(r["kafka_topic"], r["kafka_partition"], r["kafka_offset"]) for r in inputs]
    keys = [("offset", *off) for off in offsets]
    ends = set()
    for r in inputs:
        if r["reject_reason"] is None and r["scope_id"] == store.scope_id:
            keys.extend(A.event_keys(r))
            ends.add(A.window_end_epoch(datetime.fromisoformat(r["event_time"])))
    with transaction(store.dsn) as conn:
        bound = ReplayStateStore(conn, store.scope_id, store.replay_id)
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT pg_advisory_xact_lock(id) FROM (
                  SELECT DISTINCT hashtextextended(k, 0) AS id FROM unnest(%s::text[]) AS t(k)
                  ORDER BY id
                ) ordered
            """, ([item_key([store.scope_id, key]) for key in keys],))
        repository = DecisionTransaction(bound, watermark)
        final = read_final_windows(bound, policy, ends)
        config = A.AdmissionConfig(
            policy,
            store.scope_id,
            watermark_delay=None,
            final_window_ends=final,
            max_future_time=max_future_time,
        )
        A.process_admission_batch(inputs, 0, repository, config)
        decisions = repository.decisions
        if any(e["policy_version"] != policy for e in decisions.values()):
            raise ValueError("Use a fresh scope and checkpoint for an Admission policy change")
        return [decisions[o] for o in offsets]


def deliver(store, decisions, producer, topic):
    accepted = [e for e in decisions if e["decision"] == "accepted"]
    if not accepted:
        return
    sent = store.select("accepted_delivery", " AND entity_id = ANY(%s)", ([e["entry_id"] for e in accepted],))
    known = {row["entity_id"] for row in sent}
    pending = []
    for entry in accepted:
        if entry["entry_id"] in known:
            continue
        payload = entry["accepted_payload"]
        key = [payload["scope_id"], payload.get("trip_id") or payload.get("request_id")]
        future = producer.send(topic, key=item_key(key).encode(), value=json.dumps(payload, allow_nan=False).encode())
        pending.append((entry, future))
    receipts = []
    for entry, future in pending:
        ack = future.get(timeout=60)
        origin = [entry[k] for k in ("topic", "partition", "offset")]
        receipts.append((origin, {"accepted_topic": ack.topic, "accepted_partition": ack.partition,
                                  "accepted_offset": ack.offset}, None, entry["entry_id"]))
    store.put("accepted_delivery", receipts)


@lru_cache(maxsize=1)
def _producer(servers):
    # One Spark Python worker handles one partition at a time. All sends
    # are acknowledged in deliver() before that worker can be reused.
    return KafkaProducer(bootstrap_servers=list(servers), acks="all", linger_ms=5)


def _warm_partition(records, dsn, kafka):
    from ..spark_session import warm_warehouse
    warm_warehouse(records, dsn)
    producer = _producer(tuple(kafka["bootstrap_servers"]))
    if not producer.partitions_for(kafka.get("accepted_topic", "taxi.accepted.v1")):
        raise RuntimeError("Accepted topic unavailable")


def run_partition(iterator, dsn, scope, replay, policy, watermark, kafka, chunk_size, max_future_time=None):
    store = ReplayStateStore(dsn, scope, replay)
    producer = None
    latest = None
    try:
        while chunk := list(islice(iterator, chunk_size)):
            inputs = [r.asDict() for r in chunk]
            decisions = decide_chunk(store, inputs, policy, watermark, max_future_time=max_future_time)
            if not any(e["decision"] == "accepted" for e in decisions):
                continue
            producer = _producer(tuple(kafka["bootstrap_servers"]))
            deliver(store, decisions, producer, kafka.get("accepted_topic", "taxi.accepted.v1"))
            for e in decisions:
                if e["decision"] == "accepted":
                    instant = A._aware(e["accepted_payload"]["event_time"])
                    latest = max(latest, instant) if latest else instant
        if latest:
            yield latest
    except Exception:
        if producer is not None:
            _producer.cache_clear()
            producer.close(timeout=10)
        raise


def start(spark, config, *, available_now=False):
    store = ReplayStateStore.from_config(config)
    store.initialize()
    initialize_final_windows(store, config)
    policy = config["admission_policy_version"]
    kafka = config["kafka"]
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    if os.getenv("TAXI_READY_DIR"):
        probe = spark.range(1, numPartitions=1).selectExpr("CAST(id AS STRING) AS value")
        router.prepare_events(probe, store.replay_id).foreachPartition(
            partial(_warm_partition, dsn=store.dsn, kafka=kafka))
    raw = router.read_kafka_events(spark, ",".join(kafka["bootstrap_servers"]), kafka["topic"],
                                   kafka.get("starting_offsets", "earliest"), kafka["max_offsets_per_trigger"],
                                   raw_records=True)
    prepared = router.prepare_events(raw, store.replay_id)
    # Every offset receives a scoped decision, including malformed and foreign records.
    prepared = prepared.withColumn("reject_reason", F.when(F.col("is_other_replay"), F.lit("foreign_replay"))
                                   .otherwise(F.col("reject_reason"))).withColumn("is_other_replay", F.lit(False))
    fields = [f.name for f in EVENT_SCHEMA] + ["event_time", "demand_valid", "match_eligible", "match_ineligible_reason"]
    prepared = prepared.withColumn("normalized_payload", F.to_json(F.struct(*fields), options={
        "timestampFormat": A._TIME_FORMAT, "ignoreNullFields": "false",
    })).withColumn("session", F.lit(store.replay_id))
    cols = [F.date_format(c, A._TIME_FORMAT).alias(c) if c in ("event_time", "kafka_timestamp") else F.col(c)
            for c in (*A.ADMISSION_COLUMNS, "normalized_payload", "session")]
    delay = timedelta(seconds=config["hyperparameters"]["watermark_delay_seconds"])
    future_skew = timedelta(seconds=config["hyperparameters"].get("max_future_skew_seconds", 3600))
    live = config.get("mode") == "live"
    sim_clock = None if live else store.replay_clock(config)
    size = config.get("admission", {}).get("batch_size", 500)
    if type(size) is not int or size < 1:
        raise ValueError("admission.batch_size must be positive")
    def process(batch, batch_id):
        archive = PostgresArchiveRepository(store)
        watermark, _ = archive.read_admission_watermark(store.replay_id)
        ref_now = datetime.now(timezone.utc) if live else sim_clock.now()
        max_future_time = max(ref_now, watermark) + future_skew if watermark else ref_now + future_skew
        maxima = batch.rdd.mapPartitions(lambda part: run_partition(
            part, store.dsn, store.scope_id, store.replay_id, policy, watermark, kafka, size, max_future_time)).collect()
        if maxima:
            with store.locked("admission") as conn:
                archive._advance(conn, "latest", max(maxima))
                archive._advance(conn, "watermark", max(maxima) - delay)

    checkpoint = f"{config['storage']['fs_uri']}{hdfs_root(config)}/checkpoints/admission-v1/{store.scope_id}/{store.replay_id}"
    writer = prepared.select(*cols).writeStream.option("checkpointLocation", checkpoint).foreachBatch(process)
    return (writer.trigger(availableNow=True) if available_now else writer.trigger(processingTime=kafka["trigger"])).start()
