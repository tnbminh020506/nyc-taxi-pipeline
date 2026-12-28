"""Run an independent Spark Structured Streaming OLAP query directly from taxi.accepted.v1 (S1 or S2).

V2 architecture:
- No intermediate q1_query JSON-pump or PostgreSQL q1_work/q1_delivery queue.
- ``s1``: Spark Job #2 — reads taxi.accepted.v1 with independent checkpoint, repartitions by zone_id,
  computes both 15m Baseline alerts and 15s Spike alerts in parallel, publishes to Kafka taxi-alerts,
  and bulk-upserts compressed S1 totals into Kho 3B OLAP.
- ``s2``: Spark Job #3 — reads taxi.accepted.v1 with independent checkpoint (100% isolated from Kafka alerts),
  repartitions by trip_id/request_id, computes lifecycle completions & minute/15m counts in parallel,
  bulk-upserts into Kho 3B OLAP, and maintains the rolling 60m Serving View.
"""
import argparse
import os
import sys
from datetime import datetime, timezone
from functools import partial
from pathlib import Path
from threading import Lock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from nyc_taxi_pipeline.ingestion.config import dataset_ranges, hdfs_root, load_config
from nyc_taxi_pipeline.pipeline.stream import q1_worker
from nyc_taxi_pipeline.shared.clock import worker_ready
from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp, read_sql, transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute


def run_spark_branch(store: ReplayStateStore, config: dict, branch: str, topic: str, once: bool) -> None:
    from pyspark.sql import functions as F

    from nyc_taxi_pipeline.pipeline.spark_session import build_spark, warm_warehouse
    from nyc_taxi_pipeline.pipeline.stream.router import monitor_stream, read_kafka_events

    settings = config.get("q1", {})
    kafka = config["kafka"]
    spark_options = {**config["spark"].get("conf", {}), **settings.get("spark_conf", {})}
    partitions = int(spark_options.get("spark.sql.shuffle.partitions", kafka.get("partitions", 4)))
    spark = build_spark(f"NYC Taxi Stream {branch.upper()}", settings.get("master", config["spark"]["master"]), spark_options)
    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        if os.getenv("TAXI_READY_DIR"):
            spark.range(1, numPartitions=1).foreachPartition(partial(warm_warehouse, dsn=store.dsn))

        accepted = read_kafka_events(
            spark,
            ",".join(kafka["bootstrap_servers"]),
            topic,
            starting_offsets=settings.get("starting_offsets", "earliest"),
            max_offsets_per_trigger=settings.get("max_offsets_per_trigger", kafka["max_offsets_per_trigger"]),
            raw_records=True,
        ).selectExpr("CAST(value AS STRING) AS value")

        if branch == "s1":
            batch_lock = Lock()
            after_s1_batch = None
            handler = partial(
                q1_worker.run_s1_partition,
                dsn=store.dsn,
                scope=store.scope_id,
                replay=store.replay_id,
                config=config,
            )

            def process_batch(df, _batch_id):
                # Partition by pickup_zone_id so all events for a zone run together in parallel.
                with batch_lock:
                    keyed = df.withColumn("part_key", F.get_json_object("value", "$.pickup_zone_id"))
                    keyed.repartition(partitions, "part_key").select("value").foreachPartition(handler)
                if after_s1_batch is not None:
                    after_s1_batch()

        else:
            handler = partial(
                q1_worker.run_s2_partition,
                dsn=store.dsn,
                scope=store.scope_id,
                replay=store.replay_id,
            )

            def process_batch(df, _batch_id):
                # Partition by trip_id (fallback request_id) so pickup & dropoffs of a trip land together.
                keyed = df.withColumn(
                    "part_key",
                    F.coalesce(
                        F.get_json_object("value", "$.trip_id"),
                        F.get_json_object("value", "$.request_id"),
                    ),
                )
                keyed.repartition(partitions, "part_key").select("value").foreachPartition(handler)
                q1_worker.evict_serving_60m(store.dsn, store.scope_id, store.replay_id)

        root = config["storage"]["fs_uri"] + hdfs_root(config)
        checkpoint = f"{root}/checkpoints/{branch}-v2/{store.scope_id}/{store.replay_id}"
        writer = accepted.writeStream.foreachBatch(process_batch).option("checkpointLocation", checkpoint)
        if once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=settings.get("trigger", kafka["trigger"]))
        query = writer.start()
        if os.getenv("TAXI_READY_DIR"):
            query.processAllAvailable()
            worker_ready()
        if branch != "s1":
            monitor_stream(query, f"stream_{branch}")
            return

        from nyc_taxi_pipeline.pipeline.stream.spike_finalizer import (
            finalize_spikes, publish_pending_spikes, spike_boundary,
        )
        from nyc_taxi_pipeline.pipeline.stream.spike_measurement import measurement_enabled
        from nyc_taxi_pipeline.pipeline.stream.stream_s1_alerts import s1_publisher
        from nyc_taxi_pipeline.shared.clock import SharedClock

        start, _ = dataset_ranges(config)["replay"]
        operational = ReplayStateStore.from_config(config) if config.get("mode") == "demo" else None
        shared_clock = SharedClock(operational) if operational else None
        last_boundary = None
        measure_spikes = measurement_enabled(config)
        with s1_publisher(config) as publish:
            def tick_spikes():
                nonlocal last_boundary
                # A clock tick can also run with an idle Kafka source.
                if not batch_lock.acquire(blocking=False):
                    return
                try:
                    anchor = None
                    if shared_clock:
                        if not shared_clock.state():
                            launch = operational.get("run", "launch") or {}
                            if not (config["clock"].get("wall_start") or launch.get("wall_start")):
                                return
                            clock = operational.replay_clock(config)
                            now = clock.now()
                            anchor = (clock.simulation_start, clock.wall_start, clock.speed)
                        else:
                            state = shared_clock.status()
                            if state["status"] in ("WARMING_UP", "READY"):
                                return
                            now = parse_iso_timestamp(state["now"])
                            if state["status"] == "RUNNING":
                                anchor = (state["simulation_at"], state["wall_at"], state["speed"])
                    else:
                        now = datetime.now(timezone.utc)
                        epoch = datetime.fromtimestamp(0, timezone.utc)
                        anchor = (epoch, epoch, 1)
                    boundary = spike_boundary(now)
                    if boundary != last_boundary:
                        finalize_spikes(store, config, start, now, observe=measure_spikes, clock_anchor=anchor)
                        publish_pending_spikes(store, publish)
                        last_boundary = boundary
                finally:
                    batch_lock.release()

            if once:
                monitor_stream(query, "stream_s1")
                tick_spikes()
            else:
                after_s1_batch = tick_spikes
                monitor_stream(query, "stream_s1", on_poll=tick_spikes)
                after_s1_batch = None
    finally:
        spark.stop()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("branch", choices=["s1", "s2"])
    parser.add_argument("--config", required=True)
    parser.add_argument("--accepted-topic")
    parser.add_argument("--dsn")
    parser.add_argument(
        "--available-now",
        "--once",
        dest="once",
        action="store_true",
        help="Drain currently available Kafka input on taxi.accepted.v1 and stop",
    )
    args = parser.parse_args(argv)
    config = load_config(args.config)
    if args.dsn:
        config["warehouse"]["olap_dsn"] = args.dsn
    store = ReplayStateStore.from_config(config, role="olap")
    store.initialize()
    with transaction(store.dsn) as conn:
        execute(conn, "SELECT pg_advisory_xact_lock(528400917)")
        execute(conn, read_sql("q1.sql"))
    topic = args.accepted_topic or config["kafka"].get("accepted_topic", "taxi.accepted.v1")
    run_spark_branch(store, config, args.branch, topic, args.once)


if __name__ == "__main__":
    main()
