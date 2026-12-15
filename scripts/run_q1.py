"""Run one independent Q1 process: accepted query, alert writer or lifecycle writer."""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from nyc_taxi_pipeline.ingestion.config import hdfs_root, load_config
from nyc_taxi_pipeline.pipeline.stream import q1_worker
from nyc_taxi_pipeline.shared.clock import worker_ready
from nyc_taxi_pipeline.warehouse.connection import read_sql, transaction
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore, execute, rows


def run_query(store, config, topic, size, once):
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark, warm_warehouse
    from nyc_taxi_pipeline.pipeline.stream.router import monitor_stream, read_kafka_events

    settings = config.get("q1", {})
    kafka = config["kafka"]
    spark_options = {**config["spark"].get("conf", {}), **settings.get("spark_conf", {})}
    spark = build_spark("NYC Taxi Q1", settings.get("master", config["spark"]["master"]), spark_options)
    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        if os.getenv("TAXI_READY_DIR"):
            spark.range(1, numPartitions=1).foreachPartition(partial(warm_warehouse, dsn=store.dsn))
        accepted = read_kafka_events(
            spark, ",".join(kafka["bootstrap_servers"]), topic,
            starting_offsets=settings.get("starting_offsets", "earliest"),
            max_offsets_per_trigger=settings.get("max_offsets_per_trigger", kafka["max_offsets_per_trigger"]),
            raw_records=True,
        ).selectExpr("CAST(value AS STRING) AS value")
        stage = partial(q1_worker.enqueue_partition, dsn=store.dsn, scope=store.scope_id,
                        replay=store.replay_id, size=size)
        root = config["storage"]["fs_uri"] + hdfs_root(config)
        checkpoint = settings.get("checkpoint") or f"{root}/checkpoints/q1-v1/{store.scope_id}/{store.replay_id}"
        writer = accepted.writeStream.foreachBatch(lambda df, _: df.foreachPartition(stage))
        writer = writer.option("checkpointLocation", checkpoint)
        if once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=settings.get("trigger", kafka["trigger"]))
        query = writer.start()
        if os.getenv("TAXI_READY_DIR"):
            query.processAllAvailable()
            worker_ready()
        monitor_stream(query, "q1")
    finally:
        spark.stop()


def write_loop(store, config, branch, size, once):
    producer = None

    def publish(messages):
        nonlocal producer
        if not messages:
            return
        from kafka import KafkaProducer
        if producer is None:
            producer = KafkaProducer(bootstrap_servers=config["kafka"]["bootstrap_servers"], acks="all",
                                     key_serializer=str.encode, value_serializer=lambda m: json.dumps(m).encode())
        futures = [producer.send(config["kafka"]["alerts_topic"], value=m,
                                 key=f"{m['replay_id']}/{m['zone_id']}") for m in messages]
        for future in futures:
            future.get(timeout=config["kafka"].get("ack_timeout_seconds", 30))

    try:
        worker_ready()
        delivered = 0
        reported = time.monotonic()
        while True:
            if branch == "s1":
                worked = q1_worker.prepare_alerts(store, config, size)
                if worked:
                    from kafka.errors import KafkaError
                    try:
                        delivered += q1_worker.deliver_alerts(store, publish)
                    except KafkaError:
                        if once:
                            raise
                        import logging
                        logging.getLogger(__name__).exception("S1 delivery pending")
                        time.sleep(1)
            else:
                worked = q1_worker.lifecycle_step(store, size)
                delivered += worked
            elapsed = time.monotonic() - reported
            if elapsed >= 10:
                with transaction(store.dsn) as conn:
                    lag = rows(conn, """
                        SELECT count(*) AS n FROM q1_delivery d JOIN q1_work w ON w.id=d.work_id
                        WHERE NOT d.done AND d.branch=%s AND w.scope_id=%s AND w.replay_id=%s
                    """, (branch, store.scope_id, store.replay_id))[0]["n"]
                print(json.dumps({"at": datetime.now(timezone.utc).isoformat(), "role": branch,
                                  "records_per_second": delivered / elapsed, "pending": lag}), flush=True)
                delivered, reported = 0, time.monotonic()
            if not worked:
                if once:
                    return
                time.sleep(config.get("q1", {}).get("poll_seconds", 0.25))
    finally:
        if producer is not None:
            producer.close(timeout=5)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("branch", choices=["query", "s1", "s2"])
    parser.add_argument("--config", required=True)
    parser.add_argument("--accepted-topic")
    parser.add_argument("--dsn")
    parser.add_argument("--available-now", "--once", dest="once", action="store_true",
                        help="Drain currently available Kafka input or the selected writer queue")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    if args.dsn:
        config["warehouse"]["olap_dsn"] = args.dsn
    store = ReplayStateStore.from_config(config, role="olap")
    store.initialize()
    with transaction(store.dsn) as conn:
        execute(conn, "SELECT pg_advisory_xact_lock(528400917)")
        execute(conn, read_sql("q1.sql"))
    size = int(config.get("q1", {}).get("batch_size", 1000))
    if size < 1:
        parser.error("q1.batch_size must be positive")
    if args.branch == "query":
        topic = args.accepted_topic or config["kafka"].get("accepted_topic", "taxi.accepted.v1")
        run_query(store, config, topic, size, args.once)
    else:
        write_loop(store, config, args.branch, size, args.once)


if __name__ == "__main__":
    main()
