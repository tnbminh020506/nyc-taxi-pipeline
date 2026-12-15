"""Start and coordinate the existing replay, Stream, Batch and API entry points."""

import argparse
import logging
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]

from scripts.run_api import create_postgres_server
from scripts.run_batch import bootstrap_baseline, publish_pending_cutoffs
from scripts.run_stream import create_postgres_consumer, run_scheduled_workers

from nyc_taxi_pipeline.ingestion.config import dataset_ranges, load_config
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.ingestion.hdfs_store.manifest import publish_datasets
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher, prepare_topics
from nyc_taxi_pipeline.ingestion.replay import iter_requests, publish_replay
from nyc_taxi_pipeline.pipeline.batch.historical_baseline import load_manifest
from nyc_taxi_pipeline.pipeline.batch.orchestrator import BatchRunConfig
from nyc_taxi_pipeline.pipeline.spark_session import build_spark
from nyc_taxi_pipeline.pipeline.stream.ride_matching import MatchingConfig
from nyc_taxi_pipeline.replay_coordinator import ReplayCutoffs, follow_cutoffs
from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
from nyc_taxi_pipeline.warehouse.zone_loader import load_manifest_zones

LOG = logging.getLogger(__name__)


def run_replay(config, store, clock, manifest_uri, stop, progress=None, until=None):
    if store.get("run", "replay_done"):
        return
    with TaxiPublisher.from_config(config) as publisher, WebHDFS(config) as hdfs:
        source = iter_requests(hdfs, manifest_uri, store.replay_id, store.scope_id,
                               seed=config["replay"]["coordinate_seed"])
        if progress:
            from itertools import takewhile
            if not publisher.producer.partitions_for(publisher.topic):
                raise RuntimeError("Replay producer could not load the raw topic")
            if until:
                source = takewhile(lambda e: parse_iso_timestamp(e["event_at"]) < until, source)
        count = publish_replay(source, publisher, clock, stop=stop, progress=progress)
    if not stop.is_set():
        store.put("run", [("replay_done", {"request_count": count}, None, None)])


def drive_replay(cutoffs, stream, clock, query, worker, replay, workers, run_batch, until):
    batch = workers.submit(run_batch)
    retry_at = 0.0

    def check_workers(sealed):
        nonlocal batch, retry_at
        if worker.done():
            worker.result()
            raise RuntimeError("Scheduled workers stopped")
        if replay.done():
            replay.result()
        if sealed:
            retry_at = 0.0
        if batch.done():
            batch.result()
            if time.monotonic() >= retry_at:
                batch = workers.submit(run_batch)
                retry_at = time.monotonic() + 10

    follow_cutoffs(cutoffs, stream, clock, query, until=until, on_tick=check_workers, finished=cutoffs.is_published)


def run(config, store, start, manifest_uri, until):
    prepare_topics(config["kafka"])
    launch = store.get("run", "launch")
    identity = {
        "replay_id": store.replay_id, "topic": config["kafka"]["topic"], "start": start.isoformat(),
        "policy": config["admission_policy_version"], "simulation_start": config["clock"]["simulation_start"],
        "speed": config["clock"]["speed"],
    }
    if launch and (launch["identity"] != identity or manifest_uri and manifest_uri != launch["manifest"]):
        raise ValueError("This scope is already pinned to a different replay configuration")
    manifest_uri = (launch and launch["manifest"]) or manifest_uri
    if not manifest_uri:
        manifest_uri = publish_datasets(config)["manifest_uri"]
    zones = load_manifest_zones(store.dsn, config, manifest_uri)
    spark = build_spark("nyc-taxi-replay", **config.get("spark", {}))
    query = server = None
    stop = threading.Event()
    try:
        batch = PostgresBatchRepository(store, config["baseline_scope_id"])
        history = load_manifest(spark, manifest_uri)
        bootstrap_baseline(spark, batch, history, start, zones)
        wall_start = ((launch and launch["wall_start"]) or config["clock"].get("wall_start")
                      or (datetime.now(timezone.utc) + timedelta(seconds=config["startup_lead_seconds"])).isoformat())
        store.put("run", [("launch", {"wall_start": wall_start, "manifest": manifest_uri, "identity": identity}, None, None)])
        clock = store.replay_clock(config)
        stream = create_postgres_consumer(spark, config, store, start, zones, batch=batch)
        query = stream.start()
        server = create_postgres_server(config, store, **config["api"], repository=stream.repository,
                                        matching=stream.matching, clock=clock, zones=zones)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        LOG.info("MVP ready. Replay %s, dispatch API %s", store.replay_id, server.server_address)
        cutoffs = ReplayCutoffs(config, store, start)
        settings = BatchRunConfig(start, zones=zones, K=config["hyperparameters"]["gradient_windows"])

        def publish_batch():
            return publish_pending_cutoffs(spark, cutoffs, settings, batch, history)

        with ThreadPoolExecutor(3) as workers:
            worker = workers.submit(run_scheduled_workers, config, store, stream.matching,
                                    MatchingConfig.from_replay_config(config), clock, stop)
            replay = workers.submit(run_replay, config, store, clock, manifest_uri, stop)
            try:
                drive_replay(cutoffs, stream, clock, query, worker, replay, workers, publish_batch, until)
            finally:
                stop.set()
    except KeyboardInterrupt:
        LOG.info("Stopping replay")
    finally:
        if server:
            server.shutdown()
            server.server_close()
        if query and query.isActive:
            query.stop()
        spark.stop()
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("--manifest", help="Reuse a pinned HDFS v2 manifest")
    parser.add_argument("--until", type=parse_iso_timestamp, help="Stop after this scheduled 15-minute cutoff")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for name in ("kafka", "py4j"):
        logging.getLogger(name).setLevel(logging.WARNING)
    config = load_config(args.config)
    start = dataset_ranges(config)["replay"][0]
    if start.timestamp() % 900 or (args.until and (args.until <= start or args.until.timestamp() % 900)):
        parser.error("Replay start and --until must be on the 15-minute grid, with --until after start")
    if config.get("topology") == "parallel":
        from scripts.parallel_runtime import run as parallel_run

        return parallel_run(config, args.config.resolve(), start, args.manifest, args.until)
    store = ReplayStateStore.from_config(config)
    if store.scope_id == config["baseline_scope_id"]:
        parser.error("History baseline and replay require different scope IDs")
    store.initialize()
    with store.stream_owner():
        return run(config, store, start, args.manifest, args.until)


if __name__ == "__main__":
    raise SystemExit(main())
