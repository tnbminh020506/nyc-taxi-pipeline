"""Run the integrated handoffs against the Compose services using a small fixture."""

import json
import sys
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from urllib.parse import urlencode
from urllib.request import urlopen
from uuid import uuid4

from e2e_ingestion import ROOT, _trip, ingestion_config, source_server

sys.path.insert(0, str(ROOT))

from scripts.run_api import create_postgres_server
from scripts.run_batch import bootstrap_baseline, publish_pending_cutoffs
from scripts.run_mvp import drive_replay
from scripts.run_stream import create_postgres_consumer

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.dropoff_simulator import publish_dropoff
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.ingestion.hdfs_store.manifest import publish_datasets
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher, prepare_topics
from nyc_taxi_pipeline.ingestion.kafka_publisher.pickup import publish_pickup
from nyc_taxi_pipeline.ingestion.replay import iter_requests
from nyc_taxi_pipeline.pipeline.batch.historical_baseline import load_manifest
from nyc_taxi_pipeline.pipeline.batch.orchestrator import BatchRunConfig
from nyc_taxi_pipeline.pipeline.service.api import DispatchService
from nyc_taxi_pipeline.pipeline.spark_session import build_spark
from nyc_taxi_pipeline.pipeline.stream.ride_matching import FixedClock, MatchingConfig, matching_tick
from nyc_taxi_pipeline.replay_coordinator import ReplayCutoffs
from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
from nyc_taxi_pipeline.warehouse.schedule_repository import ScheduleRepository
from nyc_taxi_pipeline.warehouse.zone_loader import load_manifest_zones


def fixture_config(config, server, root, tag):
    fixture = ingestion_config(root, server)
    lookup = Path(fixture["zones"]["zone_lookup"]["source"])
    boundaries = Path(fixture["zones"]["zone_boundaries"]["source"])
    lookup.write_text("LocationID,Zone,Borough\n" + "".join(f"{i},Zone {i},NYC\n" for i in range(1, 6)), encoding="utf-8")
    features = []
    for zone, x in enumerate((-74.002, -74.001, -73.98, -73.96, -73.94), 1):
        polygon = [[x, 40.7], [x + .0004, 40.7], [x + .0004, 40.7004], [x, 40.7004], [x, 40.7]]
        features.append({"type": "Feature", "properties": {"LocationID": zone},
                         "geometry": {"type": "Polygon", "coordinates": [polygon]}})
    boundaries.write_text(json.dumps({"type": "FeatureCollection", "features": features}), encoding="utf-8")
    server.rows["replay"] = [
        _trip("short", "2025-01-20T08:00:01", "2025-01-20T08:01:01", destination="1"),
        _trip("long", "2025-01-20T08:00:02", "2025-01-20T08:02:02", destination="2"),
    ] + [{**_trip(f"solo-{zone}", f"2025-01-20T08:00:0{zone}", f"2025-01-20T08:01:0{zone}", destination=str(zone)),
          "pickup_zone_id": str(zone)} for zone in range(3, 6)]
    config.pop("source")
    config.update(api=fixture["api"], datasets=fixture["datasets"], zones=fixture["zones"])
    config["storage"]["root"] = f"/mvp-test/{tag}"
    config["kafka"].update(topic=f"taxi-events-{tag}", alerts_topic=f"taxi-alerts-{tag}", trigger="1 second")


def main():
    config = load_config(ROOT / "configs/replay.example.yaml")
    tag = uuid4().hex[:12]
    config["replay"].update(scope_id=f"scope-{tag}", replay_id=f"replay-{tag}")
    config["baseline_scope_id"] = f"history-{tag}"
    store = ReplayStateStore.from_config(config)
    dsn = store.dsn
    start = parse_iso_timestamp("2025-01-20T08:00:00-05:00")
    with TemporaryDirectory() as temp, source_server() as server:
        fixture_config(config, server, Path(temp), tag)
        manifest = publish_datasets(config)["manifest_uri"]
    store.initialize()
    zones = load_manifest_zones(dsn, {**config, "zones_for_demo": [1, 2, 3, 4, 5]}, manifest)
    prepare_topics(config["kafka"])
    spark = build_spark("e2e-mvp", master="local[2]", conf={"spark.ui.enabled": "false", "spark.sql.shuffle.partitions": "2"})
    query = None
    try:
        batch = PostgresBatchRepository(store, config["baseline_scope_id"])
        history = load_manifest(spark, manifest)
        bootstrap_baseline(spark, batch, history, start, zones)
        assert batch.read_baseline_pair(store.scope_id, [(1, start)])[(1, start)]["all_days_batch_version"].startswith("seed")
        clock = FixedClock(start + timedelta(seconds=10))
        match_config = MatchingConfig(extension_duration=timedelta(seconds=120))
        pipeline = create_postgres_consumer(spark, config, store, start, zones, batch=batch)
        matching = pipeline.matching
        dispatch = DispatchService(matching, clock, match_config)
        query = pipeline.start()
        schedule = ScheduleRepository(dsn, scope_id=store.scope_id)
        with TaxiPublisher.from_config(config) as publisher, WebHDFS(config) as hdfs:
            requests = list(iter_requests(hdfs, manifest, store.replay_id, store.scope_id))
            for event in requests + [requests[0]]:
                publisher.publish(event)
            query.processAllAvailable()
            matching_tick(matching, clock, match_config)
            shared = [r for r in requests if r["pickup_zone_id"] == 1]
            for request in shared:
                rid = request["request_id"]
                response = dispatch.submit_consent(store.replay_id, rid, "consent", matching.get_request(
                    store.replay_id, rid,
                )["version"], f"consent-{rid}")
            assert response["trip"]["request_ids"] == [r["request_id"] for r in shared]
            for request in requests:
                if request["pickup_zone_id"] != 1:
                    rid = request["request_id"]
                    dispatch.start_solo(store.replay_id, rid, "solo-consent", matching.get_request(
                        store.replay_id, rid,
                    )["version"], f"solo-{rid}")
            assert sum(publish_pickup(schedule, publisher, clock) for _ in range(5)) == 4
            clock.advance(minutes=5)
            assert sum(publish_dropoff(schedule, publisher, clock) for _ in range(6)) == 5
            query.processAllAvailable()
        until = start + timedelta(minutes=30)
        clock.advance(minutes=25)
        replay_done = Future()
        replay_done.set_result(None)
        cutoffs = ReplayCutoffs(config, store, start)
        settings = BatchRunConfig(start, zones=zones)
        with ThreadPoolExecutor(1) as executor:
            drive_replay(cutoffs, pipeline, clock, query, Future(), replay_done, executor,
                         lambda: publish_pending_cutoffs(spark, cutoffs, settings, batch, history), until)
        http = create_postgres_server(config, store, host="127.0.0.1", port=0)
        Thread(target=http.serve_forever, daemon=True).start()
        try:
            path = f"/replays/{store.replay_id}/reconciliation"
            address = f"http://127.0.0.1:{http.server_port}{path}"
            with urlopen(f"{address}?{urlencode({'window_start': start.isoformat()})}", timeout=10) as response:
                found = json.load(response)
        finally:
            http.shutdown()
            http.server_close()
        assert found["batch_version"], found
        columns = ("request_count", "pickup_trip_count", "dropoff_request_count", "completed_trip_count", "shared_trip_count")
        assert all(row["reconciliation_status"] == "equal" for row in found["rows"]), found
        assert found["global"]["reconciliation_status"] == "equal", found["global"]
        assert [found["global"][f"stream_{column}"] for column in columns] == [5, 4, 5, 4, 1]
        totals = [sum(row[f"batch_{column}"] for row in found["rows"]) for column in columns]
        assert totals == [5, 4, 5, 4, 1], found
        assert next(row for row in found["rows"] if row["zone_id"] == 2)["stream_completed_trip_count"] == 1
        empty = pipeline.repository.read_reconciliation(store.scope_id, start + timedelta(minutes=15))
        assert len(empty["rows"]) == 5 and all(
            row["reconciliation_status"] == "equal" and all(row[f"batch_{column}"] == 0 for column in columns)
            for row in empty["rows"]
        ), empty
        old_run = batch.batch_run(store.scope_id, found["batch_version"])
        assert batch.begin_batch_run(store.scope_id, old_run["batch_version"], old_run) == "published"
        assert batch.read_latest_trend(store.scope_id, 1, until)["batch_version"] == empty["batch_version"]
        assert batch.read_baseline_pair(store.scope_id, [(1, until)])[(1, until)]["all_days_batch_version"] == empty["batch_version"]
        with TaxiPublisher.from_config(config) as publisher:
            late = dict(requests[0], event_id="late-after-final", request_id="late-after-final")
            ack = publisher.publish(late)
        query.processAllAvailable()
        decision = store.get("admission", (ack.topic, ack.partition, ack.offset))
        assert (decision["decision"], decision["reason"]) == ("quarantined", "late_after_final"), decision
        assert pipeline.repository.read_reconciliation(store.scope_id, start)["reconciliation_status"] == "equal"
        print("PASS: replay/dedup, dispatch, G14, scheduled empty closure, HDFS Batch and reconciliation", totals)
    finally:
        if query:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
