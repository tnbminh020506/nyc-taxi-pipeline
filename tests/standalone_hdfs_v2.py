"""Exercise the manifest-v2 handoff against a real two-DataNode HDFS cluster."""

import argparse
import base64
import copy
import json
import logging
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient

from nyc_taxi_pipeline.ingestion.common import aware_time, write_json
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.event_archive import archive_poll, publish_snapshot
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.ingestion.manifest import publish_datasets, ready_entry
from nyc_taxi_pipeline.ingestion.replay import ensure_topic, iter_requests
from nyc_taxi_pipeline.ingestion.split import balanced_ranges


def _fixture(config, stage, rows):
    source = stage / "yellow_tripdata_2025-01.parquet"
    with duckdb.connect(config={"memory_limit": "512MB", "threads": 2}) as connection:
        connection.execute("""
            CREATE TABLE stress_source AS
                SELECT TIMESTAMP '2025-01-01' + i * INTERVAL 1 SECOND AS tpep_pickup_datetime,
                       TIMESTAMP '2025-01-01' + (i + 600) * INTERVAL 1 SECOND AS tpep_dropoff_datetime,
                       161::INTEGER AS PULocationID, 230::INTEGER AS DOLocationID,
                       md5(i::VARCHAR) AS diagnostic_payload
                FROM range(?) AS records(i)
        """, [rows])
        connection.execute("COPY stress_source TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(source)])
    lookup = stage / "lookup.csv"
    lookup.write_text("LocationID,Zone,Borough\n161,A,Manhattan\n230,B,Manhattan\n", encoding="utf-8")
    boundaries = stage / "zones.geojson"
    features = []
    for identifier, lon in ((161, -74.1), (230, -73.9)):
        ring = [[lon, 40], [lon + .05, 40], [lon + .05, 40.05], [lon, 40.05], [lon, 40]]
        features.append({"type": "Feature", "properties": {"LocationID": identifier},
                         "geometry": {"type": "Polygon", "coordinates": [ring]}})
    write_json(boundaries, {"type": "FeatureCollection", "features": features})
    config["source"] = {"kind": "tlc_parquet", "source_id": "synthetic-hdfs-v2",
                        "source_version": "fixture-v1", "files": {"2025-01": str(source)}}
    for role, path in (("zone_lookup", lookup), ("zone_boundaries", boundaries)):
        config["zones"][role].update(source=str(path), source_id=f"fixture-{role}", source_version="fixture-v1",
                                    format="csv" if role == "zone_lookup" else "geojson")
    config["datasets"], split = balanced_ranges(config, [source],
                                                "2025-01-01T00:00:00-05:00", "2025-02-01T00:00:00-05:00")
    return source, split


def _consumer_read(config, manifest_uri, destination, label):
    path = destination / f"consumer-{label}.yaml"
    values = {key: value for key, value in config.items() if key != "_root"}
    path.write_text(yaml.safe_dump(values), encoding="utf-8")
    report_path = destination / f"consumer-{label}.json"
    subprocess.run([sys.executable, str(ROOT / "scripts/inspect_hdfs_manifest.py"),
                    "--config", str(path), "--manifest", manifest_uri, "--report", str(report_path)],
                   check=True, stdout=subprocess.DEVNULL, timeout=300)
    return json.loads(report_path.read_bytes())


def _replicas(config, manifest):
    artifacts = {}
    with WebHDFS(config) as store:
        artifacts[manifest["manifest_uri"]] = None
        for entry in manifest["datasets"]:
            artifacts[entry["raw_path"]] = None
            if entry.get("original_source"):
                original = entry["original_source"]
                artifacts[original["uri"]] = original["sha256"]
            if entry.get("parquet_path"):
                artifacts[entry["parquet_path"]] = entry["parquet_sha256"]
                for item in store.json(entry["raw_path"])["files"]:
                    artifacts[item["uri"]] = item["sha256"]
        proof = []
        for uri, expected in artifacts.items():
            blocks = store.wait_replicas(uri)
            checksum = store.sha256(uri)
            if expected and checksum != expected:
                raise AssertionError(f"Checksum mismatch for {uri}")
            proof.append({
                "uri": uri, "bytes": store.status(uri)["length"], "sha256": checksum,
                "block_count": len(blocks),
                "minimum_live_replicas": min((len(set(block["names"])) for block in blocks), default=2),
                "data_nodes": sorted({name for block in blocks for name in block["names"]}),
            })
    return proof


def _events(requests, scope, replay):
    selected = requests[:4]
    timestamp = max(aware_time(item["requested_at"]) for item in selected) + timedelta(seconds=30)
    trip_id = f"{replay}-shared-trip"
    pickup = {
        "schema_version": 2, "source_kind": "dispatch", "event_type": "pickup_completed",
        "scope_id": scope, "replay_id": replay, "trip_id": trip_id, "event_id": f"{trip_id}-pickup",
        "outbox_id": f"{trip_id}-outbox", "event_at": timestamp.isoformat(), "picked_up_at": timestamp.isoformat(),
        "request_ids": [item["request_id"] for item in selected[:2]], "trip_mode": "shared",
        **{key: selected[0][key] for key in ("pickup_zone_id", "pickup_lat", "pickup_lon")},
    }
    dropoffs = []
    for index, request in enumerate(selected[:2], start=1):
        completed = (timestamp + timedelta(seconds=600 * index)).isoformat()
        dropoffs.append({
            "schema_version": 2, "source_kind": "simulator", "event_type": "dropoff_completed",
            "scope_id": scope, "replay_id": replay, "trip_id": trip_id, "request_id": request["request_id"],
            "event_id": f"{trip_id}-dropoff-{index}", "scheduled_event_id": f"{trip_id}-schedule-{index}",
            "event_at": completed, "completed_at": completed,
            "dropoff_zone_id": request["dropoff_zone_id"], "dropoff_lat": request["dropoff_lat"],
            "dropoff_lon": request["dropoff_lon"],
        })
    return [*selected, pickup, *dropoffs, selected[0]]


def _kafka_archive(config, events):
    topic = "hdfs-v2-" + uuid.uuid4().hex
    settings = copy.deepcopy(config)
    settings["kafka"]["topic"] = topic
    servers = settings["kafka"]["bootstrap_servers"]
    ensure_topic(servers, topic)
    partition = TopicPartition(topic, 0)
    consumer = KafkaConsumer(bootstrap_servers=servers, group_id=topic, enable_auto_commit=False,
                             auto_offset_reset="earliest")
    try:
        with TaxiPublisher.from_config(settings) as publisher:
            for event in events:
                publisher.publish(event)
        consumer.assign([partition])
        consumer.seek_to_beginning()
        receipts = []
        deadline = time.monotonic() + 60
        with WebHDFS(settings) as store:
            while sum(item["row_count"] for item in receipts) < len(events):
                if time.monotonic() > deadline:
                    raise AssertionError("Kafka archive did not receive all acknowledged events")
                receipts.extend(archive_poll(consumer, store, config["storage"]["root"]))
            values = []
            for receipt in receipts:
                with store.open(receipt["hdfs_path"]) as response:
                    for line in response.content.splitlines():
                        values.append(json.loads(base64.b64decode(json.loads(line)["value_base64"])))
            if values != events:
                raise AssertionError("HDFS raw archive differs from the acknowledged Kafka payloads")
            if consumer.committed(partition) != len(events):
                raise AssertionError("Archive Kafka commit is missing")
            spec = {
                "scope_id": events[0]["scope_id"], "replay_id": events[0]["replay_id"],
                "admission_policy_version": "acceptance-pending",
                "cutoff": max(aware_time(event["event_at"]) for event in events).isoformat(),
                "coverage": {"status": "pending", "reason": "processing_admission_not_supplied"},
                "archive_offset_ranges": [{"topic": topic, "partition": 0,
                                          "offset_start": 0, "offset_end": len(events)}],
                "receipt_uris": [item["receipt_uri"] for item in receipts],
            }
            snapshot = publish_snapshot(store, config["storage"]["root"], spec)
        return {"messages_received": len(values), "unique_event_ids": len({item["event_id"] for item in values}),
                "event_types": sorted({item["event_type"] for item in values}),
                "payload_readback_matches": True, "archive_receipts": receipts,
                "snapshot_uri": snapshot["snapshot_uri"], "snapshot_coverage": snapshot["coverage"]}
    finally:
        consumer.close()
        admin = KafkaAdminClient(bootstrap_servers=servers)
        try:
            admin.delete_topics([topic])
        finally:
            admin.close()


def _faults(config, manifest, output, compose):
    with WebHDFS(config) as store:
        replay = ready_entry(store.json(manifest["manifest_uri"]), "replay")
    subprocess.run(compose + ["stop", "datanode-2"], check=True, timeout=60)
    try:
        deadline = time.monotonic() + 90
        with WebHDFS(config) as store:
            while True:
                blocks = store.blocks(replay["parquet_path"])
                if blocks and all(len(set(block["names"])) == 1 for block in blocks):
                    break
                if time.monotonic() > deadline:
                    raise AssertionError("NameNode did not detect the stopped DataNode")
                time.sleep(1)
        _consumer_read(config, manifest["manifest_uri"], output, "one-datanode")
        failed = copy.deepcopy(config)
        failed["storage"].update(root=config["storage"]["root"] + "/blocked", replication_wait_seconds=2)
        # The source file for this role remains in HDFS and is read into a test-owned temporary directory.
        with TemporaryDirectory(prefix="taxi-failure-") as directory:
            path = Path(directory) / "lookup.csv"
            entry = ready_entry(manifest, "zone_lookup")
            with WebHDFS(config) as store:
                store.download(entry["raw_path"], path, entry["raw_sha256"])
            failed["zones"]["zone_lookup"]["source"] = str(path)
            status_path = output / "underreplicated.json"
            try:
                publish_datasets(failed, ["zone_lookup"], status_path=status_path)
            except ValueError as error:
                if "not replicated" not in str(error):
                    raise
            else:
                raise AssertionError("Under-replicated publication was incorrectly marked ready")
        if json.loads(status_path.read_bytes())["status"] != "failed":
            raise AssertionError("Failed publication did not record a failed status")
    finally:
        subprocess.run(compose + ["start", "datanode-2"], check=True, timeout=60)
    with WebHDFS(config) as store:
        store.wait_replicas(replay["parquet_path"])
    subprocess.run(compose + ["restart"], check=True, timeout=120)
    subprocess.run(compose + ["up", "-d", "--wait", "--wait-timeout", "240"], check=True, timeout=300)
    _consumer_read(config, manifest["manifest_uri"], output, "cluster-restart")
    return {"read_with_one_datanode": True, "underreplicated_publish_rejected": True,
            "replicas_restored": True, "read_after_full_cluster_restart": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "configs/hdfs-v2.example.yaml")
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--live-tlc", action="store_true", help="Use real TLC/zone sources from the supplied config")
    parser.add_argument("--fault-test", action="store_true")
    parser.add_argument("--report", type=Path, default=ROOT / "output/hdfs-v2/report.json")
    args = parser.parse_args()
    if not 10000 <= args.rows <= 2000000:
        parser.error("--rows must be 10000..2000000")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    config = load_config(args.config)
    output = args.report.resolve().parent
    output.mkdir(parents=True, exist_ok=True)
    identifier = uuid.uuid4().hex
    config["storage"].update(root=f"/nyc-taxi-v2-acceptance/{identifier}", block_size=1024 * 1024)
    compose = ["docker", "compose", "-p", "taxi-hdfs-v2", "-f", str(ROOT / "docker-compose.hdfs.yml")]
    report = {"status": "running", "guide_commit": "29e5954", "started_at": datetime.now(timezone.utc).isoformat(),
              "source_mode": "real_tlc_https" if args.live_tlc else "synthetic",
              "replication_required": 2, "fault_test_requested": args.fault_test}
    try:
        with TemporaryDirectory(prefix="taxi-v2-producer-") as directory:
            if not args.live_tlc:
                _, report["split_plan"] = _fixture(config, Path(directory), args.rows)
            manifest = publish_datasets(config, status_path=output / "publication.json")
            if not args.live_tlc:
                actual = sum(entry["row_count"] for entry in manifest["datasets"] if entry.get("parquet_path"))
                if actual != args.rows:
                    raise AssertionError(f"Publication lost source rows: {actual} != {args.rows}")
            repeated = publish_datasets(config)
            if repeated["manifest_uri"] != manifest["manifest_uri"]:
                raise AssertionError("Retry changed an unchanged publication")
        # All producer source/staging files are now gone in synthetic mode.
        report["manifest_uri"] = manifest["manifest_uri"]
        report["datasets"] = manifest["datasets"]
        report["replication_proof"] = _replicas(config, manifest)
        report["independent_consumer"] = _consumer_read(config, manifest["manifest_uri"], output, "fresh-process")
        report["idempotent_publication"] = True
        with WebHDFS(config) as store:
            samples = []
            for event in iter_requests(store, manifest["manifest_uri"], identifier, identifier):
                # Keep a bounded replay sample for the three-type Kafka/archive contract.
                if event.get("dropoff_zone_id") is not None and event.get("dropoff_lat") is not None:
                    samples.append(event)
                if len(samples) == 4:
                    break
        if len(samples) != 4:
            raise AssertionError("Need four matching-eligible replay examples")
        report["kafka_archive_v2"] = _kafka_archive(config, _events(samples, identifier, identifier))
        if args.fault_test:
            report["fault_tests"] = _faults(config, manifest, output, compose)
        fsck = subprocess.run(compose + ["exec", "-T", "namenode", "hdfs", "fsck",
                                         config["storage"]["root"], "-files", "-blocks", "-locations"],
                              check=True, capture_output=True, text=True, timeout=120)
        (output / "fsck.txt").write_text(fsck.stdout, encoding="utf-8")
        if "HEALTHY" not in fsck.stdout:
            raise AssertionError("HDFS fsck did not report HEALTHY")
        report["fsck_healthy"] = True
        report["status"] = "passed"
    except Exception as error:
        logging.exception("HDFS v2 acceptance failed")
        report.update(status="failed", error_type=type(error).__name__, error=str(error))
    finally:
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        write_json(args.report, report)
    print(json.dumps({"status": report["status"], "report": str(args.report)}))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
