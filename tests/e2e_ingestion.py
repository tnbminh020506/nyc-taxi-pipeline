"""Chính's end-to-end check. Default: real Docker HDFS/Kafka; --local: contract doubles.

Use --reuse-services to run against already running Kafka and HDFS.

Run from a clean Python 3.13 environment with requirements-ingestion.txt installed.
The warehouse adapter below is a test double, not Bảo's PostgreSQL implementation.
"""
import argparse
import base64
import copy
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
from types import SimpleNamespace
from urllib.parse import parse_qs, urlencode, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from shapely.geometry import Point

from nyc_taxi_pipeline.ingestion.common import aware_time, write_json
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.ingestion.source_api.coordinates import load_boundaries
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.ingestion.hdfs_store.handoff import inspect_manifest
from nyc_taxi_pipeline.ingestion.hdfs_store.manifest import publish_datasets
from nyc_taxi_pipeline.ingestion.replay import iter_requests, publish_replay
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.ingestion.kafka_publisher.pickup import PickupLease, publish_pickup
from nyc_taxi_pipeline.ingestion.dropoff_simulator import DropoffLease, publish_dropoff
from nyc_taxi_pipeline.ingestion.event_archive import JournalLease, archive_journal, archive_poll, publish_snapshot
from nyc_taxi_pipeline.shared.clock import SimulationClock


# Local source and optional WebHDFS contract server.
def _zone(identifier, lon):
    shell = [[lon, 40], [lon + 0.1, 40], [lon + 0.1, 40.1], [lon, 40.1], [lon, 40]]
    return {"type": "Feature", "properties": {"LocationID": identifier},
            "geometry": {"type": "Polygon", "coordinates": [shell]}}


def _trip(identifier, pickup, dropoff="2025-01-20T08:10:00", destination="2"):
    return {"source_record_id": identifier, "pickup_at": pickup, "dropoff_at": dropoff,
            "pickup_zone_id": "1", "dropoff_zone_id": destination}


class FixtureServer(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.origin = f"http://127.0.0.1:{self.server_port}"
        self.files, self.committed = {}, []
        self.replicas = 2
        self.page_fault = None
        self.rows = {
            "history": [_trip("history-1", "2025-01-06T08:00:00", "2025-01-06T08:05:00")],
            "replay": [_trip("request-1", "2025-01-20T08:00:00"),
                       _trip("request-2", "2025-01-20T08:00:00"),
                       _trip("request-3", "2025-01-20T08:02:00", destination=None),
                       _trip("request-4", "2025-01-20T08:04:00")],
        }


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def _send(self, status, payload=None, redirect=None):
        self.send_response(status)
        if redirect:
            self.send_header("Location", redirect)
        if isinstance(payload, bytes):
            data = payload
            self.send_header("Content-Type", "application/octet-stream")
        else:
            data = json.dumps(payload).encode()
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _query(self, query, limit, offset):
        rows = self.server.rows["history" if "2025-01-06" in query else "replay"]
        if "count(*)" in query:
            self._send(200, [{"row_count": str(len(rows))}])
            return
        assert "ORDER BY tpep_pickup_datetime ASC, :id ASC" in query
        page = rows[offset:offset + limit]
        if len(rows) > 1 and offset > 0 and self.server.page_fault:
            page = page[:-1] if self.server.page_fault == "short" else [rows[0], *page[1:]]
        self._send(200, page)

    def _parts(self):
        url = urlsplit(self.path)
        return url.path, {key: values[0] for key, values in parse_qs(url.query).items()}

    def do_POST(self):
        length = int(self.headers["Content-Length"])
        payload = json.loads(self.rfile.read(length))
        page = payload["page"]
        size = page["pageSize"]
        self._query(payload["query"], size, (page["pageNumber"] - 1) * size)

    def do_GET(self):
        path, args = self._parts()
        if path == "/api":
            query, limit, offset = re.fullmatch(r"(.+) LIMIT (\d+) OFFSET (\d+)", args["$query"]).groups()
            self._query(query, int(limit), int(offset))
        elif path == "/data":
            self._send(200, self.server.files[args["path"]])
        elif path.startswith("/webhdfs/v1/"):
            name = path[len("/webhdfs/v1"):]
            value = self.server.files.get(name)
            if value is None:
                self._send(404, {"message": "File missing"})
            elif args["op"] == "OPEN":
                self._send(307, redirect=f"{self.server.origin}/data?{urlencode({'path': name})}")
            elif args["op"] == "GETFILESTATUS":
                self._send(200, {"FileStatus": {"length": len(value), "replication": 2}})
            elif args["op"] == "GETFILEBLOCKLOCATIONS":
                self._send(200, {"BlockLocations": {"BlockLocation": [
                    {"corrupt": False, "names": [f"replica-{i}" for i in range(self.server.replicas)]},
                ]}})

    def do_PUT(self):
        path, args = self._parts()
        if path == "/data":
            self.server.files[args["path"]] = self.rfile.read(int(self.headers["Content-Length"]))
            self._send(201)
            return
        name = path[len("/webhdfs/v1"):]
        if args["op"] == "MKDIRS":
            self._send(200, {"boolean": True})
        elif args["op"] == "CREATE":
            self._send(307, redirect=f"{self.server.origin}/data?{urlencode({'path': name})}")
        elif args["op"] == "RENAME":
            destination = args["destination"]
            if destination in self.server.files:
                self._send(200, {"boolean": False})
                return
            self.server.files[destination] = self.server.files.pop(name)
            self.server.committed.append(destination)
            self._send(200, {"boolean": True})

    def do_DELETE(self):
        path, args = self._parts()
        assert args["recursive"] == "false"
        self.server.files.pop(path[len("/webhdfs/v1"):], None)
        self._send(200, {"boolean": True})


@contextmanager
def source_server():
    with FixtureServer() as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join()


def ingestion_config(tmp_path, server):
    lookup, geo = tmp_path / "lookup.csv", tmp_path / "zones.geojson"
    lookup.write_text("LocationID,Zone,Borough\n1,A,NYC\n2,B,NYC\n", encoding="utf-8")
    geo.write_text(json.dumps({"type": "FeatureCollection", "features": [_zone(1, -74.1), _zone(2, -73.9)]}),
                   encoding="utf-8")
    return {
        "_root": tmp_path, "workspace_root": ".", "business_timezone": "America/New_York",
        "api": {"endpoint": server.origin + "/api", "dataset_id": "fixture", "source_version": "1", "page_size": 2},
        "datasets": {
            "history": {"range_start": "2025-01-06T08:00:00-05:00", "range_end": "2025-01-06T10:00:00-05:00"},
            "replay": {"range_start": "2025-01-20T08:00:00-05:00", "range_end": "2025-01-20T10:00:00-05:00"},
        },
        "storage": {"fs_uri": "hdfs://namenode:8020", "webhdfs_url": server.origin,
                    "root": "/demo", "replication_wait_seconds": 0},
        "zones": {
            "zone_lookup": {"source": str(lookup), "source_id": "lookup", "source_version": "1"},
            "zone_boundaries": {"source": str(geo), "source_id": "zones", "source_version": "1"},
        },
    }


class LocalBroker:
    """Minimal Kafka contract double used only with --local."""
    def __init__(self, topic):
        self.topic, self.records, self.next_offset, self.committed_offset = topic, [], 0, None

    def send(self, topic, *, key, value):
        offset = len(self.records)
        self.records.append(SimpleNamespace(topic=topic, partition=0, offset=offset,
                            key=key, value=value, timestamp=0, headers=[]))
        return SimpleNamespace(get=lambda **_: SimpleNamespace(topic=topic, partition=0, offset=offset))

    def poll(self, **_):
        records = self.records[self.next_offset:]
        self.next_offset = len(self.records)
        return {TopicPartition(self.topic, 0): records} if records else {}

    def assignment(self):
        return {TopicPartition(self.topic, 0)}

    def seek(self, partition, offset):
        self.next_offset = offset

    def commit(self, *, offsets):
        self.committed_offset = offsets[TopicPartition(self.topic, 0)].offset

    def committed(self, partition):
        return self.committed_offset


class RecordedPublisher:
    """Inject a delivery failure and keep the acknowledged payloads for readback."""
    def __init__(self, publisher):
        self.publisher, self.events, self.fail_next = publisher, [], False

    def publish(self, event):
        if self.fail_next:
            self.fail_next = False
            raise TimeoutError("injected broker failure")
        metadata = self.publisher.publish(event)
        self.events.append(event)
        return metadata


class Schedule:
    """Persistent SQLite test adapter for the warehouse's lease/ack contract."""
    def __init__(self, path, requests):
        self.connection = sqlite3.connect(path)
        self.connection.execute("CREATE TABLE IF NOT EXISTS acks (id TEXT PRIMARY KEY)")
        first, second = requests[:2]
        self.started = max(aware_time(row["requested_at"]) for row in requests)
        self.pickup = {
            "schema_version": 2, "event_type": "pickup_completed", "source_kind": "dispatch",
            "event_id": "pickup-event", "outbox_id": "pickup-outbox", "trip_id": "shared-trip",
            "scope_id": "scope", "replay_id": "demo", "trip_mode": "shared",
            "request_ids": [first["request_id"], second["request_id"]],
            "event_at": self.started.isoformat(), "picked_up_at": self.started.isoformat(),
            **{key: first[key] for key in ("pickup_zone_id", "pickup_lat", "pickup_lon")},
        }
        self.dropoffs = []
        for index, request in enumerate((first, second)):
            duration = request["source_duration_seconds"]
            self.dropoffs.append(DropoffLease(f"lease-{index}", {
                "event_id": f"dropoff-{index}", "scheduled_event_id": f"schedule-{index}",
                "trip_id": "shared-trip", "request_id": request["request_id"],
                "scope_id": "scope", "replay_id": "demo",
                **{key: request[key] for key in ("dropoff_zone_id", "dropoff_lat", "dropoff_lon")},
            }, self.started, self.started + timedelta(seconds=duration), duration, True))
        self.fail_ack = False

    def done(self, identifier):
        return self.connection.execute("SELECT 1 FROM acks WHERE id = ?", [identifier]).fetchone() is not None

    def claim_pickup(self, **_):
        return None if self.done("pickup") else PickupLease("pickup-lease", self.pickup)

    def acknowledge_pickup(self, outbox_id, lease_token, ack):
        assert outbox_id == "pickup-outbox" and lease_token == "pickup-lease" and ack.offset >= 0
        if self.fail_ack:
            raise RuntimeError("injected crash after Kafka ack")
        with self.connection:
            self.connection.execute("INSERT INTO acks VALUES ('pickup')")

    def claim_dropoff(self, *, now, **_):
        return next((work for work in self.dropoffs if self.done("pickup")
                     and work.due_at <= now and not self.done(work.event["scheduled_event_id"])), None)

    def acknowledge_dropoff(self, scheduled_event_id, lease_token, ack):
        assert ack.offset >= 0
        with self.connection:
            self.connection.execute("INSERT INTO acks VALUES (?)", [scheduled_event_id])

    def quarantine_dropoff(self, *args):
        raise AssertionError(f"Valid fixture was quarantined: {args}")


class Journal:
    """Test adapter supplying processing admission decisions and dispatch journal."""
    def __init__(self, topic, events):
        seen = set()
        self.entries = [{"kind": "journal", "entry_id": "dispatch", "scope_id": "scope", "replay_id": "demo"}]
        for offset, event in enumerate(events):
            duplicate = event["event_id"] in seen
            seen.add(event["event_id"])
            self.entries.append({
                "kind": "admission", "entry_id": f"admission-{offset}", "scope_id": "scope", "replay_id": "demo",
                "policy_version": "e2e-v1", "topic": topic, "partition": 0, "offset": offset,
                "event_id": event["event_id"], "event_at": event["event_at"],
                "ingested_at": event["event_at"], "decision": "duplicate" if duplicate else "accepted",
                "reason": "duplicate_id" if duplicate else "fixture_in_range",
            })

    def claim_journal(self, **_):
        return [JournalLease("journal-lease", entry) for entry in self.entries]

    def acknowledge_journal(self, entries, receipt):
        identifiers = {identifier for identifier, _ in entries}
        self.entries = [entry for entry in self.entries if entry["entry_id"] not in identifiers]


def expect_failure(kind, operation):
    try:
        operation()
    except kind:
        return
    raise AssertionError(f"Expected {kind.__name__}")


def source_and_replay(config, stage, server):
    """01–03: exercise CLI handoff, retry and deterministic request construction."""
    path, status = stage / "config.yaml", stage / "publication.json"
    path.write_text(yaml.safe_dump({key: value for key, value in config.items() if key != "_root"}), encoding="utf-8")
    subprocess.run([sys.executable, str(ROOT / "scripts/run_ingestion.py"), "--config", str(path),
                    "--status-file", str(status)], check=True, stdout=subprocess.DEVNULL, timeout=120)
    manifest = json.loads(status.read_bytes())
    assert publish_datasets(config)["manifest_uri"] == manifest["manifest_uri"]
    # A short/duplicated API page must fail before publishing a ready manifest.
    for fault in ("short", "duplicate"):
        server.page_fault = fault
        failed = copy.deepcopy(config)
        failed["storage"]["root"] += "/invalid-" + fault
        failed_status = stage / (fault + ".json")
        try:
            expect_failure(ValueError, lambda: publish_datasets(failed, ["replay"], status_path=failed_status))
            assert json.loads(failed_status.read_bytes())["status"] == "failed"
        finally:
            server.page_fault = None
    with WebHDFS(config) as store:
        assert len(inspect_manifest(store, manifest["manifest_uri"])["datasets"]) == 4
        events = list(iter_requests(store, manifest["manifest_uri"], "demo", "scope"))
        assert events == list(iter_requests(store, manifest["manifest_uri"], "demo", "scope"))
    assert len(events) == len({event["event_id"] for event in events}) == 4
    assert events[0]["source_duration_seconds"] == 600
    assert events[2]["dropoff_zone_id"] is None and "matching_error" in events[2]
    polygons = load_boundaries(Path(config["zones"]["zone_boundaries"]["source"]))
    assert all(polygons[1].contains(Point(event["pickup_lon"], event["pickup_lat"])) for event in events)
    output = stage / "events.jsonl"
    subprocess.run([sys.executable, str(ROOT / "scripts/replay_taxi_stream.py"), "--config", str(path),
                    "--manifest", manifest["manifest_uri"], "--scope-id", "scope", "--replay-id", "demo",
                    "--dry-run", "--output", str(output)], check=True, stdout=subprocess.DEVNULL, timeout=120)
    assert [json.loads(line) for line in output.read_bytes().splitlines()] == events
    # The second supported source path: normalize a small original TLC Parquet.
    original = stage / "yellow_tripdata_2025-01.parquet"
    pq.write_table(pa.table({"tpep_pickup_datetime": [datetime(2025, 1, 6, 8), datetime(2025, 1, 20, 8)],
                            "tpep_dropoff_datetime": [datetime(2025, 1, 6, 8, 10), datetime(2025, 1, 20, 8, 10)],
                            "PULocationID": [1, 1], "DOLocationID": [2, 2]}), original)
    tlc = copy.deepcopy(config)
    tlc["source"] = {"kind": "tlc_parquet", "source_id": "tlc-fixture", "source_version": "1",
                     "files": {"2025-01": str(original)}}
    tlc["storage"]["root"] += "/tlc"
    assert sum(entry["row_count"] for entry in publish_datasets(tlc, ["history", "replay"])["datasets"]) == 2
    return events, manifest["manifest_uri"]


def lifecycle(publisher, requests, stage):
    """04–05: verify ack ordering and recover the same scheduled work after restart."""
    clock = SimpleNamespace(now=lambda: aware_time("2025-01-20T18:00:00Z"), wait_until=lambda _: None)
    assert publish_replay(requests, publisher, clock) == 4
    schedule_path = stage / "schedule.sqlite"
    schedule = Schedule(schedule_path, requests)
    assert not publish_dropoff(schedule, publisher, clock)
    publisher.fail_next = True
    expect_failure(TimeoutError, lambda: publish_pickup(schedule, publisher, clock))
    assert not schedule.done("pickup")
    schedule.fail_ack = True
    expect_failure(RuntimeError, lambda: publish_pickup(schedule, publisher, clock))
    schedule.connection.close()
    schedule = Schedule(schedule_path, requests)
    try:
        assert not publish_dropoff(schedule, publisher, clock)
        assert publish_pickup(schedule, publisher, clock)
        assert not publish_pickup(schedule, publisher, clock)
        assert publish_dropoff(schedule, publisher, clock)
        assert publish_dropoff(schedule, publisher, clock)
        assert not publish_dropoff(schedule, publisher, clock)
    finally:
        schedule.connection.close()
    publisher.publish(requests[0])  # Explicit replay retry must retain the original ID.
    assert len(publisher.events) == 9 and len({event["event_id"] for event in publisher.events}) == 7
    assert publisher.events[4] == publisher.events[5]
    assert len({event["request_id"] for event in publisher.events if event["event_type"] == "dropoff_completed"}) == 2
    elapsed = [0.0]
    simulation = SimulationClock("2025-01-20T13:00:00Z", "2025-01-20T13:00:00Z", 2,
                                 wall_now=lambda: aware_time("2025-01-20T13:00:00Z"),
                                 monotonic=lambda: elapsed[0], sleep=lambda seconds: elapsed.__setitem__(0, elapsed[0] + seconds))
    simulation.wait_until("2025-01-20T13:05:00Z")
    assert elapsed[0] == 150  # The shared clock advances without source events.


def archive_and_readback(consumer, store, root, topic, events):
    """06: HDFS failure blocks Kafka commit; snapshot needs matching admission metadata."""
    partition = TopicPartition(topic, 0)

    class UnavailableStore:
        def put(self, *args):
            raise OSError("injected HDFS write failure")

    deadline = time.monotonic() + 60
    while True:
        try:
            archive_poll(consumer, UnavailableStore(), root)
        except OSError:
            break
        if time.monotonic() > deadline:
            raise AssertionError("No Kafka data arrived for the archive failure check")
    assert consumer.committed(partition) in (None, 0)
    receipts = []
    while sum(item["row_count"] for item in receipts) < len(events):
        assert time.monotonic() < deadline, "Archive timed out"
        receipts.extend(archive_poll(consumer, store, root))
    assert consumer.committed(partition) == len(events)
    archived = []
    for receipt in receipts:
        assert receipt["status"] == "committed"
        with store.open(receipt["hdfs_path"]) as response:
            archived.extend(json.loads(base64.b64decode(json.loads(line)["value_base64"]))
                            for line in response.content.splitlines())
    assert archived == events
    spec = {"scope_id": "scope", "replay_id": "demo", "admission_policy_version": "e2e-v1",
            "cutoff": "2025-01-20T18:00:00Z", "coverage": {
                "status": "confirmed", "range_start": "2025-01-20T13:00:00Z", "range_end": "2025-01-20T18:00:00Z",
            },
            "archive_offset_ranges": [{"topic": topic, "partition": 0, "offset_start": 0, "offset_end": len(events)}],
            "receipt_uris": [receipt["receipt_uri"] for receipt in receipts]}
    expect_failure(ValueError, lambda: publish_snapshot(store, root, spec))
    journal = Journal(topic, events)
    spec["receipt_uris"].extend(item["receipt_uri"] for item in archive_journal(journal, store, root))
    assert not journal.entries
    snapshot = publish_snapshot(store, root, spec)
    assert snapshot == publish_snapshot(store, root, spec)
    return snapshot["snapshot_uri"]


def check_environment(local, *, manage_compose):
    if sys.version_info[:2] != (3, 13):
        raise RuntimeError("Use Python 3.13; see docs/ingestion-report.md")
    result = {"python": sys.version.split()[0], "services": "contract doubles" if local else "real HDFS/Kafka"}
    java = shutil.which("java")
    if not java and os.environ.get("JAVA_HOME"):
        java = str(Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if os.name == "nt" else "java"))
    if java:
        version = subprocess.run([java, "-version"], capture_output=True, text=True, check=True, timeout=10)
        result["java"] = (version.stdout + version.stderr).strip().splitlines()[0]
    if not local and not re.search(r'version "17\.', result.get("java", "")):
        raise RuntimeError("Set JAVA_HOME/PATH to JDK 17; see docs/ingestion-report.md")
    if manage_compose:
        if not shutil.which("docker"):
            raise RuntimeError("Docker with Compose v2 is missing; real HDFS/Kafka cannot run. See docs/ingestion-report.md")
        subprocess.run(["docker", "info"], check=True, capture_output=True, timeout=30)
        subprocess.run(["docker", "compose", "version"], check=True, capture_output=True, timeout=10)
    return result


@contextmanager
def messaging(config, topic, local):
    if local:
        broker = LocalBroker(topic)
        yield RecordedPublisher(TaxiPublisher(broker, topic)), broker
        return
    servers = config["kafka"]["bootstrap_servers"]
    admin = KafkaAdminClient(bootstrap_servers=servers)
    consumer = None
    try:
        admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
        consumer = KafkaConsumer(bootstrap_servers=servers, group_id=topic, enable_auto_commit=False,
                                 auto_offset_reset="earliest")
        consumer.assign([TopicPartition(topic, 0)])
        consumer.seek_to_beginning()
        with TaxiPublisher.from_config(config) as publisher:
            yield RecordedPublisher(publisher), consumer
    finally:
        if consumer is not None:
            consumer.close()
        try:
            admin.delete_topics([topic])
        finally:
            admin.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--local", action="store_true", help="Contract check with HTTP/Kafka doubles")
    mode.add_argument("--reuse-services", action="store_true",
                      help="Use Kafka and HDFS endpoints from --config without starting or stopping Compose")
    parser.add_argument("--config", type=Path, default=ROOT / "configs/hdfs-v2.example.yaml")
    parser.add_argument("--report", type=Path, default=ROOT / "output/ingestion-e2e/report.json")
    args = parser.parse_args()
    manage_compose = not (args.local or args.reuse_services)
    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("kafka").setLevel(logging.ERROR)
    report = {"status": "running", "mode": "local_contract" if args.local else "real_services",
              "warehouse": "SQLite schedule test adapter; no PostgreSQL integration",
              "source": "deterministic local API and TLC Parquet fixtures", "modules": []}
    compose_commands = []
    try:
        report["environment"] = check_environment(args.local, manage_compose=manage_compose)
        if manage_compose:
            compose = ["docker", "compose", "-p", "taxi-ingestion-review-" + uuid.uuid4().hex[:8],
                       "-f", str(ROOT / "docker-compose.hdfs.yml"),
                       "-f", str(ROOT / "docker-compose.ingestion.yml")]
            compose_commands.append(compose)
            subprocess.run(compose + ["up", "-d", "--wait", "--wait-timeout", "240"], check=True, timeout=300)
        with TemporaryDirectory(prefix="taxi-e2e-") as directory, source_server() as server:
            stage = Path(directory)
            config = ingestion_config(stage, server)
            if not args.local:
                actual = load_config(args.config)
                config.update(storage=actual["storage"], kafka=actual["kafka"])
            config["storage"]["root"] = "/ingestion-e2e/" + uuid.uuid4().hex
            topic = "ingestion-e2e-" + uuid.uuid4().hex
            config.setdefault("kafka", {})["topic"] = topic
            requests, report["manifest_uri"] = source_and_replay(config, stage, server)
            report["modules"].extend(["01 source", "02 HDFS/manifest", "03 replay"])
            with messaging(config, topic, args.local) as (publisher, consumer):
                lifecycle(publisher, requests, stage)
                report["modules"].extend(["04 Kafka/pickup", "05 dropoff"])
                with WebHDFS(config) as store:
                    report["snapshot_uri"] = archive_and_readback(consumer, store, config["storage"]["root"], topic, publisher.events)
                report["messages"], report["unique_events"] = 9, 7
                report["modules"].append("06 archive/snapshot")
        report["status"] = "passed"
    except Exception as error:
        report.update(status="failed", error=f"{type(error).__name__}: {error}")
        logging.exception("End-to-end check failed")
        for compose in compose_commands:
            try:
                subprocess.run(compose + ["logs", "--no-color", "--tail", "100"], timeout=30)
            except Exception:
                logging.exception("Could not collect service logs")
    finally:
        for compose in reversed(compose_commands):
            try:
                subprocess.run(compose + ["down", "--volumes"], check=True, timeout=60)
            except Exception as error:
                report.update(status="failed", cleanup_error=str(error))
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        write_json(args.report, report)
    print(json.dumps(report, indent=2))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
