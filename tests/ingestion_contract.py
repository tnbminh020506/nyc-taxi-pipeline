# Bản chép phần logic của ingestion mà kho điều phối và e2e phải khớp, vì nhánh này chưa có các module đó.
# Nguồn: nhánh origin/demo/ingestion, commit 7aa1cfd, trong src/nyc_taxi_pipeline/ingestion/:
#   kafka_publisher/__init__.py (event_key, _require_ids, _require_point),
#   kafka_publisher/pickup.py (KafkaAck, publish_pickup), dropoff_simulator/__init__.py (publish_dropoff),
#   common.py (aware_time, json_bytes, stable_id, file_sha256), source_api/schema.py (zone_id),
#   event_archive/__init__.py (_raw_record, _write_segment, _event_segment, archive_journal,
#   _validate_admission, publish_snapshot, _read_admission). Kho HDFS thay bằng :class:`LocalStore`.
# Khi ghép nhánh, thay tệp này bằng import module thật.
from __future__ import annotations

import base64
import hashlib
import json
import math
import shutil
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

EVENT_TIMES = {
    "ride_requested": "requested_at", "pickup_completed": "picked_up_at", "dropoff_completed": "completed_at",
}


def aware_time(value):
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"Timestamp must include an offset: {value}")
    return parsed.astimezone(timezone.utc)


def zone_id(value):
    if isinstance(value, bool) or not str(value).isascii() or not str(value).isdigit():
        return None
    number = int(value)
    return number if 0 < number <= 2147483647 else None


def _require_ids(event, *fields):
    for key in fields:
        if not isinstance(event.get(key), str) or not event[key].strip():
            raise ValueError(f"Event requires nonempty {key}")


def _require_point(event, leg, *, zone_optional=False):
    zone, lat, lon = (event[f"{leg}_{name}"] for name in ("zone_id", "lat", "lon"))
    if not (zone_optional and zone is None) and (type(zone) is not int or zone_id(zone) is None):
        raise ValueError(f"Invalid {leg} zone")
    if lat is None and lon is None:
        return
    if (type(lat) not in (int, float) or type(lon) not in (int, float)
            or not -90 <= lat <= 90 or not -180 <= lon <= 180):
        raise ValueError(f"Invalid {leg} WGS84 coordinates")


def event_key(event):
    _require_ids(event, "event_id", "replay_id", "scope_id", "event_type")
    kind = event["event_type"]
    if (event.get("schema_version") != 2 or kind not in EVENT_TIMES
            or event.get("source_kind") not in ("nyc_replay", "simulator", "dispatch")):
        raise ValueError("Expected a v2 taxi event with a supported type and source_kind")
    if aware_time(event["event_at"]) != aware_time(event[EVENT_TIMES[kind]]):
        raise ValueError("event_at must equal the business timestamp")
    if kind == "ride_requested":
        _require_ids(event, "request_id")
        _require_point(event, "pickup")
        _require_point(event, "dropoff", zone_optional=True)
        duration = event.get("source_duration_seconds")
        if duration is not None and (type(duration) not in (int, float) or not math.isfinite(duration) or duration < 0):
            raise ValueError("Invalid source_duration_seconds")
        if type(event.get("coordinates_simulated")) is not bool:
            raise ValueError("Request requires coordinates_simulated")
        return json_bytes([event["replay_id"], event["request_id"]])
    _require_ids(event, "trip_id")
    if kind == "pickup_completed":
        _require_ids(event, "outbox_id")
        _require_point(event, "pickup")
        members = event.get("request_ids")
        if (not isinstance(members, list) or len(members) not in (1, 2)
                or any(not isinstance(member, str) or not member.strip() for member in members)
                or len(set(members)) != len(members)
                or event.get("trip_mode") != ("solo" if len(members) == 1 else "shared")):
            raise ValueError("Pickup requires the unique members of one solo or shared trip")
    else:
        _require_ids(event, "scheduled_event_id", "request_id")
        _require_point(event, "dropoff")
    return json_bytes([event["replay_id"], event["trip_id"]])


class FakePublisher:
    """Như ``TaxiPublisher``: kiểm sự kiện, ghi JSON, trả metadata. ``fail`` giả lập broker không ack."""

    def __init__(self, topic="taxi-events"):
        self.topic, self.messages, self.fail = topic, [], False

    def publish(self, event):
        key = event_key(event)
        value = json.dumps(event, allow_nan=False, sort_keys=True)
        if self.fail:
            raise TimeoutError("broker did not acknowledge")
        self.messages.append((key, json.loads(value)))
        return SimpleNamespace(topic=self.topic, partition=0, offset=len(self.messages) - 1)


def _ack(metadata):
    return SimpleNamespace(topic=metadata.topic, partition=metadata.partition, offset=metadata.offset)


def publish_pickup(repository, publisher, clock, *, lease_seconds=90):
    now = clock.now()
    work = repository.claim_pickup(now=now, lease_seconds=lease_seconds)
    if work is None:
        return False
    event = work.event
    if (event.get("event_type") != "pickup_completed" or event.get("source_kind") != "dispatch"
            or aware_time(event["picked_up_at"]) > now):
        raise ValueError("Pickup outbox must contain a committed, due dispatch event")
    receipt = _ack(publisher.publish(event))
    repository.acknowledge_pickup(event["outbox_id"], work.lease_token, receipt)
    return True


def publish_dropoff(repository, publisher, clock, *, lease_seconds=90):
    now = clock.now()
    work = repository.claim_dropoff(now=now, lease_seconds=lease_seconds)
    if work is None:
        return False
    if work.pickup_acked is not True or aware_time(work.due_at) > now:
        raise ValueError("Dropoff repository claimed work before pickup ack or due time")
    scheduled_id = work.event["scheduled_event_id"]
    try:
        duration = work.source_duration_seconds
        if type(duration) not in (int, float) or not math.isfinite(duration) or duration < 0:
            raise ValueError("invalid_source_duration")
        due = aware_time(work.due_at)
        if due != aware_time(work.trip_started_at) + timedelta(seconds=duration):
            raise ValueError("due_at_differs_from_scheduled_duration")
        event = {
            **work.event, "event_type": "dropoff_completed", "source_kind": "simulator",
            "schema_version": 2, "event_at": due.isoformat(), "completed_at": due.isoformat(),
        }
        event_key(event)
    except (ValueError, KeyError, OverflowError) as error:
        repository.quarantine_dropoff(scheduled_id, work.lease_token, str(error))
        return True
    receipt = _ack(publisher.publish(event))
    repository.acknowledge_dropoff(scheduled_id, work.lease_token, receipt)
    return True


# ---------------------------------------------------------------------------
# Archive và snapshot
# ---------------------------------------------------------------------------
def json_bytes(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def stable_id(*parts):
    return hashlib.sha256(json_bytes(parts)).hexdigest()


def file_sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class LocalStore:
    """Thay WebHDFS bằng một thư mục cục bộ; ``root`` dùng làm gốc đường dẫn archive."""

    def __init__(self, root):
        self.root = str(root)

    def put(self, path, target):
        Path(target).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, target)
        return {"uri": target}

    def json(self, uri):
        return json.loads(Path(uri).read_text(encoding="utf-8"))

    def download(self, uri, path, sha256):
        assert file_sha256(uri) == sha256, uri
        shutil.copyfile(uri, path)


def publish_json(store, uri, value):
    Path(uri).parent.mkdir(parents=True, exist_ok=True)
    Path(uri).write_bytes(json_bytes(value) + b"\n")
    return {"uri": uri}


def _encoded(value):
    return None if value is None else base64.b64encode(value).decode("ascii")


def _raw_record(record):
    event = None
    try:
        value = json.loads(record.value)
        if isinstance(value, dict) and value.get("schema_version") == 2:
            event = value
    except (ValueError, TypeError, RecursionError):
        pass
    identity = {}
    if event:
        identity = {key: event[key] for key in ("event_id", "event_type", "replay_id", "scope_id", "event_at")
                    if isinstance(event.get(key), str) and event[key]}
    return {
        "topic": record.topic, "partition": record.partition, "offset": record.offset,
        "kafka_timestamp_ms": record.timestamp, "key_base64": _encoded(record.key),
        "value_base64": _encoded(record.value),
        "headers": [[name, _encoded(value)] for name, value in (record.headers or ())],
        **identity,
    }


def _write_segment(store, root, kind, rows, **metadata):
    with TemporaryDirectory(prefix="taxi-archive-") as directory:
        path = Path(directory) / "archive.jsonl"
        with path.open("wb") as handle:
            for row in rows:
                handle.write(json_bytes(row) + b"\n")
        digest = file_sha256(path)
        archive_id = stable_id(kind, digest, metadata)
        prefix = f"{root}/archive/{kind}/{archive_id}"
        data = store.put(path, f"{prefix}.jsonl")
    receipt = {
        "archive_id": archive_id, "kind": kind, "status": "committed", "hdfs_path": data["uri"],
        "sha256": digest, "row_count": len(rows), **metadata,
    }
    published = publish_json(store, f"{prefix}.receipt.json", receipt)
    return {**receipt, "receipt_uri": published["uri"]}


def event_segment(store, records):
    """``_event_segment`` cho một dãy offset liên tiếp của một partition."""
    rows = [_raw_record(record) for record in records]
    scopes = sorted({(row["scope_id"], row["replay_id"]) for row in rows
                     if "scope_id" in row and "replay_id" in row})
    return _write_segment(store, store.root, "events", rows,
                          topic=records[0].topic, partition=records[0].partition,
                          offset_start=records[0].offset, offset_end=records[-1].offset + 1,
                          scopes=[list(scope) for scope in scopes],
                          event_index=[{key: row.get(key) for key in
                                        ("offset", "scope_id", "replay_id", "event_id", "event_at")}
                                       for row in rows if "scope_id" in row and "replay_id" in row],
                          event_ids=sorted({row["event_id"] for row in rows if "event_id" in row}))


def archive_journal(repository, store, root, *, limit=500, lease_seconds=90):
    claims = repository.claim_journal(limit=limit, lease_seconds=lease_seconds)
    entries_by_scope = defaultdict(list)
    for claim in claims:
        entry = claim.entry
        kind = entry["kind"]
        if kind not in ("journal", "admission"):
            raise ValueError("Archive journal kind must be journal or admission")
        if not all(isinstance(entry[key], str) and entry[key] for key in ("scope_id", "replay_id", "entry_id")):
            raise ValueError("Journal entry requires scope_id, replay_id and entry_id")
        if kind == "admission":
            _validate_admission(entry)
        entries_by_scope[kind, entry["scope_id"], entry["replay_id"]].append(claim)
    receipts = []
    for (kind, scope_id, replay_id), group in entries_by_scope.items():
        group.sort(key=lambda claim: claim.entry["entry_id"])
        items = [(claim.entry["entry_id"], claim.lease_token) for claim in group]
        metadata = {"scope_id": scope_id, "replay_id": replay_id, "entry_ids": [entry_id for entry_id, _ in items]}
        receipt = _write_segment(store, root, kind, [claim.entry for claim in group], **metadata)
        repository.acknowledge_journal(items, receipt)
        receipts.append(receipt)
    return receipts


def _validate_admission(entry):
    if (not all(isinstance(entry[key], str) and entry[key] for key in ("policy_version", "topic", "reason"))
            or type(entry["partition"]) is not int or entry["partition"] < 0
            or type(entry["offset"]) is not int or entry["offset"] < 0
            or entry["decision"] not in ("accepted", "quarantined", "duplicate")
            or "event_id" not in entry or "event_at" not in entry):
        raise ValueError("Invalid admission metadata")
    aware_time(entry["ingested_at"])
    if entry["event_at"] is not None:
        aware_time(entry["event_at"])
    if entry.get("watermark_at") is not None:
        aware_time(entry["watermark_at"])


def _indexed_intervals(ranges):
    intervals = defaultdict(list)
    for item in ranges:
        partition, begin, end = (item[key] for key in ("partition", "offset_start", "offset_end"))
        if (not isinstance(item["topic"], str) or not item["topic"]
                or any(type(value) is not int for value in (partition, begin, end))
                or partition < 0 or not 0 <= begin < end):
            raise ValueError("Invalid Kafka offset interval; offset_end is exclusive")
        intervals[item["topic"], partition].append((begin, end))
    return intervals


def _covers(intervals, start, end):
    cursor = start
    for left, right in sorted(intervals):
        if left > cursor:
            break
        cursor = max(cursor, right)
        if cursor >= end:
            return True
    return False


def publish_snapshot(store, root, spec):
    scope_id, replay_id, policy = (spec[key] for key in ("scope_id", "replay_id", "admission_policy_version"))
    if not all(isinstance(value, str) and value for value in (scope_id, replay_id, policy)):
        raise ValueError("Snapshot needs a scope, replay and admission policy version")
    cutoff = aware_time(spec["cutoff"]).isoformat()
    coverage = spec["coverage"]
    if not isinstance(coverage, dict) or coverage.get("status") not in ("pending", "confirmed"):
        raise ValueError("Snapshot requires a coverage statement from processing")
    required = _indexed_intervals(spec["archive_offset_ranges"])
    receipts, expected, decisions = [], {}, {}
    for uri in sorted(set(spec["receipt_uris"])):
        receipt = store.json(uri)
        kind = receipt["kind"]
        if receipt.get("status") != "committed" or kind not in ("events", "journal", "admission"):
            raise ValueError(f"Invalid archive receipt: {uri}")
        if kind != "events" and (receipt["scope_id"], receipt["replay_id"]) != (scope_id, replay_id):
            raise ValueError(f"Archive receipt has the wrong scope/replay: {uri}")
        if kind == "admission":
            for entry in _read_admission(store, receipt, policy):
                partition = (entry["topic"], entry["partition"])
                offset = entry["offset"]
                if not any(begin <= offset < end for begin, end in required.get(partition, ())):
                    continue
                key = (*partition, offset)
                existing = decisions.setdefault(key, entry)
                if existing != entry:
                    raise ValueError(f"Conflicting admission metadata for {key}")
        if kind == "events":
            partition = (receipt["topic"], receipt["partition"])
            for entry in receipt["event_index"]:
                offset = entry["offset"]
                if ((entry["scope_id"], entry["replay_id"]) == (scope_id, replay_id)
                        and any(begin <= offset < end for begin, end in required.get(partition, ()))):
                    key = (*partition, offset)
                    existing = expected.setdefault(key, entry)
                    if existing != entry:
                        raise ValueError(f"Conflicting archived events at {key}")
        pointer = {key: value for key, value in receipt.items()
                   if key not in ("event_ids", "event_index", "entry_ids")}
        receipts.append({**pointer, "receipt_uri": uri})
    available = _indexed_intervals(receipt for receipt in receipts if receipt["kind"] == "events")
    for key, ranges in required.items():
        for begin, end in ranges:
            if not _covers(available[key], begin, end):
                raise ValueError(f"Archive has missing offsets for {key} in [{begin}, {end})")
    if coverage["status"] == "confirmed":
        for key, entry in expected.items():
            decision = decisions.get(key)
            if decision is None or any(decision[field] != entry[field] for field in ("event_id", "event_at")):
                raise ValueError(f"Confirmed coverage needs matching admission metadata at {key}")
    snapshot = {
        "version": 1, "scope_id": scope_id, "replay_id": replay_id, "cutoff": cutoff,
        "admission_policy_version": policy, "coverage": coverage,
        "archive_offset_ranges": spec["archive_offset_ranges"], "receipts": receipts,
    }
    identifier = stable_id(snapshot)
    snapshot["input_snapshot_id"] = identifier
    artifact = publish_json(store, f"{root}/archive/snapshots/{identifier}.json", snapshot)
    return {**snapshot, "snapshot_uri": artifact["uri"]}


def _read_admission(store, receipt, policy):
    with TemporaryDirectory(prefix="taxi-admission-") as directory:
        path = Path(directory) / "admission.jsonl"
        store.download(receipt["hdfs_path"], path, receipt["sha256"])
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                entry = json.loads(line)
                _validate_admission(entry)
                if entry["policy_version"] != policy:
                    raise ValueError("Admission ledger mixes policy versions")
                yield entry
