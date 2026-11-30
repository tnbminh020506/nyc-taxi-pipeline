# Dựng archive giả cho test, theo đúng định dạng của ingestion/event_archive.py (nhánh demo/ingestion):
# tệp JSON Lines raw và admission, receipt trong snapshot, tệp snapshot.
from __future__ import annotations

import base64
import json
from collections import defaultdict
from pathlib import Path

SCOPE = "replay-demo"
REPLAY = "demo-01"
POLICY = "watermark-1"
TOPIC = "taxi-events"
DAY = "2025-03-31"  # thứ Hai, EDT (-04:00)
KAFKA_MS = 1_743_422_400_000  # timestamp Kafka của offset 0; offset n cộng thêm n mili giây


def local(clock, day=DAY, offset="-04:00"):
    return f"{day}T{clock}:00{offset}"


def _event(kind, time_field, event_id, when, **fields):
    return {
        "schema_version": 2, "event_id": event_id, "replay_id": REPLAY, "scope_id": SCOPE,
        "event_type": kind, "event_at": when, time_field: when, "source_kind": "dispatch", **fields,
    }


def ride(request_id, when, zone=161, event_id=None, **over):
    event = _event(
        "ride_requested", "requested_at", event_id or f"req-{request_id}", when,
        request_id=request_id, pickup_zone_id=zone, dropoff_zone_id=230, pickup_lat=40.75, pickup_lon=-73.98,
        dropoff_lat=40.76, dropoff_lon=-73.97, source_duration_seconds=600, coordinates_simulated=True,
    )
    event["source_kind"] = "nyc_replay"
    event.update(over)
    return event


def pickup(trip_id, request_ids, when, zone=161, event_id=None, **over):
    event = _event(
        "pickup_completed", "picked_up_at", event_id or f"pick-{trip_id}", when,
        trip_id=trip_id, request_ids=list(request_ids), pickup_zone_id=zone, pickup_lat=40.75,
        pickup_lon=-73.98, trip_mode="solo" if len(request_ids) == 1 else "shared", outbox_id=f"out-{trip_id}",
    )
    event.update(over)
    return event


def dropoff(trip_id, request_id, when, zone=230, event_id=None, **over):
    event = _event(
        "dropoff_completed", "completed_at", event_id or f"drop-{trip_id}-{request_id}", when,
        trip_id=trip_id, request_id=request_id, dropoff_zone_id=zone, dropoff_lat=40.76, dropoff_lon=-73.97,
        scheduled_event_id=f"scheduled-{trip_id}-{request_id}",
    )
    event.update(over)
    return event


def _encoded(value):
    return None if value is None else base64.b64encode(value).decode("ascii")


def raw_record(topic, partition, offset, event):
    """Như ``_raw_record`` của ingestion. ``event`` là dict hoặc bytes bất kỳ."""
    value = event if isinstance(event, bytes) else json.dumps(event, ensure_ascii=False).encode("utf-8")
    identity = {}
    if isinstance(event, dict) and event.get("schema_version") == 2:
        identity = {
            k: event[k] for k in ("event_id", "event_type", "replay_id", "scope_id", "event_at")
            if isinstance(event.get(k), str) and event[k]
        }
    return {
        "topic": topic, "partition": partition, "offset": offset, "kafka_timestamp_ms": KAFKA_MS + offset,
        "key_base64": _encoded(b"key"), "value_base64": _encoded(value), "headers": [], **identity,
    }


class Archive:
    """Một thư mục archive trong ``tmp_path``. Gọi :meth:`events`, :meth:`admission` rồi :meth:`snapshot`."""

    def __init__(self, root):
        self.root = Path(root)
        self.receipts = []
        self.records = []  # mọi dòng raw đã ghi

    def _segment(self, kind, rows, **metadata):
        archive_id = f"{kind}-{len(self.receipts)}"
        path = self.root / "archive" / kind / f"{archive_id}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in rows), encoding="utf-8")
        receipt = {
            "archive_id": archive_id, "kind": kind, "status": "committed", "hdfs_path": str(path),
            "sha256": "0" * 64, "row_count": len(rows), **metadata, "receipt_uri": f"{path}.receipt.json",
        }
        self.receipts.append(receipt)
        return receipt

    def events(self, events, start=0, partition=0, topic=TOPIC):
        """Một receipt ``events`` gồm các offset liên tiếp từ ``start``."""
        rows = [raw_record(topic, partition, start + i, e) for i, e in enumerate(events)]
        self.records.extend(rows)
        scopes = sorted({(r["scope_id"], r["replay_id"]) for r in rows if "scope_id" in r and "replay_id" in r})
        return self._segment(
            "events", rows, topic=topic, partition=partition, offset_start=start, offset_end=start + len(rows),
            scopes=[list(s) for s in scopes],
        )

    def admission(self, decisions, policy=POLICY):
        """``decisions``: {(partition, offset): decision}."""
        by_offset = {(r["partition"], r["offset"]): r for r in self.records}
        rows = []
        for (partition, offset), decision in sorted(decisions.items()):
            record = by_offset.get((partition, offset), {})
            rows.append({
                "kind": "admission", "entry_id": f"admission-{partition}-{offset}", "scope_id": SCOPE,
                "replay_id": REPLAY, "policy_version": policy, "topic": TOPIC, "partition": partition,
                "offset": offset, "event_id": record.get("event_id"), "event_at": record.get("event_at"),
                "ingested_at": local("08:00"), "decision": decision, "reason": "test", "watermark_at": None,
            })
        return self._segment("admission", rows, scope_id=SCOPE, replay_id=REPLAY)

    def accept_all(self, **overrides):
        """Ledger chấp nhận mọi offset có định danh đúng phiên."""
        return self.admission({
            (r["partition"], r["offset"]): "accepted" for r in self.records
            if (r.get("scope_id"), r.get("replay_id")) == (SCOPE, REPLAY)
        })

    def ranges(self):
        spans = defaultdict(list)
        for r in self.records:
            spans[r["topic"], r["partition"]].append(r["offset"])
        return [
            {"topic": topic, "partition": partition, "offset_start": min(o), "offset_end": max(o) + 1}
            for (topic, partition), o in sorted(spans.items())
        ]

    def spec(self, coverage=("07:00", "09:00"), cutoff="09:00", ranges=None, **over):
        """``coverage``: cặp giờ địa phương (confirmed) hoặc dict ghi thẳng."""
        if not isinstance(coverage, dict):
            coverage = {"status": "confirmed", "range_start": local(coverage[0]), "range_end": local(coverage[1])}
        data = {
            "version": 1, "scope_id": SCOPE, "replay_id": REPLAY, "cutoff": local(cutoff),
            "admission_policy_version": POLICY, "coverage": coverage,
            "archive_offset_ranges": self.ranges() if ranges is None else ranges,
            "receipts": self.receipts, "input_snapshot_id": "snapshot-test",
        }
        data.update(over)
        return data

    def snapshot(self, **kwargs):
        path = self.root / "archive" / "snapshots" / "snapshot-test.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.spec(**kwargs), sort_keys=True) + "\n", encoding="utf-8")
        return str(path)
