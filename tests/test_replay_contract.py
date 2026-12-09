import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from nyc_taxi_pipeline.ingestion.event_archive import _event_segment, _write_segment, publish_snapshot
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.pipeline.stream.traffic_view import _completion
from nyc_taxi_pipeline.replay_coordinator import offset_ranges
from nyc_taxi_pipeline.shared.events import SCHEMA_VERSION


def test_spike_configuration_is_shared():
    config = load_config(Path(__file__).resolve().parents[1] / "configs" / "replay.example.yaml")
    assert (config["hyperparameters"]["spike_k"], config["hyperparameters"]["spike_m"]) == (2.0, 5)
    assert config["storage"]["replication"] == 2
    assert config["kafka"]["topic"] == "taxi-events"


def test_offset_ranges_stop_at_the_pinned_kafka_prefix():
    def receipt(start, end):
        return {"kind": "events", "topic": "taxi-events", "partition_id": 0, "offset_start": start, "offset_end": end}

    receipts = [receipt(5, 12), receipt(1, 6)]
    bounds = {("taxi-events", 0): 8}
    assert offset_ranges(receipts, bounds) == [
        {"topic": "taxi-events", "partition": 0, "offset_start": 1, "offset_end": 8}
    ]
    with pytest.raises(ValueError, match="have a gap"):
        offset_ranges([receipt(1, 3), receipt(4, 8)], bounds)


def test_trip_completion_follows_the_saved_dropoff_order():
    # IDs alone would pick z at the same timestamp, but z is the shorter scheduled leg.
    at = datetime.fromisoformat("2025-01-20T08:20:00-05:00")
    first = {"request_id": "z", "event_time": at, "zone_id": 161}
    last = {"request_id": "a", "event_time": at, "zone_id": 230}
    trip = {"pickup": {"request_ids": ["z", "a"], "dropoff_ordered": True, "scope_id": "scope", "trip_id": "trip"},
            "dropoffs": [last]}
    assert _completion(trip) is None
    trip["dropoffs"].append(first)
    assert _completion(trip) == {"trip_id": "trip", "scope_id": "scope", "completed_at": at, "zone_id": 230}


def test_snapshot_requires_coverage_range_and_keeps_quarantined_offset():
    class Files:
        def __init__(self):
            self.contents = {}

        def put(self, source, target):
            self.contents[target] = source.read_bytes()
            return {"uri": target}

        def json(self, uri):
            return json.loads(self.contents[uri])

        def download(self, uri, target, sha256):
            target.write_bytes(self.contents[uri])

    root = "/test"
    store = Files()
    event = {"schema_version": SCHEMA_VERSION, "event_id": "invalid-hour", "event_type": "ride_requested",
             "scope_id": "scope", "replay_id": "replay", "event_at": "2025-01-20T08:01:00"}
    raw = _event_segment(store, root, SimpleNamespace(topic="taxi-events", partition=0), [
        SimpleNamespace(topic="taxi-events", partition=0, offset=0, timestamp=0,
                        key=None, value=json.dumps(event).encode(), headers=[]),
    ])
    journal = _write_segment(store, root, "admission", [
        {"topic": "taxi-events", "partition": 0, "offset": 0, "decision": "quarantined",
         "policy_version": "v1", "reason": "invalid_time", "event_id": "invalid-hour", "event_at": None,
         "ingested_at": "2025-01-20T08:01:00-05:00"},
    ], scope_id="scope", replay_id="replay")
    spec = {"scope_id": "scope", "replay_id": "replay", "admission_policy_version": "v1",
            "cutoff": "2025-01-20T08:15:00-05:00", "coverage": {"status": "confirmed"},
            "archive_offset_ranges": [{"topic": "taxi-events", "partition": 0, "offset_start": 0, "offset_end": 1}],
            "receipt_uris": [raw["receipt_uri"], journal["receipt_uri"]]}
    with pytest.raises(ValueError, match="range_start"):
        publish_snapshot(store, root, spec)
    spec["coverage"].update(range_start="2025-01-20T08:00:00-05:00", range_end=spec["cutoff"])
    result = publish_snapshot(store, root, spec)
    assert result == publish_snapshot(store, root, spec)
    assert result["archive_offset_ranges"][0]["offset_end"] == 1
