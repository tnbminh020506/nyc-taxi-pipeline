# Bản chép phần logic của ingestion mà kho điều phối phải khớp, vì nhánh này chưa có các module đó.
# Nguồn: nhánh origin/demo/ingestion, commit 3da82db:
#   ingestion/pickup_publisher.py (publish_pickup), ingestion/dropoff_simulator.py (publish_dropoff),
#   ingestion/kafka_publisher.py (event_key), ingestion/common.py (aware_time, json_bytes),
#   ingestion/trip_rows.py (zone_id).
# Khi ghép nhánh, thay tệp này bằng import module thật.
from __future__ import annotations

import json
import math
from datetime import datetime, timedelta, timezone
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
    """Chỉ giữ phần dành cho pickup và dropoff."""
    _require_ids(event, "event_id", "replay_id", "scope_id", "event_type")
    kind = event["event_type"]
    if (event.get("schema_version") != 2 or kind not in EVENT_TIMES
            or event.get("source_kind") not in ("nyc_replay", "simulator", "dispatch")):
        raise ValueError("Expected a v2 taxi event with a supported type and source_kind")
    if aware_time(event["event_at"]) != aware_time(event[EVENT_TIMES[kind]]):
        raise ValueError("event_at must equal the business timestamp")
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
    return json.dumps([event["replay_id"], event["trip_id"]]).encode("utf-8")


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
