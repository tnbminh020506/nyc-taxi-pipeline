"""Ingestion handoff checks with deterministic clocks and local transport doubles."""

import json
from base64 import b64decode
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from kafka import TopicPartition

from nyc_taxi_pipeline.ingestion.dropoff_simulator.wheel import InMemoryDropoffWheel
from nyc_taxi_pipeline.ingestion.event_archive import archive_poll
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.ingestion.replay import publish_replay
from scripts import run_mvp

START = datetime(2025, 1, 20, 13, tzinfo=timezone.utc)
TOPIC = "taxi-events"


@pytest.mark.parametrize("fail_ack", [False, True], ids=["all-acked", "ack-timeout"])
def test_replay_acknowledges_old_window_before_advancing(fail_ack):
    times = [START, START + timedelta(minutes=14, seconds=59), START + timedelta(minutes=15)]
    events = [{"event_at": instant.isoformat()} for instant in times]
    timeline = Mock()
    acks = [Mock(), Mock(), Mock()]
    for index, ack in enumerate(acks):
        timeline.attach_mock(ack, f"ack_{index}")
    timeline.publisher.send.side_effect = acks
    timeline.publisher.ack_timeout_seconds = 7
    if fail_ack:
        acks[1].get.side_effect = TimeoutError("Kafka did not ACK the last event")

    def replay():
        return publish_replay(
            events, timeline.publisher, timeline.clock, batch_size=3, progress=timeline.progress,
        )

    before_frontier = [
        call.progress(times[0]),
        call.clock.wait_until(events[0]["event_at"]),
        call.publisher.send(events[0]),
        call.clock.wait_until(events[1]["event_at"]),
        call.publisher.send(events[1]),
        call.ack_0.get(timeout=7),
        call.ack_1.get(timeout=7),
    ]
    if fail_ack:
        with pytest.raises(TimeoutError, match="Kafka did not ACK"):
            replay()
        assert timeline.mock_calls == before_frontier
    else:
        assert replay() == 3
        assert timeline.mock_calls == [
            *before_frontier,
            call.progress(times[2]),
            call.clock.wait_until(events[2]["event_at"]),
            call.publisher.send(events[2]),
            call.ack_2.get(timeout=7),
        ]


def test_fixture_w6_preserves_dirty_records_without_advancing_on_2099(monkeypatch):
    config = {"replay": {"fixture_path": "data/fixtures/case-07"}}
    store = Mock(scope_id="review-scope", replay_id="review-run")
    store.get.return_value = None
    broker = Mock()
    broker.partitions_for.return_value = {0}
    publisher = TaxiPublisher(broker, TOPIC, ack_timeout_seconds=7)
    monkeypatch.setattr(TaxiPublisher, "from_config", lambda _: nullcontext(publisher))
    monkeypatch.setattr(run_mvp, "WebHDFS", lambda _: nullcontext())
    clock = Mock()
    progress = Mock()
    stop = Event()
    cutoff = START + timedelta(minutes=15)

    run_mvp.run_replay(config, store, clock, None, stop, progress=progress, until=cutoff)

    messages = broker.send.call_args_list
    assert len(messages) == 15
    assert all(message.args == (TOPIC,) for message in messages)
    assert broker.send.return_value.get.call_args_list == [call(timeout=7)] * 15
    payloads = [message.kwargs["value"] for message in messages]
    assert payloads[11] == b"{broken-json-line-for-admission-quarantine"
    ids = [json.loads(payload)["event_id"] for index, payload in enumerate(payloads) if index != 11]
    assert ids.count("c07-r1") == 2
    assert ids.index("c07-d2-early") < ids.index("c07-p2-late")
    assert ids.index("c07-future-p04") < ids.index("c07-r3-after-p04")
    assert json.loads(payloads[10])["scope_id"] == "other-scope"
    assert json.loads(payloads[10])["replay_id"] == "review-run"
    assert json.loads(payloads[12])["event_at"] == "2025-01-20T08:00:55"
    assert json.loads(payloads[13])["scope_id"] == "review-scope"
    assert json.loads(messages[13].kwargs["key"]) == ["review-run", "r3"]
    assert clock.wait_until.call_count == 12
    assert clock.wait_until.call_args == call(cutoff, stop=stop)
    frontier = [update.args[0] for update in progress.call_args_list]
    assert frontier == sorted(set(frontier))
    assert frontier[-2:] == [START + timedelta(minutes=2), cutoff]
    store.put.assert_called_once_with("run", [("replay_done", {"request_count": 15}, None, None)])


def test_dropoff_ack_timeout_retries_same_event_at_scheduled_time():
    broker = Mock()
    broker.send.return_value.get.side_effect = [TimeoutError("Kafka ACK timeout"), None, None]
    publisher = TaxiPublisher(broker, TOPIC, ack_timeout_seconds=7)
    plan = {"trip_id": "shared-1", "picked_up_at": START.isoformat(), "demo_plan": []}
    for request_id, duration in [("first", 30), ("second", 90)]:
        plan["demo_plan"].append({
            "duration": duration,
            "event": {
                "scheduled_event_id": f"schedule-{request_id}",
                "event_id": f"drop-{request_id}",
                "replay_id": "review-run",
                "scope_id": "review-scope",
                "trip_id": "shared-1",
                "request_id": request_id,
                "dropoff_zone_id": 161,
                "dropoff_lat": None,
                "dropoff_lon": None,
                "completed_at": (START + timedelta(seconds=duration)).isoformat(),
            },
        })

    wheel = InMemoryDropoffWheel()
    first_due = START + timedelta(seconds=30)
    assert wheel.register_committed(plan) == 0
    assert wheel.emit_due(first_due, publisher) == 0
    assert wheel.confirm_pickup({"trip_id": "shared-1"}) == 2
    assert wheel.emit_due(first_due - timedelta(microseconds=1), publisher) == 0
    broker.send.assert_not_called()

    with pytest.raises(TimeoutError, match="Kafka ACK timeout"):
        wheel.emit_due(first_due, publisher)
    assert wheel.pending_count == 2
    assert wheel.due_count(first_due) == 1
    assert wheel.emit_due(START + timedelta(minutes=2), publisher) == 2
    assert wheel.emit_due(START + timedelta(minutes=3), publisher) == 0

    failed, retried, second = broker.send.call_args_list
    assert failed == retried
    assert json.loads(retried.kwargs["key"]) == json.loads(second.kwargs["key"]) == [
        "review-run", "shared-1",
    ]
    assert [
        (event["request_id"], event["completed_at"])
        for event in map(json.loads, (retried.kwargs["value"], second.kwargs["value"]))
    ] == [("first", first_due.isoformat()), ("second", (START + timedelta(seconds=90)).isoformat())]


def test_archive_rewinds_both_partitions_after_receipt_failure_and_reuses_first_segment():
    first = TopicPartition(TOPIC, 0)
    second = TopicPartition(TOPIC, 1)
    malformed = b'{"event_type":'
    records = {
        first: [
            SimpleNamespace(topic=TOPIC, partition=0, offset=offset, timestamp=1, key=None,
                            value=malformed, headers=[])
            for offset in (10, 11, 14)
        ],
        second: [SimpleNamespace(topic=TOPIC, partition=1, offset=27, timestamp=1, key=None,
                                 value=None, headers=[])],
    }
    consumer = Mock()
    consumer.poll.return_value = records
    consumer.assignment.return_value = {first, second}
    saved = {}
    fail_receipt = True

    def put(local_path, uri):
        payload = Path(local_path).read_bytes()
        if uri.endswith(".receipt.json"):
            receipt = json.loads(payload)
            if fail_receipt and receipt["offset_start"] == 14:
                raise OSError("HDFS rejected receipt")
        assert saved.setdefault(uri, payload) == payload
        return {"uri": uri}

    store = SimpleNamespace(put=put)
    repository = Mock()
    with pytest.raises(OSError, match="HDFS rejected receipt"):
        archive_poll(consumer, store, "/replay", repository=repository)
    consumer.commit.assert_not_called()
    assert consumer.seek.call_args_list == [call(first, 10), call(second, 27)]
    durable_receipt = repository.record_event_archive.call_args.args[0]
    assert (durable_receipt["partition"], durable_receipt["offset_start"]) == (0, 10)

    fail_receipt = False
    receipts = archive_poll(consumer, store, "/replay", repository=repository)
    assert receipts[0] == durable_receipt
    assert [(r["partition"], r["offset_start"], r["offset_end"]) for r in receipts] == [
        (0, 10, 12), (0, 14, 15), (1, 27, 28),
    ]
    assert len(saved) == 6
    first_rows = [json.loads(line) for line in saved[receipts[0]["hdfs_path"]].splitlines()]
    assert [row["offset"] for row in first_rows] == [10, 11]
    assert [b64decode(row["value_base64"]) for row in first_rows] == [malformed, malformed]
    second_row = json.loads(saved[receipts[2]["hdfs_path"]])
    assert second_row["value_base64"] is None
    consumer.commit.assert_called_once()
    offsets = consumer.commit.call_args.kwargs["offsets"]
    assert {partition: metadata.offset for partition, metadata in offsets.items()} == {
        first: 15, second: 28,
    }
