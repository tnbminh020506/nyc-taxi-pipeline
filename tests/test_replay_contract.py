import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from nyc_taxi_pipeline.ingestion.event_archive import _event_segment, _write_segment, publish_snapshot
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as fixture
from nyc_taxi_pipeline.pipeline.stream import admission
from nyc_taxi_pipeline.pipeline.stream.traffic_view import _completion
from nyc_taxi_pipeline.replay_coordinator import offset_ranges
from nyc_taxi_pipeline.shared.events import SCHEMA_VERSION


def test_final_window_quarantines_only_new_events_and_preserves_retries():
    def row(offset, event):
        return dict(event, kafka_topic=fixture.TOPIC, kafka_partition=0, kafka_offset=offset,
                    kafka_timestamp=fixture.local("08:18"), raw_value=json.dumps(event),
                    event_time=event["event_at"], normalized_payload=json.dumps(event),
                    session=fixture.REPLAY, is_other_replay=False, reject_reason=None)

    repo = admission.InMemoryAdmissionRepository()
    repo.commit_admission_watermark(fixture.REPLAY, fixture.at("08:00"))
    current = admission.AdmissionConfig(fixture.POLICY, fixture.SCOPE)
    final = admission.AdmissionConfig(fixture.POLICY, fixture.SCOPE,
                                      final_window_ends=frozenset([int(fixture.at("08:15").timestamp())]))
    original = row(0, fixture.ride("first", fixture.local("08:12")))
    admission.process_admission_batch([original], 0, repo, current)
    batch = [
        original,
        row(1, fixture.ride("late", fixture.local("08:12"))),
        row(2, fixture.pickup("trip", ["late"], fixture.local("08:00"))),
        row(3, fixture.dropoff("trip", "late", fixture.utc("08:14:59").isoformat())),
        row(4, fixture.ride("next", fixture.local("08:15"))),
        row(5, fixture.ride("first", fixture.local("08:12"))),
    ]
    result = admission.process_admission_batch(batch, 1, repo, final)
    assert result.already_decided == 1
    entries = repo.list_admissions(fixture.REPLAY)
    assert [(e["decision"], e["reason"]) for e in entries] == [
        ("accepted", "on_time"),
        ("quarantined", "late_after_final"),
        ("quarantined", "late_after_final"),
        ("quarantined", "late_after_final"),
        ("accepted", "on_time"),
        ("duplicate", "duplicate_event_id"),
    ]
    assert all("accepted_payload" not in e for e in entries[1:4])
    assert not repo.find_accepted(fixture.REPLAY, admission.event_keys(batch[1]))
    assert admission.process_admission_batch(batch, 2, repo, final).already_decided == len(batch)
    assert repo.list_admissions(fixture.REPLAY) == entries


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


def test_trip_completion_counts_every_tied_zone_once():
    at = datetime.fromisoformat("2025-01-20T08:20:00-05:00")
    first = {"request_id": "z", "event_time": at, "zone_id": 161}
    last = {"request_id": "a", "event_time": at, "zone_id": 230}
    trip = {"pickup": {"request_ids": ["z", "a"], "dropoff_ordered": True, "scope_id": "scope", "trip_id": "trip"},
            "dropoffs": [last]}
    assert _completion(trip) is None
    trip["dropoffs"].append(first)
    assert _completion(trip) == {"trip_id": "trip", "scope_id": "scope", "completed_at": at,
                                 "zone_id": 230, "zone_ids": [161, 230]}
    trip["pickup"]["dropoff_ordered"] = False
    assert _completion(trip)["zone_ids"] == [161, 230]
    first["zone_id"] = 230
    assert _completion(trip)["zone_ids"] == [230]
    first.update(zone_id=161, event_time=datetime.fromisoformat("2025-01-20T08:19:59-05:00"))
    assert _completion(trip)["zone_ids"] == [230]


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


def test_file_retry_adds_history_without_replacing_serving_cutoff(monkeypatch):
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as demo, watch
    from nyc_taxi_pipeline.pipeline.stream.request_repository import InMemoryStreamRepository

    snapshots = {name: SimpleNamespace(scope_id="s", input_snapshot_id=name, cutoff=demo.at(at))
                 for name, at in [("old", "08:15"), ("new", "08:30")]}
    data = {}
    files = SimpleNamespace(
        exists=lambda p: p == "in" or p in data,
        entries=lambda p: [(k + ".json", False, 0, 0) if p == "in" else ("run-" + k, True, 0, 0)
                           for k in snapshots],
        write_text=data.__setitem__, read_text=data.__getitem__,
    )
    def cycle(_, snapshot, *args, **kwargs):
        if snapshot is snapshots["old"] and not data:
            raise RuntimeError("first attempt fails")
        return snapshot

    def published(_, files, path, seq):
        version = path.split("/")[-1]
        run = dict(scope_id="s", batch_version=version, cutoff=snapshots[version[4:]].cutoff)
        baseline = dict(run, zone_id=161, baseline_type="all_days", slot_15m=32, weekday_key=0,
                        applies_on=demo.D, reference_windows=1, baseline_value=seq)
        return watch.PB.PublishedRun(seq, run, baselines=[baseline])

    monkeypatch.setattr(watch.PB, "Files", lambda _: files)
    monkeypatch.setattr(watch.AI, "load_snapshot", lambda _, uri: snapshots[uri[3:-5]])
    monkeypatch.setattr(watch.O, "run_batch_cycle", cycle)
    monkeypatch.setattr(watch.PB, "published_tables", lambda *args: {})
    monkeypatch.setattr(watch.PB, "write_published", lambda *args: None)
    monkeypatch.setattr(watch.PB, "read_published", published)
    repo = InMemoryStreamRepository()
    loader = watch.PB.BatchOutputLoader(None, "out", repo)
    config = watch.O.BatchRunConfig(range_start=demo.at("08:00"))
    for name in ("new", "old"):
        result = watch.watch_once(None, "in", "out", config, None)
        assert result.processed == ["run-" + name] and result.latest == "run-new"
        assert loader.refresh() == 1
    assert [r["batch_version"] for r in repo.published_batch_runs("s")] == ["run-new", "run-old"]
    key = (161, demo.at("08:00"))
    assert repo.read_baseline_pair("s", [key])[key]["all_days_batch_version"] == "run-new"
    data.pop("out/latest")
    assert watch.watch_once(None, "in", "out", config, None).latest == "run-new"


def test_customer_simulates_choosing_and_changing_mind_in_business_time():
    from nyc_taxi_pipeline.ingestion.customer_simulator import CustomerPolicy

    row = dict(request_id="r", status="waiting", requested_at=fixture.at("08:00"),
               version=1, expires_at=fixture.at("08:03"), extension_count=0)
    timing = dict(min_delay_seconds=5, max_delay_seconds=5)
    solo = CustomerPolicy(wait_probability=0, **timing)
    assert solo.decide(row, fixture.at("08:00:04")) is None
    assert solo.decide(row, fixture.at("08:00:05")) == "solo"
    reserved = dict(row, status="reserved", version=2, reserved_at=fixture.at("08:01"), has_consent=False)
    accept = CustomerPolicy(wait_probability=1, consent_probability=1, extension_probability=1, **timing)
    assert accept.decide(row, fixture.at("08:00:30")) is None
    assert accept.decide(reserved, fixture.at("08:01:04")) is None
    assert accept.decide(reserved, fixture.at("08:01:05")) == "consent"
    assert accept.decide(dict(reserved, has_consent=True), fixture.at("08:01:06")) is None
    reject = CustomerPolicy(wait_probability=1, consent_probability=0, **timing)
    assert reject.decide(reserved, fixture.at("08:01:05")) == "reject"
    change = CustomerPolicy(wait_probability=1, change_to_solo_probability=1, **timing)
    assert change.decide(row, fixture.at("08:00:10")) == "solo"
    assert change.decide(reserved, fixture.at("08:01")) == "solo"
    assert change.decide(dict(row, status="matched"), fixture.at("08:01")) is None
    expired = dict(row, status="awaiting_extension")
    assert accept.decide(expired, fixture.at("08:03:04")) is None
    assert accept.decide(expired, fixture.at("08:03:05")) == "extension"
    assert accept.decide(dict(expired, extension_count=1), fixture.at("08:03:05")) == "extension"
    assert accept.decide(dict(expired, extension_count=2), fixture.at("08:03:05")) == "solo"


def test_customer_seed_validation_and_retry(monkeypatch):
    from nyc_taxi_pipeline.ingestion import customer_simulator as customer

    for invalid in ({"max_extensions": -1}, {"min_delay_seconds": 40}, {"workers": 0},
                    {"extension_probability": -0.1}, {"wait_probability": 1.2}, {"seed": False}):
        with pytest.raises(ValueError):
            customer.CustomerPolicy(**invalid)
    requests = [dict(request_id=str(i), source_record_id=f"month#{i}", status="waiting",
                     requested_at=fixture.at("08:00")) for i in range(100)]
    def decisions(data, seed):
        policy = customer.CustomerPolicy(seed=seed)
        return {r["source_record_id"]: policy.decide(r, fixture.at("08:01")) for r in data}
    # Replay IDs, input order and worker restarts do not reseed individual passengers.
    again = [dict(r, request_id="next-" + r["request_id"]) for r in reversed(requests)]
    assert decisions(requests, 9) == decisions(again, 9)
    assert decisions(requests, 9) != decisions(requests, 10)
    sent = []
    def post(url, json, timeout):
        sent.append((url, json))
        if len(sent) == 1:
            raise customer.requests.Timeout()
        return SimpleNamespace(status_code=409)
    monkeypatch.setattr(customer.requests, "post", post)
    row = dict(request_id="a/1", version=3, proposal_id="p", proposal_version=1)
    for action in ("solo", "solo", "reject", "consent", "extension"):
        customer.send_decision("http://local", "scope", row, action)
    assert sent[0] == sent[1]
    assert sent[0][0].endswith("/requests/a%2F1/solo") and sent[0][1]["expected_version"] == 3
    assert sent[2][0].endswith("/proposals/p/decision") and sent[2][1]["expected_version"] == 1
    assert sent[2][1]["decision"] == "reject"
    assert "consent_reference" in sent[3][1] and "consent_reference" not in sent[4][1]
    assert len({body["idempotency_key"] for _, body in sent}) == 4


def test_dispatch_preserves_warmup_records_and_source_id():
    from nyc_taxi_pipeline.pipeline.dispatch_worker import intake, wait_for_run

    events = {1: ["first"]}
    states = iter((False, True))
    paused = set()
    consumer = SimpleNamespace(assignment=lambda: {1}, pause=paused.add, paused=lambda: paused,
                               poll=lambda timeout_ms: {1: ["second"]}, resume=paused.remove)
    wait_for_run(consumer, lambda: next(states), events)
    assert events == {1: ["first", "second"]} and not paused
    seen = []
    intake(SimpleNamespace(register_requests=lambda requests, wait: seen.extend(requests)),
           fixture.ride("example", fixture.local("08:00"), source_record_id="month#5"), None)
    assert seen[0]["source_record_id"] == "month#5"


def test_wait_for_topic_partitions_retries_until_ready_and_times_out():
    from kafka import TopicPartition
    from nyc_taxi_pipeline.ingestion.kafka_publisher import wait_for_topic_partitions

    attempts = iter([None, set(), {1, 0}])
    refreshes = []
    consumer = SimpleNamespace(
        partitions_for_topic=lambda topic: next(attempts),
        topics=lambda: refreshes.append(True) or set(),
    )
    parts = wait_for_topic_partitions(consumer, "raw.demo", timeout_seconds=2.0, poll_seconds=0.01)
    assert parts == [TopicPartition("raw.demo", 0), TopicPartition("raw.demo", 1)]
    assert len(refreshes) == 2

    empty = SimpleNamespace(partitions_for_topic=lambda topic: None, topics=lambda: set())
    with pytest.raises(RuntimeError, match="no ready partitions"):
        wait_for_topic_partitions(empty, "raw.missing", timeout_seconds=0.05, poll_seconds=0.01)


def test_clock_frozen_detects_cutoff_and_stop():
    from datetime import timedelta, timezone
    from nyc_taxi_pipeline.shared.clock import SharedClock, clock_frozen

    assert not clock_frozen(None)
    wall = datetime.now(timezone.utc)
    start = fixture.at("08:00")
    until = start + timedelta(minutes=15)

    class Store:
        def __init__(self, state):
            self.state = state

        def get(self, kind, key):
            return self.state

    running = SharedClock(Store(dict(status="RUNNING", speed=20, wall_at=wall.isoformat(),
                                     simulation_at=start.isoformat(), until=until.isoformat())))
    assert not clock_frozen(running)

    at_cutoff = SharedClock(Store(dict(status="RUNNING", speed=20, wall_at=(wall - timedelta(minutes=5)).isoformat(),
                                       simulation_at=start.isoformat(), until=until.isoformat())))
    assert clock_frozen(at_cutoff)

    stopping = SharedClock(Store(dict(status="STOPPING", speed=20, wall_at=wall.isoformat(),
                                      simulation_at=start.isoformat(), until=until.isoformat())))
    assert clock_frozen(stopping)
