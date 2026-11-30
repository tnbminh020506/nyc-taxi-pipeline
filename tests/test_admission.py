# 2.3 | Mạnh | Kiểm tra admission ledger và coverage cho snapshot.
#
# Giờ New York ngày 31/03/2025 (EDT). Độ trễ ledger 60 phút. Ca cuối nối ledger với bản chép archive và
# publish_snapshot của ingestion (tests/ingestion_contract.py), rồi đọc bằng batch.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_admission.py
from __future__ import annotations

import importlib.util
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

import archive_fixtures as AF  # noqa: E402
import ingestion_contract as IC  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import archive_input as AI  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import orchestrator as O  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import staging as S  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import window_summary as WS  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import admission as AD  # noqa: E402

REPLAY = AF.REPLAY
SCOPE = AF.SCOPE
POLICY = "watermark-1"
CONFIG = AD.AdmissionConfig(POLICY, SCOPE)


def at(clock):
    return datetime.fromisoformat(AF.local(clock))


def row(offset, event_id, clock, request_id=None, partition=0, **over):
    """Dòng của micro-batch (``to_admission_rows``) cho một ``ride_requested``."""
    request_id = request_id or event_id
    raw = AF.ride(request_id, AF.local(clock), event_id=event_id)
    base = {
        "kafka_topic": "taxi-events", "kafka_partition": partition, "kafka_offset": offset,
        "kafka_timestamp": "2025-03-31T16:00:00.000000+00:00", "raw_value": json.dumps(raw), "replay_id": REPLAY,
        "scope_id": SCOPE, "event_id": event_id, "event_type": "ride_requested", "event_time": AF.local(clock),
        "reject_reason": None, "is_other_replay": False, "request_id": request_id, "trip_id": None, "session": REPLAY,
    }
    base.update(over)
    return base


def run(repository, rows, batch_id=0, config=CONFIG):
    return AD.process_admission_batch(rows, batch_id, repository, config)


def decisions(repository):
    return {e["offset"]: (e["decision"], e["reason"]) for e in repository.list_admissions(REPLAY)}


# ---------------------------------------------------------------------------
# Các quyết định
# ---------------------------------------------------------------------------
def first_batches(repository):
    # Lô 0: nhận a, b; mốc → 09:30 − 60 phút = 08:30.
    run(repository, [row(0, "a", "08:01"), row(1, "b", "09:30")], 0)
    second = [
        row(2, "other", "09:00", is_other_replay=True, replay_id="demo-02"),
        row(3, "bad", "09:00", reject_reason="missing_pickup_zone_id"),
        row(4, "a", "08:01", request_id="new"),  # trùng event_id
        row(5, "a2", "08:02", request_id="a"),  # trùng request_id
        row(6, "late", "08:29"),  # trước mốc 08:30
        row(7, "edge", "08:30"),  # đúng mốc: nhận
        row(8, "alien", "09:00", scope_id="replay-other"),
    ]
    return second, run(repository, second, 1)


def test_every_decision_and_ledger_fields():
    repository = AD.InMemoryAdmissionRepository()
    _, result = first_batches(repository)
    assert decisions(repository) == {
        0: ("accepted", "on_time"), 1: ("accepted", "on_time"),
        3: ("quarantined", "missing_pickup_zone_id"), 4: ("duplicate", "duplicate_event_id"),
        5: ("duplicate", "duplicate_business_key"), 6: ("quarantined", "late"), 7: ("accepted", "on_time"),
        8: ("quarantined", "foreign_scope"),
    }
    assert (result.other_replay, result.received) == (1, 7)  # offset 2 không ghi
    entry = repository.list_admissions(REPLAY)[5]  # offset 6
    assert entry == {
        "kind": "admission", "entry_id": entry["entry_id"], "scope_id": SCOPE, "replay_id": REPLAY,
        "policy_version": POLICY, "topic": "taxi-events", "partition": 0, "offset": 6, "decision": "quarantined",
        "event_id": "late", "event_at": "2025-03-31T08:29:00-04:00",
        "ingested_at": "2025-03-31T16:00:00.000000+00:00", "watermark_at": "2025-03-31T12:30:00+00:00",
        "reason": "late",
    }
    assert len({e["entry_id"] for e in repository.list_admissions(REPLAY)}) == 8
    assert all(e["scope_id"] == SCOPE for e in repository.list_admissions(REPLAY))
    for item in repository.list_admissions(REPLAY):
        IC._validate_admission(item)


def test_rejected_event_does_not_claim_keys_and_offsets_order_decides():
    repository = AD.InMemoryAdmissionRepository()
    rows = [
        row(2, "x", "08:01"),  # offset lớn hơn của cùng sự kiện: duplicate dù đứng trước trong lô
        row(1, "x", "08:01"),
        row(0, "x", "08:01", reject_reason="unsupported_schema_version"),  # bản hỏng không giữ khóa
    ]
    run(repository, rows)
    assert decisions(repository) == {
        0: ("quarantined", "unsupported_schema_version"), 1: ("accepted", "on_time"),
        2: ("duplicate", "duplicate_event_id"),
    }


def test_raw_identity_follows_the_archive_record():
    def raw(**over):
        return json.dumps({**AF.ride("r", AF.local("08:01")), **over})

    assert AD.raw_identity(raw(event_id=" padded ")) == (" padded ", AF.local("08:01"))  # nguyên chuỗi gốc
    assert AD.raw_identity(raw(schema_version="2")) == (None, None)
    assert AD.raw_identity(raw(event_at="2025-03-31T08:01:00")) == ("req-r", None)  # thiếu offset
    assert AD.raw_identity(raw(event_at=7)) == ("req-r", None)
    for value in ("{oops", "[1]", None):
        assert AD.raw_identity(value) == (None, None)


def test_rerun_keeps_decisions_and_crash_before_watermark_is_safe(monkeypatch):
    repository = AD.InMemoryAdmissionRepository()
    second, _ = first_batches(repository)
    ledger = repository.list_admissions(REPLAY)
    mark = repository.read_admission_watermark(REPLAY)
    again = run(repository, second, 1)
    assert (again.already_decided, again.decisions) == (6, {})
    assert repository.list_admissions(REPLAY) == ledger and repository.read_admission_watermark(REPLAY) == mark
    # Sập sau khi ghi dòng nhưng trước khi ghi mốc: chạy lại cho cùng quyết định và mốc.
    original = repository.commit_admission_watermark

    def crash(*args):
        repository.commit_admission_watermark = original
        raise RuntimeError("sập")

    repository.commit_admission_watermark = crash
    third = [row(9, "newer", "11:00"), row(10, "between", "08:45")]
    with pytest.raises(RuntimeError):
        run(repository, third, 2)
    assert repository.read_admission_watermark(REPLAY)[0] == mark[0]
    run(repository, third, 2)
    assert decisions(repository)[10] == ("accepted", "on_time")  # xét theo mốc trước lô, không theo 10:00
    assert repository.read_admission_watermark(REPLAY)[0] == at("10:00")
    run(repository, [row(11, "old", "09:59")], 3)
    assert decisions(repository)[11] == ("quarantined", "late")


def test_journal_claim_and_acknowledge():
    wall = [0.0]
    repository = AD.InMemoryAdmissionRepository(wall=lambda: wall[0])
    run(repository, [row(i, f"e{i}", "08:01") for i in range(3)])
    first = repository.claim_journal(limit=2, lease_seconds=10)
    rest = repository.claim_journal(limit=5, lease_seconds=10)
    assert (len(first), len(rest), repository.claim_journal(limit=5, lease_seconds=10)) == (2, 1, [])
    items = [(c.entry["entry_id"], c.lease_token) for c in first]
    with pytest.raises(ValueError, match="committed"):
        repository.acknowledge_journal(items, {"status": "pending"})
    wall[0] = 11
    reclaimed = repository.claim_journal(limit=5, lease_seconds=10)
    assert len(reclaimed) == 3  # lease hết hạn mà chưa ack thì nhận lại
    with pytest.raises(ValueError, match="Lease"):
        repository.acknowledge_journal(items, {"status": "committed"})
    repository.acknowledge_journal([(c.entry["entry_id"], c.lease_token) for c in reclaimed], {"status": "committed"})
    wall[0] = 100
    assert repository.claim_journal(limit=5, lease_seconds=10) == []


def test_coverage_statement():
    repository = AD.InMemoryAdmissionRepository()
    start = at("08:00")
    assert AD.coverage_statement(repository, REPLAY, start) == {
        "status": "pending", "reason": "no_admission_watermark",
    }
    run(repository, [row(0, "a", "09:10")])  # mốc 08:10: chưa qua cửa sổ 08:00
    assert AD.coverage_statement(repository, REPLAY, start)["reason"] == "watermark_before_first_window"
    run(repository, [row(1, "b", "10:44")], 1)  # mốc 09:44 → range_end 09:30
    assert AD.coverage_statement(repository, REPLAY, start) == {
        "status": "confirmed", "range_start": "2025-03-31T12:00:00+00:00", "range_end": "2025-03-31T13:30:00+00:00",
    }
    for bad in (at("08:05"), datetime(2025, 3, 31, 8, 0)):
        with pytest.raises(ValueError):
            AD.coverage_statement(repository, REPLAY, bad)
    for kwargs in ({"policy_version": " "}, {"scope_id": ""}, {"watermark_delay": timedelta(-1)}):
        with pytest.raises(ValueError):
            AD.AdmissionConfig(**{"policy_version": "p", "scope_id": "s", **kwargs})


def test_script_arguments_for_admission(monkeypatch):
    spec = importlib.util.spec_from_file_location("run_stream_admission", ROOT / "scripts" / "run_stream.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)

    def reached_spark(*args, **kwargs):
        raise RuntimeError("đã tới bước mở Spark")

    monkeypatch.setattr(script, "build_spark", reached_spark)
    base = ["--replay-id", REPLAY, "--queries", "admission"]
    ok = ["--admission-policy-version", POLICY, "--scope-id", SCOPE]
    for extra, message in (
        ([], "admission-policy-version"), (ok[:2], "scope-id"),
        (ok + ["--source", "files", "--input-dir", "x"], "kafka"),
    ):
        with pytest.raises(SystemExit, match=message):
            script.main(base + extra)
    with pytest.raises(RuntimeError, match="mở Spark"):
        script.main(base + ok)


# ---------------------------------------------------------------------------
# Đầu cuối: truy vấn admission → archive → snapshot confirmed → batch
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-admission",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def kafka_files():
    """Hai lô (offset 0–9 và 10) của partition 0; value là JSON như producer gửi."""
    c = AF.local
    broken = AF.ride("bad", c("08:30"))
    del broken["pickup_zone_id"]
    first = [
        AF.ride("A", c("08:01")), AF.ride("B", c("08:02")), AF.ride("A", c("08:01")), AF.ride("C", c("08:20")),
        AF.pickup("t1", ["A", "B"], c("08:05")), AF.dropoff("t1", "A", c("08:25")),
        AF.dropoff("t1", "B", c("08:40")), broken, AF.ride("Z", c("08:10"), replay_id="demo-02"),
        AF.ride("D", c("10:00")),  # watermark → 09:00
    ]
    return [first, [AF.ride("tardy", c("08:10"))]]


def test_ledger_makes_a_confirmed_snapshot_that_batch_can_publish(spark, tmp_path):
    records, offset = [], 0
    source = tmp_path / "kafka"
    source.mkdir()
    for index, events in enumerate(kafka_files()):
        lines = []
        for event in events:
            value = json.dumps(event, ensure_ascii=False).encode("utf-8")
            millis = AF.KAFKA_MS + offset
            records.append(SimpleNamespace(
                topic="taxi-events", partition=0, offset=offset, timestamp=millis, key=b"k", value=value, headers=[],
            ))
            stamp = datetime.fromtimestamp(millis / 1000, tz=timezone.utc).isoformat()
            lines.append(json.dumps({
                "value": value.decode("utf-8"), "topic": "taxi-events", "partition": 0, "offset": offset,
                "timestamp": stamp,
            }))
            offset += 1
        path = source / f"batch-{index}.jsonl"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        import os

        os.utime(path, (1_700_000_000 + index, 1_700_000_000 + index))

    repository = AD.InMemoryAdmissionRepository()
    raw = (
        spark.readStream.schema("value string, topic string, partition int, offset long, timestamp timestamp")
        .option("maxFilesPerTrigger", "1")
        .json(str(source))
    )
    query = AD.start_admission(
        AD.build_admission_events(raw, REPLAY), AD.admission_sink(repository, CONFIG), str(tmp_path / "ckpt"),
        available_now=True,
    )
    query.awaitTermination()
    assert query.exception() is None
    assert decisions(repository) == {
        0: ("accepted", "on_time"), 1: ("accepted", "on_time"), 2: ("duplicate", "duplicate_event_id"),
        3: ("accepted", "on_time"), 4: ("accepted", "on_time"), 5: ("accepted", "on_time"),
        6: ("accepted", "on_time"), 7: ("quarantined", "missing_pickup_zone_id"), 9: ("accepted", "on_time"),
        10: ("quarantined", "late"),
    }

    # Archive journal và snapshot theo đúng logic của ingestion.
    store = IC.LocalStore(tmp_path / "hdfs")
    events_receipt = IC.event_segment(store, records)
    journal = IC.archive_journal(repository, store, store.root)
    coverage = AD.coverage_statement(repository, REPLAY, at("08:00"))
    assert coverage["range_end"] == "2025-03-31T13:00:00+00:00"  # 09:00
    snapshot = IC.publish_snapshot(store, store.root, {
        "scope_id": SCOPE, "replay_id": REPLAY, "admission_policy_version": POLICY, "cutoff": AF.local("10:30"),
        "coverage": coverage,
        "archive_offset_ranges": [{"topic": "taxi-events", "partition": 0, "offset_start": 0, "offset_end": 11}],
        "receipt_uris": [r["receipt_uri"] for r in [events_receipt, *journal]],
    })

    staging = S.InMemoryStagingRepository()
    report = O.run_batch_cycle(
        spark, AI.load_snapshot(spark, snapshot["snapshot_uri"]),
        O.BatchRunConfig(range_start=at("08:00"), zones=(161, 230)), staging,
    )
    assert (report.publication_status, report.cutoff) == ("published", at("09:00"))
    assert (report.b2_status, report.window_counts_status) == ("succeeded", "succeeded")
    archive = report.quality["archive"]
    assert archive["admission_applied"] and (archive["requests"], archive["pickups"], archive["dropoffs"]) == (4, 1, 2)
    assert (archive["admission_quarantined"], archive["admission_duplicate"]) == (2, 1)
    counts = {
        (r["zone_id"], (r["window_start"] - timedelta(hours=4)).strftime("%H:%M")):
            tuple(r[name] for name in WS.COUNT_COLUMNS)
        for r in staging.published_window_counts(SCOPE, report.batch_version)
    }
    # (request, pickup_trip, dropoff_request, completed_trip, shared_trip); request muộn 08:10 không được đếm.
    assert counts[(161, "08:00")] == (2, 1, 0, 0, 1)
    assert counts[(161, "08:15")] == (1, 0, 0, 0, 0)
    assert counts[(230, "08:15")] == (0, 0, 1, 0, 0)
    assert counts[(230, "08:30")] == (0, 0, 1, 1, 0)
    assert all(value is not None for values in counts.values() for value in values)
