# 2.2 | Mạnh | Kiểm tra đọc archive snapshot làm đầu vào batch.
#
# Archive giả dựng trong tmp_path theo định dạng của ingestion (xem archive_fixtures.py); đáp án tính tay
# ghi trong comment.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_archive_input.py
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from archive_fixtures import (  # noqa: E402
    KAFKA_MS, POLICY, REPLAY, SCOPE, TOPIC, Archive, dropoff, local, pickup, ride,
)
from nyc_taxi_pipeline.pipeline.batch import archive_input as AI  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import demand_gradients as DG  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-archive-input",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def read(spark, path):
    return AI.read_archive(spark, AI.load_snapshot(spark, path))


def utc(hour, minute=0):
    return datetime(2025, 3, 31, hour, minute, tzinfo=timezone.utc)


def micros(value):
    return int(value.timestamp() * 1_000_000)


def branch(df, *columns):
    return sorted(tuple(r) for r in df.select(*columns).collect())


# ---------------------------------------------------------------------------
# Một archive hỗn hợp, đọc một lần: partition 2, offset 100–111.
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def mixed(spark, tmp_path_factory):
    archive = Archive(tmp_path_factory.mktemp("mixed"))
    archive.events(
        [
            ride("r1", local("08:01"), source_file="chuyến-đón.parquet"),  # 100 accepted
            pickup("t1", ["r1"], local("08:05")),  # 101 accepted
            dropoff("t1", "r1", local("08:20")),  # 102 accepted
            ride("r2", local("08:02")),  # 103 quarantined
            ride("r3", local("08:03")),  # 104 duplicate
            ride("x1", local("08:04"), replay_id="other-replay"),  # 105 phiên khác
            b"khong phai json",  # 106 không định danh, không có quyết định
            ride("r4", local("08:06"), zone=0),  # 107 accepted nhưng router loại: vùng sai
            pickup("t2", ["a", "b"], local("08:07"), trip_mode="solo"),  # 108 router loại: trip_mode
            ride("r1", local("08:01"), source_file="chuyến-đón.parquet"),  # 109 gửi lại cùng event_id
            ride("r1", local("08:09"), zone=230, event_id="req-r1-v2"),  # 110 cùng request_id, khác nội dung
            ride("r5", local("08:10"), scope_id="other-scope"),  # 111 khác scope, ledger đã loại
        ],
        start=100,
        partition=2,
    )
    decisions = {
        **{(2, o): "accepted" for o in (100, 101, 102, 107, 108, 109, 110)},
        (2, 103): "quarantined", (2, 104): "duplicate", (2, 111): "quarantined",
    }
    archive.admission(decisions)
    archive.admission(decisions)  # journal gửi lại: cùng quyết định, không phải xung đột
    inputs = read(spark, archive.snapshot(coverage=("08:00", "08:30")))
    ts = ("requested_at", "kafka_timestamp")
    request = inputs.requests.select("*", *[F.unix_micros(c).alias(f"{c}_us") for c in ts]).collect()
    data = {
        "inputs": inputs,
        "quality": inputs.quality,
        "request": [r.asDict() for r in request],
        "request_columns": inputs.requests.columns,
        "pickups": branch(inputs.pickups, "trip_id", "request_ids", "pickup_zone_id", "kafka_offset"),
        "dropoffs": branch(inputs.dropoffs, "trip_id", "request_id", "dropoff_zone_id", "kafka_offset"),
        "covered": sorted(
            r[0] for r in inputs.covered_windows.select(F.unix_micros("window_start")).collect()
        ),
    }
    inputs.release()
    return data


def test_reads_three_event_types_and_kafka_metadata(mixed):
    row = mixed["request"][0]
    assert len(mixed["request"]) == 1
    # value_base64 giải mã UTF-8 đúng; bản được giữ là offset nhỏ nhất (100).
    assert (row["request_id"], row["pickup_zone_id"], row["source_file"]) == ("r1", 161, "chuyến-đón.parquet")
    assert (row["demand_valid"], row["scope_id"], row["replay_id"]) == (True, SCOPE, REPLAY)
    assert row["requested_at_us"] == micros(utc(12, 1))  # 08:01 EDT
    assert (row["kafka_topic"], row["kafka_partition"], row["kafka_offset"]) == (TOPIC, 2, 100)
    assert row["kafka_timestamp_us"] == (KAFKA_MS + 100) * 1000
    assert mixed["pickups"] == [("t1", ["r1"], 161, 101)]
    assert mixed["dropoffs"] == [("t1", "r1", 230, 102)]


def test_snapshot_metadata_is_kept(mixed):
    inputs = mixed["inputs"]
    assert (inputs.input_snapshot_id, inputs.scope_id, inputs.replay_id) == ("snapshot-test", SCOPE, REPLAY)
    assert inputs.admission_policy_version == POLICY and inputs.cutoff == utc(13, 0)
    assert inputs.coverage["status"] == "confirmed"
    assert inputs.archive_offset_ranges == (
        {"topic": TOPIC, "partition": 2, "offset_start": 100, "offset_end": 112},
    )
    assert mixed["covered"] == [micros(utc(12, 0)), micros(utc(12, 15))]  # [08:00, 08:30) EDT


def test_admission_and_router_outcomes_are_counted(mixed):
    q = mixed["quality"]
    assert (q["raw_rows"], q["offsets"], q["rows_outside_ranges"], q["duplicate_offset_rows"]) == (12, 12, 0, 0)
    assert q["admission_applied"] is True
    # quarantined gồm cả sự kiện khác scope (111): ledger đã loại nên không báo lỗi trộn scope.
    assert (q["admission_quarantined"], q["admission_duplicate"], q["admission_undecided_other"]) == (2, 1, 1)
    assert (q["rows_other_replay"], q["router_rejected"]) == (1, 2)
    assert q["router_rejected_by_reason"] == {"invalid_pickup_zone_id": 1, "trip_mode_request_ids_mismatch": 1}
    assert (q["duplicate_event_id"], q["duplicate_business_key"], q["conflicting_duplicates"]) == (1, 1, 1)
    assert (q["requests"], q["pickups"], q["dropoffs"]) == (1, 1, 1)
    # Mỗi offset vào đúng một nhóm.
    groups = (
        "admission_quarantined", "admission_duplicate", "admission_undecided_other", "rows_other_replay",
        "router_rejected", "duplicate_event_id", "duplicate_business_key", "requests", "pickups", "dropoffs",
    )
    assert sum(q[g] for g in groups) == q["offsets"]


# ---------------------------------------------------------------------------
# Offset và receipt
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def pending_read(spark, tmp_path_factory):
    """Snapshot pending: offset 1, 2 nằm trong hai receipt, offset 3 ngoài khoảng, ledger loại offset 0."""
    archive = Archive(tmp_path_factory.mktemp("pending"))
    events = [ride(f"r{i}", local("08:01")) for i in range(4)]
    archive.events(events[:3], start=0)
    archive.events(events[1:], start=1)  # retry: offset 1, 2 lặp lại
    archive.admission({(0, 0): "quarantined"})
    ranges = [{"topic": TOPIC, "partition": 0, "offset_start": 0, "offset_end": 3}]
    # Đúng dạng snapshot pending của ingestion: chỉ status và reason.
    coverage = {"status": "pending", "reason": "processing_admission_not_supplied"}
    inputs = read(spark, archive.snapshot(coverage=coverage, ranges=ranges))

    def held():
        persisted = spark.sparkContext._jsc.sc().getPersistentRDDs()
        return [persisted.contains(i) for i in inputs.checkpoint_rdd_ids()]

    data = {
        "requests": branch(inputs.requests, "request_id", "kafka_offset"),
        "covered": inputs.covered_windows.count(),
        "quality": inputs.quality,
        "held_before": held(),
    }
    inputs.release()
    data["held_after"] = held()
    return data


def test_offset_in_two_receipts_is_read_once_and_outside_ranges_dropped(pending_read):
    assert pending_read["requests"] == [("r0", 0), ("r1", 1), ("r2", 2)]
    q = pending_read["quality"]
    # 6 dòng raw: offset 3 ngoài khoảng (1 dòng), offset 1 và 2 mỗi cái thừa 1 bản.
    assert (q["raw_rows"], q["rows_outside_ranges"], q["duplicate_offset_rows"], q["offsets"]) == (6, 1, 2, 3)
    assert q["duplicate_business_key"] == 0 and q["duplicate_event_id"] == 0


def test_pending_coverage_has_no_covered_window_and_ignores_ledger(pending_read):
    q = pending_read["quality"]
    assert pending_read["covered"] == 0
    assert (q["admission_applied"], q["requests"], q["admission_quarantined"], q["covered_windows"]) == (False, 3, 0, 0)


def test_release_frees_the_branches(pending_read):
    assert pending_read["held_before"] == [True, True, True]
    assert pending_read["held_after"] == [False, False, False]


@pytest.mark.parametrize("problem, message", [("conflict", "nội dung khác nhau"), ("gap", "thiếu offset")])
def test_corrupt_archive_is_refused(spark, tmp_path, problem, message):
    archive = Archive(tmp_path)
    archive.events([ride("r0", local("08:01"))], start=0)
    ranges = None
    if problem == "conflict":
        archive.events([ride("khac", local("08:01"))], start=0)
    else:
        ranges = [{"topic": TOPIC, "partition": 0, "offset_start": 0, "offset_end": 2}]
    with pytest.raises(ValueError, match=message):
        read(spark, archive.snapshot(coverage={"status": "pending"}, ranges=ranges))


# ---------------------------------------------------------------------------
# Admission
# ---------------------------------------------------------------------------
def test_confirmed_session_offset_without_decision_fails(spark, tmp_path):
    archive = Archive(tmp_path)
    archive.events([ride("r0", local("08:01")), ride("r1", local("08:02"))])
    archive.admission({(0, 0): "accepted"})
    with pytest.raises(ValueError, match="1 offset của phiên không có quyết định"):
        read(spark, archive.snapshot())


@pytest.mark.parametrize(
    "second, policy, message",
    [
        ("quarantined", POLICY, "hai quyết định khác nhau"),
        ("accepted", "watermark-2", "policy_version khác"),
        ("maybe", POLICY, "decision ngoài"),
    ],
)
def test_bad_admission_ledger_is_refused(spark, tmp_path, second, policy, message):
    archive = Archive(tmp_path)
    archive.events([ride("r0", local("08:01")), ride("r1", local("08:02"))])
    if second == "quarantined":
        archive.admission({(0, 0): "accepted", (0, 1): "accepted"})
        archive.admission({(0, 1): second})
    else:
        archive.admission({(0, 0): "accepted"})
        archive.admission({(0, 1): second}, policy=policy)
    with pytest.raises(ValueError, match=message):
        read(spark, archive.snapshot())


# ---------------------------------------------------------------------------
# Scope
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("confirmed", [False, True])
def test_foreign_scope_event_is_refused(spark, tmp_path, confirmed):
    archive = Archive(tmp_path)
    archive.events([ride("r0", local("08:01")), ride("r1", local("08:02"), scope_id="other-scope")])
    archive.accept_all()  # sự kiện khác scope không có quyết định
    coverage = ("07:00", "09:00") if confirmed else {"status": "pending"}
    with pytest.raises(ValueError, match="other-scope"):
        read(spark, archive.snapshot(coverage=coverage))


# ---------------------------------------------------------------------------
# Kiểm tra snapshot và coverage (không cần Spark)
# ---------------------------------------------------------------------------
def confirmed(start="08:00", end="09:00", **over):
    coverage = {"status": "confirmed", "range_start": local(start), "range_end": local(end)}
    coverage.update(over)
    return {k: v for k, v in coverage.items() if v is not None}


def test_covered_windows_stop_at_cutoff():
    cutoff = datetime.fromisoformat(local("08:50"))
    starts = AI.covered_window_epochs(confirmed(), cutoff)
    # [08:00, min(09:00, 08:50)) → 08:00, 08:15, 08:30; cửa sổ 08:45 chưa trọn.
    assert starts == [int(utc(12, m).timestamp()) for m in (0, 15, 30)]
    assert AI.covered_window_epochs({"status": "pending"}, cutoff) == []


@pytest.mark.parametrize(
    "coverage, message",
    [
        ({}, "confirmed hoặc pending"),
        ({"status": "done"}, "confirmed hoặc pending"),
        (confirmed(range_start=None), "range_start"),
        (confirmed(range_end=None), "range_end"),
        (confirmed(start="08:05"), "mốc 15 phút"),
        (confirmed(end="08:50"), "mốc 15 phút"),
        (confirmed(range_start="2025-03-31T08:00:00"), "thiếu múi giờ"),
        (confirmed(end="08:00"), "khoảng rỗng"),
    ],
)
def test_bad_coverage_is_refused(coverage, message):
    with pytest.raises(ValueError, match=message):
        AI.covered_window_epochs(coverage, datetime.fromisoformat(local("09:00")))


def test_bad_snapshot_is_refused(tmp_path):
    archive = Archive(tmp_path)
    receipt = archive.events([ride("r0", local("08:01"))])
    good = archive.spec()
    assert AI.parse_snapshot(json.dumps(good)).scope_id == SCOPE

    def refuse(message, data):
        with pytest.raises(ValueError, match=message):
            AI.parse_snapshot(json.dumps(data))

    refuse("thiếu khóa", {k: v for k, v in good.items() if k != "coverage"})
    refuse("version", dict(good, version=2))
    refuse("committed", dict(good, receipts=[dict(receipt, status="writing")]))
    refuse("Receipt không hợp lệ", dict(good, receipts=[dict(receipt, kind="other")]))
    refuse("khác snapshot", dict(good, receipts=[dict(receipt, kind="admission", scope_id="x", replay_id=REPLAY)]))
    bad_range = {"topic": TOPIC, "partition": 0, "offset_start": 2, "offset_end": 2}
    refuse("khoảng offset", dict(good, archive_offset_ranges=[bad_range]))


# ---------------------------------------------------------------------------
# Đưa vào batch
# ---------------------------------------------------------------------------
def test_requests_feed_compute_gradients(spark, tmp_path):
    archive = Archive(tmp_path)
    # Cửa sổ 08:00, 08:15, 08:30, 08:45 ở vùng 161: 2, 1, 0, 1 request.
    times = ("08:01", "08:02", "08:16", "08:46")
    archive.events([ride(f"r{i}", local(t)) for i, t in enumerate(times)])
    archive.accept_all()
    inputs = read(spark, archive.snapshot())
    result = DG.compute_gradients(
        inputs.requests,
        inputs.covered_windows,
        DG.GradientConfig(SCOPE, "v1", inputs.cutoff),
        zones=[161],
        row_id_cols=AI.REQUEST_ROW_ID_COLS,
    )
    gradients, statuses = DG.staging_rows(result)
    assert [(g["previous_count"], g["current_count"]) for g in gradients] == [(2, 1), (1, 0), (0, 1)]
    assert [round(g["gradient"] * 15) for g in gradients] == [-1, -1, 1]
    assert [s["status"] for s in statuses] == ["ok"]
    result.release()
    inputs.release()
