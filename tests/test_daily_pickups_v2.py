# 2.2 | Mạnh | Kiểm tra Batch 3: trung bình lượt đón trong ngày.
#
# Pickup đi qua router thật (nhánh pickups trên DataFrame tĩnh); đáp án tính tay ghi trong comment.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_daily_pickups_v2.py
from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import Row  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from nyc_taxi_pipeline.pipeline.batch import common as C  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import daily_pickup_average as DP  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch.staging import InMemoryStagingRepository  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402

ZONE_A = 161
ZONE_B = 230
SCOPE = "replay-test"
REPLAY = "demo-01"
DAY = "2025-03-31"


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-daily-pickups",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Dựng đầu vào
# ---------------------------------------------------------------------------
def at(text):
    return datetime.fromisoformat(text)


def utc(*parts):
    return datetime(*parts, tzinfo=timezone.utc)


def local(hhmm, day=DAY, offset="-04:00"):
    return f"{day}T{hhmm}:00{offset}"


def pickup(trip_id, when, zone=ZONE_A, request_ids=None, event_id=None, scope=SCOPE):
    ids = request_ids or [f"r-{trip_id}"]
    return json.dumps({
        "schema_version": 2, "event_id": event_id or f"p-{trip_id}", "replay_id": REPLAY, "scope_id": scope,
        "event_type": "pickup_completed", "event_at": when, "source_kind": "dispatch", "trip_id": trip_id,
        "request_ids": ids, "picked_up_at": when, "pickup_zone_id": zone,
        "trip_mode": "solo" if len(ids) == 1 else "shared", "outbox_id": f"ob-{trip_id}",
    })


def trips(hhmm, count, zone=ZONE_A, day=DAY, offset="-04:00"):
    """``count`` trip khác nhau đón lúc ``hhmm``."""
    return [pickup(f"{day}-{hhmm}{offset}-{zone}-{i}", local(hhmm, day, offset), zone) for i in range(count)]


def pickups_df(spark, lines):
    raw = spark.createDataFrame([Row(value=line) for line in lines], "value string")
    return R.route_events(raw, REPLAY).pickups


def windows(spark, start, end, without=()):
    skip = {int(at(w).timestamp()) for w in without}
    epochs = [e for e in range(int(at(start).timestamp()), int(at(end).timestamp()), 900) if e not in skip]
    return spark.createDataFrame([(e,) for e in epochs], "e long").select(
        F.timestamp_seconds("e").alias("window_start")
    )


def full_day(spark, without=(), day=DAY, offset="-04:00", next_day="2025-04-01", next_offset="-04:00"):
    return windows(spark, local("00:00", day, offset), local("00:00", next_day, next_offset), without)


def config(cutoff=None, **over):
    values = {"scope_id": SCOPE, "batch_version": "v1", "cutoff": at(cutoff or local("01:00"))}
    values.update(over)
    return DP.DailyPickupConfig(**values)


def compute(spark, lines, covered=None, cfg=None, zones=(ZONE_A,)):
    return DP.compute_daily_pickups(
        pickups_df(spark, lines),
        covered if covered is not None else full_day(spark),
        cfg or config(),
        zones=None if zones is None else list(zones),
    )


def rows_by_zone(result):
    return {r["zone_id"]: r for r in DP.staging_rows(result)}


def numbers(row):
    return row["pickup_trip_sum"], row["active_window_count"], row["average_pickup_trips"]


def coverage(row):
    return row["covered_window_count"], row["expected_window_count"], row["coverage_status"]


# Bốn cửa sổ 00:00–01:00 có 2, 0, 6, 4 trip.
EXAMPLE = trips("00:01", 2) + trips("00:31", 6) + trips("00:46", 4)


# ---------------------------------------------------------------------------
# 1–2. Công thức
# ---------------------------------------------------------------------------
def test_design_example(spark):
    # (2 + 6 + 4) / 3 = 4.0; cửa sổ 00:15 có 0 trip không vào mẫu số.
    result = compute(spark, EXAMPLE)
    row = rows_by_zone(result)[ZONE_A]
    assert numbers(row) == (12, 3, 4.0)
    assert coverage(row) == (4, 4, "complete")
    assert row["is_day_final"] is False
    assert (row["scope_id"], row["batch_version"], row["business_date"]) == (SCOPE, "v1", date(2025, 3, 31))
    assert row["cutoff"] == utc(2025, 3, 31, 5, 0)
    assert result.status == C.STATUS_SUCCEEDED
    assert result.rows.columns == list(DP.DAILY_COLUMNS)
    q = result.quality
    assert (q["rows_read"], q["pickups_counted"], q["zones_with_activity"]) == (12, 12, 1)


def test_average_is_not_rounded(spark):
    row = rows_by_zone(compute(spark, trips("00:01", 2) + trips("00:16", 1) + trips("00:31", 1)))[ZONE_A]
    assert numbers(row) == (4, 3, 4 / 3)


def test_zone_without_pickups_has_null_average(spark):
    rows = rows_by_zone(compute(spark, EXAMPLE, zones=(ZONE_A, ZONE_B)))
    assert numbers(rows[ZONE_B]) == (0, 0, None)
    assert coverage(rows[ZONE_B]) == (4, 4, "complete")
    result = compute(spark, [], zones=(ZONE_A, ZONE_B))
    assert [numbers(r) for r in DP.staging_rows(result)] == [(0, 0, None), (0, 0, None)]
    assert result.status == C.STATUS_SUCCEEDED  # ngày có cửa sổ đủ độ phủ


# ---------------------------------------------------------------------------
# 3. Độ phủ
# ---------------------------------------------------------------------------
def test_pickups_in_uncovered_window_are_dropped(spark):
    # 00:30 thiếu độ phủ: 6 trip của nó bị bỏ dù P > 0 → (2 + 4) / 2 = 3.0
    result = compute(spark, EXAMPLE, full_day(spark, without=[local("00:30")]))
    row = rows_by_zone(result)[ZONE_A]
    assert numbers(row) == (6, 2, 3.0)
    assert coverage(row) == (3, 4, "partial")
    assert (result.quality["pickups_dropped_uncovered"], result.quality["pickups_counted"]) == (6, 6)


def test_no_covered_window_is_insufficient(spark):
    result = compute(spark, EXAMPLE, windows(spark, local("05:00"), local("06:00")))
    row = rows_by_zone(result)[ZONE_A]
    assert numbers(row) == (0, 0, None) and coverage(row) == (0, 4, "none")
    assert result.status == C.STATUS_INSUFFICIENT_DATA
    assert result.quality["pickups_dropped_uncovered"] == 12


# ---------------------------------------------------------------------------
# 4. Phạm vi ngày và cửa sổ đang mở
# ---------------------------------------------------------------------------
def test_previous_day_open_window_and_future_are_ignored(spark):
    lines = (
        EXAMPLE
        + trips("23:50", 5, day="2025-03-30")  # ngày trước
        + trips("01:03", 7)  # cửa sổ 01:00 đang mở (cutoff 01:07)
        + trips("01:20", 9)  # sau cutoff
    )
    covered = windows(spark, local("23:00", "2025-03-30"), local("02:00"))  # độ phủ cả hai ngày
    result = compute(spark, lines, covered, config(local("01:07")))
    row = rows_by_zone(result)[ZONE_A]
    assert numbers(row) == (12, 3, 4.0) and coverage(row) == (4, 4, "complete")
    assert result.quality["pickups_outside_closed_day"] == 21


# ---------------------------------------------------------------------------
# 5. is_day_final
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "cutoff, without, final, expected_coverage",
    [
        (local("00:00", "2025-04-01"), (), True, (96, 96, "complete")),
        (local("00:07", "2025-04-01"), (), True, (96, 96, "complete")),
        (local("00:00", "2025-04-01"), (local("12:00"),), False, (95, 96, "partial")),
        (local("12:00"), (), False, (48, 48, "complete")),
        (local("23:59"), (), False, (95, 95, "complete")),  # cửa sổ 23:45 chưa chốt
    ],
)
def test_is_day_final(spark, cutoff, without, final, expected_coverage):
    result = compute(spark, EXAMPLE, full_day(spark, without), config(cutoff))
    row = rows_by_zone(result)[ZONE_A]
    assert row["business_date"] == date(2025, 3, 31)
    assert row["is_day_final"] is final and coverage(row) == expected_coverage
    assert numbers(row) == (12, 3, 4.0)


def test_run_after_quarter_past_midnight_moves_to_new_day(spark):
    covered = windows(spark, local("00:00"), local("01:00", "2025-04-01"))
    row = rows_by_zone(compute(spark, EXAMPLE, covered, config(local("00:15", "2025-04-01"))))[ZONE_A]
    assert (row["business_date"], row["is_day_final"]) == (date(2025, 4, 1), False)
    assert numbers(row) == (0, 0, None) and coverage(row) == (1, 1, "complete")


# ---------------------------------------------------------------------------
# 6. Khử trùng và trip ghép
# ---------------------------------------------------------------------------
def test_resent_pickup_and_shared_trip_count_once(spark):
    when = local("00:05")
    lines = [
        pickup("t1", when), pickup("t1", when), pickup("t1", when),  # gửi lại hai lần
        pickup("t1", when, event_id="p-other"),  # cùng trip, event_id khác
        pickup("t2", when, request_ids=["r2", "r3"]),  # trip ghép: một lượt đón
    ]
    row = rows_by_zone(compute(spark, lines))[ZONE_A]
    assert numbers(row) == (2, 1, 2.0)


def test_core_deduplicates_by_replay_and_trip(spark):
    df = spark.createDataFrame(
        [
            (REPLAY, SCOPE, "t1", local("00:05"), ZONE_A),
            (REPLAY, SCOPE, "t1", local("00:20"), ZONE_B),  # trùng khóa, khác nội dung: lấy bản sớm nhất
            ("demo-02", SCOPE, "t1", local("00:20"), ZONE_A),  # phiên khác trong cùng scope: trip khác
            (REPLAY, SCOPE, " ", local("00:20"), ZONE_A),
        ],
        "replay_id string, scope_id string, trip_id string, t string, pickup_zone_id int",
    ).withColumn("picked_up_at", F.to_timestamp("t"))
    result = DP.compute_daily_pickups(df, full_day(spark), config(), zones=[ZONE_A, ZONE_B])
    rows = rows_by_zone(result)
    assert numbers(rows[ZONE_A]) == (2, 2, 1.0) and numbers(rows[ZONE_B]) == (0, 0, None)
    q = result.quality
    assert (q["duplicates_dropped"], q["duplicate_id_conflicts"], q["rows_rejected"]) == (1, 1, 1)
    assert q["rejected_by_reason"] == {"missing_row_id": 1}


def test_foreign_scope_is_refused(spark):
    with pytest.raises(ValueError, match="scope"):
        compute(spark, [pickup("t1", local("00:05"), scope="other")])


def test_unlisted_zone_and_zones_from_data(spark):
    lines = trips("00:01", 2) + trips("00:01", 3, zone=99)
    result = compute(spark, lines)
    assert result.quality["rows_zone_not_listed"] == 3 and set(rows_by_zone(result)) == {ZONE_A}
    result = compute(spark, lines, zones=None)
    assert set(rows_by_zone(result)) == {99, ZONE_A} and result.quality["zone_source"] == "data"


# ---------------------------------------------------------------------------
# 7. DST
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "day, offset, next_day, next_offset, expected",
    [
        ("2025-03-09", "-05:00", "2025-03-10", "-04:00", 92),  # tiến giờ
        ("2025-11-02", "-04:00", "2025-11-03", "-05:00", 100),  # lùi giờ
    ],
)
def test_dst_day_window_counts(spark, day, offset, next_day, next_offset, expected):
    covered = full_day(spark, day=day, offset=offset, next_day=next_day, next_offset=next_offset)
    lines = trips("12:00", 3, day=day, offset=next_offset)
    result = compute(spark, lines, covered, config(local("00:00", next_day, next_offset)))
    row = rows_by_zone(result)[ZONE_A]
    assert coverage(row) == (expected, expected, "complete")
    assert row["is_day_final"] is True and row["business_date"] == date.fromisoformat(day)
    assert numbers(row) == (3, 1, 3.0)


def test_repeated_hour_is_two_windows(spark):
    # 01:05 EDT và 01:05 EST là hai cửa sổ khác nhau: (1 + 3) / 2 = 2.0
    day = "2025-11-02"
    lines = trips("01:05", 1, day=day) + trips("01:05", 3, day=day, offset="-05:00")
    covered = full_day(spark, day=day, next_day="2025-11-03", next_offset="-05:00")
    row = rows_by_zone(compute(spark, lines, covered, config(local("03:00", day, "-05:00"))))[ZONE_A]
    assert numbers(row) == (4, 2, 2.0) and coverage(row) == (16, 16, "complete")


# ---------------------------------------------------------------------------
# Stage
# ---------------------------------------------------------------------------
class RecordingRepository:
    def __init__(self):
        self.calls = []

    def stage_daily_pickups(self, scope_id, batch_version, rows):
        self.calls.append((scope_id, batch_version, rows))


def test_stage_calls_repository_once_with_python_types(spark):
    repository = RecordingRepository()  # không có hàm công bố nào để gọi
    assert DP.stage_daily_pickups(compute(spark, EXAMPLE, zones=(ZONE_A, ZONE_B)), repository) == 2
    assert len(repository.calls) == 1
    scope_id, version, rows = repository.calls[0]
    assert (scope_id, version) == (SCOPE, "v1")
    assert all(list(r) == list(DP.DAILY_COLUMNS) for r in rows)
    filled, empty = rows
    assert type(filled["business_date"]) is date and type(filled["average_pickup_trips"]) is float
    assert empty["average_pickup_trips"] is None and type(filled["is_day_final"]) is bool
    assert filled["cutoff"].utcoffset() == timedelta(0)
    assert all(
        type(filled[n]) is int
        for n in ("zone_id", "pickup_trip_sum", "active_window_count", "covered_window_count", "expected_window_count")
    )


def test_restaging_same_version_replaces(spark):
    repository = InMemoryStagingRepository()
    DP.stage_daily_pickups(compute(spark, EXAMPLE, zones=(ZONE_A, ZONE_B)), repository)
    DP.stage_daily_pickups(compute(spark, trips("00:01", 5)), repository)  # cùng version: thay thế
    rows = repository.staged_daily_pickups(SCOPE, "v1")
    assert [(r["zone_id"], r["pickup_trip_sum"]) for r in rows] == [(ZONE_A, 5)]
    with pytest.raises(KeyError):
        repository.staged_daily_pickups(SCOPE, "v2")


def test_release_unpersists_result(spark):
    result = compute(spark, EXAMPLE)
    DP.stage_daily_pickups(result, InMemoryStagingRepository())
    assert result.rows.storageLevel.useMemory  # stage không tự giải phóng
    result.release()
    assert not result.rows.storageLevel.useMemory
