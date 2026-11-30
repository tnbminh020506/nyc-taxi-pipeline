# 2.2 | Mạnh | Kiểm tra Batch 2: gradient trong ngày.
#
# Dữ liệu dựng ngay trong test, đáp án tính tay ghi trong comment.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_gradients_v2.py
from __future__ import annotations

import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from nyc_taxi_pipeline.pipeline.batch import common as C  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import demand_gradients as DG  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch.staging import InMemoryStagingRepository  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402

ZONE_A = 161
ZONE_B = 230
SCOPE = "replay-test"
DAY = "2025-03-31"  # thứ Hai, EDT


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-gradients",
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


def many(when, count, zone=ZONE_A):
    """``count`` request khác nhau cùng thời điểm và vùng."""
    return [(f"{when}-{zone}-{i}", when, zone, None) for i in range(count)]


def series(counts, first="08:00", zone=ZONE_A, day=DAY):
    """Request cho các cửa sổ liên tiếp bắt đầu từ ``first``: mỗi phần tử là số request của một cửa sổ."""
    start = at(local(first, day))
    rows = []
    for index, count in enumerate(counts):
        rows += many((start + timedelta(minutes=15 * index, seconds=30)).isoformat(), count, zone)
    return rows


def requests_df(spark, rows, schema_extra=""):
    schema = "source_record_id string, t string, pickup_zone_id int, reject_reason string" + schema_extra
    return spark.createDataFrame(rows, schema).withColumn("requested_at", F.to_timestamp("t")).drop("t")


def windows(spark, start, end, without=()):
    """Cửa sổ đủ độ phủ trong ``[start, end)``, bỏ các mốc trong ``without``."""
    skip = {int(at(w).timestamp()) for w in without}
    epochs = [e for e in range(int(at(start).timestamp()), int(at(end).timestamp()), 900) if e not in skip]
    return spark.createDataFrame([(e,) for e in epochs], "e long").select(
        F.timestamp_seconds("e").alias("window_start")
    )


def morning(spark, without=()):
    return windows(spark, local("00:00"), local("12:00"), without)


def config(cutoff=None, **over):
    values = {"scope_id": SCOPE, "batch_version": "v1", "cutoff": at(cutoff or local("09:00"))}
    values.update(over)
    return DG.GradientConfig(**values)


def compute(spark, rows, covered, cfg=None, zones=(ZONE_A,), **kwargs):
    return DG.compute_gradients(
        requests_df(spark, rows), covered, cfg or config(), zones=None if zones is None else list(zones), **kwargs
    )


def staged(result):
    gradients, statuses = DG.staging_rows(result)
    return gradients, {s["zone_id"]: s for s in statuses}


def values(gradients, zone=ZONE_A):
    mine = [g for g in gradients if g["zone_id"] == zone]
    return [g["gradient"] for g in mine]


def counts_of(gradients, zone=ZONE_A):
    """K số đếm của chuỗi: previous của cặp đầu rồi current của mọi cặp."""
    mine = [g for g in gradients if g["zone_id"] == zone]
    return [mine[0]["previous_count"]] + [g["current_count"] for g in mine]


# ---------------------------------------------------------------------------
# 1. Công thức
# ---------------------------------------------------------------------------
def test_four_windows_three_gradients(spark):
    # 08:00–09:00: 2, 5, 5, 1 → (5−2)/15 = 0.2; (5−5)/15 = 0; (1−5)/15 = −0.2667
    result = compute(spark, series([2, 5, 5, 1]), morning(spark))
    gradients, statuses = staged(result)
    assert values(gradients) == pytest.approx([0.2, 0.0, -4 / 15])
    assert [g["pair_index"] for g in gradients] == [1, 2, 3]
    assert counts_of(gradients) == [2, 5, 5, 1]
    first, last = gradients[0], gradients[-1]
    assert first["previous_window_start"] == utc(2025, 3, 31, 12, 0)  # 08:00 EDT
    assert first["current_window_start"] == utc(2025, 3, 31, 12, 15)
    assert last["current_window_start"] == utc(2025, 3, 31, 12, 45)
    for row in gradients + list(statuses.values()):
        assert row["series_end"] == utc(2025, 3, 31, 13, 0)
        assert row["business_date"] == date(2025, 3, 31)
        assert (row["scope_id"], row["batch_version"], row["K"]) == (SCOPE, "v1", 4)
        assert row["cutoff"] == utc(2025, 3, 31, 13, 0)
    assert (statuses[ZONE_A]["status"], statuses[ZONE_A]["reason"]) == ("ok", None)
    assert result.status == C.STATUS_SUCCEEDED
    assert result.gradients.columns == list(DG.GRADIENT_COLUMNS)
    assert result.series_status.columns == list(DG.STATUS_COLUMNS)
    q = result.quality
    assert (q["rows_read"], q["rows_in_series"], q["zones_ok"], q["gradient_rows"]) == (13, 13, 1, 3)
    assert (q["business_date"], q["reason"]) == ("2025-03-31", None)


def test_design_example(spark):
    # 20, 35, 65, 50 → +1, +2, −1 request/phút
    gradients, _ = staged(compute(spark, series([20, 35, 65, 50]), morning(spark)))
    assert values(gradients) == pytest.approx([1.0, 2.0, -1.0])


# ---------------------------------------------------------------------------
# 2. Cửa sổ 0 request và vùng không có request
# ---------------------------------------------------------------------------
def test_zero_windows_and_zone_without_requests(spark):
    # Vùng A: 3, 0, 6, 0 → −0.2, +0.4, −0.4. Vùng B không có request: 0, 0, 0 và status ok.
    gradients, statuses = staged(compute(spark, series([3, 0, 6, 0]), morning(spark), zones=(ZONE_A, ZONE_B)))
    assert counts_of(gradients) == [3, 0, 6, 0]
    assert values(gradients) == pytest.approx([-0.2, 0.4, -0.4])
    assert values(gradients, ZONE_B) == [0.0, 0.0, 0.0] and counts_of(gradients, ZONE_B) == [0, 0, 0, 0]
    assert len(gradients) == 6
    assert statuses[ZONE_B]["status"] == "ok"


# ---------------------------------------------------------------------------
# 3–4. Thiếu dữ liệu
# ---------------------------------------------------------------------------
def test_start_of_day_has_not_enough_windows(spark):
    # cutoff 00:30: chuỗi 4 cửa sổ phải lùi về 23:30 hôm trước → thiếu, dù hôm trước có dữ liệu và đủ độ phủ.
    covered = windows(spark, local("23:00", "2025-03-30"), local("00:30"))
    rows = series([5, 5], first="23:30", day="2025-03-30") + series([7, 9], first="00:00")
    result = compute(spark, rows, covered, config(local("00:30")), zones=(ZONE_A, ZONE_B))
    gradients, statuses = staged(result)
    assert gradients == [] and result.status == C.STATUS_INSUFFICIENT_DATA
    assert {(s["status"], s["reason"]) for s in statuses.values()} == {("insufficient_data", "not_enough_windows")}
    assert len(statuses) == 2
    assert statuses[ZONE_A]["series_end"] == utc(2025, 3, 31, 4, 30)
    assert statuses[ZONE_A]["business_date"] == date(2025, 3, 31)
    assert (result.quality["rows_in_series"], result.quality["zones_insufficient"]) == (0, 2)
    # Cùng thời điểm với K = 2 thì đủ: 7 → 9.
    gradients, _ = staged(compute(spark, rows, covered, config(local("00:30"), K=2)))
    assert values(gradients) == pytest.approx([2 / 15])


def test_gap_inside_series_is_coverage_gap(spark):
    result = compute(spark, series([2, 5, 5, 1]), morning(spark, without=[local("08:15")]))
    gradients, statuses = staged(result)
    assert gradients == [] and result.status == C.STATUS_INSUFFICIENT_DATA
    assert (statuses[ZONE_A]["status"], statuses[ZONE_A]["reason"]) == ("insufficient_data", "coverage_gap")
    assert result.quality["rows_outside_coverage"] == 5


def test_gap_outside_series_does_not_matter(spark):
    covered = morning(spark, without=[local("07:45"), local("09:00")])
    gradients, statuses = staged(compute(spark, series([2, 5, 5, 1]), covered))
    assert values(gradients) == pytest.approx([0.2, 0.0, -4 / 15]) and statuses[ZONE_A]["status"] == "ok"


def test_not_enough_windows_is_checked_before_coverage(spark):
    result = compute(spark, [], windows(spark, local("00:00"), local("00:15")), config(local("00:30")))
    assert result.quality["reason"] == "not_enough_windows"


def test_last_window_missing_coverage_does_not_move_series(spark):
    # W_last không xét độ phủ: thiếu 08:45 thì báo coverage_gap, không lùi chuỗi về 08:30.
    result = compute(spark, series([2, 5, 5, 1]), morning(spark, without=[local("08:45")]))
    _, statuses = staged(result)
    assert statuses[ZONE_A]["reason"] == "coverage_gap"
    assert statuses[ZONE_A]["series_end"] == utc(2025, 3, 31, 13, 0)


# ---------------------------------------------------------------------------
# 5–6. cutoff và ngày hiện tại
# ---------------------------------------------------------------------------
def test_cutoff_between_marks_uses_last_closed_window(spark):
    # 09:07: cửa sổ 09:00–09:15 đang mở, 7 request của nó không vào chuỗi.
    rows = series([2, 5, 5, 1, 7])
    result = compute(spark, rows, morning(spark), config(local("09:07")))
    gradients, _ = staged(result)
    assert counts_of(gradients) == [2, 5, 5, 1]
    assert gradients[0]["series_end"] == utc(2025, 3, 31, 13, 0)
    assert gradients[0]["cutoff"] == utc(2025, 3, 31, 13, 7)


def test_midnight_cutoff_belongs_to_previous_day(spark):
    covered = windows(spark, local("22:00"), local("01:00", "2025-04-01"))
    cfg = config(local("00:00", "2025-04-01"))
    gradients, statuses = staged(compute(spark, series([1, 2, 4, 8], first="23:00"), covered, cfg))
    assert counts_of(gradients) == [1, 2, 4, 8]
    assert statuses[ZONE_A]["business_date"] == date(2025, 3, 31)
    assert statuses[ZONE_A]["series_end"] == utc(2025, 4, 1, 4, 0)  # 00:00 ngày 01/04


@pytest.mark.parametrize(
    "cutoff, day, last_end, windows_in_day",
    [
        ("2025-03-31T09:00:00-04:00", date(2025, 3, 31), utc(2025, 3, 31, 13, 0), 36),
        ("2025-03-31T09:14:59.999-04:00", date(2025, 3, 31), utc(2025, 3, 31, 13, 0), 36),
        ("2025-04-01T00:00:00-04:00", date(2025, 3, 31), utc(2025, 4, 1, 4, 0), 96),
        ("2025-04-01T00:14:00-04:00", date(2025, 3, 31), utc(2025, 4, 1, 4, 0), 96),
        ("2025-04-01T00:15:00-04:00", date(2025, 4, 1), utc(2025, 4, 1, 4, 15), 1),
        ("2025-04-01T04:00:00+00:00", date(2025, 3, 31), utc(2025, 4, 1, 4, 0), 96),  # cùng mốc, viết theo UTC
    ],
)
def test_current_day(spark, cutoff, day, last_end, windows_in_day):
    current = C.current_day(spark, at(cutoff))
    assert current.business_date == day
    assert current.last_end == int(last_end.timestamp())
    assert len(current.closed_window_starts()) == windows_in_day


# ---------------------------------------------------------------------------
# 7. DST
# ---------------------------------------------------------------------------
def test_fall_back_series_is_consecutive_in_absolute_time(spark):
    # Chuỗi kết thúc 01:30 EST (06:30Z): 01:30 EDT, 01:45 EDT, 01:00 EST, 01:15 EST.
    day = "2025-11-02"
    starts = [local("01:30", day), local("01:45", day), local("01:00", day, "-05:00"), local("01:15", day, "-05:00")]
    rows = [r for start, count in zip(starts, [1, 3, 6, 10]) for r in many(start, count)]
    covered = windows(spark, local("00:00", day), local("03:00", day, "-05:00"))
    result = compute(spark, rows, covered, config(local("01:30", day, "-05:00")))
    gradients, _ = staged(result)
    assert values(gradients) == pytest.approx([2 / 15, 3 / 15, 4 / 15])
    assert [g["previous_window_start"] for g in gradients] == [
        utc(2025, 11, 2, 5, 30), utc(2025, 11, 2, 5, 45), utc(2025, 11, 2, 6, 0),
    ]


def test_spring_forward_series_skips_missing_hour(spark):
    # 03:30 EDT: chuỗi gồm 01:30 EST, 01:45 EST, 03:00 EDT, 03:15 EDT (liền nhau theo giờ tuyệt đối).
    day = "2025-03-09"
    starts = [local("01:30", day, "-05:00"), local("01:45", day, "-05:00"), local("03:00", day), local("03:15", day)]
    rows = [r for start, count in zip(starts, [4, 4, 1, 7]) for r in many(start, count)]
    covered = windows(spark, local("00:00", day, "-05:00"), local("05:00", day))
    gradients, _ = staged(compute(spark, rows, covered, config(local("03:30", day))))
    assert counts_of(gradients) == [4, 4, 1, 7]
    assert values(gradients) == pytest.approx([0.0, -0.2, 0.4])


# ---------------------------------------------------------------------------
# 8. K
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "k, expected_counts",
    [(2, [7, 11]), (6, [2, 3, 5, 6, 7, 11])],
)
def test_other_series_lengths(spark, k, expected_counts):
    # Sáu cửa sổ 07:30–09:00: 2, 3, 5, 6, 7, 11
    rows = series([2, 3, 5, 6, 7, 11], first="07:30")
    result = compute(spark, rows, morning(spark), config(K=k))
    gradients, _ = staged(result)
    assert len(gradients) == k - 1 and counts_of(gradients) == expected_counts
    assert values(gradients) == pytest.approx([(b - a) / 15 for a, b in zip(expected_counts, expected_counts[1:])])


@pytest.mark.parametrize("bad", [1, 0, -4, 4.0, "4", True])
def test_invalid_k(bad):
    with pytest.raises(ValueError, match="K"):
        config(K=bad)


def test_default_k_is_four():
    assert config().K == 4


# ---------------------------------------------------------------------------
# 9. Khử trùng, scope, vùng
# ---------------------------------------------------------------------------
def test_duplicates_count_once_and_rerun_is_identical(spark):
    rows = series([2, 5, 5, 1])
    noisy = rows + rows[:4] + [("bad", local("08:50"), ZONE_A, "source_validation_error")]
    first = compute(spark, noisy, morning(spark), zones=(ZONE_A, ZONE_B))
    second = DG.compute_gradients(
        requests_df(spark, list(reversed(noisy))).repartition(3), morning(spark), config(), zones=[ZONE_B, ZONE_A]
    )
    assert DG.staging_rows(first) == DG.staging_rows(second)
    assert first.quality == second.quality
    assert counts_of(DG.staging_rows(first)[0]) == [2, 5, 5, 1]
    q = first.quality
    assert (q["rows_read"], q["duplicates_dropped"], q["rows_rejected"]) == (18, 4, 1)


def test_foreign_scope_is_refused(spark):
    df = requests_df(spark, [("r1", local("08:01"), ZONE_A, None, "other")], ", scope_id string")
    with pytest.raises(ValueError, match="scope"):
        DG.compute_gradients(df, morning(spark), config())


def test_zones_from_data_and_unlisted_zone(spark):
    rows = series([1, 1, 1, 1]) + series([2, 2, 2, 2], zone=99)
    result = compute(spark, rows, morning(spark), zones=None)
    assert (result.quality["zones"], result.quality["zone_source"]) == (2, "data")
    result = compute(spark, rows, morning(spark))
    assert result.quality["rows_zone_not_listed"] == 8
    assert {g["zone_id"] for g in DG.staging_rows(result)[0]} == {ZONE_A}


def test_no_zones_at_all_is_insufficient(spark):
    result = compute(spark, [], morning(spark), zones=None)
    assert DG.staging_rows(result) == ([], []) and result.status == C.STATUS_INSUFFICIENT_DATA


# ---------------------------------------------------------------------------
# Stage
# ---------------------------------------------------------------------------
class RecordingRepository:
    def __init__(self):
        self.calls = []

    def stage_gradients(self, scope_id, batch_version, gradient_rows, status_rows):
        self.calls.append((scope_id, batch_version, gradient_rows, status_rows))


def test_stage_calls_repository_once_with_python_types(spark):
    repository = RecordingRepository()  # không có hàm công bố nào để gọi
    result = compute(spark, series([2, 5, 5, 1]), morning(spark), zones=(ZONE_A, ZONE_B))
    assert DG.stage_gradients(result, repository) == (6, 2)
    assert len(repository.calls) == 1
    scope_id, version, gradients, statuses = repository.calls[0]
    assert (scope_id, version) == (SCOPE, "v1")
    assert all(list(r) == list(DG.GRADIENT_COLUMNS) for r in gradients)
    assert all(list(r) == list(DG.STATUS_COLUMNS) for r in statuses)
    row = gradients[0]
    assert type(row["business_date"]) is date and type(row["gradient"]) is float
    assert all(type(row[n]) is int for n in ("zone_id", "pair_index", "previous_count", "current_count", "K"))
    for name in ("series_end", "previous_window_start", "current_window_start", "cutoff"):
        assert row[name].utcoffset() == timedelta(0), name
    assert statuses[0]["series_end"].utcoffset() == timedelta(0) and statuses[0]["reason"] is None


def test_restaging_same_version_replaces(spark):
    repository = InMemoryStagingRepository()
    DG.stage_gradients(compute(spark, series([2, 5, 5, 1]), morning(spark)), repository)
    gap = compute(spark, [], morning(spark, without=[local("08:15")]))
    DG.stage_gradients(gap, repository)  # cùng version: thay thế cả hai tập
    gradients, statuses = repository.staged_gradients(SCOPE, "v1")
    assert gradients == [] and [s["reason"] for s in statuses] == ["coverage_gap"]
    with pytest.raises(KeyError):
        repository.staged_gradients(SCOPE, "v2")


def test_release_unpersists_result(spark):
    result = compute(spark, series([2, 5, 5, 1]), morning(spark))
    frames = (result.gradients, result.series_status)
    DG.stage_gradients(result, InMemoryStagingRepository())
    assert all(df.storageLevel.useMemory for df in frames)  # stage không tự giải phóng
    result.release()
    assert not any(df.storageLevel.useMemory for df in frames)
