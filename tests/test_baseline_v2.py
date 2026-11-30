# 2.2 | Mạnh | Kiểm tra Batch 1: hai baseline all_days và same_weekday.
#
# Dữ liệu nhỏ dựng ngay trong test, đáp án tính tay ghi trong comment.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_baseline_v2.py
from __future__ import annotations

import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch.staging import InMemoryStagingRepository  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402

ZONE_A = 161
ZONE_B = 230
SCOPE = "history-test"
ALL = HB.ALL_DAYS
SAME = HB.SAME_WEEKDAY


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-baseline-v2",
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


def utc(year, month, day, hour=0, minute=0):
    return datetime(year, month, day, hour, minute, tzinfo=timezone.utc)


def config(cutoff="2025-03-31T00:00:00-04:00", **over):
    values = {"scope_id": SCOPE, "batch_version": "v1", "cutoff": at(cutoff) if isinstance(cutoff, str) else cutoff}
    values.update(over)
    return HB.BaselineConfig(**values)


def requests_df(spark, rows, schema_extra=""):
    """``rows``: (source_record_id, chuỗi thời gian có offset, mã vùng, reject_reason[, ...])."""
    schema = "source_record_id string, t string, pickup_zone_id int, reject_reason string" + schema_extra
    df = spark.createDataFrame(rows, schema)
    return df.withColumn("requested_at", F.to_timestamp("t")).drop("t")


def many(prefix, when, zone, count):
    """``count`` request khác nhau cùng thời điểm và vùng."""
    return [(f"{prefix}-{zone}-{i}", when, zone, None) for i in range(count)]


def windows_df(spark, *starts):
    return spark.createDataFrame([(s,) for s in starts], "s string").select(F.to_timestamp("s").alias("window_start"))


def window_range(spark, start, end):
    """Mọi cửa sổ 15 phút trong ``[start, end)``, theo mốc tuyệt đối."""
    epochs = range(int(at(start).timestamp()), int(at(end).timestamp()), 900)
    return spark.createDataFrame([(e,) for e in epochs], "e long").select(
        F.timestamp_seconds("e").alias("window_start")
    )


def compute(spark, rows, windows, cfg, zones=(ZONE_A,), **kwargs):
    return HB.compute_baselines(
        requests_df(spark, rows), windows, cfg, zones=None if zones is None else list(zones), **kwargs
    )


def cells(result):
    """{(applies_on, loại, vùng, slot): dòng đã stage}."""
    return {(r["applies_on"], r["baseline_type"], r["zone_id"], r["slot_15m"]): r for r in HB.staging_rows(result)}


def triple(row):
    return row["request_sum"], row["reference_windows"], row["baseline_value"]


# ---------------------------------------------------------------------------
# 1. Hai vùng, ba tuần
# ---------------------------------------------------------------------------
def test_two_zones_three_weeks(spark):
    # Khung 08:00 (slot 32) của T2 10/03, T2 17/03, T3 18/03, T2 24/03. Số request (A, B):
    #   10/03: (2, 0)   17/03: (1, 4)   18/03: (6, 1)   24/03: (3, 0)
    counts = {"2025-03-10": (2, 0), "2025-03-17": (1, 4), "2025-03-18": (6, 1), "2025-03-24": (3, 0)}
    rows = []
    for day, (a, b) in counts.items():
        rows += many(day, f"{day}T08:05:00-04:00", ZONE_A, a) + many(day, f"{day}T08:14:59-04:00", ZONE_B, b)
    windows = windows_df(spark, *[f"{day}T08:00:00-04:00" for day in counts])
    applies = date(2025, 3, 31)  # thứ Hai
    result = compute(spark, rows, windows, config(applies_on=(applies,)), zones=(ZONE_A, ZONE_B))
    out = cells(result)

    # all_days: A = (2+1+6+3)/4 = 12/4 = 3.0; B = (0+4+1+0)/4 = 5/4 = 1.25
    assert triple(out[(applies, ALL, ZONE_A, 32)]) == (12, 4, 3.0)
    assert triple(out[(applies, ALL, ZONE_B, 32)]) == (5, 4, 1.25)
    # same_weekday (ba thứ Hai): A = (2+1+3)/3 = 2.0; B = (0+4+0)/3 = 4/3
    assert triple(out[(applies, SAME, ZONE_A, 32)]) == (6, 3, 2.0)
    assert triple(out[(applies, SAME, ZONE_B, 32)]) == (4, 3, 4 / 3)

    row = out[(applies, ALL, ZONE_A, 32)]
    assert row["weekday_key"] == 0 and out[(applies, SAME, ZONE_A, 32)]["weekday_key"] == 1
    assert row["history_start"] == utc(2025, 3, 10, 12, 0)  # 08:00 EDT
    assert row["history_end"] == utc(2025, 3, 24, 12, 15)
    assert row["scope_id"] == SCOPE and row["batch_version"] == "v1"
    assert row["cutoff"] == utc(2025, 3, 31, 4, 0)

    # Đủ lưới: 1 ngày × 2 vùng × 96 slot × 2 loại. Chỉ slot 32 có mẫu.
    assert len(out) == 1 * 2 * 96 * 2
    assert result.rows.columns == list(HB.BASELINE_COLUMNS)
    assert result.status == HB.STATUS_SUCCEEDED
    q = result.quality
    assert (q["rows_read"], q["rows_valid"], q["rows_rejected"], q["rows_in_coverage"]) == (17, 17, 0, 17)
    assert (q["covered_windows"], q["zones"], q["zone_source"]) == (4, 2, "argument")
    assert (q["cells_total"], q["cells_with_samples"], q["cells_null"]) == (384, 4, 380)
    assert q["applies_on"] == ["2025-03-31"]


# ---------------------------------------------------------------------------
# 2. Khung 0 request và khung ngoài độ phủ
# ---------------------------------------------------------------------------
def test_zero_window_counts_and_uncovered_window_does_not(spark):
    rows = (
        many("a", "2025-03-17T08:01:00-04:00", ZONE_A, 2)  # đủ độ phủ
        + many("b", "2025-03-10T08:01:00-04:00", ZONE_A, 5)  # ngoài độ phủ
    )
    windows = windows_df(spark, "2025-03-17T08:00:00-04:00", "2025-03-24T08:00:00-04:00")  # 24/03: 0 request
    result = compute(spark, rows, windows, config())
    # (2 + 0) / 2 = 1.0; 5 request ngoài độ phủ không được đếm, cửa sổ 10/03 không vào mẫu số.
    assert triple(cells(result)[(date(2025, 3, 31), ALL, ZONE_A, 32)]) == (2, 2, 1.0)
    assert result.quality["rows_outside_coverage"] == 5
    assert result.quality["rows_in_coverage"] == 2


# ---------------------------------------------------------------------------
# 3. Ngày áp dụng, tương lai và cutoff
# ---------------------------------------------------------------------------
def test_applies_day_future_and_cutoff_are_excluded(spark):
    rows = (
        many("past", "2025-03-17T08:01:00-04:00", ZONE_A, 1)
        + many("day", "2025-03-24T08:01:00-04:00", ZONE_A, 7)
        + many("future", "2025-03-31T08:01:00-04:00", ZONE_A, 9)
    )
    windows = windows_df(
        spark, "2025-03-17T08:00:00-04:00", "2025-03-24T08:00:00-04:00", "2025-03-31T08:00:00-04:00"
    )
    day = date(2025, 3, 24)
    out = cells(compute(spark, rows, windows, config("2025-04-07T00:00:00-04:00", applies_on=(day,))))
    # Chỉ 17/03: ngày 24/03 (ngày áp dụng) và 31/03 (tương lai) bị loại dù đã qua cutoff.
    assert triple(out[(day, ALL, ZONE_A, 32)]) == (1, 1, 1.0)
    assert triple(out[(day, SAME, ZONE_A, 32)]) == (1, 1, 1.0)


@pytest.mark.parametrize(
    "cutoff, expected",
    [
        ("2025-03-24T08:14:59-04:00", (1, 1, 1.0)),  # cửa sổ 24/03 kết thúc 08:15 > cutoff
        ("2025-03-24T08:15:00-04:00", (8, 2, 4.0)),  # window_end = cutoff được lấy: (1+7)/2
    ],
)
def test_window_must_end_not_after_cutoff(spark, cutoff, expected):
    rows = many("a", "2025-03-17T08:01:00-04:00", ZONE_A, 1) + many("b", "2025-03-24T08:01:00-04:00", ZONE_A, 7)
    windows = windows_df(spark, "2025-03-17T08:00:00-04:00", "2025-03-24T08:00:00-04:00")
    day = date(2025, 3, 31)
    out = cells(compute(spark, rows, windows, config(cutoff, applies_on=(day,))))
    assert triple(out[(day, ALL, ZONE_A, 32)]) == expected


def test_default_applies_on_is_new_york_date_of_cutoff(spark):
    # 2025-04-01T03:30Z = 23:30 ngày 31/03 giờ New York.
    result = compute(spark, [], windows_df(spark, "2025-03-24T08:00:00-04:00"), config("2025-04-01T03:30:00+00:00"))
    assert result.quality["applies_on"] == ["2025-03-31"]


# ---------------------------------------------------------------------------
# 4. Không có mẫu
# ---------------------------------------------------------------------------
def test_no_sample_cells_are_null_and_status_insufficient(spark):
    rows = many("a", "2025-03-17T08:01:00-04:00", ZONE_A, 3)
    windows = windows_df(spark, "2025-03-17T08:00:00-04:00")
    day = date(2025, 3, 17)  # ngày đầu tiên: không có ngày nào trước đó
    result = compute(spark, rows, windows, config(applies_on=(day,)))
    assert result.status == HB.STATUS_INSUFFICIENT_DATA
    out = cells(result)
    assert len(out) == 96 * 2
    for row in out.values():
        assert triple(row) == (0, 0, None)
        assert row["history_start"] is None and row["history_end"] is None
    assert result.quality["cells_with_samples"] == 0 and result.quality["cells_null"] == 192


def test_status_succeeds_when_some_cells_stay_null(spark):
    # Applies 31/03 (thứ Hai) chỉ có mẫu thứ Ba 25/03: all_days có mẫu, same_weekday không.
    windows = windows_df(spark, "2025-03-25T08:00:00-04:00")
    day = date(2025, 3, 31)
    result = compute(spark, [], windows, config(applies_on=(day,)))
    out = cells(result)
    assert result.status == HB.STATUS_SUCCEEDED
    assert triple(out[(day, ALL, ZONE_A, 32)]) == (0, 1, 0.0)
    assert triple(out[(day, SAME, ZONE_A, 32)]) == (0, 0, None)
    assert triple(out[(day, ALL, ZONE_A, 33)]) == (0, 0, None)


def test_multiple_applies_on_dates(spark):
    rows = many("a", "2025-03-17T08:01:00-04:00", ZONE_A, 2) + many("b", "2025-03-24T08:01:00-04:00", ZONE_A, 4)
    windows = windows_df(spark, "2025-03-17T08:00:00-04:00", "2025-03-24T08:00:00-04:00")
    first, second = date(2025, 3, 24), date(2025, 3, 31)
    result = compute(spark, rows, windows, config(applies_on=(second, first, second)))
    out = cells(result)
    assert len(out) == 2 * 96 * 2
    assert triple(out[(first, ALL, ZONE_A, 32)]) == (2, 1, 2.0)  # chỉ 17/03
    assert triple(out[(second, ALL, ZONE_A, 32)]) == (6, 2, 3.0)  # (2 + 4) / 2


# ---------------------------------------------------------------------------
# 5. history_days, history_weeks
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "limits, all_days, same_weekday",
    [
        ({}, (16, 4, 4.0), (6, 3, 2.0)),  # all: 1+2+3+10; thứ Hai: 1+2+3
        # D-7 = 24/03 được lấy: all = 24/03 (3) + 25/03 (10)
        ({"history_days": 7}, (13, 2, 6.5), (6, 3, 2.0)),
        ({"history_days": 6}, (10, 1, 10.0), (6, 3, 2.0)),  # chỉ còn 25/03
        ({"history_weeks": 2}, (16, 4, 4.0), (5, 2, 2.5)),  # thứ Hai 17/03 (2) và 24/03 (3)
        ({"history_weeks": 1}, (16, 4, 4.0), (3, 1, 3.0)),  # chỉ 24/03
    ],
)
def test_history_limits(spark, limits, all_days, same_weekday):
    counts = {"2025-03-10": 1, "2025-03-17": 2, "2025-03-24": 3, "2025-03-25": 10}
    rows = [r for day, n in counts.items() for r in many(day, f"{day}T08:01:00-04:00", ZONE_A, n)]
    windows = windows_df(spark, *[f"{day}T08:00:00-04:00" for day in counts])
    day = date(2025, 3, 31)
    out = cells(compute(spark, rows, windows, config(applies_on=(day,), **limits)))
    assert triple(out[(day, ALL, ZONE_A, 32)]) == all_days
    assert triple(out[(day, SAME, ZONE_A, 32)]) == same_weekday


# ---------------------------------------------------------------------------
# 6. DST
# ---------------------------------------------------------------------------
def test_dst_fall_back_day_has_two_windows_per_repeated_slot(spark):
    # Chủ nhật 02/11/2025 dài 25 giờ = 100 cửa sổ. 01:05 xảy ra hai lần: EDT (05:05Z) và EST (06:05Z).
    windows = window_range(spark, "2025-11-02T00:00:00-04:00", "2025-11-03T00:00:00-05:00")
    rows = many("edt", "2025-11-02T01:05:00-04:00", ZONE_A, 1) + many("est", "2025-11-02T01:05:00-05:00", ZONE_A, 3)
    day = date(2025, 11, 9)  # Chủ nhật kế tiếp
    result = compute(spark, rows, windows, config("2025-11-09T00:00:00-05:00", applies_on=(day,)))
    out = cells(result)
    assert result.quality["covered_windows"] == 100
    for kind in (ALL, SAME):
        # Slot 4 (01:00–01:15): hai cửa sổ thật, (1 + 3) / 2 = 2.0
        assert triple(out[(day, kind, ZONE_A, 4)]) == (4, 2, 2.0)
        assert out[(day, kind, ZONE_A, 4)]["history_start"] == utc(2025, 11, 2, 5, 0)
        assert out[(day, kind, ZONE_A, 4)]["history_end"] == utc(2025, 11, 2, 6, 15)
        assert [out[(day, kind, ZONE_A, s)]["reference_windows"] for s in range(96)] == [
            2 if 4 <= s <= 7 else 1 for s in range(96)
        ]


def test_dst_spring_forward_day_skips_slots(spark):
    # Chủ nhật 09/03/2025 dài 23 giờ = 92 cửa sổ; 02:00–03:00 (slot 8–11) không tồn tại.
    windows = window_range(spark, "2025-03-09T00:00:00-05:00", "2025-03-10T00:00:00-04:00")
    rows = many("a", "2025-03-09T03:00:00-04:00", ZONE_A, 2)  # ngay sau mốc nhảy: slot 12
    day = date(2025, 3, 16)
    result = compute(spark, rows, windows, config("2025-03-16T00:00:00-04:00", applies_on=(day,)))
    out = cells(result)
    assert result.quality["covered_windows"] == 92
    for kind in (ALL, SAME):
        for slot in range(96):
            expected = 0 if 8 <= slot <= 11 else 1
            assert out[(day, kind, ZONE_A, slot)]["reference_windows"] == expected, slot
        assert triple(out[(day, kind, ZONE_A, 8)]) == (0, 0, None)
        assert triple(out[(day, kind, ZONE_A, 12)]) == (2, 1, 2.0)


# ---------------------------------------------------------------------------
# 7. Khử trùng và tính lặp lại
# ---------------------------------------------------------------------------
def test_duplicate_row_ids_count_once_and_rerun_is_identical(spark):
    when = "2025-03-24T08:01:00-04:00"
    rows = [
        ("r1", when, ZONE_A, None),
        ("r1", when, ZONE_A, None),  # retry
        ("r2", when, ZONE_A, None),
        # Cùng id nhưng khác nội dung: luôn lấy thời điểm nhỏ nhất (08:01, vùng A).
        ("r3", "2025-03-24T08:20:00-04:00", ZONE_B, None),
        ("r3", when, ZONE_A, None),
        ("bad", when, ZONE_A, "source_validation_error"),
        (None, when, ZONE_A, None),  # không khử trùng được
        ("  ", when, ZONE_A, None),
    ]
    windows = windows_df(spark, "2025-03-24T08:00:00-04:00", "2025-03-24T08:15:00-04:00")
    first = compute(spark, rows, windows, config(), zones=(ZONE_A, ZONE_B))
    second = HB.compute_baselines(
        requests_df(spark, list(reversed(rows))).repartition(3), windows, config(), zones=[ZONE_B, ZONE_A]
    )
    assert HB.staging_rows(first) == HB.staging_rows(second)
    assert first.quality == second.quality
    day = date(2025, 3, 31)
    assert triple(cells(first)[(day, ALL, ZONE_A, 32)]) == (3, 1, 3.0)  # r1, r2, r3
    assert triple(cells(first)[(day, ALL, ZONE_B, 33)]) == (0, 1, 0.0)
    q = first.quality
    assert (q["rows_read"], q["rows_valid"], q["rows_rejected"]) == (8, 5, 3)
    assert q["rejected_by_reason"] == {"missing_row_id": 2, "source_validation_error": 1}
    assert (q["duplicates_dropped"], q["duplicate_id_conflicts"]) == (2, 1)


def test_demand_valid_input_is_supported(spark):
    df = spark.createDataFrame(
        [("e1", "2025-03-24T08:01:00-04:00", ZONE_A, True), ("e2", "2025-03-24T08:02:00-04:00", ZONE_A, False)],
        "event_id string, t string, pickup_zone_id int, demand_valid boolean",
    ).withColumn("requested_at", F.to_timestamp("t"))
    result = HB.compute_baselines(
        df, windows_df(spark, "2025-03-24T08:00:00-04:00"), config(), zones=[ZONE_A], row_id_cols=("event_id",)
    )
    assert triple(cells(result)[(date(2025, 3, 31), ALL, ZONE_A, 32)]) == (1, 1, 1.0)
    assert result.quality["rejected_by_reason"] == {"not_demand_valid": 1}


# ---------------------------------------------------------------------------
# 8. Scope, đầu vào và cấu hình sai
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("foreign", ["replay-demo", None])
def test_foreign_scope_is_refused(spark, foreign):
    rows = [
        ("r1", "2025-03-24T08:01:00-04:00", ZONE_A, None, SCOPE),
        ("r2", "2025-03-24T08:02:00-04:00", ZONE_A, None, foreign),
    ]
    with pytest.raises(ValueError, match="scope"):
        HB.compute_baselines(
            requests_df(spark, rows, ", scope_id string"),
            windows_df(spark, "2025-03-24T08:00:00-04:00"),
            config(),
        )


def test_scope_check_ignores_rows_not_counted_by_demand_valid(spark):
    schema = "event_id string, t string, pickup_zone_id int, demand_valid boolean, scope_id string"
    when = "2025-03-24T08:01:00-04:00"

    def run(rows):
        df = spark.createDataFrame(rows, schema).withColumn("requested_at", F.to_timestamp("t"))
        return HB.compute_baselines(
            df, windows_df(spark, "2025-03-24T08:00:00-04:00"), config(), zones=[ZONE_A], row_id_cols=("event_id",)
        )

    counted = ("e1", when, ZONE_A, True, SCOPE)
    # Dòng demand_valid = false thiếu scope_id: không được đếm nên không báo lỗi.
    result = run([counted, ("e2", when, ZONE_A, False, None)])
    assert triple(cells(result)[(date(2025, 3, 31), ALL, ZONE_A, 32)]) == (1, 1, 1.0)
    # Dòng được đếm mà thiếu scope_id: vẫn báo lỗi.
    with pytest.raises(ValueError, match="scope"):
        run([counted, ("e3", when, ZONE_A, True, None)])


def test_misaligned_coverage_window_is_refused(spark):
    with pytest.raises(ValueError, match="mốc 15 phút"):
        compute(spark, [], windows_df(spark, "2025-03-24T08:05:00-04:00"), config())


@pytest.mark.parametrize(
    "over",
    [
        {"scope_id": " "},
        {"batch_version": ""},
        {"batch_version": 3},
        {"cutoff": datetime(2025, 3, 31)},
        {"applies_on": ("2025-03-31",)},
        {"applies_on": (datetime(2025, 3, 31),)},
        {"history_days": 0},
        {"history_weeks": -1},
    ],
)
def test_invalid_config(over):
    with pytest.raises(ValueError):
        config(**over)


# ---------------------------------------------------------------------------
# 9. Vùng không có request
# ---------------------------------------------------------------------------
def test_zone_without_requests_is_zero_not_null(spark):
    rows = many("a", "2025-03-24T08:01:00-04:00", ZONE_A, 2) + many("x", "2025-03-24T08:01:00-04:00", 99, 4)
    windows = windows_df(spark, "2025-03-24T08:00:00-04:00")
    result = compute(spark, rows, windows, config(), zones=(ZONE_A, ZONE_B))
    day = date(2025, 3, 31)
    assert triple(cells(result)[(day, ALL, ZONE_B, 32)]) == (0, 1, 0.0)
    assert result.quality["rows_zone_not_listed"] == 4  # vùng 99 không thuộc lưới
    assert {key[2] for key in cells(result)} == {ZONE_A, ZONE_B}


def test_zones_from_data_when_not_given(spark):
    rows = many("a", "2025-03-24T08:01:00-04:00", ZONE_A, 1) + many("x", "2025-03-10T08:01:00-04:00", 99, 1)
    result = compute(spark, rows, windows_df(spark, "2025-03-24T08:00:00-04:00"), config(), zones=None)
    assert (result.quality["zones"], result.quality["zone_source"]) == (2, "data")
    assert triple(cells(result)[(date(2025, 3, 31), ALL, 99, 32)]) == (0, 1, 0.0)


def test_no_data_and_no_zone_list_gives_empty_grid(spark):
    result = compute(spark, [], windows_df(spark, "2025-03-24T08:00:00-04:00"), config(), zones=None)
    assert result.status == HB.STATUS_INSUFFICIENT_DATA
    assert HB.staging_rows(result) == [] and result.quality["zones"] == 0


def test_empty_zone_argument_is_refused(spark):
    with pytest.raises(ValueError, match="rỗng"):
        compute(spark, [], windows_df(spark, "2025-03-24T08:00:00-04:00"), config(), zones=())


# ---------------------------------------------------------------------------
# 10. Manifest v2 của ingestion
# ---------------------------------------------------------------------------
TRIP_DDL = (
    "source_record_id string, source_file string, p string, d string, pickup_zone_id int, "
    "dropoff_zone_id int, validation_error string"
)


def write_history(spark, path, rows):
    """Parquet theo TRIP_SCHEMA của ingestion: ``pickup_at`` timestamp UTC, ``validation_error``."""
    (
        spark.createDataFrame(
            [(rid, "raw.parquet", p, None, zone, zone, err) for rid, p, zone, err in rows], TRIP_DDL
        )
        .withColumn("pickup_at", F.to_timestamp("p"))
        .withColumn("dropoff_at", F.to_timestamp("d"))
        .drop("p", "d")
        .coalesce(1)
        .write.mode("overwrite")
        .parquet(str(path))
    )


def history_entry(path, start, end, cov_start=None, cov_end=None, **over):
    entry = {
        "dataset_role": "history",
        "status": "ready",
        "source_id": "tlc-yellow-taxi",
        "source_version": "2025-01",
        "range_start": start,
        "range_end": end,
        "raw_path": "hdfs://namenode/raw",
        "parquet_path": str(path),
        "row_count": 0,
        "coverage": {
            "status": "confirmed",
            "range_start": cov_start or start,
            "range_end": cov_end or end,
            "zone_scope": "all_zones_in_source",
            "invalid_pickup_rows": 0,
        },
    }
    entry.update(over)
    return entry


def lookup_entry(zone_ids, **over):
    entry = {
        "dataset_role": "zone_lookup",
        "status": "ready",
        "source_id": "taxi_zone_lookup",
        "source_version": "1",
        "range_start": None,
        "range_end": None,
        "parquet_path": None,
        "coverage": {"status": "confirmed", "zone_ids": zone_ids},
    }
    entry.update(over)
    return entry


def manifest_text(*datasets):
    return json.dumps({"version": 2, "publication_id": "pub-1", "datasets": list(datasets)})


# Hai ngày thứ Hai (EST, -05:00), mỗi mục phủ một giờ 13:00–14:00Z = 08:00–09:00 địa phương.
WEEK1 = ("2025-01-06T13:00:00+00:00", "2025-01-06T14:00:00+00:00")
WEEK2 = ("2025-01-13T13:00:00+00:00", "2025-01-13T14:00:00+00:00")


@pytest.fixture(scope="module")
def history_dir(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("history")
    write_history(spark, root / "week1", [
        ("2025-01#1", "2025-01-06T13:01:00Z", ZONE_A, None),
        ("2025-01#9", "2025-01-06T14:00:00Z", ZONE_A, None),  # đúng range_end: ngoài khoảng của mục
    ])
    write_history(spark, root / "week2", [
        ("2025-01#2", "2025-01-13T13:01:00Z", ZONE_A, None),
        ("2025-01#3", "2025-01-13T13:05:00Z", ZONE_A, None),
        ("2025-01#4", "2025-01-13T13:14:00Z", ZONE_A, None),
        ("2025-01#4", "2025-01-13T13:14:00Z", ZONE_A, None),  # dòng lặp
        ("2025-01#5", "2025-01-13T13:06:00Z", ZONE_A, "invalid_pickup_zone"),
        ("2025-01#6", None, ZONE_A, "invalid_pickup_time"),  # giờ DST bị ingestion loại
        ("2025-01#7", "2025-01-06T13:02:00Z", ZONE_A, None),  # thuộc tuần 1, nằm sai mục: bỏ
    ])
    return root


def history_manifest(root, *extra):
    return manifest_text(
        history_entry(root / "week1", *WEEK1), history_entry(root / "week2", *WEEK2), *extra
    )


def test_manifest_v2_end_to_end(spark, history_dir, tmp_path):
    path = tmp_path / "manifest.json"
    path.write_text(history_manifest(history_dir, lookup_entry([ZONE_A, ZONE_B, 265])), encoding="utf-8")
    manifest = HB.load_manifest(spark, str(path))
    day = date(2025, 1, 20)
    cfg = config("2025-01-20T00:00:00-05:00", applies_on=(day,))
    result = HB.compute_history_baselines(spark, manifest, cfg)
    out = cells(result)
    # Slot 32: tuần 1 = 1 request, tuần 2 = 3 request → 4 / 2 = 2.0
    for kind in (ALL, SAME):
        assert triple(out[(day, kind, ZONE_A, 32)]) == (4, 2, 2.0)
        assert triple(out[(day, kind, ZONE_B, 32)]) == (0, 2, 0.0)
        assert triple(out[(day, kind, 265, 33)]) == (0, 2, 0.0)
    assert len(out) == 3 * 96 * 2
    q = result.quality
    assert (q["zones"], q["zone_source"]) == (3, "zone_lookup_manifest")
    assert (q["coverage_source"], q["covered_windows"]) == ("manifest_coverage", 8)
    # 9 dòng đọc = 2 ngoài khoảng của mục + 5 hợp lệ + 2 bị loại; 5 hợp lệ gồm 1 trùng.
    assert (q["rows_read"], q["rows_out_of_range"], q["rows_valid"], q["rows_rejected"]) == (9, 2, 5, 2)
    assert q["rejected_by_reason"] == {"source_validation_error": 2}
    assert (q["duplicates_dropped"], q["rows_in_coverage"]) == (1, 4)
    assert q["manifest_publication_id"] == "pub-1"


def test_coverage_argument_and_zone_priority(spark, history_dir):
    manifest = HB.parse_manifest(history_manifest(history_dir, lookup_entry([ZONE_A, ZONE_B])))
    cfg = config("2025-01-20T00:00:00-05:00", applies_on=(date(2025, 1, 20),))
    narrow = [HB.parse_time_range("2025-01-13T08:00:00-05:00/2025-01-13T08:15:00-05:00")]
    result = HB.compute_history_baselines(spark, manifest, cfg, coverage=narrow, zones=[ZONE_A])
    # Chỉ một cửa sổ của tuần 2: 3 request; request tuần 1 thành ngoài độ phủ.
    assert triple(cells(result)[(date(2025, 1, 20), ALL, ZONE_A, 32)]) == (3, 1, 3.0)
    q = result.quality
    assert (q["zones"], q["zone_source"], q["coverage_source"]) == (1, "argument", "argument")
    assert q["rows_outside_coverage"] == 1


def test_same_record_id_in_two_source_versions_is_not_merged(spark, tmp_path):
    for name, when in (("w1", "2025-01-06T13:01:00Z"), ("w2", "2025-01-13T13:01:00Z")):
        write_history(spark, tmp_path / name, [("2025-01#1", when, ZONE_A, None)])
    manifest = HB.parse_manifest(manifest_text(
        history_entry(tmp_path / "w1", *WEEK1),
        history_entry(tmp_path / "w2", *WEEK2, source_version="2025-01-revised"),
    ))
    cfg = config("2025-01-20T00:00:00-05:00", applies_on=(date(2025, 1, 20),))
    result = HB.compute_history_baselines(spark, manifest, cfg)
    assert triple(cells(result)[(date(2025, 1, 20), ALL, ZONE_A, 32)]) == (2, 2, 1.0)
    assert (result.quality["duplicates_dropped"], result.quality["zone_source"]) == (0, "data")


def test_manifest_contract_errors():
    good = history_entry("a", "2025-03-17T00:00:00-04:00", "2025-03-19T00:00:00-04:00")
    assert len(HB.select_history_entries(HB.parse_manifest(manifest_text(good)).entries)) == 1
    with pytest.raises(ValueError, match="version"):
        HB.parse_manifest(json.dumps({"version": 1, "datasets": [good]}))
    with pytest.raises(ValueError, match="version"):
        HB.parse_manifest(json.dumps([good]))
    with pytest.raises(ValueError, match="datasets"):
        HB.parse_manifest(json.dumps({"version": 2}))
    with pytest.raises(ValueError, match="thiếu múi giờ"):
        HB.parse_manifest(manifest_text(history_entry("a", "2025-03-17T00:00:00", "2025-03-19T00:00:00-04:00")))

    def select(*datasets):
        return HB.select_history_entries(HB.parse_manifest(manifest_text(*datasets)).entries)

    for coverage in ({"status": "pending"}, {}, None):
        with pytest.raises(ValueError, match="coverage.status"):
            select(dict(good, coverage=coverage))
    with pytest.raises(ValueError, match="không có mục history"):
        select(dict(good, status="loading"), lookup_entry([1]))
    overlap = history_entry("b", "2025-03-18T00:00:00-04:00", "2025-03-20T00:00:00-04:00")
    with pytest.raises(ValueError, match="chồng"):
        select(good, overlap)


@pytest.mark.parametrize(
    "cov_start, cov_end, message",
    [
        ("2025-01-06T13:05:00+00:00", "2025-01-06T14:00:00+00:00", "mốc 15 phút"),
        ("2025-01-06T12:45:00+00:00", "2025-01-06T14:00:00+00:00", "nằm ngoài"),
    ],
)
def test_manifest_coverage_must_be_aligned_and_inside_data(spark, cov_start, cov_end, message):
    manifest = HB.parse_manifest(manifest_text(history_entry("unused", *WEEK1, cov_start, cov_end)))
    with pytest.raises(ValueError, match=message):
        HB.compute_history_baselines(spark, manifest, config())


def test_zone_lookup_selection_errors():
    two = HB.parse_manifest(manifest_text(lookup_entry([1]), lookup_entry([2])))
    with pytest.raises(ValueError, match="nhiều mục zone_lookup"):
        HB.select_zones(two)
    pending = HB.parse_manifest(manifest_text(lookup_entry([1], coverage={"status": "pending"})))
    with pytest.raises(ValueError, match="confirmed"):
        HB.select_zones(pending)
    assert HB.select_zones(pending, [5]) == ([5], "argument")
    assert HB.select_zones(HB.parse_manifest(manifest_text())) == (None, "data")


# ---------------------------------------------------------------------------
# 10b. Adapter: bỏ cửa sổ giờ mơ hồ khi nguồn đã loại các dòng đó
# ---------------------------------------------------------------------------
REJECT_DST = "reject_ambiguous_or_nonexistent_local_timestamps"
# Chủ nhật 02/11/2025 giờ New York: 04:00Z đến 05:00Z hôm sau, 25 giờ = 100 cửa sổ.
FALL_BACK = ("2025-11-02T04:00:00+00:00", "2025-11-03T05:00:00+00:00")
FALL_BACK_EXCLUDED = ["2025-11-02T05:00:00+00:00/2025-11-02T07:00:00+00:00"]


@pytest.fixture(scope="module")
def fall_back_dir(spark, tmp_path_factory):
    root = tmp_path_factory.mktemp("fall_back")
    write_history(spark, root / "day", [
        ("2025-11#1", "2025-11-02T04:05:00Z", ZONE_A, None),  # 00:05 EDT, slot 0
        ("2025-11#2", None, ZONE_A, "invalid_pickup_time"),  # giờ mơ hồ bị ingestion loại
        ("2025-11#3", "2025-11-02T05:05:00Z", ZONE_A, None),  # trong giờ mơ hồ (01:05 EDT)
        ("2025-11#4", "2025-11-02T07:05:00Z", ZONE_A, None),  # 02:05 EST, slot 8
    ])
    return root / "day"


def dst_entry(path, span, policy):
    entry = history_entry(path, *span)
    if policy:
        entry["coverage"]["dst_policy"] = policy
    return entry


def run_dst(spark, entries, **kwargs):
    manifest = HB.parse_manifest(manifest_text(*entries))
    cfg = config("2025-11-09T00:00:00-05:00", applies_on=(date(2025, 11, 9),))  # Chủ nhật kế tiếp
    return HB.compute_history_baselines(spark, manifest, cfg, zones=[ZONE_A], **kwargs)


@pytest.mark.parametrize("from_argument", [False, True])
def test_dst_policy_excludes_ambiguous_windows(spark, fall_back_dir, from_argument):
    coverage = [HB.parse_time_range("/".join(FALL_BACK))] if from_argument else None
    result = run_dst(spark, [dst_entry(fall_back_dir, FALL_BACK, REJECT_DST)], coverage=coverage)
    q = result.quality
    assert (q["covered_windows"], q["windows_excluded_dst"]) == (92, 8)  # 100 − 8
    assert q["dst_excluded_ranges"] == FALL_BACK_EXCLUDED
    assert q["rows_outside_coverage"] == 1  # request 05:05Z rơi vào cửa sổ đã bỏ
    out = cells(result)
    day = date(2025, 11, 9)
    for kind in (ALL, SAME):
        assert [out[(day, kind, ZONE_A, s)]["reference_windows"] for s in range(96)] == [
            0 if 4 <= s <= 7 else 1 for s in range(96)
        ]
        for slot in range(4, 8):
            assert triple(out[(day, kind, ZONE_A, slot)]) == (0, 0, None)
        assert triple(out[(day, kind, ZONE_A, 0)]) == (1, 1, 1.0)
        assert triple(out[(day, kind, ZONE_A, 8)]) == (1, 1, 1.0)


@pytest.mark.parametrize("policy", [None, "earliest_offset"])
def test_without_reject_policy_all_windows_are_kept(spark, fall_back_dir, policy):
    result = run_dst(spark, [dst_entry(fall_back_dir, FALL_BACK, policy)])
    q = result.quality
    assert (q["covered_windows"], q["windows_excluded_dst"], q["dst_excluded_ranges"]) == (100, 0, [])
    # Slot 4: hai cửa sổ, một request → 0.5
    assert triple(cells(result)[(date(2025, 11, 9), ALL, ZONE_A, 4)]) == (1, 2, 0.5)


def test_coverage_argument_inside_ambiguous_hour_leaves_no_sample(spark, fall_back_dir):
    narrow = [HB.parse_time_range("2025-11-02T05:00:00+00:00/2025-11-02T06:00:00+00:00")]
    result = run_dst(spark, [dst_entry(fall_back_dir, FALL_BACK, REJECT_DST)], coverage=narrow)
    q = result.quality
    assert (q["covered_windows"], q["windows_excluded_dst"]) == (0, 4)
    assert q["dst_excluded_ranges"] == ["2025-11-02T05:00:00+00:00/2025-11-02T06:00:00+00:00"]
    assert result.status == HB.STATUS_INSUFFICIENT_DATA


def test_dst_policy_applies_per_entry_and_to_any_year(spark, fall_back_dir):
    # Mục 2024 (lùi giờ ngày 03/11) có chính sách, mục 2025 không có: chỉ bỏ 8 cửa sổ của 2024.
    year_2024 = ("2024-11-03T04:00:00+00:00", "2024-11-04T05:00:00+00:00")
    result = run_dst(spark, [
        dst_entry(fall_back_dir, year_2024, REJECT_DST), dst_entry(fall_back_dir, FALL_BACK, None),
    ])
    q = result.quality
    assert (q["covered_windows"], q["windows_excluded_dst"]) == (192, 8)  # 92 + 100
    assert q["dst_excluded_ranges"] == ["2024-11-03T05:00:00+00:00/2024-11-03T07:00:00+00:00"]


def test_dst_policy_keeps_spring_forward_day(spark, fall_back_dir):
    spring = ("2025-03-09T05:00:00+00:00", "2025-03-10T04:00:00+00:00")  # 23 giờ = 92 cửa sổ
    result = run_dst(spark, [dst_entry(fall_back_dir, spring, REJECT_DST)])
    q = result.quality
    assert (q["covered_windows"], q["windows_excluded_dst"], q["dst_excluded_ranges"]) == (92, 0, [])


# ---------------------------------------------------------------------------
# 11. Stage và xuất file
# ---------------------------------------------------------------------------
class RecordingRepository:
    def __init__(self):
        self.calls = []

    def stage_baselines(self, scope_id, batch_version, rows):
        self.calls.append((scope_id, batch_version, rows))


def small_result(spark, count, version="v1"):
    rows = many("a", "2025-03-24T08:01:00-04:00", ZONE_A, count)
    return compute(spark, rows, windows_df(spark, "2025-03-24T08:00:00-04:00"), config(batch_version=version))


def test_stage_baselines_calls_repository_once_with_python_types(spark):
    repository = RecordingRepository()  # không có hàm công bố nào để gọi
    assert HB.stage_baselines(small_result(spark, 3), repository) == 192
    assert len(repository.calls) == 1
    scope_id, version, rows = repository.calls[0]
    assert (scope_id, version, len(rows)) == (SCOPE, "v1", 192)
    assert all(list(r) == list(HB.BASELINE_COLUMNS) for r in rows)
    filled = next(r for r in rows if r["reference_windows"] and r["baseline_type"] == ALL)
    empty = next(r for r in rows if not r["reference_windows"])
    assert type(filled["applies_on"]) is date
    assert type(filled["baseline_value"]) is float and empty["baseline_value"] is None
    for name in ("history_start", "history_end", "cutoff"):
        assert filled[name].utcoffset().total_seconds() == 0, name
    assert filled["history_start"] == utc(2025, 3, 24, 12, 0)
    assert filled["cutoff"] == utc(2025, 3, 31, 4, 0)
    assert empty["history_start"] is None
    assert all(type(filled[n]) is int for n in ("zone_id", "slot_15m", "weekday_key", "request_sum"))


def test_restaging_same_version_replaces(spark):
    repository = InMemoryStagingRepository()
    HB.stage_baselines(small_result(spark, 3), repository)
    HB.stage_baselines(small_result(spark, 5), repository)  # cùng version: thay thế
    HB.stage_baselines(small_result(spark, 1, version="v2"), repository)

    def total(version):
        return sum(r["request_sum"] for r in repository.staged_baselines(SCOPE, version) if r["baseline_type"] == ALL)

    assert len(repository.staged_baselines(SCOPE, "v1")) == 192
    assert total("v1") == 5 and total("v2") == 1
    with pytest.raises(KeyError):
        repository.staged_baselines(SCOPE, "v3")


def test_release_unpersists_result(spark):
    result = small_result(spark, 3)
    HB.stage_baselines(result, InMemoryStagingRepository())
    assert result.rows.storageLevel.useMemory  # stage không tự giải phóng
    result.release()
    assert not result.rows.storageLevel.useMemory


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_export_staged_rows(spark, tmp_path, fmt):
    repository = InMemoryStagingRepository()
    HB.stage_baselines(small_result(spark, 3), repository)
    staged = repository.staged_baselines(SCOPE, "v1")
    HB.write_baseline(HB.rows_to_dataframe(spark, staged), str(tmp_path / "out"), fmt)
    if fmt == "parquet":
        back = spark.read.parquet(str(tmp_path / "out"))
        assert back.count() == 192 and back.schema == HB.BASELINE_SCHEMA
        return
    files = list((tmp_path / "out").glob("part-*.csv"))
    assert len(files) == 1
    lines = files[0].read_text(encoding="utf-8").splitlines()
    assert lines[0] == ",".join(HB.BASELINE_COLUMNS) and len(lines) == 193
    assert (
        f"{SCOPE},v1,all_days,161,32,0,2025-03-31,3,1,3.0,"
        "2025-03-24T08:00:00-04:00,2025-03-24T08:15:00-04:00,2025-03-31T00:00:00-04:00"
    ) in lines
