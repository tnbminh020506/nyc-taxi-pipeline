# 2.2 | Mạnh | Kiểm tra số đếm 15 phút của batch (batch_window_counts).
#
# Một archive kịch bản chung được đọc và tính một lần; mỗi ca kiểm tra phần của nó (khác vùng hoặc khác
# cửa sổ nên không ảnh hưởng nhau). Giờ ghi trong test là giờ New York ngày 31/03/2025 (EDT).
# Bộ năm số theo thứ tự: (request, pickup_trip, dropoff_request, completed_trip, shared_trip).
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_window_summary.py
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from archive_fixtures import REPLAY, SCOPE, Archive, dropoff, local, pickup, ride  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import archive_input as AI  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import common as C  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import window_summary as WS  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402

ZEROS = (0, 0, 0, 0, 0)
NULLS = (None,) * 5
LISTED = [10, 161]


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-window-summary",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def at(clock):
    return datetime.fromisoformat(local(clock))


def config(cutoff="09:00", range_start="08:00", scope=SCOPE):
    return WS.WindowCountConfig(scope, "v1", at(cutoff), at(range_start))


def label(value):
    return (value - timedelta(hours=4)).strftime("%H:%M")  # EDT


def five(row):
    return tuple(row[name] for name in WS.COUNT_COLUMNS)


def indexed(rows):
    return {(r["zone_id"], label(r["window_start"])): r for r in rows}


def scenario_events():
    contracts = [
        # Ví dụ của contracts, vùng 100, cửa sổ 08:30: A–B ghép, C–E đi riêng.
        *[ride(r, local(f"08:3{i}"), zone=100) for i, r in enumerate("ABCDE")],
        pickup("t-ab", ["A", "B"], local("08:36"), zone=100),
        *[pickup(f"t-{r}", [r], local("08:37"), zone=100) for r in "CDE"],
        dropoff("t-ab", "A", local("08:40"), zone=100),
        dropoff("t-ab", "B", local("08:41"), zone=100),
        *[dropoff(f"t-{r}", r, local("08:42"), zone=100) for r in "CDE"],
        ride("A", local("08:30"), zone=100),  # gửi lại nguyên vẹn
        pickup("t-C", ["C"], local("08:37"), zone=100, event_id="pick-t-C-resend"),  # trùng khóa trip
    ]
    cross_window = [
        pickup("c2", ["c2a", "c2b"], local("08:14"), zone=10),
        dropoff("c2", "c2a", local("08:16"), zone=20),
        dropoff("c2", "c2b", local("08:20"), zone=20),
    ]
    # Bốn trip ghép đón ở vùng 30; vùng hoàn tất mong đợi là 41, 42, 43, 44.
    last_dropoff = [
        pickup("m1", ["m1a", "m1b"], local("08:01"), zone=30),
        dropoff("m1", "m1a", local("08:10"), zone=51),
        dropoff("m1", "m1b", local("08:20"), zone=41),  # muộn hơn
        pickup("m2", ["m2a", "m2b"], local("08:01"), zone=30),
        dropoff("m2", "m2a", local("08:20"), zone=42),  # muộn hơn dù request_id nhỏ hơn
        dropoff("m2", "m2b", local("08:10"), zone=52),
        pickup("m3", ["m3a", "m3b"], local("08:01"), zone=30),
        dropoff("m3", "m3a", local("08:35"), zone=53),
        dropoff("m3", "m3b", local("08:35"), zone=43),  # cùng giờ: m3b > m3a
        pickup("m4", ["m4b", "m4a"], local("08:01"), zone=30),
        dropoff("m4", "m4b", local("08:35"), zone=44),  # cùng giờ: m4b > m4a, dù đứng đầu danh sách
        dropoff("m4", "m4a", local("08:35"), zone=54),
    ]
    unfinished = [
        pickup("half", ["h1", "h2"], local("08:02"), zone=60),
        dropoff("half", "h1", local("08:08"), zone=61),
        dropoff("ghost", "g1", local("08:09"), zone=62),  # không có pickup
        pickup("n", ["n1"], local("08:03"), zone=63),
        dropoff("n", "n2", local("08:09"), zone=64),  # n2 không thuộc trip
    ]
    earlier = [
        pickup("old", ["o1"], local("07:50"), zone=70),  # trước range_start
        dropoff("old", "o1", local("08:12"), zone=71),
        pickup("older", ["o2"], local("23:00", day="2025-03-30"), zone=70),  # ngày trước
        dropoff("older", "o2", local("08:13"), zone=71),
    ]
    coverage = [
        ride("before", local("07:55"), zone=80),  # trước range_start
        ride("pending", local("08:46"), zone=80),  # cửa sổ 08:45 chưa đủ độ phủ
        ride("open", local("09:05"), zone=80),  # sau cutoff
    ]
    return contracts + cross_window + last_dropoff + unfinished + earlier + coverage


def write_scenario(root):
    archive = Archive(root)
    archive.events(scenario_events())
    archive.accept_all()
    # Độ phủ [07:00, 08:45): cửa sổ 08:45 đã chốt (cutoff 09:00) nhưng pending.
    return archive.snapshot(coverage=("07:00", "08:45"), cutoff="09:00")


def compute(spark, path):
    inputs = AI.read_archive(spark, AI.load_snapshot(spark, path))
    result = WS.compute_window_counts(inputs, config(), zones=LISTED)
    rows = WS.staging_rows(result)
    result.release()
    inputs.release()
    return SimpleNamespace(rows=rows, cells=indexed(rows), quality=result.quality, status=result.status)


@pytest.fixture(scope="module")
def scenario(spark, tmp_path_factory):
    path = write_scenario(tmp_path_factory.mktemp("scenario"))
    done = compute(spark, path)
    done.path = path
    return done


def test_contracts_example(scenario):
    assert five(scenario.cells[(100, "08:30")]) == (5, 4, 5, 4, 1)
    for window in ("08:00", "08:15"):
        assert five(scenario.cells[(100, window)]) == ZEROS


def test_trip_across_windows(scenario):
    assert five(scenario.cells[(10, "08:00")]) == (0, 1, 0, 0, 1)  # đón và ghép ở cửa sổ trước
    assert five(scenario.cells[(20, "08:15")]) == (0, 0, 2, 1, 0)  # trả đủ và hoàn tất ở cửa sổ sau
    assert five(scenario.cells[(20, "08:00")]) == ZEROS
    assert five(scenario.cells[(10, "08:15")]) == ZEROS


def test_completion_zone_is_last_dropoff(scenario):
    assert five(scenario.cells[(30, "08:00")]) == (0, 4, 0, 0, 4)
    for zone, window in ((41, "08:15"), (42, "08:15"), (43, "08:30"), (44, "08:30")):
        assert five(scenario.cells[(zone, window)]) == (0, 0, 1, 1, 0), zone
    for zone, window in ((51, "08:00"), (52, "08:00"), (53, "08:30"), (54, "08:30")):
        assert five(scenario.cells[(zone, window)]) == (0, 0, 1, 0, 0), zone


def test_shared_trip_with_one_dropoff_is_not_completed(scenario):
    assert five(scenario.cells[(60, "08:00")]) == (0, 1, 0, 0, 1)
    assert five(scenario.cells[(61, "08:00")]) == (0, 0, 1, 0, 0)


def test_unmatched_dropoffs_are_counted_but_complete_nothing(scenario):
    assert five(scenario.cells[(62, "08:00")]) == (0, 0, 1, 0, 0)
    assert five(scenario.cells[(63, "08:00")]) == (0, 1, 0, 0, 0)
    assert five(scenario.cells[(64, "08:00")]) == (0, 0, 1, 0, 0)
    q = scenario.quality
    assert (q["dropoffs_without_pickup"], q["dropoffs_not_in_trip"]) == (1, 1)


def test_pickup_before_range_still_completes_the_trip(scenario):
    assert five(scenario.cells[(71, "08:00")]) == (0, 0, 2, 2, 0)
    for window in ("08:00", "08:15", "08:30"):
        assert five(scenario.cells[(70, window)]) == ZEROS
    assert scenario.quality["events"]["pickup_trip_count"]["before_range"] == 2


def test_pending_window_is_null_and_covered_empty_window_is_zero(scenario):
    for zone in (80, 100, 161):
        row = scenario.cells[(zone, "08:45")]
        assert five(row) == NULLS
        assert (row["coverage"], row["is_final"]) == ("pending", False)
    row = scenario.cells[(80, "08:00")]
    assert five(row) == ZEROS and (row["coverage"], row["is_final"]) == ("confirmed", True)
    assert scenario.status == C.STATUS_SUCCEEDED


def test_grid_and_quality_totals(scenario):
    # Vùng đếm quan sát được: 10, 20, 30, 41–44, 51–54, 60–64, 70, 71, 80, 100 = 20; thêm 161 trong danh sách.
    zones = {r["zone_id"] for r in scenario.rows}
    assert len(zones) == 21 and len(scenario.rows) == 21 * 4
    assert {label(r["window_start"]) for r in scenario.rows} == {"08:00", "08:15", "08:30", "08:45"}
    for window in ("08:00", "08:15", "08:30"):
        assert five(scenario.cells[(161, window)]) == ZEROS  # vùng trong danh sách, không có sự kiện
    assert five(scenario.cells[(41, "08:00")]) == ZEROS  # vùng ngoài danh sách vẫn đủ dòng
    q = scenario.quality
    assert (q["zones"], q["zones_not_listed"], q["zone_source"]) == (21, 19, "argument")
    assert (q["windows_confirmed"], q["windows_pending"], q["rows"]) == (3, 1, 84)

    def events(counted, before=0, not_closed=0, pending=0):
        return {"counted": counted, "before_range": before, "not_closed": not_closed, "pending": pending}

    # request: 5 của ví dụ; pickup: 4 + c2 + m×4 + half + n = 11; ghép: 1 + 1 + 4 + 1 = 7;
    # trả: 5 + 2 + 8 + (half, ghost, n) + 2 = 20; hoàn tất: 4 + 1 + 4 + 2 = 11.
    assert q["events"] == {
        "request_count": events(5, before=1, not_closed=1, pending=1),
        "pickup_trip_count": events(11, before=2),
        "dropoff_request_count": events(20),
        "completed_trip_count": events(11),
        "shared_trip_count": events(7),
    }
    for name, tally in q["events"].items():
        assert sum(r[name] or 0 for r in scenario.rows) == tally["counted"], name
    assert q["trip_mode_mismatches"] == 0


def test_rerun_gives_identical_result(spark, scenario):
    again = compute(spark, scenario.path)
    assert again.rows == scenario.rows
    assert again.quality == scenario.quality and again.status == scenario.status


# ---------------------------------------------------------------------------
# Trường hợp riêng
# ---------------------------------------------------------------------------
def direct_inputs(spark, requests=(), pickups=(), dropoffs=(), covered=()):
    """ArchiveInput tối thiểu dựng thẳng từ DataFrame, bỏ qua bước đọc archive."""

    def table(schema, rows, time_col):
        full = f"replay_id string, {schema}, t string"
        df = spark.createDataFrame([(REPLAY, *r) for r in rows], full)
        return df.withColumn(time_col, F.to_timestamp("t")).drop("t")

    return SimpleNamespace(
        scope_id=SCOPE,
        replay_id=REPLAY,
        requests=table("request_id string, pickup_zone_id int", requests, "requested_at"),
        pickups=table(
            "trip_id string, pickup_zone_id int, request_ids array<string>, trip_mode string",
            pickups, "picked_up_at",
        ),
        dropoffs=table("trip_id string, request_id string, dropoff_zone_id int", dropoffs, "completed_at"),
        covered_windows=C.timestamps_table(spark, [int(at(c).timestamp()) for c in covered]),
    )


def test_no_covered_window_types_status_and_release(spark):
    inputs = direct_inputs(spark, requests=[("r0", 161, local("08:01"))])
    result = WS.compute_window_counts(inputs, config(cutoff="08:30"))
    assert result.status == C.STATUS_INSUFFICIENT_DATA
    rows = WS.staging_rows(result)
    assert result.rows.storageLevel.useMemory
    result.release()
    assert not result.rows.storageLevel.useMemory
    assert [(r["zone_id"], label(r["window_start"])) for r in rows] == [(161, "08:00"), (161, "08:15")]
    first = rows[0]
    assert list(first) == list(WS.WINDOW_COUNT_COLUMNS) and five(first) == NULLS
    assert (first["scope_id"], first["batch_version"], first["replay_id"]) == (SCOPE, "v1", REPLAY)
    assert (first["coverage"], first["is_final"], type(first["zone_id"])) == ("pending", False, int)
    for name in ("window_start", "window_end", "cutoff"):
        assert first[name].utcoffset() == timedelta(0), name
    assert first["window_end"] == datetime(2025, 3, 31, 12, 15, tzinfo=timezone.utc)
    q = result.quality
    assert (q["zone_source"], q["zones_not_listed"]) == ("data", 0)
    assert q["events"]["request_count"]["pending"] == 1


def test_direct_input_uses_request_ids_over_trip_mode(spark):
    # Router loại pickup lệch trip_mode, nên ca này dựng thẳng đầu vào.
    inputs = direct_inputs(
        spark,
        pickups=[("t1", 161, ["a", "b"], "solo", local("08:01"))] * 2,  # lệch mode, lặp dòng
        dropoffs=[("t1", r, 230, local("08:05")) for r in ("a", "b", "a")],
        covered=["08:00"],
    )
    result = WS.compute_window_counts(inputs, config(cutoff="08:15"))
    cells = indexed(WS.staging_rows(result))
    assert five(cells[(161, "08:00")]) == (0, 1, 0, 0, 1)  # hai request_id → tính là trip ghép
    assert five(cells[(230, "08:00")]) == (0, 0, 2, 1, 0)
    assert result.quality["trip_mode_mismatches"] == 1
    result.release()


def test_config_and_scope_are_checked():
    with pytest.raises(ValueError, match="mốc 15 phút"):
        config(range_start="08:05")
    with pytest.raises(ValueError, match="múi giờ"):
        WS.WindowCountConfig(SCOPE, "v1", at("09:00"), datetime(2025, 3, 31, 8, 0))
    with pytest.raises(ValueError, match="không trộn scope"):
        WS.compute_window_counts(SimpleNamespace(scope_id="other"), config())
