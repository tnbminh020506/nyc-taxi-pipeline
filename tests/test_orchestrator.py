# 2.2 | Mạnh | Kiểm tra orchestrator, công bố nguyên tử và scripts/run_batch.py.
#
# Giờ ghi trong test là giờ New York (EDT). Hôm nay D = thứ Hai 31/03/2025, hôm trước P = Chủ nhật 30/03.
#
# Hai cách dựng đầu vào:
# * kịch bản chung: archive giả đọc thật bằng read_archive (chậm), dùng cho lượt đầy đủ và script;
# * ArchiveInput dựng thẳng, thay read_archive: cho các ca chỉ kiểm logic điều phối.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_orchestrator.py
from __future__ import annotations

import csv
import importlib.util
import json
import sys
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from archive_fixtures import POLICY, REPLAY, SCOPE, Archive, dropoff, local, pickup, ride  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import archive_input as AI  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import common as C  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import demand_gradients as DG  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import orchestrator as O  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import staging as S  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import window_summary as WS  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from test_baseline_v2 import history_entry, manifest_text, write_history  # noqa: E402

TODAY = "2025-03-31"
PREV = "2025-03-30"
D = date(2025, 3, 31)
P_DAY = date(2025, 3, 30)
ZONES = (161, 230)
SNAPSHOT_ID = "snapshot-test"  # input_snapshot_id của archive_fixtures
VERSION = f"run-{SNAPSHOT_ID}"


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-orchestrator",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def at(clock, day=TODAY):
    return datetime.fromisoformat(local(clock, day=day))


def confirmed(start, end):
    return {"status": "confirmed", "range_start": start, "range_end": end}


def persisted(spark):
    """Id của mọi RDD đang giữ dữ liệu: cache của DataFrame và localCheckpoint."""
    return set(spark.sparkContext._jsc.getPersistentRDDs().keySet())


def new_york(value):
    return (value - timedelta(hours=4)).strftime("%m-%d %H:%M")  # EDT


def published(repository, scope=SCOPE, version=VERSION):
    gradients, series = repository.published_gradients(scope, version)
    return SimpleNamespace(
        baselines=repository.published_baselines(scope, version),
        gradients=gradients,
        series=series,
        daily=repository.published_daily_pickups(scope, version),
        counts=repository.published_window_counts(scope, version),
    )


def daily_by_key(rows):
    return {(r["zone_id"], r["business_date"]): r for r in rows}


def daily_values(row):
    return row["pickup_trip_sum"], row["active_window_count"], row["average_pickup_trips"], row["is_day_final"]


# ---------------------------------------------------------------------------
# Kịch bản chung
# ---------------------------------------------------------------------------
def scenario_events():
    """Hôm trước: 2 request, 2 pickup. Hôm nay vùng 161: request theo khung 08:00/15/30/45 là 3,0,1,2."""
    prev = lambda clock: local(clock, day=PREV)  # noqa: E731
    return [
        ride("p1", prev("08:01")), ride("p2", prev("08:05")), ride("p1", prev("08:01")),  # p1 gửi lại
        pickup("t0", ["p1"], prev("08:10")), pickup("t0b", ["p2"], prev("08:20")),
        ride("a", local("08:01")), ride("b", local("08:02")), ride("c", local("08:03")), ride("d", local("08:31")),
        ride("e", local("08:46")), ride("f", local("08:47")),
        ride("g", local("09:05")),  # sau range_end của coverage
        pickup("x1", ["a", "b"], local("08:10")), pickup("x2", ["c"], local("08:12")),
        pickup("x3", ["d"], local("08:35")),
        dropoff("x1", "a", local("08:25")), dropoff("x1", "b", local("08:40")),
    ]


@pytest.fixture(scope="module")
def history_path(spark, tmp_path_factory):
    """History: dữ liệu [24/03, 31/03), độ phủ chỉ 08:00–09:00 ngày thứ Hai 24/03."""
    root = tmp_path_factory.mktemp("history")
    write_history(spark, root / "data", [
        ("h#1", "2025-03-24T12:01:00Z", 161, None),
        ("h#2", "2025-03-24T12:02:00Z", 161, None),
        ("h#3", "2025-03-24T12:14:00Z", 161, None),
        ("h#3", "2025-03-24T12:14:00Z", 161, None),  # dòng lặp
        ("h#4", "2025-03-30T12:01:00Z", 161, None),  # ngoài độ phủ history, trong độ phủ archive
    ])
    entry = history_entry(
        root / "data", local("00:00", day="2025-03-24"), local("00:00"),
        local("08:00", day="2025-03-24"), local("09:00", day="2025-03-24"),
    )
    path = root / "manifest.json"
    path.write_text(manifest_text(entry), encoding="utf-8")
    return str(path)


@pytest.fixture(scope="module")
def snapshot_file(tmp_path_factory):
    archive = Archive(tmp_path_factory.mktemp("cycle"))
    archive.events(scenario_events())
    archive.accept_all()
    # Độ phủ đến 09:00 nhưng cutoff của snapshot là 09:40 (archive trễ).
    path = archive.snapshot(coverage=confirmed(local("00:00", day=PREV), local("09:00")), cutoff="09:40")
    return SimpleNamespace(path=path, ranges=archive.ranges())


@pytest.fixture(scope="module")
def scenario(spark, snapshot_file, history_path):
    """Lượt đầu lỗi ở Batch 2, lượt hai (cùng snapshot, cùng kho) công bố được."""
    snapshot = AI.load_snapshot(spark, snapshot_file.path)
    history = HB.load_manifest(spark, history_path)
    config = O.BatchRunConfig(range_start=at("00:00", PREV), zones=ZONES)
    repository = S.InMemoryStagingRepository()
    before = persisted(spark)

    def broken_gradients(*args, **kwargs):
        spark.range(5).cache().count()  # bảng trung gian còn cache khi hàm tính hỏng giữa chừng
        raise RuntimeError("hỏng B2")

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(DG, "compute_gradients", broken_gradients)
        with pytest.raises(RuntimeError, match="hỏng B2"):
            O.run_batch_cycle(spark, snapshot, config, repository)  # không history: đỡ thời gian
    failed = SimpleNamespace(
        record=repository.batch_run(SCOPE, VERSION),
        versions=repository.published_versions(SCOPE),
        baseline_rows=len(repository.staged_baselines(SCOPE, VERSION)),
        leftovers=persisted(spark) - before,
    )

    # Giữ lại đầu vào của lượt thành công (chưa giải phóng) để tính số đếm trực tiếp trên đúng dữ liệu đó,
    # không phải đọc archive thêm lần nữa.
    released = []
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(AI.ArchiveInput, "release", lambda inputs: released.append(inputs))
        report = O.run_batch_cycle(spark, snapshot, config, repository, history=history)
    direct = WS.compute_window_counts(
        released[0], WS.WindowCountConfig(SCOPE, VERSION, at("09:00"), at("00:00", PREV)), zones=ZONES
    )
    direct_rows = WS.staging_rows(direct)
    direct.release()
    released[0].release()
    return SimpleNamespace(
        snapshot=snapshot, ranges=snapshot_file.ranges, config=config, repository=repository, failed=failed,
        report=report, release_calls=len(released), direct_rows=direct_rows,
        leftovers=persisted(spark) - before, out=published(repository),
    )


# ---------------------------------------------------------------------------
# 3. Một nhánh lỗi rồi chạy lại
# ---------------------------------------------------------------------------
def test_failed_branch_publishes_nothing_and_releases_cache(scenario):
    failed = scenario.failed
    record = failed.record
    assert (record["publication_status"], record["failed_branch"]) == ("failed", "B2")
    assert record["error"] == "RuntimeError: hỏng B2"
    assert (record["b1_status"], record["b2_status"], record["b3_status"]) == (None, "failed", None)
    assert failed.versions == []
    assert failed.baseline_rows == 384  # B1 đã stage nhưng không được công bố
    assert failed.leftovers == set()


def test_retry_after_failure_publishes(scenario):
    report = scenario.report
    assert (report.previous_state, report.publication_status, report.already_published) == ("failed", "published", False)
    assert scenario.repository.published_versions(SCOPE) == [VERSION]
    record = scenario.repository.batch_run(SCOPE, VERSION)
    assert (record["failed_branch"], record["error"]) == (None, None)


# ---------------------------------------------------------------------------
# 1, 2. Lượt đầy đủ và cutoff hiệu lực
# ---------------------------------------------------------------------------
def test_full_run_records_snapshot_metadata_and_effective_cutoff(scenario):
    record = scenario.repository.batch_run(SCOPE, VERSION)
    assert list(record) == list(S.BATCH_RUN_COLUMNS)
    assert (record["scope_id"], record["batch_version"], record["input_snapshot_id"]) == (SCOPE, VERSION, SNAPSHOT_ID)
    assert (record["cutoff"], record["snapshot_cutoff"]) == (at("09:00"), at("09:40"))
    assert record["admission_policy_version"] == POLICY
    assert record["coverage"] == confirmed(local("00:00", day=PREV), local("09:00"))
    assert record["archive_offset_ranges"] == scenario.ranges
    assert (record["b1_status"], record["b2_status"], record["b3_status"]) == ("succeeded",) * 3

    report = scenario.report
    assert (report.cutoff, report.snapshot_cutoff) == (at("09:00"), at("09:40"))
    assert report.window_counts_status == "succeeded"
    # B1: 1 ngày × 2 vùng × 96 slot × 2 loại. B2: 3 cặp × 2 vùng, 2 dòng trạng thái. B3: 2 vùng × 2 ngày.
    # Số đếm: 96 khung ngày P + 36 khung của D đến 09:00 = 132 khung × 2 vùng.
    assert report.rows == {
        "historical_baseline": 384, "demand_gradients": 6, "series_status": 2,
        "daily_pickup_averages": 4, "batch_window_counts": 264,
    }
    out = scenario.out
    assert [len(out.baselines), len(out.gradients), len(out.series), len(out.daily), len(out.counts)] == [
        384, 6, 2, 4, 264,
    ]
    assert json.loads(json.dumps(report.to_dict()))["cutoff"] == local("09:00")
    assert scenario.release_calls == 1 and scenario.leftovers == set()


def test_series_ends_at_effective_cutoff(scenario):
    # Dùng cutoff 09:40 thì chuỗi gồm khung 09:00, 09:15 chưa đủ độ phủ → coverage_gap.
    series = {r["zone_id"]: r for r in scenario.out.series}
    assert (series[161]["status"], series[161]["reason"]) == ("ok", None)
    assert series[161]["series_end"] == at("09:00")
    # Số request 3, 0, 1, 2 → gradient (0−3)/15, (1−0)/15, (2−1)/15.
    rows = [r for r in scenario.out.gradients if r["zone_id"] == 161]
    assert [r["previous_count"] for r in rows] == [3, 0, 1]
    assert [r["current_count"] for r in rows] == [0, 1, 2]
    assert [r["gradient"] for r in rows] == [-3 / 15, 1 / 15, 1 / 15]
    assert {r["gradient"] for r in scenario.out.gradients if r["zone_id"] == 230} == {0.0}
    assert {r["cutoff"] for r in scenario.out.gradients} == {at("09:00")}


def test_published_counts_match_direct_computation(scenario):
    assert scenario.direct_rows == scenario.out.counts

    cells = {(r["zone_id"], new_york(r["window_start"])): tuple(r[c] for c in WS.COUNT_COLUMNS)
             for r in scenario.out.counts}
    # (request, pickup_trip, dropoff_request, completed_trip, shared_trip)
    assert cells[(161, "03-30 08:00")] == (2, 1, 0, 0, 0)
    assert cells[(161, "03-31 08:00")] == (3, 2, 0, 0, 1)
    assert cells[(161, "03-31 08:30")] == (1, 1, 0, 0, 0)
    assert cells[(230, "03-31 08:15")] == (0, 0, 1, 0, 0)
    assert cells[(230, "03-31 08:30")] == (0, 0, 1, 1, 0)
    assert scenario.report.quality["window_counts"]["events"]["request_count"]["not_closed"] == 1  # g 09:05


# ---------------------------------------------------------------------------
# 6. Ngày hôm trước (G17), lượt giữa ngày
# ---------------------------------------------------------------------------
def test_previous_day_gets_a_final_row(scenario):
    rows = daily_by_key(scenario.out.daily)
    assert set(rows) == {(z, d) for z in ZONES for d in (P_DAY, D)}
    # P: khung 08:00 và 08:15 mỗi khung 1 trip → 2/2; đủ 96 khung → final.
    previous = rows[(161, P_DAY)]
    assert daily_values(previous) == (2, 2, 1.0, True)
    assert (previous["covered_window_count"], previous["expected_window_count"]) == (96, 96)
    assert previous["cutoff"] == at("00:00")
    # D đến 09:00: khung 08:00 có 2 trip, 08:30 có 1 → 3/2.
    current = rows[(161, D)]
    assert daily_values(current) == (3, 2, 1.5, False)
    assert current["cutoff"] == at("09:00")
    assert daily_values(rows[(230, P_DAY)]) == (0, 0, None, True)
    quality = scenario.report.quality["B3"]
    assert (quality["previous_day"], quality["business_date"]) == ("included", "2025-03-31")
    assert quality["previous_day_quality"]["business_date"] == "2025-03-30"


# ---------------------------------------------------------------------------
# 7. Batch 1 gộp history và archive
# ---------------------------------------------------------------------------
def test_baseline_adds_history_and_archive(scenario):
    cells = {
        (r["baseline_type"], r["zone_id"], r["slot_15m"]):
            (r["request_sum"], r["reference_windows"], r["baseline_value"])
        for r in scenario.out.baselines
    }
    assert {r["applies_on"] for r in scenario.out.baselines} == {D}
    assert {r["scope_id"] for r in scenario.out.baselines} == {SCOPE}
    # Slot 32 (08:00): history 24/03 có 3 request, archive 30/03 có 2 → 5/2; thứ Hai chỉ có 24/03 → 3/1.
    assert cells[("all_days", 161, 32)] == (5, 2, 2.5)
    assert cells[("same_weekday", 161, 32)] == (3, 1, 3.0)
    assert cells[("all_days", 230, 32)] == (0, 2, 0.0)
    # Slot 33: cả hai nguồn phủ, không có request. Slot 0: chỉ archive phủ.
    assert cells[("all_days", 161, 33)] == (0, 2, 0.0)
    assert cells[("all_days", 161, 0)] == (0, 1, 0.0)
    assert cells[("same_weekday", 161, 0)] == (0, 0, None)
    quality = scenario.report.quality["B1"]
    assert (quality["history_covered_windows"], quality["archive_covered_windows"]) == (4, 132)
    # Hai dòng nằm ngoài độ phủ của nguồn mình: h#4 (history, không được cộng vào khung mà archive phủ)
    # và request g 09:05 của archive.
    assert quality["rejected_by_reason"] == {"outside_source_coverage": 2}
    assert quality["duplicates_dropped"] == 1  # h#3
    assert quality["history"]["rows_read"] == 5


# ---------------------------------------------------------------------------
# 4. Chạy lại lượt đã công bố
# ---------------------------------------------------------------------------
def test_published_run_is_not_recomputed(spark, scenario, monkeypatch):
    def must_not_read(*args, **kwargs):
        raise AssertionError("không được đọc lại archive")

    monkeypatch.setattr(AI, "read_archive", must_not_read)
    repository = scenario.repository
    record = repository.batch_run(SCOPE, VERSION)
    report = O.run_batch_cycle(spark, scenario.snapshot, scenario.config, repository)
    assert (report.previous_state, report.publication_status, report.already_published) == (
        "published", "published", True,
    )
    assert (report.b1_status, report.b2_status, report.b3_status) == ("succeeded",) * 3
    assert (report.cutoff, report.rows, report.quality) == (at("09:00"), {}, {})

    # Cùng version, khác snapshot: báo lỗi, không đổi gì.
    other = replace(scenario.snapshot, input_snapshot_id="snapshot-other")
    config = replace(scenario.config, batch_version=VERSION)
    with pytest.raises(ValueError, match="đã dùng cho snapshot"):
        O.run_batch_cycle(spark, other, config, repository)
    assert repository.batch_run(SCOPE, VERSION) == record
    assert published(repository) == scenario.out


# ---------------------------------------------------------------------------
# Ca điều phối với đầu vào dựng thẳng
# ---------------------------------------------------------------------------
def run_direct(spark, monkeypatch, coverage, cutoff, range_start, requests=(), pickups=(), **kwargs):
    """Chạy một lượt với ``read_archive`` thay bằng ArchiveInput dựng thẳng.

    ``requests``, ``pickups``: (id, mã vùng, thời điểm ISO).
    """
    snapshot = AI.Snapshot(SCOPE, REPLAY, cutoff, POLICY, coverage, (), (), "s-1")

    def table(columns, rows, time_col, extra):
        schema = f"replay_id string, scope_id string, {columns} string, pickup_zone_id int, t string"
        frame = spark.createDataFrame([(REPLAY, SCOPE, *row) for row in rows], schema)
        frame = frame.withColumn(time_col, F.to_timestamp("t")).drop("t")
        return frame.select("*", *[value.alias(name) for name, value in extra.items()])

    dropoff_schema = (
        "replay_id string, scope_id string, trip_id string, request_id string, "
        "dropoff_zone_id int, completed_at timestamp"
    )
    inputs = AI.ArchiveInput(
        requests=table("request_id", requests, "requested_at", {"demand_valid": F.lit(True)}),
        pickups=table(
            "trip_id", pickups, "picked_up_at",
            {"request_ids": F.array("trip_id"), "trip_mode": F.lit("solo")},
        ),
        dropoffs=spark.createDataFrame([], dropoff_schema),
        covered_windows=C.timestamps_table(spark, AI.covered_window_epochs(coverage, cutoff)),
        input_snapshot_id="s-1", scope_id=SCOPE, replay_id=REPLAY, cutoff=cutoff,
        admission_policy_version=POLICY, coverage=coverage, archive_offset_ranges=(),
    )
    monkeypatch.setattr(AI, "read_archive", lambda *args: inputs)
    repository = kwargs.pop("repository", None) or S.InMemoryStagingRepository()
    config = O.BatchRunConfig(range_start=range_start, zones=(161,), batch_version="v1")
    return O.run_batch_cycle(spark, snapshot, config, repository, **kwargs), repository


def test_insufficient_data_is_still_published(spark, monkeypatch):
    # Cutoff 00:30: B2 cần 4 khung nhưng ngày mới có 2; B1 không có ngày nào trước D. Ngày P trước
    # range_start nên B3 không tính thêm.
    report, repository = run_direct(
        spark, monkeypatch,
        confirmed(local("00:00"), local("00:30")), at("00:30"), at("00:00"),
        requests=[("r1", 161, local("00:05"))], pickups=[("t1", 161, local("00:20"))],
    )
    assert (report.b1_status, report.b2_status, report.b3_status) == (
        "insufficient_data", "insufficient_data", "succeeded",
    )
    assert report.publication_status == "published"
    record = repository.batch_run(SCOPE, "v1")
    assert (record["publication_status"], record["b2_status"]) == ("published", "insufficient_data")
    out = published(repository, version="v1")
    assert [r["reason"] for r in out.series] == ["not_enough_windows"] and out.gradients == []
    assert len(out.baselines) == 192 and len(out.counts) == 2
    assert [(r["business_date"], r["pickup_trip_sum"]) for r in out.daily] == [(D, 1)]
    assert report.quality["B3"]["previous_day"] == "skipped_before_range_start"


def test_midnight_run_has_one_row_per_business_date(spark, monkeypatch):
    # Cutoff 00:05 ngày D: khung chốt cuối thuộc P, lượt chính đã là lượt của P. Không tính thêm.
    report, repository = run_direct(
        spark, monkeypatch,
        confirmed(local("00:00", day=PREV), local("00:15")), at("00:05"), at("00:00", "2025-03-29"),
        pickups=[("t1", 161, local("23:50", day=PREV)), ("t2", 161, local("00:02"))],
    )
    out = published(repository, version="v1")
    assert [(r["zone_id"], r["business_date"], daily_values(r)) for r in out.daily] == [
        (161, P_DAY, (1, 1, 1.0, True))
    ]
    assert report.quality["B3"]["previous_day"] == "skipped_midnight_run"
    assert report.cutoff == at("00:05")


def test_overlapping_history_and_archive_fails_batch_1(spark, monkeypatch, history_path):
    # Archive phủ [08:00, 08:30) ngày 24/03, history phủ [08:00, 09:00) cùng ngày: chung 2 khung.
    day = "2025-03-24"
    repository = S.InMemoryStagingRepository()
    history = HB.load_manifest(spark, history_path)
    with pytest.raises(ValueError, match="cùng phủ 2 cửa sổ"):
        run_direct(
            spark, monkeypatch,
            confirmed(local("08:00", day=day), local("08:30", day=day)), at("08:30", day), at("08:00", day),
            history=history, repository=repository,
        )
    record = repository.batch_run(SCOPE, "v1")
    assert (record["publication_status"], record["failed_branch"], record["b1_status"]) == ("failed", "B1", "failed")
    assert repository.published_versions(SCOPE) == []
    assert spark._jsparkSession.sharedState().cacheManager().isEmpty()


# ---------------------------------------------------------------------------
# Cấu hình và cutoff hiệu lực (không cần Spark)
# ---------------------------------------------------------------------------
def test_effective_cutoff():
    def cutoff(coverage, snapshot_cutoff):
        return O.effective_cutoff(AI.Snapshot(SCOPE, REPLAY, at(snapshot_cutoff), POLICY, coverage, (), (), "s"))

    covered = confirmed(local("07:00"), local("09:00"))
    assert cutoff(covered, "09:40") == at("09:00")  # coverage trễ hơn snapshot
    assert cutoff(covered, "08:50") == at("08:50")  # snapshot sớm hơn
    assert cutoff({"status": "pending", "reason": "x"}, "09:40") == at("09:40")
    with pytest.raises(ValueError, match="range_start"):
        cutoff({"status": "confirmed"}, "09:00")


def test_config_checks_and_cutoff_before_range_start():
    for over, message in (
        ({"range_start": at("08:05")}, "mốc 15 phút"),
        ({"range_start": datetime(2025, 3, 31)}, "múi giờ"),
        ({"K": 1}, "K phải"),
        ({"zones": ()}, "zones"),
        ({"history_days": 0}, "history_days"),
        ({"batch_version": " v"}, "batch_version"),
    ):
        with pytest.raises(ValueError, match=message):
            O.BatchRunConfig(**{"range_start": at("08:00"), **over})


# ---------------------------------------------------------------------------
# 8. Công bố của kho giả (không cần Spark)
# ---------------------------------------------------------------------------
def run_metadata(snapshot_id="s-1"):
    return {
        "input_snapshot_id": snapshot_id, "cutoff": at("09:00"), "snapshot_cutoff": at("09:00"),
        "archive_offset_ranges": [], "admission_policy_version": POLICY, "coverage": {"status": "pending"},
    }


def row(**columns):
    return {"scope_id": SCOPE, "batch_version": "v1", "zone_id": 161, **columns}


def stage_all(repository):
    repository.stage_baselines(
        SCOPE, "v1",
        [row(baseline_type="all_days", slot_15m=0, weekday_key=0, applies_on=D)],
    )
    repository.stage_gradients(SCOPE, "v1", [], [row()])
    repository.stage_daily_pickups(SCOPE, "v1", [row(business_date=D)])


OK = {"B1": "succeeded", "B2": "insufficient_data", "B3": "succeeded"}


def test_publish_is_all_or_nothing():
    repository = S.InMemoryStagingRepository()
    counts = [row(window_start=at("08:00"), request_count=1)]
    with pytest.raises(ValueError, match="chưa gọi begin_batch_run"):
        repository.publish_batch_run(SCOPE, "v1", OK, counts)
    assert repository.begin_batch_run(SCOPE, "v1", run_metadata()) == "new"
    assert repository.begin_batch_run(SCOPE, "v1", run_metadata()) == "running"

    def refused(message, statuses=OK, window_counts=counts):
        with pytest.raises(ValueError, match=message):
            repository.publish_batch_run(SCOPE, "v1", statuses, window_counts)
        record = repository.batch_run(SCOPE, "v1")
        assert (record["publication_status"], record["b1_status"]) == ("running", None)
        assert repository.published_versions(SCOPE) == []
        for read in (repository.published_window_counts, repository.published_baselines):
            with pytest.raises(KeyError):
                read(SCOPE, "v1")

    refused(r"chưa có staging của \['B1', 'B2', 'B3'\]")
    repository.stage_baselines(SCOPE, "v1", [])
    refused(r"chưa có staging của \['B2', 'B3'\]")
    stage_all(repository)
    refused("đúng các khóa", statuses={"B1": "succeeded", "B2": "succeeded"})
    refused("không công bố được", statuses={**OK, "B3": "failed"})
    refused("khác lượt", window_counts=[dict(counts[0], batch_version="v2")])
    refused("trùng khóa", window_counts=counts * 2)
    repository.stage_daily_pickups(SCOPE, "v1", [row(business_date=D)] * 2)
    refused("daily_pickup_averages: trùng khóa")
    stage_all(repository)

    assert repository.publish_batch_run(SCOPE, "v1", OK, counts) is False
    record = repository.batch_run(SCOPE, "v1")
    assert (record["publication_status"], record["b2_status"]) == ("published", "insufficient_data")
    # Gọi lại không có tác dụng (B3), kể cả với nội dung khác.
    assert repository.publish_batch_run(SCOPE, "v1", {}, []) is True
    assert repository.published_window_counts(SCOPE, "v1") == counts
    assert repository.begin_batch_run(SCOPE, "v1", run_metadata()) == "published"
    with pytest.raises(ValueError, match="đã công bố"):
        repository.stage_baselines(SCOPE, "v1", [])
    with pytest.raises(ValueError, match="đã công bố"):
        repository.mark_batch_failed(SCOPE, "v1", "B1", "muộn")
    assert len(repository.published_baselines(SCOPE, "v1")) == 1
    assert repository.published_versions(SCOPE) == ["v1"] and repository.published_versions("other") == []


def test_failed_run_must_be_begun_and_staged_again():
    repository = S.InMemoryStagingRepository()
    repository.begin_batch_run(SCOPE, "v1", run_metadata())
    stage_all(repository)
    repository.mark_batch_failed(SCOPE, "v1", "window_counts", "lỗi")
    record = repository.batch_run(SCOPE, "v1")
    assert (record["publication_status"], record["failed_branch"]) == ("failed", "window_counts")
    assert (record["b1_status"], record["b2_status"], record["b3_status"]) == (None,) * 3
    with pytest.raises(ValueError, match="cần begin lại"):
        repository.publish_batch_run(SCOPE, "v1", OK, [])
    with pytest.raises(ValueError, match="đã dùng cho snapshot"):
        repository.begin_batch_run(SCOPE, "v1", run_metadata("s-2"))
    assert repository.begin_batch_run(SCOPE, "v1", run_metadata()) == "failed"
    with pytest.raises(ValueError, match="chưa có staging"):  # staging của lần hỏng đã bị bỏ
        repository.publish_batch_run(SCOPE, "v1", OK, [])


# ---------------------------------------------------------------------------
# 9. scripts/run_batch.py
# ---------------------------------------------------------------------------
@pytest.fixture
def script(monkeypatch):
    """Module run_batch, với ``spark.stop`` bị vô hiệu để không dừng phiên của test."""
    spec = importlib.util.spec_from_file_location("run_batch_script", ROOT / "scripts" / "run_batch.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(SparkSession, "stop", lambda self: None)
    return module


def read_table(directory):
    files = list(Path(directory).glob("part-*.csv"))
    assert len(files) == 1, directory
    with files[0].open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


FAST = ["--conf", "spark.sql.shuffle.partitions=2"]


def test_script_cycle_writes_published_tables(spark, script, snapshot_file, history_path, tmp_path):
    out, report = tmp_path / "out", tmp_path / "report.json"
    code = script.main([
        "cycle", "--snapshot", snapshot_file.path, "--range-start", local("00:00", day=PREV),
        "--history-manifest", history_path, "--zones", "161,230", "--no-previous-day",
        "--output", str(out), "--report", str(report), *FAST,
    ])
    assert code == 0
    tables = {name.name: read_table(name) for name in out.iterdir()}
    assert {name: len(rows) for name, rows in tables.items()} == {
        "batch_runs": 1, "batch_window_counts": 264, "historical_baseline": 384,
        "demand_gradients": 6, "series_status": 2, "daily_pickup_averages": 2,  # không có ngày P
    }
    run = tables["batch_runs"][0]
    assert (run["publication_status"], run["batch_version"], run["cutoff"]) == ("published", VERSION, local("09:00"))
    assert json.loads(run["coverage"])["status"] == "confirmed"
    summary = json.loads(report.read_text(encoding="utf-8"))
    assert (summary["publication_status"], summary["b1_status"]) == ("published", "succeeded")
    assert summary["quality"]["B3"]["previous_day"] == "disabled"


def test_script_cycle_error_has_nonzero_exit(spark, script, snapshot_file, tmp_path):
    out, report = tmp_path / "out", tmp_path / "report.json"
    code = script.main([
        "cycle", "--snapshot", snapshot_file.path, "--range-start", local("10:00"),
        "--output", str(out), "--report", str(report), *FAST,
    ])
    assert code == 1 and not out.exists()
    summary = json.loads(report.read_text(encoding="utf-8"))
    assert "range_start" in summary["error"] and summary["batch_run"] is None


def test_script_baseline_keeps_previous_behaviour(spark, script, history_path, tmp_path):
    out, report = tmp_path / "out", tmp_path / "report.json"
    code = script.main([
        "baseline", "--manifest", history_path, "--scope-id", "history-test", "--batch-version", "b1",
        "--cutoff", local("00:00"), "--zones", "161", "--output", str(out), "--report", str(report), *FAST,
    ])
    assert code == 0
    rows = read_table(out)
    assert len(rows) == 192 and list(rows[0]) == list(HB.BASELINE_COLUMNS)
    summary = json.loads(report.read_text(encoding="utf-8"))
    assert (summary["status"], summary["output_rows"]) == ("succeeded", 192)
    assert (summary["quality"]["rows_read"], summary["quality"]["duplicates_dropped"]) == (5, 1)
