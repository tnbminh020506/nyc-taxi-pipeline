# 2.3 | Mạnh | Nối Stream 1 với Batch: gradient đã công bố, nạp bản công bố, chốt cửa sổ.
#
# Giờ New York ngày 31/03/2025 (EDT). Trừ khi ghi khác, độ trễ chốt là 60 phút: mốc chốt = window_end
# lớn nhất đã nhận − 60 phút.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_stream_wiring.py
from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

import published_fixtures as PF  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import published as PB  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import alert_publisher as AP  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import request_repository as RR  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV  # noqa: E402

REPLAY = "demo-01"
SCOPE = PF.SCOPE
HOUR = timedelta(minutes=60)


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-stream-wiring",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def cell(count, clock, zone=161):
    start = PF.at(clock)
    return {
        "replay_id": REPLAY, "scope_id": SCOPE, "zone_id": zone, "window_start": start.isoformat(),
        "window_end": (start + timedelta(minutes=15)).isoformat(), "request_count": count,
    }


def run(repository, publisher, rows, batch_id, delay=HOUR, zones=()):
    config = DA.AlertConfig(writer_generation=1, watermark_delay=delay, zones=tuple(zones))
    return DA.process_request_batch(rows, batch_id, repository, publisher, config)


def windows(repository):
    """{(vùng, giờ): dòng}."""
    return {
        (r["zone_id"], DA.new_york_time(r["window_start"]).strftime("%H:%M")): r
        for r in repository.written_windows(SCOPE)
    }


# ---------------------------------------------------------------------------
# Giờ New York trong Python
# ---------------------------------------------------------------------------
def test_new_york_time_matches_spark(spark):
    # Mỗi 15 phút quanh hai lần đổi giờ của ba năm, cộng giữa hè và giữa đông.
    instants = []
    for text in ("2024-03-10T07:00", "2024-11-03T06:00", "2025-03-09T07:00", "2025-11-02T06:00",
                 "2026-03-08T07:00", "2026-11-01T06:00", "2025-07-01T00:00", "2025-01-01T00:00"):
        center = datetime.fromisoformat(text + ":00+00:00")
        instants += [center + timedelta(minutes=15 * i) for i in range(-8, 9)]
    frame = spark.createDataFrame([(int(t.timestamp()),) for t in instants], "epoch long")
    rows = frame.select(
        "epoch", F.date_format(F.timestamp_seconds("epoch"), "yyyy-MM-dd'T'HH:mm:ssXXX").alias("local")
    ).collect()
    expected = {r["epoch"]: r["local"] for r in rows}
    for instant in instants:
        assert DA.new_york_time(instant).isoformat() == expected[int(instant.timestamp())], instant


# ---------------------------------------------------------------------------
# Trend và nạp bản công bố
# ---------------------------------------------------------------------------
def test_latest_trend_selection():
    repository = RR.InMemoryStreamRepository()
    assert repository.read_latest_trend(SCOPE, 161, PF.at("09:00")) is None
    old_rows, old_status = PF.gradients("v-z", 161, "08:30", [3, 0, 3])
    new_rows, new_status = PF.gradients("v-a", 161, "09:00", [1, 4, 4])
    repository.load_published(PF.published_run(
        1, "v-z", gradient_rows=old_rows, series=[old_status, PF.status("v-z", 230, "08:30", 3, "coverage_gap")]
    ))
    repository.load_published(PF.published_run(2, "v-a", gradient_rows=new_rows, series=[new_status]))

    trend = repository.read_latest_trend(SCOPE, 161, PF.at("09:00"))  # series_end <= as_of: bản mới nhất
    assert (trend["batch_version"], trend["K"], trend["series_end"]) == ("v-a", 3, PF.utc("09:00"))
    # (4 − 1) / 15 = 0.2; (4 − 4) / 15 = 0.
    assert [(p["previous_count"], p["current_count"], p["gradient"]) for p in trend["pairs"]] == [
        (1, 4, 0.2), (4, 4, 0.0),
    ]
    assert set(trend["pairs"][0]) == set(RR.TREND_PAIR_FIELDS)
    # as_of trước series_end của bản mới: lấy bản cũ.
    assert repository.read_latest_trend(SCOPE, 161, PF.at("08:45"))["batch_version"] == "v-z"
    insufficient = repository.read_latest_trend(SCOPE, 230, PF.at("08:45"))
    assert (insufficient["status"], insufficient["reason"], "pairs" in insufficient) == (
        "insufficient_data", "coverage_gap", False,
    )
    assert repository.read_latest_trend(SCOPE, 230, PF.at("09:00")) is None  # bản được chọn không có vùng
    assert repository.read_latest_trend(SCOPE, 161, PF.at("08:15")) is None
    assert repository.read_latest_trend("other", 161, PF.at("09:00")) is None


def test_alert_carries_trend_and_snapshot_survives_new_publication():
    repository, publisher = RR.InMemoryStreamRepository(), AP.InMemoryAlertPublisher()
    rows, series = PF.gradients("v9", 161, "08:00", [2, 5])
    # Tên version không quyết định: "v1" công bố sau "v9" thì thắng.
    repository.load_published(PF.published_run(
        1, "v9", baselines=PF.baseline("v9", 161, 32, 1, 8), gradient_rows=rows, series=[series]
    ))
    run(repository, publisher, [cell(2, "08:00")], 0, delay=None)
    [alert] = publisher.published
    assert alert["trend"]["status"] == "available" and alert["trend"]["batch_version"] == "v9"
    assert alert["trend"]["pairs"][0]["current_window_start"] == "2025-03-31T11:45:00+00:00"
    repository.load_published(PF.published_run(
        2, "v1", baselines=PF.baseline("v1", 161, 32, 100, 3) + PF.baseline("v1", 161, 33, 0, 0),
        series=[PF.status("v1", 161, "08:15", 2, "not_enough_windows")],
    ))
    # Cửa sổ 08:00 đã mở giữ snapshot cũ (same_weekday = 8, không phải 3); cửa sổ 08:15 dùng bản mới.
    run(repository, publisher, [cell(9, "08:00"), cell(1, "08:15")], 1, delay=None)
    first, second = publisher.published[1:]
    assert [(c["baseline_type"], c["baseline_value"], c["publication_version"]) for c in first["conditions"]] == [
        ("same_weekday", 8.0, "v9"),
    ]
    assert {c["publication_version"] for c in second["conditions"]} == {"v1"}
    # series_end 08:15 <= window_end của cả hai cửa sổ (08:15 và 08:30) nên cả hai cảnh báo nhận trend bản mới.
    assert second["trend"] == {
        "status": "insufficient_data", "reason": "not_enough_windows", "K": 2, "batch_version": "v1",
        "series_end": "2025-03-31T12:15:00+00:00",
    }
    assert first["trend"]["batch_version"] == "v1"


# ---------------------------------------------------------------------------
# Chốt cửa sổ (G28)
# ---------------------------------------------------------------------------
def closing_repository():
    repository = RR.InMemoryStreamRepository()
    repository.load_published(PF.published_run(
        1, "v1", baselines=[r for slot in (32, 33, 34) for zone in (161, 999)
                            for r in PF.baseline("v1", zone, slot, 1, 4)],
    ))
    return repository


def test_windows_close_with_zero_rows_and_late_cells_are_dropped():
    repository, publisher = closing_repository(), AP.InMemoryAlertPublisher()
    zones = (161, 999)
    first = run(repository, publisher, [cell(2, "08:00")], 0, zones=zones)  # mốc 07:15: chưa chốt gì
    row = windows(repository)[(161, "08:00")]
    assert (row["request_is_final"], row["coverage"], first.windows_finalized) == (False, "provisional", 0)
    assert "is_final" in row and row["is_final"] is False
    # window_end 09:30 → mốc 08:30: chốt 08:00 và 08:15; 999 và cửa sổ trống nhận dòng 0 kèm snapshot.
    second = run(repository, publisher, [cell(1, "09:15")], 1, zones=zones)
    out = windows(repository)
    assert {k: (r["request_count"], r["request_is_final"]) for k, r in out.items()} == {
        (161, "08:00"): (2, True), (999, "08:00"): (0, True), (161, "08:15"): (0, True),
        (999, "08:15"): (0, True), (161, "09:15"): (1, False),
    }
    assert (second.windows_finalized, second.zero_windows) == (4, 3)
    zero = out[(999, "08:15")]
    # Mới writer request chốt: dòng chưa final.
    assert (zero["is_final"], zero["coverage"]) == (False, "provisional")
    assert (zero["all_days_baseline_value"], zero["same_weekday_batch_version"]) == (1.0, "v1")
    assert zero["window_start"] == PF.at("08:15") and zero["window_start"].utcoffset() == timedelta(hours=-4)
    assert [(a["window_start"][11:16], a["request_count"]) for a in publisher.published] == [("08:00", 2)]
    # Cửa sổ đã chốt từ lô trước: số mới bị bỏ, không cảnh báo. 08:30 còn mở.
    third = run(repository, publisher, [cell(9, "08:00"), cell(3, "08:15"), cell(6, "08:30")], 2, zones=zones)
    out = windows(repository)
    assert (third.late_windows_dropped, out[(161, "08:00")]["request_count"], out[(161, "08:15")]["request_count"]) == (
        2, 2, 0,
    )
    assert out[(161, "08:30")]["request_count"] == 6 and not out[(161, "08:30")]["request_is_final"]
    assert [a["window_start"][11:16] for a in publisher.published] == ["08:00", "08:30"]
    # Lô chỉ toàn ô muộn không làm mốc lùi.
    run(repository, publisher, [cell(1, "08:00")], 3, zones=zones)
    assert repository.read_request_progress(REPLAY)["closed_through"] == PF.utc("08:30")


def test_no_delay_keeps_windows_open():
    repository, publisher = closing_repository(), AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(2, "08:00")], 0, delay=None, zones=(999,))
    run(repository, publisher, [cell(1, "11:00")], 1, delay=None, zones=(999,))
    assert all(r["coverage"] is None and "request_is_final" not in r for r in repository.written_windows())
    assert len(repository.written_windows()) == 2
    with pytest.raises(ValueError):
        DA.AlertConfig(writer_generation=1, watermark_delay=timedelta(seconds=-1))


@pytest.mark.parametrize("failure", ["publish", "upsert", "commit"])
def test_closing_retry_after_failure_equals_clean_run(failure):
    batches = [[cell(1, "08:00")], [cell(2, "08:30"), cell(1, "09:30")]]

    def play(repository, publisher):
        run(repository, publisher, batches[0], 0, zones=(999,))
        run(repository, publisher, batches[1], 1, zones=(999,))
        return repository.written_windows(), repository.read_request_progress(REPLAY)

    clean_publisher = AP.InMemoryAlertPublisher()
    clean = play(closing_repository(), clean_publisher)
    repository, publisher = closing_repository(), AP.InMemoryAlertPublisher()
    run(repository, publisher, batches[0], 0, zones=(999,))
    before = (repository.written_windows(), repository.read_request_progress(REPLAY))
    if failure == "publish":
        publisher.failures = 1
    else:
        name = "upsert_stream_request_total" if failure == "upsert" else "commit_request_progress"
        original = getattr(repository, name)
        calls = []

        def crash(*args, **kwargs):
            calls.append(1)
            # upsert: để lần ghi trước (cửa sổ mới) qua, sập ở lần ghi tổng.
            if failure == "upsert" and len(calls) == 1:
                return original(*args, **kwargs)
            setattr(repository, name, original)
            raise RuntimeError("sập")

        setattr(repository, name, crash)
    with pytest.raises((ConnectionError, RuntimeError)):
        run(repository, publisher, batches[1], 1, zones=(999,))
    # Chưa có ack thì không có số vượt ngưỡng nào, và mốc chốt chưa tiến.
    if failure == "publish":
        assert repository.read_request_progress(REPLAY) == before[1]
        assert not any(r["request_is_final"] for r in repository.written_windows())
        assert all(r["request_count"] == 0 for r in repository.written_windows() if r["window_start"] == PF.at("08:30"))
    run(repository, publisher, batches[1], 1, zones=(999,))
    assert (repository.written_windows(), repository.read_request_progress(REPLAY)) == clean
    assert {a["message_id"] for a in publisher.published} == {a["message_id"] for a in clean_publisher.published}


# ---------------------------------------------------------------------------
# Hai writer cùng một bảng
# ---------------------------------------------------------------------------
def lifecycle_event(kind, clock, zone=161, **keys):
    row = dict.fromkeys(TV.LIFECYCLE_COLUMNS)
    row.update(event_type=kind, replay_id=REPLAY, scope_id=SCOPE, zone_id=zone, **keys)
    row["event_time"] = f"2025-03-31T{clock}:00-04:00"
    return row


@pytest.mark.parametrize("lifecycle_first", [False, True])
def test_row_is_final_only_when_both_writers_closed(lifecycle_first):
    repository, publisher = TV.InMemoryTrafficRepository(), AP.InMemoryAlertPublisher()
    lifecycle = TV.LifecycleConfig(1, HOUR, (999,))

    def request_side(batch_id, rows):
        run(repository, publisher, rows, batch_id, zones=(999,))

    def lifecycle_side(batch_id, rows):
        TV.process_lifecycle_batch(rows, batch_id, repository, lifecycle)

    steps = [
        (lifecycle_side, [lifecycle_event("ride_requested", "08:01", request_id="a"),
                          lifecycle_event("pickup_completed", "08:05", trip_id="t", request_ids=["a"])]),
        (request_side, [cell(1, "08:00")]),
    ]
    for side, rows in steps if lifecycle_first else steps[::-1]:
        side(0, rows)
    assert windows(repository)[(161, "08:00")]["is_final"] is False
    closers = [
        (lifecycle_side, [lifecycle_event("ride_requested", "09:40", request_id="z")]),  # mốc 08:40
        (request_side, [cell(1, "09:30")]),  # mốc 08:45
    ]
    first, second = closers if lifecycle_first else closers[::-1]
    first[0](1, first[1])
    row = windows(repository)[(161, "08:00")]
    assert (row["is_final"], row["coverage"] == "confirmed") == (False, False)  # mới một bên chốt
    second[0](1, second[1])
    out = windows(repository)
    row = out[(161, "08:00")]
    assert (row["is_final"], row["coverage"]) == (True, "confirmed")
    assert (row["request_count"], row["pickup_trip_count"]) == (1, 1)
    for key in ((999, "08:00"), (999, "08:15")):  # dòng 0 do cả hai writer ghi
        assert (out[key]["is_final"], out[key]["coverage"]) == (True, "confirmed"), key
        assert (out[key]["request_count"], out[key]["pickup_trip_count"]) == (0, 0)
    # 08:30: writer request đã chốt (mốc 08:45), writer vòng đời chưa (mốc 08:40).
    assert (out[(999, "08:30")]["request_is_final"], out[(999, "08:30")]["is_final"]) == (True, False)
    assert not out[(161, "09:30")]["is_final"]


# ---------------------------------------------------------------------------
# Nạp từ file
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_loader_reads_cycle_output_and_reloads_new_version(spark, tmp_path, fmt):
    repository = RR.InMemoryStreamRepository()
    loader = PB.BatchOutputLoader(spark, str(tmp_path / "out"), repository)
    assert loader.refresh() == 0  # thư mục chưa có
    rows, series = PF.gradients("v1", 161, "09:00", [1, 4])
    PF.write_output(
        spark, tmp_path / "out", "v1", fmt, baselines=PF.baseline("v1", 161, 32, 1.5, 4), gradient_rows=rows,
        series=[series], daily_rows=[PF.daily("v1", 161, 3, 2)],
    )
    assert loader.refresh() == 1 and loader.refresh() == 0
    key = (161, PF.at("08:00"))
    pair = repository.read_baseline_pair(SCOPE, [key])[key]
    assert (pair["all_days_baseline_value"], pair["same_weekday_batch_version"]) == (1.5, "v1")
    trend = repository.read_latest_trend(SCOPE, 161, PF.at("09:00"))
    assert trend["series_end"] == PF.utc("09:00") and trend["pairs"][0]["gradient"] == 0.2
    batch_run, daily = repository.latest_daily_pickups(SCOPE, PF.DAY)
    assert (batch_run["coverage"]["reason"], daily[0]["average_pickup_trips"]) == ('có "nháy", phẩy', 1.5)
    assert batch_run["archive_offset_ranges"][0]["offset_end"] == 5
    # Lượt sau ghi đè thư mục: bảng gradient rỗng vẫn đọc được, baseline mới thay bản cũ.
    PF.write_output(
        spark, tmp_path / "out", "v0", fmt, baselines=PF.baseline("v0", 161, 32, 9, 9),
        series=[PF.status("v0", 161, "09:15", 4, "coverage_gap")],
    )
    assert loader.refresh() == 1
    assert repository.read_baseline_pair(SCOPE, [key])[key]["all_days_baseline_value"] == 9.0
    assert repository.read_latest_trend(SCOPE, 161, PF.at("09:15"))["reason"] == "coverage_gap"
    assert [r["batch_version"] for r in repository.published_batch_runs(SCOPE)] == ["v1", "v0"]
    # Thư mục hỏng: giữ dữ liệu cũ, không ném lỗi.
    broken = tmp_path / "out" / "batch_runs" / "junk.txt"
    broken.write_text("x", encoding="utf-8")
    assert loader.refresh() == 0
    assert repository.read_baseline_pair(SCOPE, [key])[key]["all_days_baseline_value"] == 9.0
