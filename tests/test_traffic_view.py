# 2.3 | Mạnh | Kiểm tra Stream 2: bản ghi phút, số đếm vòng đời và view 60 phút.
#
# Giờ ghi trong test là giờ New York ngày 31/03/2025 (EDT). Bộ năm số theo thứ tự:
# (request, pickup_trip, dropoff_request, completed_trip, shared_trip). Bộ bốn số vòng đời bỏ request.
#
# Phần lớn ca gọi thẳng process_lifecycle_batch với list dict; hai ca cuối chạy stream thật.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_traffic_view.py
from __future__ import annotations

import importlib.util
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

import archive_fixtures as AF  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import alert_publisher as AP  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import writer_version as WV  # noqa: E402

REPLAY = AF.REPLAY
SCOPE = AF.SCOPE


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-traffic-view",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


# ---------------------------------------------------------------------------
# Dựng đầu vào và đọc kho
# ---------------------------------------------------------------------------
def iso(clock):
    return f"2025-03-31T{clock}{':00' if len(clock) == 5 else ''}-04:00"


def at(clock):
    return datetime.fromisoformat(iso(clock))


def event(kind, clock, zone, trip_id=None, request_id=None, request_ids=None):
    """Một dòng của micro-batch, đúng định dạng ``to_lifecycle_rows``."""
    return {
        "event_type": kind, "replay_id": REPLAY, "scope_id": SCOPE, "event_time": iso(clock), "zone_id": zone,
        "trip_id": trip_id, "request_id": request_id, "request_ids": request_ids,
    }


def ride(request_id, clock, zone=161):
    return event("ride_requested", clock, zone, request_id=request_id)


def pick(trip_id, request_ids, clock, zone=161):
    return event("pickup_completed", clock, zone, trip_id=trip_id, request_ids=list(request_ids))


def drop(trip_id, request_id, clock, zone=230):
    return event("dropoff_completed", clock, zone, trip_id=trip_id, request_id=request_id)


def run(repository, rows, batch_id, generation=1, delay=60, zones=()):
    config = TV.LifecycleConfig(generation, None if delay is None else timedelta(minutes=delay), tuple(zones))
    return TV.process_lifecycle_batch(rows, batch_id, repository, config)


def minutes(repository, zone=None):
    rows = repository.read_minute_counts(REPLAY)
    return {(r["zone_id"], label(r["minute_start"])): r for r in rows if zone is None or r["zone_id"] == zone}


def windows(repository):
    return {(r["zone_id"], label(r["window_start"])): r for r in repository.written_windows(SCOPE)}


def label(value):
    return (value.astimezone(at("00:00").tzinfo)).strftime("%H:%M")


def five(row):
    return tuple(row[name] for name in TV.MINUTE_COUNTS)


def four(row):
    return tuple(row[name] for name in TV.LIFECYCLE_COUNTS)


# ---------------------------------------------------------------------------
# 1, 2. Tổng tuyệt đối, retry và version
# ---------------------------------------------------------------------------
def test_deltas_accumulate_on_one_minute_row():
    repository = TV.InMemoryTrafficRepository()
    sizes, seen, number = (2, 1, 3, 2), [], 0
    for batch_id, size in enumerate(sizes):
        rows = [ride(f"r{number + i}", f"09:00:{10 * batch_id + i:02d}") for i in range(size)]
        number += size
        result = run(repository, rows, batch_id)
        assert (result.stored, result.minute_rows) == (size, 1)
        [row] = repository.read_minute_counts(REPLAY)
        seen.append(row["request_count"])
    assert seen == [2, 3, 6, 8]
    assert five(row) == (8, 0, 0, 0, 0)
    assert (row["zone_id"], row["minute_start"], row["replay_id"]) == (161, at("09:00"), REPLAY)
    assert (row["update_version"], row["coverage"], row["is_final"]) == (10**9 + 3, "provisional", False)
    assert row["minute_start"].utcoffset() == timedelta(0)  # kho nhận mốc UTC
    # 09:01:00 thuộc phút mới.
    run(repository, [ride("next", "09:01:00")], 4)
    assert {k: r["request_count"] for k, r in minutes(repository).items()} == {(161, "09:00"): 8, (161, "09:01"): 1}


def test_retry_stale_writes_and_new_checkpoint():
    repository = TV.InMemoryTrafficRepository()
    first = [ride("a", "08:01"), pick("t1", ["a"], "08:01:30")]
    second = [ride("b", "08:01:40"), ride("b", "08:01:40")]  # trùng ngay trong lô
    run(repository, first, 0)
    run(repository, second, 1)
    before = (repository.read_minute_counts(REPLAY), repository.written_windows())
    assert five(before[0][0]) == (2, 1, 0, 0, 0)

    again = run(repository, second, 1)  # retry cùng lô
    assert (again.stored, again.duplicates) == (0, 2)
    assert (repository.read_minute_counts(REPLAY), repository.written_windows()) == before

    # Writer cũ ghi tổng thấp hơn: bị bỏ ở cả hai bảng.
    stale_minute = {k: v for k, v in before[0][0].items() if k in TV.MINUTE_ROW_COLUMNS}
    repository.upsert_minute_total(REPLAY, [{**stale_minute, "request_count": 0}], update_version=10**9)
    stale_window = {k: v for k, v in before[1][0].items() if k in TV.WINDOW_ROW_COLUMNS}
    repository.upsert_stream_lifecycle_totals(SCOPE, [{**stale_window, "pickup_trip_count": 0}], update_version=10**9)
    assert (repository.read_minute_counts(REPLAY), repository.written_windows()) == before

    # Checkpoint mới (thế hệ 2) đọc lại từ batch_id 0: version lớn hơn, tổng vẫn đủ từ kho.
    run(repository, first, 0, generation=2)
    [row] = repository.read_minute_counts(REPLAY)
    assert (five(row), row["update_version"]) == ((2, 1, 0, 0, 0), 2 * 10**9)
    assert repository.written_windows()[0]["lifecycle_update_version"] == 2 * 10**9
    # Writer thế hệ cũ còn sót lại, kể cả batch_id lớn, không ghi đè được.
    run(repository, [ride("c", "08:01:50")], 999, generation=1)
    assert repository.read_minute_counts(REPLAY) == [row]


@pytest.mark.parametrize(
    "method", ["record_completed_trips", "upsert_minute_total", "upsert_stream_lifecycle_totals",
               "commit_lifecycle_watermark"],
)
def test_crash_in_the_middle_then_retry_equals_clean_run(method):
    batches = [
        [pick("t1", ["a", "b"], "08:00:30"), drop("t1", "a", "08:01")],
        # 08:20 đẩy watermark tới 08:10; 08:02 vẫn được nhận vì mốc đã chốt trước lô là 07:51.
        [drop("t1", "b", "08:02"), ride("x", "08:20")],
    ]

    def play(repository):
        run(repository, batches[0], 0, delay=10, zones=(999,))
        run(repository, batches[1], 1, delay=10, zones=(999,))
        return repository.read_minute_counts(REPLAY), repository.written_windows()

    clean = play(TV.InMemoryTrafficRepository())

    class Crashing(TV.InMemoryTrafficRepository):
        armed = False

    def fail_once(self, *args, **kwargs):
        if self.armed:
            self.armed = False
            raise RuntimeError("sập")
        return getattr(TV.InMemoryTrafficRepository, method)(self, *args, **kwargs)

    setattr(Crashing, method, fail_once)
    repository = Crashing()
    run(repository, batches[0], 0, delay=10, zones=(999,))
    repository.armed = True
    with pytest.raises(RuntimeError, match="sập"):
        run(repository, batches[1], 1, delay=10, zones=(999,))
    run(repository, batches[1], 1, delay=10, zones=(999,))
    assert (repository.read_minute_counts(REPLAY), repository.written_windows()) == clean
    rows = minutes(repository)
    assert five(rows[(230, "08:02")]) == (0, 0, 1, 1, 0) and rows[(230, "08:02")]["is_final"]
    assert [k for k in rows if k[0] == 999] == [(999, f"08:{m:02d}") for m in range(10)]


# ---------------------------------------------------------------------------
# 3, 4, 5. Trip hoàn tất
# ---------------------------------------------------------------------------
def test_shared_trip_completes_after_both_dropoffs():
    repository = TV.InMemoryTrafficRepository()
    run(repository, [pick("t1", ["a", "b"], "08:05")], 0)
    result = run(repository, [drop("t1", "a", "08:10", zone=230)], 1)
    assert result.trips_completed == 0
    assert five(minutes(repository)[(230, "08:10")]) == (0, 0, 1, 0, 0)
    result = run(repository, [drop("t1", "b", "08:20", zone=42)], 2)
    assert result.trips_completed == 1
    rows = minutes(repository)
    assert {k: five(r) for k, r in rows.items()} == {
        (161, "08:05"): (0, 1, 0, 0, 1),
        (230, "08:10"): (0, 0, 1, 0, 0),
        (42, "08:20"): (0, 0, 1, 1, 0),
    }
    # Hai lượt trả cùng lúc: vùng của request_id lớn hơn (G14), dù đến trước.
    run(repository, [pick("t2", ["d", "c"], "08:25"), drop("t2", "d", "08:30", zone=51)], 3)
    run(repository, [drop("t2", "c", "08:30", zone=50)], 4)
    rows = minutes(repository)
    assert five(rows[(51, "08:30")]) == (0, 0, 1, 1, 0) and five(rows[(50, "08:30")]) == (0, 0, 1, 0, 0)


def test_trip_across_windows():
    repository = TV.InMemoryTrafficRepository()
    run(repository, [pick("t", ["a", "b"], "08:10")], 0)
    run(repository, [drop("t", "a", "08:20"), drop("t", "b", "08:20")], 1)
    out = windows(repository)
    assert four(out[(161, "08:00")]) == (1, 0, 0, 1)
    assert four(out[(230, "08:15")]) == (0, 2, 1, 0)
    assert set(out) == {(161, "08:00"), (230, "08:15")}
    row = out[(161, "08:00")]
    assert (row["window_end"], row["lifecycle_coverage"], row["is_final"]) == (at("08:15"), "provisional", False)
    assert "request_count" not in row


def test_dropoffs_before_pickup_complete_when_pickup_arrives():
    repository = TV.InMemoryTrafficRepository()
    result = run(repository, [drop("t", "a", "08:20"), drop("t", "b", "08:21"), drop("t", "z", "08:22")], 0)
    assert result.trips_completed == 0
    assert sum(r["completed_trip_count"] for r in repository.read_minute_counts(REPLAY)) == 0
    result = run(repository, [pick("t", ["a", "b"], "08:10")], 1)
    assert result.trips_completed == 1
    rows = minutes(repository)
    assert five(rows[(230, "08:21")]) == (0, 0, 1, 1, 0)  # lượt trả cuối của thành viên; "z" không tính
    assert sum(r["completed_trip_count"] for r in rows.values()) == 1
    assert four(windows(repository)[(230, "08:15")]) == (0, 3, 1, 0)


# ---------------------------------------------------------------------------
# 6. Ví dụ contracts và hai writer trên cùng bảng 15 phút
# ---------------------------------------------------------------------------
def stream1(repository, count, batch_id):
    """Writer request của Stream 1 ghi ô (161, 08:30), mốc theo offset New York."""
    cell = {
        "replay_id": REPLAY, "scope_id": SCOPE, "zone_id": 161,
        "window_start": iso("08:30"), "window_end": iso("08:45"), "request_count": count,
    }
    return DA.process_request_batch(
        [cell], batch_id, repository, AP.InMemoryAlertPublisher(), DA.AlertConfig(writer_generation=7)
    )


@pytest.mark.parametrize("lifecycle_first", [False, True])
def test_contracts_example_keeps_request_writer_columns(lifecycle_first):
    rows = [ride(r, f"08:3{i}") for i, r in enumerate("abcde")]
    rows += [pick("ab", ["a", "b"], "08:36")] + [pick(r, [r], "08:37") for r in "cde"]
    rows += [drop("ab", "a", "08:40", zone=161), drop("ab", "b", "08:41", zone=161)]
    rows += [drop(r, r, "08:42", zone=161) for r in "cde"]
    repository = TV.InMemoryTrafficRepository()
    if lifecycle_first:
        run(repository, rows, 0)
        assert repository.read_request_windows(SCOPE, [(161, at("08:30"))]) == {}  # Stream 1 chưa ghi
        stream1(repository, 5, 0)
    else:
        stream1(repository, 5, 0)
        run(repository, rows, 0)
    [row] = repository.written_windows()  # mốc UTC và mốc New York vào cùng một dòng
    assert (row["request_count"], *four(row)) == (5, 4, 5, 4, 1)
    assert (row["request_update_version"], row["lifecycle_update_version"]) == (7 * 10**9, 10**9)
    assert row["all_days_baseline_value"] is None and row["coverage"] is None  # cột của Stream 1
    assert (row["lifecycle_is_final"], row["is_final"]) == (False, False)
    per_minute = repository.read_minute_counts(REPLAY)
    assert tuple(sum(r[c] for r in per_minute) for c in TV.MINUTE_COUNTS) == (5, 4, 5, 4, 1)

    # Cả hai writer ghi tiếp, mỗi bên chỉ đổi cột của mình. Lifecycle chốt cửa sổ, dòng vẫn chưa final.
    stream1(repository, 6, 1)
    run(repository, [ride("later", "10:00")], 1)
    row = windows(repository)[(161, "08:30")]
    assert (row["request_count"], *four(row)) == (6, 4, 5, 4, 1)
    assert (row["lifecycle_coverage"], row["lifecycle_is_final"], row["is_final"]) == ("confirmed", True, False)


# ---------------------------------------------------------------------------
# 7. Chốt bucket và sự kiện muộn
# ---------------------------------------------------------------------------
def test_closing_buckets_writes_zero_rows_and_drops_late_events():
    repository = TV.InMemoryTrafficRepository()
    kwargs = {"delay": 10, "zones": (161, 999)}
    # Watermark 07:53: chưa phút nào chốt.
    run(repository, [ride("a", "08:00:30"), pick("p", ["a"], "08:03")], 0, **kwargs)
    assert not any(r["is_final"] for r in repository.read_minute_counts(REPLAY))
    # Watermark 08:10: chốt mười phút 08:00–08:09; cửa sổ 08:00 còn mở.
    run(repository, [ride("b", "08:20")], 1, **kwargs)
    rows = minutes(repository)
    assert {k[1] for k, r in rows.items() if r["is_final"]} == {f"08:{m:02d}" for m in range(10)}
    assert five(rows[(161, "08:00")]) == (1, 0, 0, 0, 0)
    assert (rows[(161, "08:00")]["coverage"], rows[(161, "08:00")]["is_final"]) == ("confirmed", True)
    assert five(rows[(999, "08:05")]) == (0, 0, 0, 0, 0) and five(rows[(161, "08:05")]) == (0, 0, 0, 0, 0)
    assert (rows[(161, "08:20")]["coverage"], rows[(161, "08:20")]["is_final"]) == ("provisional", False)
    assert len(rows) == 2 * 10 + 1
    out = windows(repository)
    assert (999, "08:00") not in out and out[(161, "08:00")]["lifecycle_is_final"] is False

    # 08:05 rơi vào phút đã chốt: bỏ (dù cửa sổ 08:00 còn mở). 08:12 còn mở. "a" gửi lại là trùng.
    snapshot = minutes(repository)[(161, "08:05")]
    result = run(
        repository,
        [ride("late", "08:05"), pick("late", ["q"], "08:09:59"), ride("ok", "08:12"), ride("a", "08:00:30")],
        2, **kwargs,
    )
    assert (result.stored, result.duplicates, result.late_dropped) == (1, 1, 2)
    assert result.late_dropped_by_type == {"ride_requested": 1, "pickup_completed": 1}
    assert minutes(repository)[(161, "08:05")] == snapshot
    assert five(minutes(repository)[(161, "08:12")]) == (1, 0, 0, 0, 0)

    # Watermark 08:30: chốt cửa sổ 08:00 và 08:15, thêm dòng 0 cho vùng 999.
    run(repository, [ride("c", "08:40")], 3, **kwargs)
    rows, out = minutes(repository), windows(repository)
    zero = [r for k, r in rows.items() if k[0] == 999]
    assert len(zero) == 30 and all(r["is_final"] and five(r) == (0,) * 5 for r in zero)
    assert rows[(161, "08:12")]["is_final"] and not rows[(161, "08:40")]["is_final"]
    for key, counts in (((161, "08:00"), (1, 0, 0, 0)), ((999, "08:00"), (0, 0, 0, 0)),
                        ((161, "08:15"), (0, 0, 0, 0)), ((999, "08:15"), (0, 0, 0, 0))):
        row = out[key]
        assert (four(row), row["lifecycle_coverage"], row["lifecycle_is_final"]) == (counts, "confirmed", True), key
    assert (999, "08:30") not in out and not out[(161, "08:30")]["lifecycle_is_final"]

    # Dữ liệu bất thường: lượt trả (đã lưu lúc phút còn mở) sớm hơn pickup đến sau. Không sửa phút đã chốt.
    odd = TV.InMemoryTrafficRepository()
    run(odd, [drop("z", "r", "08:01")], 0, delay=10)
    run(odd, [ride("s", "08:40")], 1, delay=10)
    result = run(odd, [pick("z", ["r"], "08:35")], 2, delay=10)
    assert (result.trips_completed, result.completions_in_closed_bucket) == (0, 1)
    assert five(minutes(odd)[(230, "08:01")]) == (0, 0, 1, 0, 0)


def test_without_watermark_nothing_closes():
    repository = TV.InMemoryTrafficRepository()
    run(repository, [ride("a", "08:00")], 0, delay=None, zones=(999,))
    result = run(repository, [ride("b", "12:00"), ride("c", "07:00")], 1, delay=None, zones=(999,))
    assert (result.late_dropped, result.watermarks) == (0, {})
    assert [(r["zone_id"], r["is_final"]) for r in repository.read_minute_counts(REPLAY)] == [(161, False)] * 3


# ---------------------------------------------------------------------------
# 8. View 60 phút
# ---------------------------------------------------------------------------
def test_serving_view_covers_exactly_sixty_minutes():
    repository = TV.InMemoryTrafficRepository()
    # 08:00 có 5 trip; mỗi phút 08:01 … 09:00 có 1 trip: 61 phút. Delay 0 → watermark 09:00:30.
    rows = [pick(f"first{i}", ["x"], f"08:00:3{i}") for i in range(5)]
    rows += [pick(f"m{m}", ["x"], f"{8 + m // 60:02d}:{m % 60:02d}:30") for m in range(1, 61)]
    run(repository, rows, 0, delay=0, zones=(161, 999))
    stored = repository.read_minute_counts(REPLAY)
    assert len([r for r in stored if r["zone_id"] == 161]) == 61

    def view(clock, zones=(161, 999, 500)):
        result = TV.serving_view(repository.read_minute_counts(REPLAY), at(clock), zones=zones)
        return {r["zone_id"]: (r["pickup_trip_count_60m"], r["final_minutes"], r["coverage"],
                               r["provisional_current_minute"]) for r in result}

    # Lúc 09:00: [08:00, 09:00) = 5 + 59 = 64, đủ 60 phút chốt; phút 09:00 tạm tính 1.
    assert view("09:00") == {161: (64, 60, "complete", 1), 999: (0, 60, "complete", None),
                             500: (None, 0, "partial", None)}
    # Lúc 09:01: [08:01, 09:01) = 60; phút 09:00 chưa chốt → partial.
    assert view("09:01")[161] == (60, 59, "partial", None)
    assert view("09:01")[999] == (0, 59, "partial", None)
    run(repository, [pick("next", ["x"], "09:01:10")], 1, delay=0, zones=(161, 999))
    assert view("09:01")[161] == (60, 60, "complete", 1)
    assert view("09:01", zones=None) == {161: (60, 60, "complete", 1), 999: (0, 60, "complete", None)}
    [first] = TV.serving_view(repository.read_minute_counts(REPLAY), at("09:01"), zones=None)[:1]
    assert (first["window_start"], first["as_of"]) == (at("08:01"), at("09:01"))
    # View không xóa gì: kho còn đủ 62 phút của vùng 161.
    assert len([r for r in repository.read_minute_counts(REPLAY) if r["zone_id"] == 161]) == 62

    with pytest.raises(ValueError, match="mốc phút"):
        TV.serving_view([], at("09:01:30"))
    with pytest.raises(ValueError, match="Hai bản ghi"):
        TV.serving_view(stored + stored[:1], at("09:01"))
    with pytest.raises(ValueError, match="nhiều phiên"):
        TV.serving_view(stored + [{**stored[0], "replay_id": "other"}], at("09:01"))


# ---------------------------------------------------------------------------
# Cấu hình và đầu vào
# ---------------------------------------------------------------------------
def test_delay_config_and_row_checks():
    assert TV.parse_delay("1 hour") == timedelta(hours=1)
    assert TV.parse_delay("1 hour 30 Minutes") == timedelta(minutes=90)
    assert TV.parse_delay("0 seconds") == timedelta(0)
    for text in ("", "1", "hour", "1 week", "1 hour x"):
        with pytest.raises(ValueError, match="watermark"):
            TV.parse_delay(text)
    with pytest.raises(ValueError, match="watermark_delay"):
        TV.LifecycleConfig(1, timedelta(seconds=-1))
    with pytest.raises(ValueError, match="zones"):
        TV.LifecycleConfig(1, zones=(0,))
    repository = TV.InMemoryTrafficRepository()
    bad = (
        {**ride("a", "08:00"), "event_time": "2025-03-31T08:00:00"},
        {**ride("a", "08:00"), "zone_id": None},
        {**ride("a", "08:00"), "request_id": None},
    )
    for row in bad:
        with pytest.raises(ValueError):
            run(repository, [ride("good", "08:00"), row], 0)
    assert repository.read_minute_counts(REPLAY) == []  # kiểm cả lô trước khi lưu
    empty = run(repository, [], 0)
    assert (empty.received, empty.minute_rows, empty.window_rows) == (0, 0, 0)


# ---------------------------------------------------------------------------
# 9. Stream thật
# ---------------------------------------------------------------------------
def local(clock):
    return AF.local(clock)


STREAM_FILES = [
    [AF.ride("a", local("08:01")), AF.ride("b", local("08:02")), AF.ride("a", local("08:01"))],  # "a" gửi lại
    [AF.pickup("t1", ["a", "b"], local("08:05"))],
    [AF.dropoff("t1", "a", local("08:10"))],
    [AF.dropoff("t1", "b", local("08:20"), zone=42), {"schema_version": 2, "replay_id": REPLAY}],  # thêm 1 dòng lỗi
    [AF.ride("c", local("09:45"))],  # watermark của phiên → 08:45
]


def write_files(directory, batches):
    directory.mkdir(parents=True, exist_ok=True)
    for index, events in enumerate(batches):
        path = directory / f"batch-{index}.jsonl"
        path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
        os.utime(path, (1_700_000_000 + index, 1_700_000_000 + index))


def check_stream_result(repository):
    out = windows(repository)
    assert four(out[(161, "08:00")]) == (1, 0, 0, 1)
    assert four(out[(230, "08:00")]) == (0, 1, 0, 0)
    assert four(out[(42, "08:15")]) == (0, 1, 1, 0)
    assert all(out[k]["lifecycle_is_final"] for k in ((161, "08:00"), (230, "08:00"), (42, "08:15")))
    assert not out[(161, "09:45")]["lifecycle_is_final"]
    rows = minutes(repository)
    assert five(rows[(161, "08:01")]) == (1, 0, 0, 0, 0) and five(rows[(161, "08:02")]) == (1, 0, 0, 0, 0)
    assert five(rows[(161, "08:05")]) == (0, 1, 0, 0, 1)
    assert five(rows[(42, "08:20")]) == (0, 0, 1, 1, 0)
    # Vùng 999: dòng 0 cho các phút 08:01 … 08:44 và ba cửa sổ đã chốt.
    assert len([k for k in rows if k[0] == 999]) == 44
    # Chỉ xét dòng writer vòng đời đã ghi (khi chạy cả alerts, writer request có mốc chốt riêng).
    assert sorted(k[1] for k, r in out.items() if k[0] == 999 and "lifecycle_is_final" in r) == [
        "08:00", "08:15", "08:30",
    ]


def test_stream_from_files(spark, tmp_path):
    write_files(tmp_path / "events", STREAM_FILES)
    repository = TV.InMemoryTrafficRepository()
    checkpoint = str(tmp_path / "ckpt")
    config = TV.LifecycleConfig(
        WV.load_writer_generation(spark, checkpoint, clock=lambda: 1000), timedelta(hours=1), (999,)
    )
    results = []

    def sink(rows, batch_id):
        results.append(TV.process_lifecycle_batch(rows, batch_id, repository, config))

    events = TV.build_lifecycle_events(R.read_jsonl_events(spark, str(tmp_path / "events")), REPLAY)
    assert tuple(events.columns) == TV.LIFECYCLE_COLUMNS
    query = TV.start_lifecycle_counts(events, sink, checkpoint, available_now=True)
    summaries = R.wait_and_log(query, poll_seconds=1)

    check_stream_result(repository)
    busy = [r for r in results if r.received]
    assert [(r.received, r.stored, r.trips_completed) for r in busy] == [
        (2, 2, 0), (1, 1, 0), (1, 1, 0), (1, 1, 1), (1, 1, 0),
    ]
    assert all(r.update_version // 10**9 == 1000 for r in results)
    assert R.total_quality(summaries)["duplicates_dropped"] == 1


@pytest.fixture
def script(monkeypatch):
    """Module run_stream, với ``spark.stop`` bị vô hiệu để không dừng phiên của test."""
    spec = importlib.util.spec_from_file_location("run_stream_script", ROOT / "scripts" / "run_stream.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(SparkSession, "stop", lambda self: None)
    return module


def test_script_runs_both_queries_on_one_repository(spark, script, tmp_path, monkeypatch):
    assert script.selected_queries(script.parse_args(["--replay-id", "x"]).queries) == ["alerts"]  # mặc định
    with pytest.raises(SystemExit):
        script.selected_queries("alerts,unknown")
    created = []

    class Recording(TV.InMemoryTrafficRepository):
        def __init__(self):
            super().__init__()
            created.append(self)

    monkeypatch.setattr(TV, "InMemoryTrafficRepository", Recording)
    write_files(tmp_path / "events", STREAM_FILES)
    root, report = tmp_path / "ckpt", tmp_path / "report.json"
    code = script.main([
        "--replay-id", REPLAY, "--source", "files", "--input-dir", str(tmp_path / "events"),
        "--checkpoint-root", str(root), "--queries", "lifecycle,alerts", "--zones", "999", "--available-now",
        "--report", str(report), "--conf", "spark.sql.shuffle.partitions=2",
    ])
    assert code == 0
    [repository] = created
    check_stream_result(repository)
    out = windows(repository)  # Stream 1 ghi request_count vào cùng dòng
    assert (out[(161, "08:00")]["request_count"], *four(out[(161, "08:00")])) == (2, 1, 0, 0, 1)
    # Writer request chốt theo window_end lớn nhất (10:00 − 1 giờ = 09:00), vòng đời theo sự kiện (08:45).
    assert out[(161, "08:00")]["is_final"] and out[(999, "08:30")]["is_final"]
    assert (out[(999, "08:45")]["request_is_final"], out[(999, "08:45")]["is_final"]) == (True, False)
    assert not out[(230, "08:00")]["is_final"]  # vùng ngoài --zones, không có request: writer request không ghi
    assert (root / REPLAY / WV.GENERATION_FILE).exists()
    assert (root / "_lifecycle" / REPLAY / WV.GENERATION_FILE).exists()
    summary = json.loads(report.read_text(encoding="utf-8"))
    assert set(summary["queries"]) == {"alerts", "lifecycle"}
    assert summary["queries"]["lifecycle"]["duplicates_dropped"] == 1
