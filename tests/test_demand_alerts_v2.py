# 2.3 | Mạnh | Kiểm tra Stream 1: cảnh báo baseline.
#
# Dữ liệu dựng ngay trong test, đáp án tính tay ghi trong comment.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_demand_alerts_v2.py
from __future__ import annotations

import json
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch.staging import InMemoryStagingRepository  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import alert_publisher as AP  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import request_repository as RR  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import writer_version as WV  # noqa: E402

REPLAY = "demo-01"
SCOPE = "replay-demo-01"
ZONE = 161
W0800 = "2025-03-31T08:00:00-04:00"  # thứ Hai, slot 32
W0815 = "2025-03-31T08:15:00-04:00"  # slot 33
ALL = HB.ALL_DAYS
SAME = HB.SAME_WEEKDAY


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-demand-alerts",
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


def window_end(start):
    return (at(start) + timedelta(minutes=15)).isoformat()


def cell(count, zone=ZONE, start=W0800, scope=SCOPE):
    """Một ô của micro-batch, đúng định dạng ``to_output_rows``."""
    return {
        "replay_id": REPLAY, "scope_id": scope, "zone_id": zone,
        "window_start": start, "window_end": window_end(start), "request_count": count,
    }


def baseline_rows(start=W0800, all_days=20.0, same_weekday=25.0, version="v1", zone=ZONE, scope=SCOPE):
    """Hai dòng theo cột của Batch 1 cho cửa sổ ``start``."""
    when = at(start)
    slot = when.hour * 4 + when.minute // 15
    common = {"scope_id": scope, "batch_version": version, "zone_id": zone, "slot_15m": slot,
              "applies_on": when.date(), "reference_windows": 4}
    return [
        dict(common, baseline_type=ALL, weekday_key=0, baseline_value=all_days),
        dict(common, baseline_type=SAME, weekday_key=when.isoweekday(), baseline_value=same_weekday,
             reference_windows=3),
    ]


def repo_with(*row_groups):
    repository = RR.InMemoryStreamRepository()
    for rows in row_groups:
        repository.load_baselines(rows)
    return repository


def run(repository, publisher, rows, batch_id, **config):
    config.setdefault("writer_generation", 0)  # update_version = batch_id, trừ khi ca test đặt thế hệ.
    return DA.process_request_batch(rows, batch_id, repository, publisher, DA.AlertConfig(**config))


def types(alert):
    return [c["baseline_type"] for c in alert["conditions"]]


def stored(repository, zone=ZONE, start=W0800, scope=SCOPE):
    return repository.read_request_windows(scope, [(zone, at(start))]).get((zone, at(start)))


# ---------------------------------------------------------------------------
# 1–2. Vượt ngưỡng
# ---------------------------------------------------------------------------
def test_two_thresholds_in_separate_batches(spark):
    repository, publisher = repo_with(baseline_rows()), AP.InMemoryAlertPublisher()
    # 19: 0 <= 20 < 19 sai, chưa báo.
    assert run(repository, publisher, [cell(19)], 0).alerts == []
    # 21: 19 <= 20 < 21 → all_days; 25 < 21 sai.
    first = run(repository, publisher, [cell(21)], 1).alerts
    assert [types(a) for a in first] == [[ALL]]
    assert (first[0]["previous_count"], first[0]["request_count"]) == (19, 21)
    # 26: 21 <= 25 < 26 → same_weekday; all_days: 21 <= 20 sai.
    second = run(repository, publisher, [cell(26)], 2).alerts
    assert [types(a) for a in second] == [[SAME]]
    assert len(publisher.published) == 2 and publisher.calls == 2
    row = stored(repository)
    assert (row["request_count"], row["request_update_version"], row["coverage"]) == (26, 2, None)


def test_both_thresholds_in_one_batch_make_one_message(spark):
    repository, publisher = repo_with(baseline_rows()), AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(19)], 0)
    run(repository, publisher, [cell(26)], 1)
    assert len(publisher.published) == 1
    alert = publisher.published[0]
    assert types(alert) == [ALL, SAME]
    assert (alert["schema_version"], alert["alert_type"]) == (1, "baseline_crossing")
    assert (alert["replay_id"], alert["scope_id"], alert["zone_id"]) == (REPLAY, SCOPE, ZONE)
    assert (alert["window_start"], alert["window_end"]) == (W0800, "2025-03-31T08:15:00-04:00")
    assert (alert["previous_count"], alert["request_count"]) == (19, 26)
    assert alert["trend"] == {"status": "unavailable", "reason": "no_published_trend"}
    assert at(alert["evaluated_at"]).utcoffset() == timedelta(0)
    ids = [c["alert_id"] for c in alert["conditions"]]
    assert alert["message_id"] == DA.message_id(list(reversed(ids))) and len(set(ids)) == 2
    first, second = alert["conditions"]
    assert (first["baseline_value"], first["reference_windows"], first["publication_version"]) == (20.0, 4, "v1")
    assert (second["baseline_value"], second["reference_windows"], second["publication_version"]) == (25.0, 3, "v1")
    assert AP.alert_key(alert) == "demo-01/161"


@pytest.mark.parametrize("count, fired", [(20, 0), (21, 1)])
def test_count_equal_to_baseline_does_not_fire(spark, count, fired):
    repository = repo_with(baseline_rows(all_days=20.0, same_weekday=None))
    assert len(run(repository, AP.InMemoryAlertPublisher(), [cell(count)], 0).alerts) == fired


def test_fractional_baseline(spark):
    repository, publisher = repo_with(baseline_rows(all_days=2.5, same_weekday=None)), AP.InMemoryAlertPublisher()
    assert run(repository, publisher, [cell(2)], 0).alerts == []  # 0 <= 2.5 < 2 sai
    assert len(run(repository, publisher, [cell(3)], 1).alerts) == 1  # 2 <= 2.5 < 3
    assert run(repository, publisher, [cell(4)], 2).alerts == []  # 3 <= 2.5 sai


# ---------------------------------------------------------------------------
# 3. Baseline 0 và NULL
# ---------------------------------------------------------------------------
def test_zero_baseline_fires_on_first_request_only(spark):
    repository, publisher = repo_with(baseline_rows(all_days=0.0, same_weekday=None)), AP.InMemoryAlertPublisher()
    first = run(repository, publisher, [cell(1)], 0).alerts  # 0 <= 0 < 1
    assert [types(a) for a in first] == [[ALL]] and first[0]["previous_count"] == 0
    assert run(repository, publisher, [cell(2)], 1).alerts == []  # 1 <= 0 sai


def test_one_null_type_still_checks_the_other(spark):
    repository = repo_with(baseline_rows(all_days=None, same_weekday=3.0))
    result = run(repository, AP.InMemoryAlertPublisher(), [cell(4)], 0)
    assert [types(a) for a in result.alerts] == [[SAME]]
    assert result.new_windows_without_baseline == 0


@pytest.mark.parametrize("baselines", [baseline_rows(all_days=None, same_weekday=None), []])
def test_no_baseline_writes_total_without_alert(spark, baselines):
    repository, publisher = repo_with(baselines), AP.InMemoryAlertPublisher()
    result = run(repository, publisher, [cell(50)], 0)
    assert (result.alerts, result.upserted, result.new_windows_without_baseline) == ([], 1, 1)
    assert publisher.calls == 0  # không có cảnh báo thì không gọi publisher
    row = stored(repository)
    assert row["request_count"] == 50
    assert row["all_days_baseline_value"] is None and row["same_weekday_baseline_value"] is None


def test_many_cells_one_publish_and_one_baseline_read(spark):
    zones = [161, 230, 237]
    repository = repo_with(*[baseline_rows(zone=z, all_days=1.0, same_weekday=None) for z in zones])
    calls = []
    original = repository.read_baseline_pair
    repository.read_baseline_pair = lambda scope, keys: calls.append(list(keys)) or original(scope, keys)
    publisher = AP.InMemoryAlertPublisher()
    result = run(repository, publisher, [cell(2, zone=z) for z in zones], 0)
    assert len(result.alerts) == 3 and publisher.calls == 1
    assert [len(keys) for keys in calls] == [3]  # đọc theo lô, một lần
    run(repository, publisher, [cell(3, zone=z) for z in zones], 1)
    assert len(calls) == 1  # ô đã có: không đọc lại baseline


def test_baseline_scope_override(spark):
    history = baseline_rows(all_days=1.0, same_weekday=None, scope="history-q1")
    publisher = AP.InMemoryAlertPublisher()
    # Mặc định tìm theo scope của sự kiện: không có baseline.
    assert run(repo_with(history), publisher, [cell(5)], 0).alerts == []
    repository = repo_with(history)
    result = run(repository, publisher, [cell(5)], 0, baseline_scope_id="history-q1")
    assert len(result.alerts) == 1 and result.alerts[0]["scope_id"] == SCOPE
    assert stored(repository)["request_count"] == 5  # tổng vẫn ghi theo scope của sự kiện


def test_published_trend_is_attached_with_window_end(spark):
    seen = []

    class TrendRepository(RR.InMemoryStreamRepository):
        def read_latest_trend(self, scope_id, zone_id, as_of):
            seen.append((scope_id, zone_id, as_of))
            return {"batch_version": "g1", "series_end": utc, "gradients": [1.0, 2.0]}

    utc = datetime(2025, 3, 31, 12, 0, tzinfo=timezone.utc)
    repository = TrendRepository()
    repository.load_baselines(baseline_rows(all_days=0.0, same_weekday=None))
    publisher = AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(1)], 0)
    assert seen == [(SCOPE, ZONE, at("2025-03-31T08:15:00-04:00"))]
    assert publisher.published[0]["trend"] == {
        "status": "available", "batch_version": "g1", "series_end": "2025-03-31T12:00:00+00:00",
        "gradients": [1.0, 2.0],
    }


# ---------------------------------------------------------------------------
# 4–5. Kafka lỗi và chạy lại
# ---------------------------------------------------------------------------
def test_kafka_failure_leaves_repository_untouched_then_retry_same_ids(spark):
    repository = repo_with(baseline_rows())
    run(repository, AP.InMemoryAlertPublisher(), [cell(19)], 0)
    before = repository.written_windows()
    publisher = AP.InMemoryAlertPublisher(failures=1)
    rows = [cell(26), cell(3, zone=230)]  # 230 là cửa sổ mới, không có cảnh báo
    with pytest.raises(ConnectionError):
        run(repository, publisher, rows, 1)
    assert publisher.published == []
    # Ô đã có giữ nguyên tổng 19; ô mới chỉ có dòng ghi trước với tổng 0 (chưa ghi số 3).
    assert stored(repository) == before[0]
    assert (stored(repository, zone=230)["request_count"], stored(repository, zone=230)["request_update_version"]) == (0, 1)
    assert len(repository.written_windows()) == 2

    run(repository, publisher, rows, 1)  # Spark chạy lại lô cùng batch_id
    failed, sent = publisher.attempted
    assert publisher.published == [sent]
    assert sent["message_id"] == failed["message_id"]
    assert [c["alert_id"] for c in sent["conditions"]] == [c["alert_id"] for c in failed["conditions"]]
    assert (sent["previous_count"], sent["request_count"]) == (19, 26)
    assert [(r["zone_id"], r["request_count"]) for r in repository.written_windows()] == [(161, 26), (230, 3)]


def test_rerun_after_write_does_not_alert_again(spark):
    repository, publisher = repo_with(baseline_rows()), AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(26)], 5)
    before = repository.written_windows()
    again = run(repository, publisher, [cell(26)], 5)  # prev = 26 đã vượt cả hai
    assert again.alerts == [] and publisher.calls == 1
    assert repository.written_windows() == before


# ---------------------------------------------------------------------------
# 6. Snapshot không đổi giữa khung
# ---------------------------------------------------------------------------
def test_snapshot_is_kept_for_open_window_and_new_window_uses_new_version(spark):
    repository, publisher = repo_with(baseline_rows(W0800), baseline_rows(W0815)), AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(5)], 0)  # snapshot v1: 20 / 25
    repository.load_baselines(
        baseline_rows(W0800, all_days=1.0, same_weekday=1.0, version="v2")
        + baseline_rows(W0815, all_days=1.0, same_weekday=1.0, version="v2")
    )
    # Cùng cửa sổ: vẫn 20/25 nên 5 → 10 không báo.
    assert run(repository, publisher, [cell(10)], 1).alerts == []
    row = stored(repository)
    assert (row["all_days_baseline_value"], row["all_days_batch_version"]) == (20.0, "v1")
    # Cửa sổ mới: lấy v2 (1/1) nên báo.
    alerts = run(repository, publisher, [cell(10, start=W0815)], 2).alerts
    assert [types(a) for a in alerts] == [[ALL, SAME]]
    assert {c["publication_version"] for c in alerts[0]["conditions"]} == {"v2"}
    assert stored(repository, start=W0815)["same_weekday_batch_version"] == "v2"


def test_snapshot_without_baseline_stays_empty_after_publication(spark):
    repository, publisher = repo_with([]), AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(1)], 0)  # mở cửa sổ khi chưa có baseline
    repository.load_baselines(baseline_rows(all_days=1.0, same_weekday=1.0))
    assert run(repository, publisher, [cell(9)], 1).alerts == []


@pytest.mark.parametrize("order", [("v9", "v10"), ("v10", "v9")])
def test_largest_batch_version_wins(spark, order):
    values = {"v9": 9.0, "v10": 10.0}
    repository = repo_with(*[baseline_rows(all_days=values[v], version=v) for v in order])
    pair = repository.read_baseline_pair(SCOPE, [(ZONE, at(W0800))])[(ZONE, at(W0800))]
    assert (pair["all_days_batch_version"], pair["all_days_baseline_value"]) == ("v10", 10.0)


# ---------------------------------------------------------------------------
# 7. update_version và cột của writer request
# ---------------------------------------------------------------------------
def write_row(count):
    return {
        "zone_id": ZONE, "window_start": at(W0800), "window_end": at(window_end(W0800)),
        "request_count": count, "coverage": None, **RR.empty_snapshot(),
    }


def test_update_version_rules(spark):
    repository = RR.InMemoryStreamRepository()
    for version, count, expected in [(5, 10, (10, 5)), (4, 99, (10, 5)), (5, 11, (11, 5)), (6, 12, (12, 6))]:
        repository.upsert_stream_request_total(SCOPE, [write_row(count)], update_version=version)
        row = stored(repository)
        assert (row["request_count"], row["request_update_version"]) == expected, (version, count)


def test_request_writer_does_not_touch_lifecycle_columns(spark):
    repository = repo_with(baseline_rows(all_days=0.0, same_weekday=None))
    # Dòng do writer vòng đời (Stream 2) tạo trước, chưa có phần request.
    repository._windows[(SCOPE, ZONE, at(W0800))] = {"zone_id": ZONE, "window_start": at(W0800), "pickup_trip_count": 7}
    assert stored(repository) is None  # vẫn là cửa sổ mới với writer request
    publisher = AP.InMemoryAlertPublisher()
    assert len(run(repository, publisher, [cell(1)], 0).alerts) == 1
    row = stored(repository)
    assert row["pickup_trip_count"] == 7 and row["request_count"] == 1
    assert row["all_days_baseline_value"] == 0.0 and "is_final" not in row
    with pytest.raises(ValueError, match="Writer request"):
        repository.upsert_stream_request_total(SCOPE, [dict(write_row(2), pickup_trip_count=0)], update_version=9)


# ---------------------------------------------------------------------------
# 7b. Thế hệ writer và update_version
# ---------------------------------------------------------------------------
def test_writer_generation_is_created_once_and_read_back(spark, tmp_path):
    checkpoint = tmp_path / "ckpt" / "demo-01"  # chưa tồn tại
    assert WV.load_writer_generation(spark, str(checkpoint), clock=lambda: 1000.9) == 1000
    file = checkpoint / WV.GENERATION_FILE
    assert file.read_text() == "1000"
    # Khởi động lại sau đó: đọc đúng giá trị cũ, không tạo lại.
    assert WV.load_writer_generation(spark, str(checkpoint), clock=lambda: 2000) == 1000
    assert file.read_text() == "1000"


def test_existing_generation_file_is_never_overwritten(spark, tmp_path):
    file = tmp_path / WV.GENERATION_FILE
    file.write_text("123\n")
    assert WV.load_writer_generation(spark, str(tmp_path), clock=lambda: 999999) == 123
    jvm_path = spark._jvm.org.apache.hadoop.fs.Path(str(file))
    fs = jvm_path.getFileSystem(spark._jsc.hadoopConfiguration())
    WV._create_new(fs, jvm_path, "456")  # tạo đè bị từ chối, coi như tiến trình khác đã tạo
    assert file.read_text() == "123\n"


@pytest.mark.parametrize("content", ["", "abc", "-5", "0"])
def test_broken_generation_file_is_an_error(spark, tmp_path, content):
    (tmp_path / WV.GENERATION_FILE).write_text(content)
    with pytest.raises(ValueError, match="thế hệ writer"):
        WV.load_writer_generation(spark, str(tmp_path))
    assert (tmp_path / WV.GENERATION_FILE).read_text() == content


def test_update_version_formula():
    assert WV.update_version(1000, 7) == 1_000_000_000_007
    assert WV.update_version(1000, 7) == WV.update_version(1000, 7)  # retry cùng lô
    assert WV.update_version(1001, 0) > WV.update_version(1000, 999_999_999)
    assert WV.update_version(2_000_000_000, 999_999_999) < 2**63
    for generation, batch_id in ((-1, 0), (1, -1), (1, 1_000_000_000)):
        with pytest.raises(ValueError):
            WV.update_version(generation, batch_id)


def test_new_checkpoint_overwrites_old_versions_and_retry_keeps_version(spark):
    repository, publisher = repo_with([]), AP.InMemoryAlertPublisher()
    run(repository, publisher, [cell(50)], 987_654, writer_generation=1000)
    assert stored(repository)["request_update_version"] == 1000 * 10**9 + 987_654
    # Checkpoint mới: batch_id quay về 0 nhưng thế hệ lớn hơn nên kho nhận.
    run(repository, publisher, [cell(3)], 0, writer_generation=1001)
    row = stored(repository)
    assert (row["request_count"], row["request_update_version"]) == (3, 1001 * 10**9)
    run(repository, publisher, [cell(3)], 0, writer_generation=1001)  # retry cùng lô
    assert stored(repository) == row
    # Writer của checkpoint cũ còn sót lại thì bị bỏ.
    run(repository, publisher, [cell(99)], 987_655, writer_generation=1000)
    assert stored(repository) == row


def test_stream_with_fresh_checkpoint_writes_over_old_state(spark, tmp_path):
    write_files(tmp_path / "events", STREAM_BATCHES)
    repository, publisher = repo_with(STREAM_BASELINES), AP.InMemoryAlertPublisher()
    run_stream(spark, tmp_path / "events", tmp_path / "ckpt-1", repository, publisher, clock=lambda: 1000)
    assert {r["request_update_version"] // 10**9 for r in repository.written_windows()} == {1000}
    # Xóa checkpoint (ở đây: thư mục mới) rồi đọc lại từ đầu, cùng kho.
    run_stream(spark, tmp_path / "events", tmp_path / "ckpt-2", repository, publisher, clock=lambda: 2000)
    assert [(r["request_count"], r["request_update_version"] // 10**9) for r in repository.written_windows()] == [
        (5, 2000), (1, 2000),
    ]


# ---------------------------------------------------------------------------
# 7c. Ghi trước cửa sổ mới trước khi phát cảnh báo
# ---------------------------------------------------------------------------
class RecordingRepository(RR.InMemoryStreamRepository):
    """Ghi lại thứ tự gọi; ``fail_on`` là số thứ tự lần upsert sẽ ném lỗi (giả lập sập)."""

    def __init__(self, events, fail_on=()):
        super().__init__()
        self.events, self.fail_on, self.upserts = events, set(fail_on), 0

    def upsert_stream_request_total(self, scope_id, rows, update_version):
        self.upserts += 1
        if self.upserts in self.fail_on:
            raise RuntimeError("Sập khi ghi kho (giả lập)")
        self.events.append(("upsert", [(r["zone_id"], r["request_count"]) for r in rows], update_version))
        super().upsert_stream_request_total(scope_id, rows, update_version)


class RecordingPublisher(AP.InMemoryAlertPublisher):
    def __init__(self, events, failures=0):
        super().__init__(failures)
        self.events = events

    def publish(self, alerts):
        super().publish(alerts)
        self.events.append(("publish", [a["zone_id"] for a in alerts]))


def recording(*baseline_groups, fail_on=(), failures=0):
    events = []
    repository = RecordingRepository(events, fail_on)
    for rows in baseline_groups:
        repository.load_baselines(rows)
    return events, repository, RecordingPublisher(events, failures)


def two_zones(all_days=1.0, version="v1"):
    return [r for z in (161, 230) for r in baseline_rows(zone=z, all_days=all_days, same_weekday=None, version=version)]


def test_new_windows_are_written_before_publish(spark):
    events, repository, publisher = recording(two_zones())
    # 161 vượt (0 <= 1 < 2), 230 chưa vượt: cả hai là cửa sổ mới nên cùng được ghi trước với tổng 0.
    result = run(repository, publisher, [cell(2), cell(1, zone=230)], 4, writer_generation=1)
    version = 10**9 + 4
    assert events == [
        ("upsert", [(161, 0), (230, 0)], version),
        ("publish", [161]),
        ("upsert", [(161, 2), (230, 1)], version),
    ]
    assert (result.prewritten, result.upserted) == (2, 2)
    assert stored(repository)["request_count"] == 2


def test_single_upsert_when_no_alert_or_no_new_window(spark):
    events, repository, publisher = recording(two_zones())
    assert run(repository, publisher, [cell(1)], 0).prewritten == 0  # cửa sổ mới, không cảnh báo
    assert [e[0] for e in events] == ["upsert"]
    events.clear()
    assert run(repository, publisher, [cell(2)], 1).prewritten == 0  # có cảnh báo, không cửa sổ mới
    assert [e[0] for e in events] == ["publish", "upsert"]


def test_prewrite_failure_sends_nothing(spark):
    events, repository, publisher = recording(two_zones(), fail_on={1})
    with pytest.raises(RuntimeError, match="Sập"):
        run(repository, publisher, [cell(2)], 0)
    assert publisher.calls == 0 and repository.written_windows() == []


@pytest.mark.parametrize("crash", ["after_ack", "kafka"])
def test_retry_after_crash_sends_identical_alert_even_if_baseline_republished(spark, crash):
    after_ack = crash == "after_ack"
    # after_ack: ghi trước (lần 1) xong, Kafka ack, sập ở lần upsert thứ hai.
    events, repository, publisher = recording(
        two_zones(all_days=1.0), fail_on={2} if after_ack else (), failures=0 if after_ack else 1
    )
    rows = [cell(2), cell(1, zone=230)]  # 161: 0 <= 1 < 2 báo; 230: 0 <= 1 < 1 chưa báo
    fixed = {"clock": lambda: datetime(2026, 1, 1, tzinfo=timezone.utc)}
    with pytest.raises(RuntimeError if after_ack else ConnectionError):
        run(repository, publisher, rows, 0, **fixed)
    assert [r["request_count"] for r in repository.written_windows()] == [0, 0]

    # Batch công bố bản mới (thấp hơn: nếu đọc lại thì 230 cũng báo, giá trị và version khác).
    repository.load_baselines(two_zones(all_days=0.0, version="v2"))
    retry = run(repository, publisher, rows, 0, **fixed)
    first, second = publisher.attempted
    assert second == first  # cùng message_id, baseline_value, publication_version, previous_count...
    assert retry.alerts == [second] and retry.new_windows == 0 and retry.prewritten == 0
    assert [(c["baseline_value"], c["publication_version"]) for c in second["conditions"]] == [(1.0, "v1")]
    for zone, count in ((161, 2), (230, 1)):
        row = stored(repository, zone=zone)
        assert (row["request_count"], row["all_days_baseline_value"], row["all_days_batch_version"]) == (count, 1.0, "v1")


def test_stream_crash_after_ack_replays_identical_alerts(spark, tmp_path):
    events_dir, checkpoint = tmp_path / "events", tmp_path / "ckpt"
    write_files(events_dir, STREAM_BATCHES)
    # Lần upsert: lô 0 (1), lô 1 (2), lô 2 ghi trước 08:15 (3) rồi ghi tổng (4) → sập ở lần 4.
    events, repository, publisher = recording(STREAM_BASELINES, fail_on={4})
    with pytest.raises(Exception, match="Sập"):
        run_stream(spark, events_dir, checkpoint, repository, publisher)
    assert len(publisher.published) == 3  # lô 2 đã ack hai cảnh báo trước khi sập

    repository.load_baselines(baseline_rows(W0800, 4.0, 4.0, "v2") + baseline_rows(W0815, 5.0, 5.0, "v2"))
    results, _ = run_stream(spark, events_dir, checkpoint, repository, publisher)
    assert results[0].batch_id == 2

    def content(alerts):
        return [{k: v for k, v in a.items() if k != "evaluated_at"} for a in alerts]

    assert content(publisher.published[3:]) == content(publisher.published[1:3])
    assert [(r["request_count"], r["all_days_batch_version"]) for r in repository.written_windows()] == [
        (5, "v1"), (1, "v1"),
    ]


def test_duplicate_cell_in_one_batch_is_refused(spark):
    with pytest.raises(ValueError, match="cùng ô"):
        run(repo_with([]), AP.InMemoryAlertPublisher(), [cell(1), cell(2)], 0)


def test_empty_batch_does_nothing(spark):
    publisher = AP.InMemoryAlertPublisher()
    result = run(repo_with([]), publisher, [], 3)
    assert (result.cells, result.upserted, publisher.calls) == (0, 0, 0)


# ---------------------------------------------------------------------------
# 8. ID ổn định
# ---------------------------------------------------------------------------
def test_alert_id_depends_only_on_replay_zone_window_and_type(spark):
    base = DA.alert_id(REPLAY, ZONE, at(W0800), ALL)
    # Cùng thời điểm viết theo UTC cho cùng ID.
    assert base == DA.alert_id(REPLAY, ZONE, at("2025-03-31T12:00:00+00:00"), ALL)
    others = [
        DA.alert_id("demo-02", ZONE, at(W0800), ALL),
        DA.alert_id(REPLAY, 230, at(W0800), ALL),
        DA.alert_id(REPLAY, ZONE, at(W0815), ALL),
        DA.alert_id(REPLAY, ZONE, at(W0800), SAME),
    ]
    assert len({base, *others}) == 5
    # Giá trị cố định: đổi cách sinh ID sẽ làm consumer nhận trùng.
    assert base == "1d9b223e-d240-5b6c-a555-72ec5a142012"
    with pytest.raises(ValueError):
        DA.alert_id(REPLAY, ZONE, datetime(2025, 3, 31, 8), ALL)


def test_ids_do_not_depend_on_batch_id_or_evaluation_time(spark):
    alerts = []
    for batch_id, hour in ((1, 1), (99, 23)):
        publisher = AP.InMemoryAlertPublisher()
        run(
            repo_with(baseline_rows()), publisher, [cell(30)], batch_id,
            clock=lambda hour=hour: datetime(2026, 1, 1, hour, tzinfo=timezone.utc),
        )
        alerts.append(publisher.published[0])
    assert alerts[0]["evaluated_at"] != alerts[1]["evaluated_at"]
    assert alerts[0]["message_id"] == alerts[1]["message_id"]
    assert alerts[0]["conditions"] == alerts[1]["conditions"]


# ---------------------------------------------------------------------------
# 9. Chọn đúng applies_on, slot và thứ
# ---------------------------------------------------------------------------
def baseline_row(baseline_type, applies_on, slot, weekday_key, value):
    return {
        "scope_id": SCOPE, "batch_version": "v1", "baseline_type": baseline_type, "zone_id": ZONE,
        "slot_15m": slot, "weekday_key": weekday_key, "applies_on": applies_on,
        "reference_windows": 1, "baseline_value": value,
    }


def test_baseline_selection_around_new_york_midnight(spark):
    sunday, monday = date(2025, 3, 30), date(2025, 3, 31)
    repository = repo_with([
        baseline_row(ALL, sunday, 95, 0, 1.0),
        baseline_row(SAME, sunday, 95, 7, 2.0),
        baseline_row(ALL, monday, 0, 0, 3.0),
        baseline_row(SAME, monday, 0, 1, 4.0),
        # Nhiễu: sai applies_on, sai slot, sai thứ.
        baseline_row(ALL, monday, 95, 0, 91.0),
        baseline_row(ALL, sunday, 0, 0, 92.0),
        baseline_row(SAME, sunday, 95, 1, 93.0),
        baseline_row(SAME, monday, 0, 7, 94.0),
    ])
    late = (ZONE, at("2025-03-30T23:45:00-04:00"))  # 03:45Z ngày 31/03 nhưng vẫn là Chủ nhật ở New York
    early = (ZONE, at("2025-03-31T00:00:00-04:00"))
    pairs = repository.read_baseline_pair(SCOPE, [late, early])
    assert (pairs[late]["all_days_baseline_value"], pairs[late]["same_weekday_baseline_value"]) == (1.0, 2.0)
    assert (pairs[early]["all_days_baseline_value"], pairs[early]["same_weekday_baseline_value"]) == (3.0, 4.0)
    with pytest.raises(ValueError, match="New York"):
        repository.read_baseline_pair(SCOPE, [(ZONE, at("2025-03-31T04:00:00+00:00"))])


def test_spark_rows_carry_new_york_offset_for_baseline_selection(spark):
    """Cửa sổ đi từ Spark ra kho giả: 03:50Z ngày 31/03 là khung 23:45 Chủ nhật; ngày lùi giờ có hai offset."""
    counts = spark.createDataFrame(
        [("2025-03-31T03:50:00Z",), ("2025-11-02T05:05:00Z",), ("2025-11-02T06:05:00Z",)], "t string"
    ).select(
        F.lit(REPLAY).alias("replay_id"), F.lit(SCOPE).alias("scope_id"), F.lit(ZONE).alias("zone_id"),
        F.window(F.to_timestamp("t"), "15 minutes").alias("w"), F.lit(1).alias("request_count"),
    ).select("replay_id", "scope_id", "zone_id", F.col("w.start").alias("window_start"),
             F.col("w.end").alias("window_end"), "request_count")
    rows = DA.to_output_rows(counts)
    assert [r["window_start"] for r in rows] == [
        "2025-03-30T23:45:00-04:00", "2025-11-02T01:00:00-04:00", "2025-11-02T01:00:00-05:00",
    ]
    repository = repo_with([
        baseline_row(ALL, date(2025, 3, 30), 95, 0, 0.0),
        baseline_row(ALL, date(2025, 11, 2), 4, 0, 0.0),
    ])
    result = run(repository, AP.InMemoryAlertPublisher(), rows, 0)
    # Cả ba cửa sổ tìm được baseline; hai lần 01:00 là hai ô khác nhau cùng slot 4.
    assert len(result.alerts) == 3 and len(repository.written_windows()) == 3
    assert len({a["conditions"][0]["alert_id"] for a in result.alerts}) == 3


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_load_baselines_written_by_batch1(spark, tmp_path, fmt):
    # Hai ngày thứ Hai trước đó, khung 08:00: 2 và 4 request → all_days = same_weekday = 3.0
    requests = spark.createDataFrame(
        [(f"r{i}", t, ZONE, None) for i, t in enumerate(
            ["2025-03-17T08:01:00-04:00"] * 2 + ["2025-03-24T08:01:00-04:00"] * 4)],
        "source_record_id string, t string, pickup_zone_id int, reject_reason string",
    ).withColumn("requested_at", F.to_timestamp("t"))
    windows = spark.createDataFrame(
        [("2025-03-17T08:00:00-04:00",), ("2025-03-24T08:00:00-04:00",)], "s string"
    ).select(F.to_timestamp("s").alias("window_start"))
    config = HB.BaselineConfig(scope_id="history-q1", batch_version="b1", cutoff=at("2025-03-31T00:00:00-04:00"))
    staging = InMemoryStagingRepository()
    HB.stage_baselines(HB.compute_baselines(requests, windows, config), staging)
    path = str(tmp_path / "baseline")
    HB.write_baseline(HB.rows_to_dataframe(spark, staging.staged_baselines("history-q1", "b1")), path, fmt)

    rows = RR.load_baseline_rows(spark, path)
    assert len(rows) == 192
    repository = repo_with(rows)
    key = (ZONE, at(W0800))
    pair = repository.read_baseline_pair("history-q1", [key])[key]
    assert (pair["all_days_baseline_value"], pair["all_days_reference_windows"]) == (3.0, 2)
    assert (pair["same_weekday_baseline_value"], pair["same_weekday_batch_version"]) == (3.0, "b1")
    # Ô không có mẫu được nạp thành NULL, không phải 0.
    other = (ZONE, at(W0815))
    assert repository.read_baseline_pair("history-q1", [other])[other]["all_days_baseline_value"] is None


def test_load_baselines_refuses_other_files(spark, tmp_path):
    (tmp_path / "x.txt").write_text("a", encoding="utf-8")
    with pytest.raises(ValueError, match="csv"):
        RR.load_baseline_rows(spark, str(tmp_path))


# ---------------------------------------------------------------------------
# Publisher Kafka
# ---------------------------------------------------------------------------
def test_kafka_publisher_raises_when_broker_does_not_ack(spark):
    publisher = AP.KafkaAlertPublisher(
        spark, "127.0.0.1:1", options={"kafka.max.block.ms": "2000", "kafka.request.timeout.ms": "2000",
                                       "kafka.delivery.timeout.ms": "4000"}
    )
    publisher.publish([])  # không có gì để gửi thì không kết nối
    with pytest.raises(Exception, match="(?i)timeout"):
        publisher.publish([{"replay_id": REPLAY, "zone_id": ZONE}])
    assert publisher.options["kafka.acks"] == "all"


# ---------------------------------------------------------------------------
# 10. Streaming đầu–cuối
# ---------------------------------------------------------------------------
def ride(event_id, request_id, requested_at, zone=ZONE):
    return json.dumps({
        "schema_version": 2, "event_id": event_id, "replay_id": REPLAY, "scope_id": SCOPE,
        "event_type": "ride_requested", "event_at": requested_at, "request_id": request_id,
        "requested_at": requested_at, "pickup_zone_id": zone,
    })


def write_files(directory, batches, first=0):
    """Mỗi phần tử là một file; mtime tăng dần để nguồn file đọc đúng thứ tự."""
    directory.mkdir(parents=True, exist_ok=True)
    for index, lines in enumerate(batches, start=first):
        path = directory / f"batch-{index}.jsonl"
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.utime(path, (1_700_000_000 + index, 1_700_000_000 + index))


def run_stream(spark, events, checkpoint, repository, publisher, clock=time.time):
    results = []
    config = DA.AlertConfig(writer_generation=WV.load_writer_generation(spark, str(checkpoint), clock=clock))

    def sink(rows, batch_id):
        results.append(DA.process_request_batch(rows, batch_id, repository, publisher, config))

    counts = DA.build_replay_counts(R.read_jsonl_events(spark, str(events)), REPLAY)
    query = DA.start_replay_counts(counts, sink, str(checkpoint), available_now=True)
    summaries = R.wait_and_log(query, poll_seconds=1)
    return results, summaries


# Baseline 08:00: all_days 2, same_weekday 3. Baseline 08:15: all_days 0, same_weekday NULL.
STREAM_BASELINES = baseline_rows(W0800, 2.0, 3.0) + baseline_rows(W0815, 0.0, None)
STREAM_BATCHES = [
    [ride("e1", "r1", "2025-03-31T08:01:00-04:00"), ride("e2", "r2", "2025-03-31T08:02:00-04:00")],  # 2
    [
        ride("e3", "r3", "2025-03-31T08:03:00-04:00"),  # 3: 2 <= 2 < 3 → all_days
        ride("e1", "r1", "2025-03-31T08:01:00-04:00"),  # gửi trùng, không tăng số đếm
    ],
    [
        ride("e4", "r4", "2025-03-31T08:04:00-04:00"),
        ride("e5", "r5", "2025-03-31T08:05:00-04:00"),  # 5: 3 <= 3 < 5 → same_weekday
        ride("e6", "r6", "2025-03-31T08:16:00-04:00"),  # 08:15: 0 <= 0 < 1 → all_days
    ],
]


def summary(alerts):
    return [(a["window_start"], a["previous_count"], a["request_count"], types(a)) for a in alerts]


def test_stream_end_to_end(spark, tmp_path):
    write_files(tmp_path / "events", STREAM_BATCHES)
    repository, publisher = repo_with(STREAM_BASELINES), AP.InMemoryAlertPublisher()
    results, summaries = run_stream(spark, tmp_path / "events", tmp_path / "ckpt", repository, publisher)

    assert summary(publisher.published) == [
        (W0800, 2, 3, [ALL]),
        (W0800, 3, 5, [SAME]),
        (W0815, 0, 1, [ALL]),
    ]
    assert [(r.cells, len(r.alerts), r.upserted) for r in results if r.cells] == [(1, 0, 1), (1, 1, 1), (2, 2, 2)]
    assert [(r["window_start"], r["request_count"]) for r in repository.written_windows()] == [
        (at(W0800), 5), (at(W0815), 1),
    ]
    assert R.total_quality(summaries)["duplicates_dropped"] == 1


def test_stream_totals_never_decrease_while_watermark_advances(spark, tmp_path):
    """update mode + hai dropDuplicatesWithinWatermark: watermark tiến không làm tổng đếm lại từ đầu."""

    def one(index, hhmm):
        return ride(f"e{index}", f"r{index}", f"2025-03-31T{hhmm}:00-04:00")

    write_files(tmp_path / "events", [
        [one(1, "08:01")],
        [one(2, "09:10")],  # watermark → 08:10
        [one(3, "08:05"), one(4, "08:12")],  # 08:05 sau mốc 08:10 của lô, 08:12 trong mốc
        [one(5, "10:30")],  # watermark → 09:30
        [one(6, "08:13"), one(1, "08:01"), one(7, "09:14"), one(8, "09:35")],
        [one(9, "10:31")],
    ])
    repository = repo_with(baseline_rows(W0800, 2.0, 3.0))
    totals = {}
    original = repository.upsert_stream_request_total

    def record(scope_id, rows, update_version):
        for row in rows:
            totals.setdefault(row["window_start"].strftime("%H:%M"), []).append(row["request_count"])
        original(scope_id, rows, update_version)

    repository.upsert_stream_request_total = record
    publisher = AP.InMemoryAlertPublisher()
    _, summaries = run_stream(spark, tmp_path / "events", tmp_path / "ckpt", repository, publisher)

    # 08:05 và 08:01 gửi lại đến sau watermark nên bị bỏ; 08:13 còn trong watermark của lô trước nên được đếm.
    assert totals["08:00"] == sorted(totals["08:00"])
    assert all(values == sorted(values) for values in totals.values()), totals
    assert {k: v[-1] for k, v in totals.items()} == {"08:00": 4, "09:00": 2, "09:30": 1, "10:30": 2}
    assert summary(publisher.published) == [(W0800, 1, 3, [ALL]), (W0800, 3, 4, [SAME])]
    assert R.total_quality(summaries)["late_rows_dropped"] == 1


def test_stream_restart_after_kafka_failure_replays_same_batch(spark, tmp_path):
    events, checkpoint = tmp_path / "events", tmp_path / "ckpt"
    write_files(events, STREAM_BATCHES)
    repository = repo_with(STREAM_BASELINES)
    publisher = AP.InMemoryAlertPublisher(failures=1)
    # Lô đầu không có cảnh báo; lô thứ hai phát cảnh báo đầu tiên và Kafka lỗi → truy vấn dừng.
    with pytest.raises(Exception, match="Kafka"):
        run_stream(spark, events, checkpoint, repository, publisher)
    generation = WV.load_writer_generation(spark, str(checkpoint))
    assert [(r["request_count"], r["request_update_version"]) for r in repository.written_windows()] == [
        (2, WV.update_version(generation, 0))
    ]
    assert publisher.published == []

    results, _ = run_stream(spark, events, checkpoint, repository, publisher)
    first = results[0]
    assert first.batch_id == 1  # Spark chạy lại đúng lô lỗi
    assert [a["message_id"] for a in first.alerts] == [publisher.attempted[0]["message_id"]]
    assert summary(publisher.published) == [(W0800, 2, 3, [ALL]), (W0800, 3, 5, [SAME]), (W0815, 0, 1, [ALL])]
    assert [r["request_count"] for r in repository.written_windows()] == [5, 1]
