# 2.3 | Mạnh | Kiểm tra Stream 2: cảnh báo spike 15 giây.
#
# Giờ ghi trong test là giờ New York ngày 31/03/2025 (EDT). Trừ khi ghi khác: k = 2, M = 5, grace = 15 giây,
# nên cặp của cur chỉ được xét khi tiến độ đạt cur.end + 15s. Vùng "neo" 99 chỉ có một request mỗi bucket:
# nó đặt bucket đầu phiên và đẩy tiến độ mà không bao giờ vượt ngưỡng.
#
# Phần lớn ca gọi thẳng process_spike_batch; ca cuối chạy stream thật qua scripts/run_stream.py.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_demand_spikes.py
from __future__ import annotations

import importlib.util
import json
import os
import sys
from datetime import datetime, timedelta, timezone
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
from nyc_taxi_pipeline.pipeline.stream import demand_spikes as DS  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import writer_version as WV  # noqa: E402

REPLAY = AF.REPLAY
SCOPE = AF.SCOPE
ZONE = 161
ANCHOR = 99
NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-demand-spikes",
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
    return f"2025-03-31T{clock}-04:00"


def at(clock):
    return datetime.fromisoformat(iso(clock))


def bucket(clock, count, zone=ZONE, scope=SCOPE):
    """Một dòng của micro-batch, đúng định dạng ``to_spike_rows``."""
    start = at(clock)
    return {
        "replay_id": REPLAY, "scope_id": scope, "zone_id": zone, "bucket_start": start.isoformat(),
        "bucket_end": (start + timedelta(seconds=15)).isoformat(), "request_count": count,
    }


def anchor(clock="08:00:00"):
    return bucket(clock, 1, zone=ANCHOR)


def run(repository, publisher, rows, batch_id, generation=1, **config):
    config.setdefault("k", 2)
    config.setdefault("M", 5)
    config.setdefault("clock", lambda: NOW)
    return DS.process_spike_batch(rows, batch_id, repository, publisher, DS.SpikeConfig(generation, **config))


def fresh():
    return DS.InMemorySpikeRepository(), AP.InMemoryAlertPublisher()


def summary(alerts):
    """(vùng, giờ bắt đầu của cur, số trước, số hiện tại)."""
    return [
        (a["zone_id"], a["current_interval_start"][11:19], a["previous_count"], a["current_count"]) for a in alerts
    ]


def stored(repository):
    """{(vùng, giờ): (số đếm, đã cảnh báo)}."""
    return {
        (r["zone_id"], r["bucket_start"].astimezone(at("00:00:00").tzinfo).strftime("%H:%M:%S")):
            (r["request_count"], r["alert_id"] is not None)
        for r in repository.written_spike_buckets(REPLAY)
    }


def state(repository):
    return repository.written_spike_buckets(REPLAY), repository.read_spike_progress(REPLAY)


# ---------------------------------------------------------------------------
# 1. Ngưỡng
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "previous, current, ratio, reason",
    [
        (3, 7, 7 / 3, "ratio_and_minimum"),  # 7 > 6 và 7 > 5
        (3, 6, None, None),  # 6 không lớn hơn 2 × 3
        (0, 6, None, "increase_from_zero"),  # prev = 0: chỉ cần 6 > 5
        (0, 5, None, None),  # 5 không lớn hơn M
        (1, 6, 6.0, "ratio_and_minimum"),
        (2, 5, None, None),  # 5 > 4 nhưng không lớn hơn M
    ],
)
def test_thresholds(previous, current, ratio, reason):
    repository, publisher = fresh()
    rows = [anchor(), bucket("08:00:30", current), anchor("08:00:45")]  # tiến độ 08:01:00
    if previous:
        rows.append(bucket("08:00:15", previous))
    result = run(repository, publisher, rows, 0)
    if reason is None:
        assert publisher.published == [] and publisher.calls == 0
    else:
        [alert] = publisher.published
        assert summary([alert]) == [(ZONE, "08:00:30", previous, current)]
        assert (alert["ratio"], alert["reason"]) == (ratio, reason)
    assert len(result.alerts) == (reason is not None)
    assert stored(repository)[(ZONE, "08:00:30")] == (current, reason is not None)


def test_configured_thresholds_and_decimal_comparison():
    # 1.15 × 20 = 23: 23 không vượt (nhân số thực cho 22.999…), 24 vượt.
    assert not DS.exceeds(20, 23, 1.15, 0) and DS.exceeds(20, 24, 1.15, 0)
    repository, publisher = fresh()
    rows = [anchor(), bucket("08:00:15", 2), bucket("08:00:30", 7), anchor("08:00:45")]
    run(repository, publisher, rows, 0, k=3, M=10)
    assert publisher.published == []  # 7 > 6 nhưng không lớn hơn 10
    run(repository, publisher, [bucket("08:00:30", 11)], 1, k=3, M=10)
    assert [(a["k"], a["M"], a["current_count"]) for a in publisher.published] == [(3, 10, 11)]
    for bad in (
        {"k": 1}, {"k": float("nan")}, {"k": True}, {"M": -1}, {"M": 1.5},
        {"grace_seconds": -15}, {"grace_seconds": 10}, {"grace_seconds": 15.0}, {"grace_seconds": True},
    ):
        with pytest.raises(ValueError):
            DS.SpikeConfig(**{"writer_generation": 1, "k": 2, "M": 5, **bad})
    for missing in ({"k": 2}, {"M": 5}):  # k, M không có mặc định
        with pytest.raises(TypeError):
            DS.SpikeConfig(1, **missing)
    assert DS.SpikeConfig(1, k=2, M=5).grace_seconds == 15


# ---------------------------------------------------------------------------
# Grace
# ---------------------------------------------------------------------------
def test_pair_waits_for_grace_and_is_evaluated_when_another_zone_advances_progress():
    repository, publisher = fresh()
    # Tiến độ 08:00:45 = cur.end của 08:00:30: chưa đủ grace.
    result = run(repository, publisher, [anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7)], 0)
    assert (publisher.published, result.pairs_waiting) == ([], 1)
    # Lô sau chỉ có vùng khác ở 08:00:45 → tiến độ 08:01:00 = cur.end + 15s.
    run(repository, publisher, [bucket("08:00:45", 1, zone=230)], 1)
    [alert] = publisher.published
    assert summary([alert]) == [(ZONE, "08:00:30", 3, 7)] and alert["input_cutoff"] == iso("08:01:00")
    assert stored(repository)[(ZONE, "08:00:30")] == (7, True)
    run(repository, publisher, [bucket("08:05:00", 1, zone=230)], 2)
    assert publisher.calls == 1


def test_progress_jump_evaluates_every_waiting_pair():
    repository, publisher = fresh()
    # 08:00:30 (3 → 7) và 08:01:00 (0 → 9, vùng 230) đều chờ; tiến độ nhảy một lần tới 08:05:15.
    rows = [anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7)]
    run(repository, publisher, rows, 0)
    run(repository, publisher, [bucket("08:01:00", 9, zone=230)], 1)  # tiến độ 08:01:15: 08:00:30 đủ grace
    assert summary(publisher.published) == [(ZONE, "08:00:30", 3, 7)]
    run(repository, publisher, [anchor("08:05:00")], 2)
    assert summary(publisher.published)[1:] == [(230, "08:01:00", 0, 9)]


def test_late_previous_bucket_before_grace_prevents_false_alert_from_zero():
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:30", 6)], 0)  # prev chưa tới
    assert publisher.published == []
    # prev = 4 tới cùng lô làm tiến độ đạt 08:01:00: 6 không lớn hơn 8.
    result = run(repository, publisher, [bucket("08:00:15", 4), anchor("08:00:45")], 1)
    assert (publisher.published, publisher.calls, result.pairs_waiting) == ([], 0, 1)  # còn 08:00:45 chờ
    assert stored(repository)[(ZONE, "08:00:30")] == (6, False)


def test_zero_grace_evaluates_when_progress_reaches_current_end():
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7)], 0, grace_seconds=0)
    assert summary(publisher.published) == [(ZONE, "08:00:30", 3, 7)]
    assert publisher.published[0]["input_cutoff"] == iso("08:00:45")
    # grace 30: phải chờ tiến độ 08:01:15.
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:30", 7), anchor("08:00:45")], 0, grace_seconds=30)
    assert publisher.published == []
    run(repository, publisher, [anchor("08:01:00")], 1, grace_seconds=30)
    assert summary(publisher.published) == [(ZONE, "08:00:30", 0, 7)]


# ---------------------------------------------------------------------------
# 2, 3. Bucket đầu phiên và prev vắng mặt
# ---------------------------------------------------------------------------
def test_first_bucket_of_session_is_not_evaluated():
    repository, publisher = fresh()
    result = run(repository, publisher, [bucket("08:00:15", 9)], 0)
    assert (publisher.published, result.pairs_evaluated, result.pairs_before_session) == ([], 0, 1)
    # Bucket kế tiếp được đánh giá: 19 > 2 × 9. Bucket đầu phiên đủ grace nhưng vẫn bị bỏ qua.
    result = run(repository, publisher, [bucket("08:00:30", 19), anchor("08:00:45")], 1)
    assert summary(publisher.published) == [(ZONE, "08:00:30", 9, 19)]
    assert result.pairs_before_session == 1
    assert repository.read_spike_progress(REPLAY) == {
        "first_bucket_start": at("08:00:15"), "progress": at("08:01:00"),
    }
    # Dữ liệu muộn sớm hơn đưa bucket đầu phiên về 08:00:00. Cặp của 08:00:15 chỉ được xét khi một trong
    # hai bucket của nó đổi số: ở đây prev (08:00:00) đổi → 9 > 2 × 1 và 9 > 5.
    run(repository, publisher, [bucket("08:00:00", 1)], 2)
    assert summary(publisher.published)[-1] == (ZONE, "08:00:15", 1, 9)
    assert repository.read_spike_progress(REPLAY) == {
        "first_bucket_start": at("08:00:00"), "progress": at("08:01:00"),  # tiến độ không lùi
    }


def test_missing_previous_bucket_with_enough_data_counts_as_zero():
    repository, publisher = fresh()
    run(repository, publisher, [anchor()], 0)
    run(repository, publisher, [bucket("08:01:00", 6)], 1)  # không có bản ghi 08:00:45; chờ grace
    assert publisher.published == []
    run(repository, publisher, [anchor("08:01:15")], 2)  # tiến độ 08:01:30
    [alert] = publisher.published
    assert (alert["previous_count"], alert["ratio"], alert["reason"]) == (0, None, "increase_from_zero")
    assert (alert["previous_interval_start"], alert["previous_interval_end"]) == (iso("08:00:45"), iso("08:01:00"))
    assert alert["input_cutoff"] == iso("08:01:30")
    assert (ZONE, "08:00:45") not in stored(repository)  # không ghi bucket rỗng


# ---------------------------------------------------------------------------
# 4, 5. Dữ liệu muộn và không phát lại
# ---------------------------------------------------------------------------
def test_late_data_never_retracts_and_alerts_once():
    repository, publisher = fresh()
    # Tiến độ 08:01:15. 08:00:30: 7 > 6 → cảnh báo. 08:00:45: 10 không lớn hơn 14.
    rows = [anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7), bucket("08:00:45", 10), anchor("08:01:00")]
    run(repository, publisher, rows, 0)
    assert summary(publisher.published) == [(ZONE, "08:00:30", 3, 7)]
    first = publisher.published[0]
    # prev của 08:00:30 tăng lên 5: 7 không còn > 10. Cảnh báo giữ nguyên, không phát thêm.
    result = run(repository, publisher, [bucket("08:00:15", 5)], 1)
    assert len(publisher.published) == 1 and result.pairs_already_alerted == 1
    assert publisher.published[0] == first and first["previous_count"] == 3
    assert stored(repository)[(ZONE, "08:00:30")] == (7, True)
    # cur 08:00:45 tăng lên 15 > 14: phát đúng một lần.
    run(repository, publisher, [bucket("08:00:45", 15)], 2)
    run(repository, publisher, [bucket("08:00:45", 16)], 3)
    assert summary(publisher.published) == [(ZONE, "08:00:30", 3, 7), (ZONE, "08:00:45", 7, 15)]


def test_growth_after_alert_does_not_alert_again():
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:30", 7), anchor("08:00:45")], 0)
    for batch_id, count in ((1, 20), (2, 50)):
        run(repository, publisher, [bucket("08:00:30", count)], batch_id)
    assert summary(publisher.published) == [(ZONE, "08:00:30", 0, 7)]
    assert stored(repository)[(ZONE, "08:00:30")] == (50, True)


# ---------------------------------------------------------------------------
# 6, 7. Ack lỗi, retry và version
# ---------------------------------------------------------------------------
def test_publish_failure_writes_nothing_then_retry_sends_same_alerts():
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:15", 3)], 0)
    before = state(repository)
    publisher.failures = 1
    rows = [bucket("08:00:30", 7), bucket("08:00:45", 20), anchor("08:01:00")]
    with pytest.raises(ConnectionError):
        run(repository, publisher, rows, 1)
    assert state(repository) == before and publisher.published == []
    run(repository, publisher, rows, 1)
    assert publisher.published == publisher.attempted[:2]  # cùng ID, cùng số đếm, cùng payload
    assert summary(publisher.published) == [(ZONE, "08:00:30", 3, 7), (ZONE, "08:00:45", 7, 20)]


def test_retry_after_write_changes_nothing():
    repository, publisher = fresh()
    rows = [anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7), anchor("08:00:45")]
    run(repository, publisher, rows, 4)
    before = state(repository)
    result = run(repository, publisher, rows, 4)
    assert (publisher.calls, result.alerts) == (1, [])
    assert state(repository) == before


@pytest.mark.parametrize("method", [None, "upsert_spike_buckets", "commit_spike_progress"])
def test_failure_while_crossing_grace_then_retry(method):
    """Cảnh báo sinh ra chỉ nhờ tiến độ tăng: lỗi ack (None) hoặc sập khi ghi đều phải phát được lại."""
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7)], 0)
    before = state(repository)
    rows = [anchor("08:00:45")]
    if method is None:
        publisher.failures = 1
    else:
        original = getattr(repository, method)

        def crash(*args, **kwargs):
            setattr(repository, method, original)
            raise RuntimeError("sập")

        setattr(repository, method, crash)
    with pytest.raises((ConnectionError, RuntimeError)):
        run(repository, publisher, rows, 1)
    assert repository.read_spike_progress(REPLAY) == before[1]  # tiến độ chưa tăng nên cặp còn được xét lại
    run(repository, publisher, rows, 1)
    # Đã ack mà chưa ghi cờ thì phát lại cùng ID; đã ghi cờ thì không phát nữa; ack lỗi thì mới phát một lần.
    expected = 2 if method == "upsert_spike_buckets" else 1
    assert [a["alert_id"] for a in publisher.published] == [DS.alert_id(REPLAY, ZONE, at("08:00:30"))] * expected
    assert stored(repository)[(ZONE, "08:00:30")] == (7, True)
    assert repository.read_spike_progress(REPLAY)["progress"] == at("08:01:00")


def test_old_version_never_lowers_counts_or_clears_flag():
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:30", 9), anchor("08:00:45")], 5, generation=2)
    # Writer thế hệ cũ còn sót lại: số đếm bị bỏ.
    run(repository, publisher, [bucket("08:00:30", 1)], 900, generation=1)
    assert stored(repository)[(ZONE, "08:00:30")] == (9, True)
    # Checkpoint mới đọc lại từ đầu: ghi đè số đếm, cờ vẫn còn nên không phát lại.
    run(repository, publisher, [anchor(), bucket("08:00:30", 7), anchor("08:00:45")], 0, generation=3)
    assert stored(repository)[(ZONE, "08:00:30")] == (7, True) and publisher.calls == 1
    [row] = [r for r in repository.written_spike_buckets(REPLAY) if r["zone_id"] == ZONE]
    assert row["update_version"] == 3 * 10**9
    # Cờ ghi bởi writer cũ vẫn được giữ lại, số đếm thì không.
    clean = {k: row[k] for k in DS.SPIKE_ROW_COLUMNS}
    other = {**clean, "zone_id": 7, "request_count": 0, "alert_id": "x"}
    repository.upsert_spike_buckets(REPLAY, [other], update_version=0)
    repository.upsert_spike_buckets(REPLAY, [{**other, "alert_id": None}], update_version=10**12)
    extra = [r for r in repository.written_spike_buckets(REPLAY) if r["zone_id"] == 7]
    assert [(r["alert_id"], r["update_version"]) for r in extra] == [("x", 10**12)]


# ---------------------------------------------------------------------------
# 8. Payload, hai vùng và kiểm đầu vào
# ---------------------------------------------------------------------------
def test_payload_and_independent_zones():
    repository, publisher = fresh()
    rows = [
        anchor(), bucket("08:00:15", 3), bucket("08:00:30", 7),
        bucket("08:00:15", 4, zone=230), bucket("08:00:30", 8, zone=230),  # 8 không lớn hơn 8
        bucket("08:00:30", 6, zone=42), anchor("08:00:45"),
    ]
    run(repository, publisher, rows, 0)
    assert summary(publisher.published) == [(42, "08:00:30", 0, 6), (ZONE, "08:00:30", 3, 7)]
    alert = publisher.published[1]
    assert alert == {
        "schema_version": 1, "alert_type": "demand_spike", "alert_id": DS.alert_id(REPLAY, ZONE, at("08:00:30")),
        "replay_id": REPLAY, "zone_id": ZONE,
        "current_interval_start": iso("08:00:30"), "current_interval_end": iso("08:00:45"),
        "previous_interval_start": iso("08:00:15"), "previous_interval_end": iso("08:00:30"),
        "current_count": 7, "previous_count": 3, "k": 2.0, "M": 5, "ratio": 7 / 3, "reason": "ratio_and_minimum",
        "evaluated_at": "2026-01-02T03:04:05+00:00", "input_cutoff": iso("08:01:00"),
    }
    assert AP.alert_key(alert) == f"{REPLAY}/161"
    ids = {a["alert_id"] for a in publisher.published}
    assert len(ids) == 2
    # ID chỉ phụ thuộc phiên, vùng và mốc: cùng thời điểm viết theo offset khác vẫn cùng ID.
    assert DS.alert_id(REPLAY, ZONE, at("08:00:30").astimezone(timezone.utc)) == alert["alert_id"]
    assert DS.alert_id("other", ZONE, at("08:00:30")) != alert["alert_id"]
    assert DS.alert_id(REPLAY, ZONE, at("08:00:45")) != alert["alert_id"]


def test_scopes_are_summed_and_bad_rows_refused():
    repository, publisher = fresh()
    run(repository, publisher, [anchor(), bucket("08:00:30", 4), anchor("08:00:45")], 0)
    run(repository, publisher, [bucket("08:00:30", 3, scope="other")], 1)  # R = 4 + 3
    assert summary(publisher.published) == [(ZONE, "08:00:30", 0, 7)]
    before = state(repository)
    bad = [
        [bucket("08:01:00", 1), bucket("08:01:00", 2)],  # hai dòng cùng bucket và scope
        [bucket("08:01:05", 1)],  # không phải bội 15 giây
        [{**bucket("08:01:00", 1), "bucket_end": iso("08:02:00")}],
    ]
    for rows in bad:
        with pytest.raises(ValueError):
            run(repository, publisher, rows, 2)
    assert state(repository) == before
    empty = run(repository, publisher, [], 3)
    assert (empty.rows, empty.buckets_written, publisher.calls) == (0, 0, 1)


# ---------------------------------------------------------------------------
# 9. Stream thật, chạy cả ba truy vấn qua scripts/run_stream.py
# ---------------------------------------------------------------------------
def rides(prefix, clock, count, zone=ZONE):
    return [AF.ride(f"{prefix}{i}", iso(clock), zone=zone) for i in range(count)]


STREAM_FILES = [
    rides("a", "08:00:01", 1) + rides("b", "08:00:16", 3),  # bucket đầu phiên 1; 08:00:15 có 3
    rides("c", "08:00:31", 9) + rides("c", "08:00:31", 1),  # 9, chưa đủ grace; một request gửi lại
    rides("d", "08:00:29", 1) + rides("e", "08:00:44", 6, zone=230),  # prev muộn lên 4; vùng 230 từ 0
    rides("f", "08:00:46", 1, zone=42),  # tiến độ 08:01:00 → xét 08:00:30: 9 > 8 và 0 → 6
]


def write_files(directory, batches):
    directory.mkdir(parents=True, exist_ok=True)
    for index, events in enumerate(batches):
        path = directory / f"batch-{index}.jsonl"
        path.write_text("".join(json.dumps(e) + "\n" for e in events), encoding="utf-8")
        os.utime(path, (1_700_000_000 + index, 1_700_000_000 + index))


def load_script():
    spec = importlib.util.spec_from_file_location("run_stream_spikes", ROOT / "scripts" / "run_stream.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    return script


def test_script_requires_thresholds_only_for_spikes(monkeypatch):
    script = load_script()

    def reached_spark(*args, **kwargs):
        raise RuntimeError("đã tới bước mở Spark")

    monkeypatch.setattr(script, "build_spark", reached_spark)
    base = ["--replay-id", REPLAY, "--queries", "alerts,spikes"]
    for extra in ([], ["--spike-k", "2"], ["--spike-m", "5"]):
        with pytest.raises(SystemExit, match="bắt buộc") as stopped:
            script.main(base + extra)
        assert stopped.value.code not in (0, None)
    thresholds = ["--spike-k", "2", "--spike-m", "5"]
    for extra, message in (
        (["--spike-k", "1", "--spike-m", "5"], "k phải"),
        (thresholds + ["--spike-grace-seconds", "20"], "grace_seconds"),
    ):
        with pytest.raises(SystemExit, match=message):
            script.main(base + extra)
    # Đủ tham số, hoặc không chọn spikes: qua được phần kiểm tra và tới bước mở Spark.
    for argv in (base + thresholds, ["--replay-id", REPLAY], ["--replay-id", REPLAY, "--queries", "alerts,lifecycle"]):
        with pytest.raises(RuntimeError, match="mở Spark"):
            script.main(argv)


def test_stream_through_script_with_all_queries(spark, tmp_path, monkeypatch):
    script = load_script()
    created = []
    publisher = AP.InMemoryAlertPublisher()

    class Recording(DS.InMemorySpikeRepository):
        def __init__(self):
            super().__init__()
            created.append(self)

    monkeypatch.setattr(SparkSession, "stop", lambda self: None)
    monkeypatch.setattr(DS, "InMemorySpikeRepository", Recording)
    monkeypatch.setattr(AP, "ConsoleAlertPublisher", lambda: publisher)
    write_files(tmp_path / "events", STREAM_FILES)
    root, report = tmp_path / "ckpt", tmp_path / "report.json"
    code = script.main([
        "--replay-id", REPLAY, "--source", "files", "--input-dir", str(tmp_path / "events"),
        "--checkpoint-root", str(root), "--queries", "alerts,lifecycle,spikes", "--available-now",
        "--spike-k", "2", "--spike-m", "5", "--report", str(report), "--conf", "spark.sql.shuffle.partitions=2",
    ])
    assert code == 0
    [repository] = created
    # Alerts không có baseline nên publisher chỉ nhận spike. 08:00:44 thuộc bucket 08:00:30.
    assert summary(publisher.published) == [(ZONE, "08:00:30", 4, 9), (230, "08:00:30", 0, 6)]
    assert publisher.published[0]["input_cutoff"] == iso("08:01:00")
    assert stored(repository) == {
        (ZONE, "08:00:00"): (1, False), (ZONE, "08:00:15"): (4, False), (ZONE, "08:00:30"): (9, True),
        (230, "08:00:30"): (6, True), (42, "08:00:45"): (1, False),
    }
    # Cùng đối tượng kho phục vụ cả ba truy vấn.
    assert sum(r["request_count"] for r in repository.written_windows(SCOPE)) == 21
    assert sum(r["request_count"] for r in repository.read_minute_counts(REPLAY)) == 21
    assert (root / "_spikes" / REPLAY / WV.GENERATION_FILE).exists()
    quality = json.loads(report.read_text(encoding="utf-8"))["queries"]
    assert set(quality) == {"alerts", "lifecycle", "spikes"}
    assert quality["spikes"]["duplicates_dropped"] == 1
