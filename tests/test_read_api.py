# Sơ đồ · API đọc | Mạnh | Mỗi endpoint đọc qua client; API trên tiến trình stream và run_api.
#
# Giờ New York thứ Hai 31/03/2025 (EDT). Kho đọc dựng thẳng: baseline slot 32 (08:00), gradient đến 08:00,
# bản ghi phút và cảnh báo sinh bằng hàm xử lý micro-batch thật.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_read_api.py
from __future__ import annotations

import importlib.util
import json
import sys
import threading
import time
from datetime import timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

import archive_fixtures as AF  # noqa: E402
import published_fixtures as PF  # noqa: E402
from nyc_taxi_pipeline.pipeline.service import api as A  # noqa: E402
from nyc_taxi_pipeline.pipeline.service.client import DispatchClient  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import alert_publisher as AP  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_spikes as DS  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import ride_matching as M  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV  # noqa: E402

REPLAY = AF.REPLAY
SCOPE = PF.SCOPE


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-read-api",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def published():
    rows, series = PF.gradients("v1", 161, "08:00", [2, 5])
    return PF.published_run(
        1, "v1", baselines=PF.baseline("v1", 161, 32, 1, 4), gradient_rows=rows,
        series=[series, PF.status("v1", 230, "08:00", 2, "coverage_gap")],
        daily_rows=[PF.daily("v1", 161, 3, 2), PF.daily("v1", 230, 0, 0)],
    )


def serve(reads, service=None):
    server, thread = A.start_server(service, reads=reads)
    url = f"http://127.0.0.1:{server.server_address[1]}"
    return server, thread, SimpleNamespace(url=url, client=DispatchClient(url))


@pytest.fixture
def api():
    repository = DS.InMemorySpikeRepository()
    repository.load_published(published())
    # Hai request ở cửa sổ 08:00 → vượt all_days = 1; phát qua publisher có ghi nhận.
    publisher = AP.RecordingPublisher(AP.InMemoryAlertPublisher(), repository)
    start = PF.at("08:00")
    DA.process_request_batch([{
        "replay_id": REPLAY, "scope_id": SCOPE, "zone_id": 161, "window_start": start.isoformat(),
        "window_end": (start + timedelta(minutes=15)).isoformat(), "request_count": 2,
    }], 0, repository, publisher, DA.AlertConfig(
        writer_generation=1, watermark_delay=timedelta(hours=1), clock=lambda: PF.utc("08:05")))
    event = dict.fromkeys(TV.LIFECYCLE_COLUMNS)
    event.update(
        event_type="pickup_completed", replay_id=REPLAY, scope_id=SCOPE, zone_id=161, trip_id="t",
        request_ids=["a"], event_time=AF.local("08:05"),
    )
    TV.process_lifecycle_batch([event], 0, repository, TV.LifecycleConfig(1, timedelta(0), (161, 999)))
    reads = A.ReadService(repository, replay_id=REPLAY, zones=(161, 999))
    server, thread, handle = serve(reads)
    try:
        handle.repository, handle.publisher = repository, publisher
        yield handle
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def fails(code, call):
    with pytest.raises(M.DispatchError) as error:
        call()
    assert error.value.code == code, error.value
    return error.value


# ---------------------------------------------------------------------------
# Mỗi endpoint một ca
# ---------------------------------------------------------------------------
def test_baselines(api):
    answer = api.client.get_baselines(REPLAY, 161, PF.at("08:00"))
    assert answer == {
        "replay_id": REPLAY, "scope_id": SCOPE, "zone_id": 161, "window_start": "2025-03-31T08:00:00-04:00",
        "baselines": {
            "all_days": {"baseline_value": 1.0, "reference_windows": 4, "batch_version": "v1"},
            "same_weekday": {"baseline_value": 4.0, "reference_windows": 4, "batch_version": "v1"},
        },
    }
    # Mốc viết theo UTC được đổi sang giờ New York trước khi chọn slot.
    assert api.client.get_baselines(REPLAY, 161, PF.utc("08:00")) == answer
    assert api.client.get_baselines(REPLAY, 999, PF.at("08:00"))["baselines"] == {
        "all_days": None, "same_weekday": None,
    }
    fails("invalid_request", lambda: api.client.get_baselines(REPLAY, 161, PF.at("08:05")))


def test_trend(api):
    answer = api.client.get_trend(REPLAY, 161, PF.at("08:15"))
    trend = answer["trend"]
    assert (trend["status"], trend["batch_version"], trend["series_end"]) == (
        "available", "v1", "2025-03-31T12:00:00+00:00",
    )
    assert [(p["previous_count"], p["current_count"], p["gradient"]) for p in trend["pairs"]] == [(2, 5, 0.2)]
    insufficient = api.client.get_trend(REPLAY, 230, PF.at("08:15"))["trend"]
    assert (insufficient["status"], insufficient["reason"]) == ("insufficient_data", "coverage_gap")
    assert api.client.get_trend(REPLAY, 161, PF.at("07:00"))["trend"] == {
        "status": "unavailable", "reason": "no_published_trend",
    }


def test_traffic_keeps_null_apart_from_zero(api):
    answer = api.client.get_traffic(REPLAY, PF.at("08:06"))
    assert (answer["as_of"], answer["window_start"]) == ("2025-03-31T08:06:00-04:00", "2025-03-31T07:06:00-04:00")
    zones = {z["zone_id"]: (z["pickup_trip_count_60m"], z["final_minutes"], z["coverage"]) for z in answer["zones"]}
    assert zones[161] == (1, 0, "partial")  # phút 08:05 còn mở vì mốc đúng 08:05
    assert zones[999] == (None, 0, "partial")  # chưa có bản ghi: không phải 0
    fails("invalid_request", lambda: api.client.get_traffic(REPLAY, PF.at("08:06") + timedelta(seconds=1)))


def test_daily_pickups(api):
    answer = api.client.get_daily_pickups(REPLAY, PF.DAY)
    assert (answer["status"], answer["batch_version"], answer["b3_status"]) == ("available", "v1", "succeeded")
    assert answer["snapshot_coverage"]["status"] == "pending"
    assert [(r["zone_id"], r["pickup_trip_sum"], r["average_pickup_trips"]) for r in answer["rows"]] == [
        (161, 3, 1.5), (230, 0, None),
    ]
    empty = api.client.get_daily_pickups(REPLAY, "2025-04-01")
    assert (empty["status"], empty["batch_version"], empty["rows"]) == ("unavailable", None, [])
    fails("invalid_request", lambda: api.client.get_daily_pickups(REPLAY, "31/03/2025"))


def test_alerts_only_after_ack(api):
    [alert] = api.client.get_alerts(REPLAY, PF.at("08:00"))["alerts"]
    assert alert["alert_type"] == "baseline_crossing" and alert["trend"]["status"] == "available"
    assert api.client.get_alerts(REPLAY, PF.at("09:00"))["alerts"] == []
    # Ack lỗi thì không được ghi nhận; phát lại cùng ID không nhân đôi.
    api.publisher.inner.failures = 1
    spike = {**alert, "message_id": None, "alert_id": "s1", "evaluated_at": "2025-03-31T12:06:00+00:00"}
    with pytest.raises(ConnectionError):
        api.publisher.publish([spike])
    assert len(api.client.get_alerts(REPLAY, PF.at("08:00"))["alerts"]) == 1
    api.publisher.publish([spike])
    api.publisher.publish([spike, alert])
    ids = [a.get("message_id") or a["alert_id"] for a in api.client.get_alerts(REPLAY, PF.at("08:00"))["alerts"]]
    assert ids == [alert["message_id"], "s1"]


def test_batch_runs(api):
    answer = api.client.get_batch_runs(SCOPE)
    [run] = answer["batch_runs"]
    assert (run["batch_version"], run["publication_status"], run["b1_status"]) == ("v1", "published", "succeeded")
    assert run["cutoff"] == "2025-03-31T09:00:00-04:00" and run["coverage"]["status"] == "pending"
    assert api.client.get_batch_runs("other") == {"scope_id": "other", "batch_runs": []}


# ---------------------------------------------------------------------------
# Lỗi đầu vào và phần không có nguồn
# ---------------------------------------------------------------------------
def raw(api, path):
    try:
        with urlopen(api.url + path, timeout=10) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def test_parameters_are_required_and_strict(api):
    base = f"/replays/{REPLAY}"
    for path in (
        base + "/zones/161/baselines", base + "/zones/161/trend", base + "/traffic", base + "/daily-pickups",
        base + "/alerts", "/batch-runs", base + "/alerts?since=", base + "/alerts?since=x",
        base + "/alerts?since=2025-03-31T08:00:00", base + "/alerts?since=2025-03-31T08:00:00-04:00&extra=1",
        base + "/alerts?since=2025-03-31T08:00:00-04:00&since=2025-03-31T08:00:00-04:00",
        base + "/alerts?since=2025-03-31T12:00:00+00:00",  # '+' chưa mã hóa thành dấu cách
        base + "/zones/abc/trend?as_of=2025-03-31T08:00:00-04:00",
    ):
        status, answer = raw(api, path)
        assert (status, answer["error"]["code"]) == (400, "invalid_request"), path
    assert raw(api, base + "/alerts?since=2025-03-31T12:00:00%2B00:00")[0] == 200
    assert raw(api, base + "/alerts?since=2025-03-31T12:00:00Z")[0] == 200
    fails("not_found", lambda: api.client.get_alerts("other", PF.at("08:00")))
    fails("not_available", lambda: api.client.get_request(REPLAY, "a"))  # không mở phần điều phối


def test_scope_resolution_and_offline_server():
    repository = DS.InMemorySpikeRepository()
    reads = A.ReadService(repository, live=False)
    server, thread, handle = serve(reads)
    try:
        fails("not_found", lambda: handle.client.get_trend(REPLAY, 161, PF.at("08:00")))  # chưa biết scope
        repository.load_published(published())
        assert handle.client.get_trend(REPLAY, 161, PF.at("08:00"))["scope_id"] == SCOPE  # bản công bố duy nhất
        for call in (
            lambda: handle.client.get_traffic(REPLAY, PF.at("08:00")),
            lambda: handle.client.get_alerts(REPLAY, PF.at("08:00")),
        ):
            fails("not_available", call)
        other = PF.published_run(2, "v2", scope="history-x")
        repository.load_published(other)
        fails("not_found", lambda: handle.client.get_trend(REPLAY, 161, PF.at("08:00")))  # hai scope: mơ hồ
        reads.scope_id = "history-x"
        assert handle.client.get_trend(REPLAY, 161, PF.at("08:00"))["trend"]["status"] == "unavailable"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


# ---------------------------------------------------------------------------
# run_api.py và run_stream.py --api-port
# ---------------------------------------------------------------------------
def load_script(name):
    spec = importlib.util.spec_from_file_location(f"{name}_api", ROOT / "scripts" / f"{name}.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    return script


def test_run_api_serves_published_output_and_reloads(spark, tmp_path):
    script = load_script("run_api")
    out = tmp_path / "out"
    PF.write_output(spark, out, "v1", baselines=PF.baseline("v1", 161, 32, 1, 4))
    server = script.create_server(script.parse_args(["--batch-output", str(out), "--api-port", "0"]), spark)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = DispatchClient(f"http://127.0.0.1:{server.server_address[1]}")
        assert [r["batch_version"] for r in client.get_batch_runs(SCOPE)["batch_runs"]] == ["v1"]
        assert client.get_baselines(REPLAY, 161, PF.at("08:00"))["baselines"]["all_days"]["baseline_value"] == 1.0
        PF.write_output(spark, out, "v2", baselines=PF.baseline("v2", 161, 32, 7, 4))
        assert client.get_baselines(REPLAY, 161, PF.at("08:00"))["baselines"]["all_days"]["baseline_value"] == 7.0
        fails("not_available", lambda: client.get_traffic(REPLAY, PF.at("08:00")))
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


def wait_for(condition, what, seconds=120):
    deadline = time.monotonic() + seconds
    while True:
        value = condition()
        if value:
            return value
        assert time.monotonic() < deadline, f"quá thời gian chờ: {what}"
        time.sleep(0.2)


def test_run_stream_with_api_port_dispatches_a_trip_over_http(spark, tmp_path, monkeypatch):
    script = load_script("run_stream")
    out = tmp_path / "batch"
    rows, series = PF.gradients("v1", 161, "08:00", [2, 5])
    PF.write_output(
        spark, out, "v1", baselines=PF.baseline("v1", 161, 32, 1, 4), gradient_rows=rows, series=[series]
    )
    events = tmp_path / "events"
    events.mkdir()
    (events / "batch-0.jsonl").write_text(
        "".join(json.dumps(AF.ride(r, AF.local("08:01"))) + "\n" for r in ("A", "B")), encoding="utf-8"
    )
    servers, errors, result = [], [], []
    original = A.start_server

    def capture(*args, **kwargs):
        server, thread = original(*args, **kwargs)
        servers.append(server)
        return server, thread

    monkeypatch.setattr(A, "start_server", capture)
    monkeypatch.setattr(SparkSession, "stop", lambda self: None)

    def run_script():
        try:
            result.append(script.main([
                "--replay-id", REPLAY, "--source", "files", "--input-dir", str(events),
                "--checkpoint-root", str(tmp_path / "ckpt"), "--queries", "alerts,lifecycle,matching",
                "--batch-output", str(out), "--zones", "161", "--extension-seconds", "120",
                "--initial-wait-seconds", "3600", "--clock-start", AF.local("08:02"), "--clock-speed", "0.001",
                "--trigger", "1 seconds", "--api-port", "0", "--timeout", "240",
                "--conf", "spark.sql.shuffle.partitions=2",
            ]))
        except BaseException as error:  # đưa lỗi của luồng về test
            errors.append(error)

    thread = threading.Thread(target=run_script, daemon=True)
    thread.start()
    try:
        server = wait_for(lambda: servers or errors, "máy chủ API")[0]
        assert not errors, errors
        client = DispatchClient(f"http://127.0.0.1:{server.server_address[1]}")

        def proposed():
            try:
                answer = client.get_request(REPLAY, "A")
            except M.DispatchError:
                return None
            return answer if answer["status"] == "proposed" else None

        mine = wait_for(proposed, "đề xuất A–B")
        client.submit_consent(REPLAY, "A", "ref-A", mine["version"], "a1")
        done = client.submit_consent(REPLAY, "B", "ref-B", client.get_request(REPLAY, "B")["version"], "b1")
        assert (done["status"], done["trip"]["request_ids"]) == ("dispatched", ["A", "B"])
        assert client.get_trip(REPLAY, done["trip"]["trip_id"])["trip"]["trip_mode"] == "shared"
        # Phần đọc chạy trên cùng kho với truy vấn stream và bản công bố đã nạp.
        alerts = wait_for(lambda: client.get_alerts(REPLAY, PF.at("07:00") - timedelta(days=3650))["alerts"],
                          "cảnh báo")
        assert (alerts[0]["request_count"], alerts[0]["trend"]["batch_version"]) == (2, "v1")
        traffic = wait_for(
            lambda: client.get_traffic(REPLAY, PF.at("08:02"))["zones"], "bản ghi phút"
        )
        assert [z["zone_id"] for z in traffic] == [161]
        assert client.get_baselines(REPLAY, 161, PF.at("08:00"))["baselines"]["all_days"]["batch_version"] == "v1"
    finally:
        for query in spark.streams.active:
            query.stop()
        thread.join(timeout=120)
    assert not thread.is_alive() and not errors and result == [0]
    with pytest.raises(Exception):  # API đóng cùng tiến trình
        DispatchClient(f"http://127.0.0.1:{server.server_address[1]}", timeout=2).get_batch_runs(SCOPE)
