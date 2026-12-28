"""Mức 1 · Hợp đồng HTTP của API điều phối, gọi qua socket thật với kho trong bộ nhớ.

Chạy: ``python -m pytest tests/pipeline/test_api_http.py -q -m unit``
"""
from __future__ import annotations

import json
import socket
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

from helpers import BASE, T0, FakeStore, http_call, point_at, raw_exchange
from nyc_taxi_pipeline.pipeline.service import api as A
from nyc_taxi_pipeline.pipeline.stream import demand_spikes as DS
from nyc_taxi_pipeline.pipeline.stream import ride_matching as M
from nyc_taxi_pipeline.shared.clock import SharedClock

pytestmark = pytest.mark.unit

REPLAY, SCOPE = "demo", "scope-demo"
CONSENT = {"consent_reference": "ok", "expected_version": 1, "idempotency_key": "k1"}


def _requests():
    far = point_at(*BASE, 5000.0, 0.0)
    for rid, spot in (("A", BASE), ("B", point_at(*BASE, 100.0, 0.0)), ("C", far)):
        yield {"replay_id": REPLAY, "request_id": rid, "scope_id": SCOPE, "requested_at": T0, "pickup_zone_id": 161,
               "pickup_lat": spot[0], "pickup_lon": spot[1], "dropoff_zone_id": 230, "dropoff_lat": 40.70,
               "dropoff_lon": -73.90, "source_duration_seconds": 600, "match_eligible": True,
               "match_ineligible_reason": None}


class Api:
    def __init__(self, simulation=None):
        self.repository = M.InMemoryMatchingRepository()
        self.config = M.MatchingConfig(extension_duration=timedelta(seconds=120))
        self.clock = M.FixedClock(T0 + timedelta(seconds=10))
        self.repository.register_requests(list(_requests()), self.config.initial_wait)
        self.service = A.DispatchService(self.repository, self.clock, self.config)
        self.reads = A.ReadService(DS.InMemorySpikeRepository(), replay_id=REPLAY, scope_id=SCOPE)
        self.server = A.make_server(self.service, "127.0.0.1", 0, reads=self.reads)
        if simulation is not None:
            self.server.simulation = simulation
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.port = self.server.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)

    def call(self, method, path, body=None, **kwargs):
        return http_call(self.base, method, path, body, **kwargs)

    def version(self, rid="A"):
        return self.call("GET", f"/replays/{REPLAY}/requests/{rid}").json["version"]


@pytest.fixture
def api():
    server = Api()
    yield server
    server.close()


def consent(version=1, key="k1", **over):
    return {**CONSENT, "expected_version": version, "idempotency_key": key, **over}


def post(api, path, body, **kwargs):
    return api.call("POST", path, body, **kwargs)


def assert_error(result, status, code):
    assert (result.status, result.error_code) == (status, code), result
    assert set(result.json["error"]) == {"code", "message"}


# ---------------------------------------------------------------------------
# P01, P11: đường dẫn và phương thức
# ---------------------------------------------------------------------------
def test_p01_unknown_paths_and_wrong_methods(api):
    assert_error(api.call("GET", "/nope"), 404, "not_found")
    assert_error(api.call("GET", f"/replays/{REPLAY}/requests"), 404, "not_found")
    assert_error(api.call("GET", f"/replays/{REPLAY}/widgets/A"), 404, "not_found")
    assert_error(api.call("GET", f"/replays/{REPLAY}/requests//consent"), 404, "not_found")
    assert_error(api.call("GET", f"/replays/{REPLAY}/requests/A/consent"), 405, "method_not_allowed")
    assert_error(post(api, f"/replays/{REPLAY}/requests/A", {}), 405, "method_not_allowed")
    assert_error(post(api, f"/replays/{REPLAY}/traffic", {}), 405, "method_not_allowed")
    assert_error(post(api, f"/replays/{REPLAY}/requests/A/dance", {}), 404, "not_found")
    assert api.call("GET", f"/replays/{REPLAY}/requests/A").status == 200


def test_p11_dashboard_routes_do_not_shadow_the_api(api):
    overview = api.call("GET", "/api/dashboard/overview")
    assert overview.status == 200 and overview.json["architecture"] == "v2-parallel" and overview.json["simulation"] is None
    page = api.call("GET", "/dashboard")
    assert page.status in (200, 404)  # có tệp tĩnh thì 200
    assert api.call("GET", "/dashboard/app.js").status in (200, 404)


# ---------------------------------------------------------------------------
# P02: thân và tiêu đề
# ---------------------------------------------------------------------------
def test_p02_body_framing_errors(api):
    path = f"/replays/{REPLAY}/requests/A/consent"
    host = "127.0.0.1"
    no_length = raw_exchange(host, api.port, f"POST {path} HTTP/1.0\r\nContent-Type: application/json\r\n\r\n".encode())
    assert_error(no_length, 400, "invalid_request")
    negative = raw_exchange(host, api.port,
                            f"POST {path} HTTP/1.0\r\nContent-Type: application/json\r\nContent-Length: -1\r\n\r\n".encode())
    assert_error(negative, 400, "invalid_request")
    huge = b"x" * (A.MAX_BODY_BYTES + 1)
    too_big = raw_exchange(host, api.port, (f"POST {path} HTTP/1.0\r\nContent-Type: application/json\r\n"
                                            f"Content-Length: {len(huge)}\r\n\r\n").encode() + huge)
    assert_error(too_big, 413, "invalid_request")
    assert_error(post(api, path, None, raw_body=json.dumps(CONSENT).encode(), headers={"Content-Type": "text/plain"}),
                 415, "invalid_request")
    assert_error(post(api, path, None, raw_body=json.dumps(CONSENT).encode(), headers={}), 415, "invalid_request")
    assert_error(post(api, path, None, raw_body=b"{", headers={"Content-Type": "application/json"}), 400, "invalid_request")
    assert_error(post(api, path, None, raw_body=b"[1, 2]", headers={"Content-Type": "application/json"}),
                 400, "invalid_request")
    assert_error(post(api, path, None, raw_body=b"\xff\xfe", headers={"Content-Type": "application/json"}),
                 400, "invalid_request")
    assert api.version() == 1, "mọi lời gọi hỏng không được đổi trạng thái"


def test_p02_body_exactly_at_the_limit_is_read(api):
    path = f"/replays/{REPLAY}/requests/A/consent"
    padding = " " * (A.MAX_BODY_BYTES - len(json.dumps(CONSENT)))
    result = post(api, path, None, raw_body=(json.dumps(CONSENT) + padding).encode(),
                  headers={"Content-Type": "application/json"})
    assert result.status == 200, result


# ---------------------------------------------------------------------------
# P03, P04, P05, P12: trường thân
# ---------------------------------------------------------------------------
def test_p03_missing_and_unknown_fields_name_the_field(api):
    path = f"/replays/{REPLAY}/requests/A/consent"
    result = post(api, path, {"consent_reference": "x", "idempotency_key": "k"})
    assert_error(result, 400, "invalid_request")
    assert "expected_version" in result.json["error"]["message"]
    result = post(api, path, {**CONSENT, "extra": 1, "other": 2})
    assert_error(result, 400, "invalid_request")
    assert "extra" in result.json["error"]["message"] and "other" in result.json["error"]["message"]
    assert_error(post(api, f"/replays/{REPLAY}/proposals/p/decision", {"decision": "accept"}), 400, "invalid_request")


@pytest.mark.parametrize("value", [True, False, 1.0, "1", None, [1], {"v": 1}])
def test_p04_expected_version_must_be_a_plain_integer(api, value):
    assert_error(post(api, f"/replays/{REPLAY}/requests/A/consent", consent(version=value)), 400, "invalid_request")
    assert api.version() == 1


@pytest.mark.parametrize("key", ["system:q2", "system:", "", "   ", "x" * 201, None, 5])
def test_p05_idempotency_key_rules(api, key):
    assert_error(post(api, f"/replays/{REPLAY}/requests/A/consent", consent(key=key)), 400, "invalid_request")
    assert api.version() == 1


def test_p05_key_of_exactly_200_characters_is_accepted(api):
    assert post(api, f"/replays/{REPLAY}/requests/A/consent", consent(key="k" * 200)).status == 200


@pytest.mark.parametrize("body", [
    {"partner_id": "B", "idempotency_key": "k"},
    {"partner_id": "B", "versions": {"A": 1}, "idempotency_key": "k"},
    {"partner_id": "B", "versions": {"A": 1, "B": 1, "C": 1}, "idempotency_key": "k"},
    {"partner_id": "B", "versions": {"A": "1", "B": 1}, "idempotency_key": "k"},
    {"partner_id": "B", "versions": {"A": True, "B": 1}, "idempotency_key": "k"},
    {"partner_id": "A", "versions": {"A": 1}, "idempotency_key": "k"},
    {"partner_id": "B", "versions": [1, 1], "idempotency_key": "k"},
    {"partner_id": "B", "versions": None, "idempotency_key": "k"},
    {"partner_id": "B", "versions": {"A": -1, "B": 2 ** 70}, "idempotency_key": "k"},
])
def test_p12_reserve_validates_its_body_without_a_500(api, body):
    result = post(api, f"/replays/{REPLAY}/requests/A/reserve", body)
    assert result.status in (400, 409, 422), result
    assert result.status != 500 and result.error_code in {"invalid_request", "version_conflict", "invalid_state"}, result


def test_p12_reserve_happy_path_and_replay_of_the_same_key(api):
    body = {"partner_id": "B", "versions": {"A": 1, "B": 1}, "idempotency_key": "q2:x"}
    first = post(api, f"/replays/{REPLAY}/requests/A/reserve", body)
    again = post(api, f"/replays/{REPLAY}/requests/B/reserve", {**body, "partner_id": "A"})
    assert first.status == 200 and first.json["proposal"]["request_ids"] == ["A", "B"], first
    assert again.status == 200 and again.json == first.json, "cùng khóa, cùng cặp: trả đúng kết quả cũ"
    far = post(api, f"/replays/{REPLAY}/requests/A/reserve",
               {"partner_id": "C", "versions": {"A": 2, "C": 1}, "idempotency_key": "q2:far"})
    assert far.status in (409, 422), far


# ---------------------------------------------------------------------------
# P06: định danh lạ trong đường dẫn
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("encoded", ["A%2FB", "%E2%9C%93", "a%20b", "..%2F..%2Fetc", "A%00B", "%F0%9F%9A%95"])
def test_p06_odd_identifiers_do_not_reach_other_routes(api, encoded):
    result = api.call("GET", f"/replays/{REPLAY}/requests/{encoded}")
    assert_error(result, 404, "not_found")
    assert_error(api.call("GET", f"/replays/{encoded}/requests/A"), 404, "not_found")
    assert_error(post(api, f"/replays/{REPLAY}/requests/{encoded}/consent", consent()), 404, "not_found")


def test_p06_identifier_longer_than_200_is_invalid(api):
    assert_error(api.call("GET", f"/replays/{REPLAY}/requests/{'x' * 201}"), 400, "invalid_request")
    assert api.call("GET", f"/replays/{REPLAY}/requests/{'x' * 200}").status == 404


# ---------------------------------------------------------------------------
# P07: tham số của API đọc
# ---------------------------------------------------------------------------
WINDOW = "2025-03-31T08:00:00-04:00"
READ_CASES = {
    "duplicate param": f"/replays/{REPLAY}/traffic?as_of=2025-03-31T08:00:00%2B00:00&as_of=2025-03-31T09:00:00%2B00:00",
    "plus not encoded": f"/replays/{REPLAY}/traffic?as_of=2025-03-31T08:00:00+00:00",
    "missing param": f"/replays/{REPLAY}/traffic",
    "extra param": f"/replays/{REPLAY}/traffic?as_of=2025-03-31T08:00:00%2B00:00&x=1",
    "wrong param name": f"/replays/{REPLAY}/traffic?since=2025-03-31T08:00:00%2B00:00",
    "no offset": f"/replays/{REPLAY}/traffic?as_of=2025-03-31T08:00:00",
    "not a minute": f"/replays/{REPLAY}/traffic?as_of=2025-03-31T08:00:30%2B00:00",
    "window off grid": f"/replays/{REPLAY}/zones/161/baselines?window_start=2025-03-31T08:05:00%2B00:00",
    "zone not a number": f"/replays/{REPLAY}/zones/abc/baselines?window_start=2025-03-31T08:00:00%2B00:00",
    "zone zero": f"/replays/{REPLAY}/zones/0/trend?as_of=2025-03-31T08:00:00%2B00:00",
    "zone negative": f"/replays/{REPLAY}/zones/-5/trend?as_of=2025-03-31T08:00:00%2B00:00",
    "zone too large": f"/replays/{REPLAY}/zones/99999999999/trend?as_of=2025-03-31T08:00:00%2B00:00",
    "zone float": f"/replays/{REPLAY}/zones/1.5/trend?as_of=2025-03-31T08:00:00%2B00:00",
    "bad date": f"/replays/{REPLAY}/daily-pickups?date=31/03/2025",
    "date with time": f"/replays/{REPLAY}/daily-pickups?date=2025-03-31T00:00:00",
    "bad since": f"/replays/{REPLAY}/alerts?since=yesterday",
    "empty value": f"/replays/{REPLAY}/alerts?since=",
}


@pytest.mark.parametrize("name", sorted(READ_CASES))
def test_p07_bad_read_parameters_are_400(api, name):
    result = api.call("GET", READ_CASES[name])
    assert_error(result, 400, "invalid_request")


def test_p07_good_read_parameters_do_not_500(api):
    for path in (f"/replays/{REPLAY}/traffic?as_of=2025-03-31T08:00:00%2B00:00",
                 f"/replays/{REPLAY}/zones/161/trend?as_of=2025-03-31T08:00:00Z",
                 f"/replays/{REPLAY}/daily-pickups?date=2025-03-31", f"/replays/{REPLAY}/alerts?since=2025-03-31T00:00:00Z",
                 f"/batch-runs?scope_id={SCOPE}"):
        assert api.call("GET", path).status in (200, 404), path
    assert_error(api.call("GET", "/replays/other/traffic?as_of=2025-03-31T08:00:00%2B00:00"), 404, "not_found")


# ---------------------------------------------------------------------------
# P08: điều khiển đồng hồ mô phỏng
# ---------------------------------------------------------------------------
@pytest.fixture
def sim_api():
    clock = SharedClock(FakeStore())
    clock.initialize(T0, 1, ["w"])
    clock.ready(["w"])
    server = Api(simulation=clock)
    yield server, clock
    server.close()


@pytest.mark.parametrize("raw", [b'{"speed": 0}', b'{"speed": -1}', b'{"speed": NaN}', b'{"speed": Infinity}',
                                 b'{"speed": "inf"}', b'{"speed": "5"}', b'{"speed": true}', b'{"speed": null}',
                                 b'{}', b'{"speed": 2, "x": 1}', b'{"x": 1}'])
def test_p08_bad_speed_is_400(sim_api, raw):
    server, clock = sim_api
    result = server.call("POST", "/simulation/speed", None, raw_body=raw, headers={"Content-Type": "application/json"})
    assert_error(result, 400, "invalid_request")
    assert clock.state()["speed"] == 1


def test_p08_speed_without_body_and_unknown_command(sim_api):
    server, clock = sim_api
    assert_error(server.call("POST", "/simulation/speed", None, raw_body=b"", headers={}), 400, "invalid_request")
    assert_error(server.call("POST", "/simulation/warp", {}), 404, "not_found")
    assert_error(server.call("POST", "/simulation/start", {"x": 1}), 400, "invalid_request")


def test_p08_lifecycle_errors_are_409(sim_api):
    server, clock = sim_api
    path = f"/replays/{REPLAY}/requests/A/consent"
    assert_error(post(server, path, consent()), 409, "invalid_state")  # READY, chưa chạy
    assert server.call("POST", "/simulation/start", {}).status == 200
    assert_error(server.call("POST", "/simulation/start", {}), 409, "invalid_state")
    assert_error(server.call("POST", "/simulation/resume", {}), 409, "invalid_state")
    assert server.call("POST", "/simulation/speed", {"speed": 5}).status == 200
    assert server.call("GET", "/simulation/status").json["speed"] == 5
    assert post(server, path, consent()).status == 200
    assert server.call("POST", "/simulation/pause", {}).status == 200
    assert_error(post(server, f"/replays/{REPLAY}/requests/B/consent", consent(key="k2")), 409, "invalid_state")
    clock.finish()
    assert_error(post(server, f"/replays/{REPLAY}/requests/B/consent", consent(key="k3")), 409, "invalid_state")
    assert_error(server.call("POST", "/simulation/start", {}), 409, "invalid_state")
    assert server.call("GET", f"/replays/{REPLAY}/requests/B").status == 200, "đọc vẫn được khi đồng hồ đã dừng"


def test_p08_rejection_while_stopped_does_not_poison_the_connection(sim_api):
    """Phản hồi 409 được gửi trước khi đọc thân: client phải nhận được trọn vẹn, không bị RST."""
    server, clock = sim_api
    body = json.dumps(consent()).encode()
    for _ in range(30):
        result = post(server, f"/replays/{REPLAY}/requests/A/consent", None, raw_body=body * 40,
                      headers={"Content-Type": "application/json"})
        assert_error(result, 409, "invalid_state")


@pytest.mark.xfail(strict=True, reason="BUG-13: speed vô hạn lớn (1e300) được nhận rồi làm clock.now() tràn số, API hỏng không phục hồi được")
def test_p08_absurd_speed_is_refused_or_survivable(sim_api):
    server, clock = sim_api
    server.call("POST", "/simulation/speed", {"speed": 1e300})
    server.call("POST", "/simulation/start", {})
    time.sleep(0.05)
    status = server.call("GET", "/simulation/status")
    again = server.call("POST", "/simulation/speed", {"speed": 1})
    assert status.status != 500 and again.status == 200, (status, again)


# ---------------------------------------------------------------------------
# P09: kết nối im lặng
# ---------------------------------------------------------------------------
def test_p09_slowloris_does_not_starve_normal_clients(api):
    assert api.server.RequestHandlerClass.timeout == 30
    idle = []
    for _ in range(50):
        sock = socket.create_connection(("127.0.0.1", api.port), timeout=45)
        sock.sendall(b"GET /replays/demo/requests/A HTTP/1.0\r\nHost: x\r\n")  # chưa kết thúc tiêu đề
        idle.append((sock, time.monotonic()))
    latencies, errors = [], []

    def client():
        for _ in range(5):
            started = time.monotonic()
            try:
                result = api.call("GET", f"/replays/{REPLAY}/requests/A", timeout=5)
                assert result.status == 200
            except Exception as error:  # noqa: BLE001
                errors.append(repr(error))
            latencies.append(time.monotonic() - started)

    threads = [threading.Thread(target=client) for _ in range(20)]
    for thread in threads:
        thread.start()
        time.sleep(0.05)  # vào lần lượt: đợt kết nối đồng thời được kiểm riêng ở P13
    for thread in threads:
        thread.join(30)
    assert not errors, errors[:3]
    print(f"\nP09: {len(latencies)} lời gọi, chậm nhất {max(latencies) * 1000:.0f} ms")
    assert max(latencies) < 1.0
    # kết nối im phải bị máy chủ đóng sau timeout 30 s của handler
    deadline = idle[0][1] + 40
    closed = 0
    for sock, _ in idle:
        sock.settimeout(max(0.1, deadline - time.monotonic()))
        try:
            closed += sock.recv(1024) == b""
        except ConnectionResetError:
            closed += 1
        except socket.timeout:
            pass
        finally:
            sock.close()
    print(f"P09: {closed}/50 kết nối im bị đóng sau {time.monotonic() - idle[0][1]:.1f} s")
    assert closed == 50, "kết nối im còn sống quá 40 s"


@pytest.mark.xfail(strict=True, reason="BUG-14: ThreadingHTTPServer giữ backlog mặc định 5, đợt kết nối đồng thời bị bỏ SYN và chờ 1-3 s")
def test_p13_burst_of_connections_is_served_within_a_second(api):
    """P13: 100 client cùng kết nối một lúc. ``request_queue_size`` mặc định là 5."""
    print(f"\nP13: request_queue_size = {api.server.request_queue_size}")
    latencies = []
    lock = threading.Lock()

    def one(_):
        started = time.monotonic()
        result = api.call("GET", f"/replays/{REPLAY}/requests/A", timeout=15)
        with lock:
            latencies.append((time.monotonic() - started, result.status))

    from helpers import run_threads

    run_threads(100, one, timeout=60)
    slow = [t for t, _ in latencies if t > 1.0]
    print(f"P13: chậm nhất {max(t for t, _ in latencies):.2f} s, {len(slow)}/100 lời gọi quá 1 s")
    assert all(status == 200 for _, status in latencies) and not slow


# ---------------------------------------------------------------------------
# P10: lỗi bất ngờ
# ---------------------------------------------------------------------------
def test_p10_unexpected_exception_is_500_without_internals(api, monkeypatch):
    def boom(self, replay_id, request_id):
        raise RuntimeError("mật khẩu=hunter2 /srv/app/secret.py")

    monkeypatch.setattr(A.DispatchService, "get_request", boom)
    result = api.call("GET", f"/replays/{REPLAY}/requests/A")
    assert_error(result, 500, "internal_error")
    text = result.raw.decode("utf-8")
    assert "hunter2" not in text and "Traceback" not in text and "secret.py" not in text
    assert api.call("GET", f"/replays/{REPLAY}/requests/B").status == 500  # vẫn phục vụ tiếp
    monkeypatch.undo()
    assert api.call("GET", f"/replays/{REPLAY}/requests/B").status == 200


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
