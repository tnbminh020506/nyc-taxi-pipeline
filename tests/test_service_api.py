# Sơ đồ · API điều phối | Mạnh | Gọi DispatchClient tới máy chủ thật trên cổng do hệ điều hành chọn.
#
# T0 = 31/03/2025 12:00:00 UTC; đồng hồ cố định, mặc định T0+30. Hạn ban đầu 180 s, gia hạn 120 s.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_service_api.py
from __future__ import annotations

import json
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from nyc_taxi_pipeline.pipeline.service import api as A  # noqa: E402
from nyc_taxi_pipeline.pipeline.service.client import DispatchClient  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import ride_matching as M  # noqa: E402
from test_ride_matching import R, at, req, snapshot  # noqa: E402

CONFIG = M.MatchingConfig(extension_duration=timedelta(seconds=120))


@pytest.fixture
def api():
    """Kho có A–B và C–D ghép được từng cặp, "solo" ở xa; máy chủ HTTP thật."""
    repository = M.InMemoryMatchingRepository()
    repository.register_requests(
        [
            req("A"), req("B", 1, pickup=50),
            req("C", 2, pickup=5000, dropoff=5000), req("D", 3, pickup=5050, dropoff=5000),
            req("solo", 4, pickup=20000, dropoff=20000),
        ],
        CONFIG.initial_wait,
    )
    clock = M.FixedClock(at(30))
    M.matching_tick(repository, clock, CONFIG)
    service = A.DispatchService(repository, clock, CONFIG)
    server, thread = A.start_server(service)
    try:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        yield SimpleNamespace(
            repository=repository, clock=clock, service=service, url=url, client=DispatchClient(url)
        )
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)
        assert not thread.is_alive()


def fails(code, call):
    with pytest.raises(M.DispatchError) as error:
        call()
    assert error.value.code == code, error.value
    return error.value


# ---------------------------------------------------------------------------
# 1. Đề xuất → đồng ý → trip ghép
# ---------------------------------------------------------------------------
def test_proposal_consent_trip_flow(api):
    client = api.client
    mine = client.get_request(R, "A")
    assert (mine["status"], mine["version"], mine["trip"]) == ("proposed", 2, None)
    assert mine["proposal"]["request_ids"] == ["A", "B"] and mine["request"]["has_consent"] is False
    first = client.submit_consent(R, "A", "ref-A", mine["version"], "a1")
    assert (first["status"], first["version"], first["trip"]) == ("proposed", 3, None)
    assert "ref-A" not in json.dumps(client.get_request(R, "A"))  # không lộ đồng ý
    second = client.submit_consent(R, "B", "ref-B", client.get_request(R, "B")["version"], "b1")
    trip = second["trip"]
    assert (second["status"], trip["trip_mode"], trip["request_ids"]) == ("dispatched", "shared", ["A", "B"])
    assert second["proposal"]["state"] == "dispatched"
    assert client.get_trip(R, trip["trip_id"])["trip"] == trip
    assert client.get_proposal(R, mine["proposal"]["proposal_id"])["trip"] == trip
    assert client.get_request(R, "A")["trip"] == trip
    assert len(api.repository.list_outbox()) == 1


def test_decide_accept_with_both_consents_and_reject(api):
    client = api.client
    pid = client.get_request(R, "C")["proposal"]["proposal_id"]
    done = client.decide_proposal(R, pid, "accept", 1, "ok", {"C": "ref-C", "D": "ref-D"})
    assert (done["status"], done["version"], done["trip"]["request_ids"]) == ("dispatched", 2, ["C", "D"])
    other = client.get_request(R, "A")["proposal"]["proposal_id"]
    rejected = client.decide_proposal(R, other, "reject", 1, "no")
    assert (rejected["status"], rejected["trip"]) == ("rejected", None)
    assert client.get_request(R, "A")["status"] == client.get_request(R, "B")["status"] == "waiting"
    M.matching_tick(api.repository, api.clock, CONFIG)
    assert client.get_request(R, "A")["status"] == "waiting"  # cặp bị từ chối không được đề xuất lại


# ---------------------------------------------------------------------------
# 2. Sai đồng ý hoặc version: lỗi, trạng thái không đổi
# ---------------------------------------------------------------------------
def test_wrong_consent_or_version_changes_nothing(api):
    client = api.client
    pid = client.get_request(R, "A")["proposal"]["proposal_id"]
    client.submit_consent(R, "A", "ref-A", 2, "a1")
    before = snapshot(api.repository)

    def accept(version=1, key="x", refs=None):
        return client.decide_proposal(R, pid, "accept", version, key, refs)

    for code, call in (
        ("invalid_consent", lambda: accept(refs={"A": "sai", "B": "ref-B"})),
        ("missing_consent", accept),
        ("version_conflict", lambda: accept(version=7, refs={"B": "ref-B"})),
        ("version_conflict", lambda: client.submit_consent(R, "B", "ref-B", 1, "b-old")),
        ("version_conflict", lambda: client.decide_proposal(R, pid, "reject", 9, "r")),
        ("invalid_request", lambda: client.decide_proposal(R, pid, "reject", 1, "r", {"A": "ref-A"})),
        ("invalid_request", lambda: client.decide_proposal(R, pid, "maybe", 1, "r")),
        ("invalid_request", lambda: client.submit_consent(R, "B", "  ", 2, "b")),
        ("invalid_request", lambda: client.submit_consent(R, "B", "ref-B", "2", "b")),
        ("invalid_request", lambda: client.submit_consent(R, "B", "ref-B", 2, "system:commit:x")),
        ("invalid_request", lambda: accept(refs={"B": 5})),
        ("not_found", lambda: client.get_request(R, "Z")),
        ("not_found", lambda: client.get_request("other", "A")),
        ("not_found", lambda: client.get_trip(R, "nope")),
    ):
        fails(code, call)
    assert snapshot(api.repository) == before


# ---------------------------------------------------------------------------
# 3. Retry cùng idempotency_key
# ---------------------------------------------------------------------------
def test_retry_returns_the_same_result(api):
    client = api.client
    first = client.submit_consent(R, "A", "ref-A", 2, "a1")
    second = client.submit_consent(R, "B", "ref-B", 2, "b1")
    trip_id = second["trip"]["trip_id"]
    # Trạng thái đi tiếp (trip hoàn tất, đã quá hạn ban đầu), gọi lại vẫn ra đúng kết quả cũ.
    api.repository.record_dropoff(R, trip_id, "A", at(600))
    api.repository.record_dropoff(R, trip_id, "B", at(600))
    api.clock.advance(1000)
    assert client.submit_consent(R, "A", "ref-A", 2, "a1") == first
    assert client.submit_consent(R, "B", "ref-B", 2, "b1") == second
    assert client.get_trip(R, trip_id)["status"] == "completed"
    fails("idempotency_conflict", lambda: client.submit_consent(R, "A", "khác", 2, "a1"))
    fails("idempotency_conflict", lambda: client.submit_consent(R, "B", "ref-B", 2, "a1"))
    fails("idempotency_conflict", lambda: client.extend_request(R, "A", 2, "a1"))
    assert len(api.repository.list_trips(R)) == 1


def test_retry_of_accept_and_solo_creates_one_trip(api):
    client = api.client
    pid = client.get_request(R, "C")["proposal"]["proposal_id"]
    refs = {"C": "c", "D": "d"}
    first = client.decide_proposal(R, pid, "accept", 1, "k", refs)
    assert client.decide_proposal(R, pid, "accept", 1, "k", refs) == first
    fails("idempotency_conflict", lambda: client.decide_proposal(R, pid, "accept", 1, "k", {"C": "c"}))
    solo = client.start_solo(R, "solo", "alone", 1, "s")
    assert client.start_solo(R, "solo", "alone", 1, "s") == solo
    assert (solo["status"], solo["trip"]["trip_mode"]) == ("dispatched", "solo")
    assert len(api.repository.list_outbox()) == 2 and len(api.repository.list_schedule()) == 3


# ---------------------------------------------------------------------------
# 4. Gia hạn, đi riêng, hết hạn
# ---------------------------------------------------------------------------
def test_expiry_extension_and_solo_transitions(api):
    client = api.client
    pid = client.get_request(R, "A")["proposal"]["proposal_id"]
    fails("invalid_state", lambda: client.extend_request(R, "solo", 1, "early"))  # còn hạn
    fails("invalid_state", lambda: client.start_solo(R, "A", "x", 2, "held"))  # đang được đề xuất
    api.clock.advance(200)  # T0+230: mọi request quá hạn, chưa ai chạy nhịp ghép
    expired = client.get_request(R, "solo")
    assert (expired["status"], expired["version"]) == ("expired", 2)
    assert client.get_proposal(R, pid)["status"] == "cancelled" and api.repository.list_trips(R) == []
    fails("expired", lambda: client.submit_consent(R, "A", "ref-A", 3, "late"))
    fails("expired", lambda: client.decide_proposal(R, pid, "accept", 2, "late2", {"A": "a", "B": "b"}))
    extended = client.extend_request(R, "solo", 2, "e1")
    assert (extended["status"], extended["request"]["deadline"]) == ("waiting", "2025-03-31T12:05:50+00:00")
    fails("invalid_state", lambda: client.extend_request(R, "solo", 3, "e2"))
    done = client.start_solo(R, "solo", "alone", 3, "s1")
    assert done["status"] == "dispatched"
    fails("invalid_state", lambda: client.start_solo(R, "solo", "alone", 4, "s2"))
    fails("invalid_state", lambda: client.extend_request(R, "solo", 4, "e3"))
    fails("invalid_state", lambda: client.submit_consent(R, "solo", "r", 4, "c"))
    # Đi riêng thẳng từ expired.
    assert client.start_solo(R, "A", "alone", 3, "s3")["trip"]["request_ids"] == ["A"]
    assert len(api.repository.list_trips(R)) == 2


# ---------------------------------------------------------------------------
# Lớp HTTP
# ---------------------------------------------------------------------------
def raw(api, path, data=None, content_type="application/json", method=None):
    request = Request(api.url + path, data=data, method=method)
    if data is not None and content_type:
        request.add_header("Content-Type", content_type)
    try:
        with urlopen(request, timeout=10) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def test_http_status_codes_and_strict_input(api, monkeypatch):
    base = f"/replays/{R}/requests/A"
    body = {"consent_reference": "r", "expected_version": 2, "idempotency_key": "h"}
    before = snapshot(api.repository)

    def post(path, value, **kwargs):
        data = value if isinstance(value, bytes) else json.dumps(value).encode()
        status, answer = raw(api, path, data, **kwargs)
        return status, answer["error"]["code"]

    assert raw(api, base)[0] == 200
    for path in ("/", "/replays", f"/replays/{R}/cars/1", base + "/x/y", f"/replays/{R}/requests/"):
        assert raw(api, path)[0] == 404, path
    assert raw(api, base + "/consent")[0] == 405
    assert post(base, body) == (405, "method_not_allowed")
    assert post(base + "/unknown", body) == (404, "not_found")
    assert post(base + "/consent", b"{oops") == (400, "invalid_request")
    assert post(base + "/consent", b"[1]") == (400, "invalid_request")
    assert post(base + "/consent", body, content_type="text/plain") == (415, "invalid_request")
    assert post(base + "/consent", {**body, "extra": 1}) == (400, "invalid_request")
    assert post(base + "/consent", {"expected_version": 2}) == (400, "invalid_request")
    assert post(base + "/consent", b" " * (A.MAX_BODY_BYTES + 1))[0] == 413
    assert post(base + "/consent", {**body, "expected_version": 9}) == (409, "version_conflict")
    assert post(base + "/consent", {**body, "consent_reference": "x" * 201}) == (400, "invalid_request")
    assert raw(api, f"/replays/{R}/requests/Z")[0] == 404
    assert snapshot(api.repository) == before
    # Lỗi ngoài dự kiến: 500, không lộ chi tiết.
    def broken(*args):
        raise RuntimeError("bí mật nội bộ")

    monkeypatch.setattr(api.service, "get_trip", broken)
    status, answer = raw(api, f"/replays/{R}/trips/t")
    assert (status, answer["error"]["code"]) == (500, "internal_error") and "bí mật" not in json.dumps(answer)


def test_ids_with_reserved_characters(api):
    odd = "a b/c?d#é"
    api.repository.register_requests([req(odd, 5, pickup=40000, dropoff=40000)], CONFIG.initial_wait)
    assert api.client.get_request(R, odd)["request"]["request_id"] == odd
    assert api.client.start_solo(R, odd, "ok", 1, "odd")["trip"]["request_ids"] == [odd]
