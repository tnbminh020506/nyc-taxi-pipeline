"""Mức 1 · Vòng ``propose_one`` của Q2 với session HTTP giả: phản hồi nào dẫn tới hành vi nào.

``time.monotonic`` của module ``h3_matching`` được thay bằng đồng hồ giả để đo thời gian chờ thử lại
mà không phải ngủ.

Chạy: ``python -m pytest tests/pipeline/test_q2_propose.py -q -m unit``
"""
from __future__ import annotations

import hashlib
import json
from datetime import timedelta
from types import SimpleNamespace

import pytest
import requests

from helpers import (BASE, T0, FakeClock, FakeResponse, FakeSession, error_response, point_at, rejected_event,
                     state_event)
from nyc_taxi_pipeline.pipeline.stream import h3_matching as h3m
from nyc_taxi_pipeline.pipeline.stream.h3_matching import InMemoryH3Matcher

pytestmark = pytest.mark.unit

API = "http://api:8080"
NOW = T0 + timedelta(seconds=30)
NEAR = point_at(*BASE, 40.0, 0.0)


@pytest.fixture
def clock(monkeypatch):
    fake = FakeClock()
    monkeypatch.setattr(h3m, "time", SimpleNamespace(monotonic=fake.monotonic))
    return fake


def pair(extra=()):
    """A (mới hơn) và B (cũ hơn) ghép được với nhau; thêm các request khác nếu cần."""
    m = InMemoryH3Matcher("s", "r")
    m.apply_states([state_event("A", 1, requested_at=T0 + timedelta(seconds=5)),
                    state_event("B", 1, pickup=NEAR, requested_at=T0), *extra])
    return m


def only_queue(m, *ids):
    """Chỉ giữ ``ids`` trong hàng đợi anchor."""
    m.clear_work()
    for rid in ids:
        m._enqueue(rid)
    return m


# ---------------------------------------------------------------------------
# Q01, Q09: yêu cầu gửi đi và khóa idempotency
# ---------------------------------------------------------------------------
def test_q01_success_removes_anchor_and_posts_the_pair(clock):
    m = only_queue(pair(), "A")
    session = FakeSession(FakeResponse(200, {"status": "proposed"}))
    assert m.propose_one(API, NOW, session) is True
    call = session.calls[0]
    assert call["url"] == f"{API}/replays/r/requests/A/reserve" and call["timeout"] == 10
    assert call["json"]["partner_id"] == "B" and call["json"]["versions"] == {"A": 1, "B": 1}
    assert m.pending_count == 0


def test_q09_idempotency_key_depends_only_on_versions():
    versions = {"A": 1, "B": 3}
    expected = "q2:" + hashlib.sha256(json.dumps(versions, sort_keys=True).encode()).hexdigest()
    keys = set()
    for anchor, partner in (("A", "B"), ("B", "A")):  # cùng cặp, khác chiều anchor
        m = InMemoryH3Matcher("s", "r")
        m.apply_states([state_event("A", 1, requested_at=T0 + timedelta(seconds=5)),
                        state_event("B", 3, pickup=NEAR, requested_at=T0)])
        session = FakeSession()
        only_queue(m, anchor)
        m.propose_one(API, NOW, session)
        keys.add(session.calls[0]["json"]["idempotency_key"])
    assert keys == {expected}
    # đổi version thì khóa phải đổi
    other = "q2:" + hashlib.sha256(json.dumps({"A": 2, "B": 3}, sort_keys=True).encode()).hexdigest()
    assert other != expected


# ---------------------------------------------------------------------------
# Q02: lỗi hạ tầng
# ---------------------------------------------------------------------------
INFRA_FAILURES = [requests.ConnectionError("từ chối kết nối"), requests.Timeout("quá giờ"),
                  error_response(404, "not_found"), error_response(500, "internal_error"),
                  error_response(503, "unavailable")]


@pytest.mark.parametrize("failure", INFRA_FAILURES, ids=["connect", "timeout", "404", "500", "503"])
def test_q02_infrastructure_failure_requeues_after_one_second(clock, failure):
    m = only_queue(pair(), "A")
    session = FakeSession(failure)
    assert m.propose_one(API, NOW, session) is True
    assert m.pending_count == 1 and m.retry_after["A"] == pytest.approx(clock.value + 1.0)
    assert m.propose_one(API, NOW, session) is False and len(session.calls) == 1, "chưa tới hạn thì không gọi lại"


def test_q02_retry_delay_never_grows(clock):
    """Ghi nhận: thử lại cố định 1 s, không tăng dần. Khi API quá tải, mọi anchor cùng dội lại mỗi giây."""
    m = only_queue(pair(), "A")
    session = FakeSession(error_response(503, "unavailable"))
    delays = []
    for _ in range(8):
        assert m.propose_one(API, NOW, session) is True
        delays.append(round(m.retry_after["A"] - clock.value, 6))
        clock.advance(1.01)
    assert delays == [1.0] * 8 and len(session.calls) == 8


# ---------------------------------------------------------------------------
# Q03, Q04: xung đột trả về từ API
# ---------------------------------------------------------------------------
def test_q03_pair_rejected_chooses_another_candidate(clock):
    third = state_event("C", 1, pickup=point_at(*BASE, 60.0, 90.0), requested_at=T0 + timedelta(seconds=1))
    m = only_queue(pair([third]), "A")
    session = FakeSession(error_response(409, "pair_rejected"), FakeResponse(200, {}))
    assert m.propose_one(API, NOW, session) is True
    assert ("A", "B") in m.rejected_pairs and m.pending_count == 1
    assert m.propose_one(API, NOW, session) is True
    assert [c["json"]["partner_id"] for c in session.calls] == ["B", "C"]


@pytest.mark.parametrize("code", ["version_conflict", "invalid_state", "partner_unavailable", "already_reserved"])
def test_q04_conflicts_retry_the_same_partner_every_quarter_second(clock, code):
    """Ghi nhận (BUG-04, mức thấp): không có giới hạn số lần thử, không đổi ứng viên, không backoff.

    ``partner_unavailable`` và ``already_reserved`` không có nơi nào sinh ra trong code API.
    """
    m = only_queue(pair(), "A")
    session = FakeSession(error_response(409, code))
    start = clock.value
    while clock.value - start < 10.0:
        m.propose_one(API, NOW, session)
        clock.advance(0.01)
    posts = len(session.calls)
    print(f"\nQ04 {code}: {posts} lần POST trong 10 s mô phỏng")
    assert {c["json"]["partner_id"] for c in session.calls} == {"B"}
    assert 36 <= posts <= 42, "một lần mỗi 0,25 s, không dừng"


# ---------------------------------------------------------------------------
# Q05, Q06: mã lỗi khác
# ---------------------------------------------------------------------------
OTHER_409_422 = [(409, "expired"), (422, "not_eligible"), (422, "too_far"), (422, "not_dispatchable"),
                 (409, "lease_conflict"), (409, "idempotency_conflict"), (409, "missing_consent")]


@pytest.mark.parametrize("status, code", [
    pytest.param(s, c, marks=pytest.mark.xfail(
        strict=True, reason="BUG-03: anchor rơi khỏi hàng đợi khi API trả mã lỗi do partner (không thử lại với ứng viên khác)"))
    for s, c in OTHER_409_422
])
def test_q05_other_conflicts_must_not_lose_the_anchor(clock, status, code):
    third = state_event("C", 1, pickup=point_at(*BASE, 60.0, 90.0), requested_at=T0 + timedelta(seconds=1))
    m = only_queue(pair([third]), "A")
    assert m.propose_one(API, NOW, FakeSession(error_response(status, code))) is True
    assert "A" in m.queued, f"{code}: A không còn trong hàng đợi nên không bao giờ thử với C"


@pytest.mark.parametrize("status", [
    pytest.param(s, marks=pytest.mark.xfail(strict=True, reason="BUG-02: propose_one ném HTTPError với 4xx khác, worker q2 sập"))
    for s in (400, 401, 403)
])
def test_q06_client_error_must_not_crash_the_worker(clock, status):
    m = only_queue(pair(), "A")
    m.propose_one(API, NOW, FakeSession(error_response(status, "invalid_request")))  # không được ném


def test_q06_worker_loop_has_no_guard_around_propose_one():
    """Bằng chứng cấu trúc: vòng q2 của worker gọi ``propose_one`` trực tiếp, ngoại lệ thoát ra khỏi ``main``."""
    import inspect

    from nyc_taxi_pipeline.pipeline import dispatch_worker

    source = inspect.getsource(dispatch_worker.main)
    call = source.index("matcher.propose_one")
    window = source[max(0, call - 400): call + 200]
    assert "try:" not in window and "except" not in window


# ---------------------------------------------------------------------------
# Q07, Q08, Q10, Q11
# ---------------------------------------------------------------------------
def test_q07_no_partner_then_late_arrival_is_matched_from_either_side(clock):
    session = FakeSession()
    m = InMemoryH3Matcher("s", "r")
    m.apply_states([state_event("A", 1, requested_at=T0)])
    assert m.propose_one(API, NOW, session) is True and session.calls == [] and m.pending_count == 0
    # B đến sau, requested_at muộn hơn: B là anchor và tìm thấy A
    m.apply_states([state_event("B", 1, pickup=NEAR, requested_at=T0 + timedelta(seconds=9))])
    assert m.propose_one(API, NOW, session) is True
    assert session.calls[0]["url"].endswith("/requests/B/reserve") and session.calls[0]["json"]["partner_id"] == "A"
    # B đến trước nhưng requested_at muộn hơn A: A (đến sau) vẫn chọn B làm partner
    m = InMemoryH3Matcher("s", "r")
    m.apply_states([state_event("B", 1, pickup=NEAR, requested_at=T0 + timedelta(seconds=9))])
    m.propose_one(API, NOW, session)
    m.apply_states([state_event("A", 1, requested_at=T0)])
    session2 = FakeSession()
    m.propose_one(API, NOW, session2)
    assert session2.calls[0]["json"]["partner_id"] == "B"


def test_q08_clear_work_drops_every_anchor_until_new_events(clock):
    """Ghi nhận (BUG-08, mức thấp): sau ``clear_work`` request cũ chỉ còn là ứng viên, không bao giờ là anchor nữa."""
    m = pair()
    assert m.clear_work() == 2 and m.pending_count == 0
    session = FakeSession()
    assert m.propose_one(API, NOW, session) is False and session.calls == []
    m.apply_states([state_event("C", 1, pickup=point_at(*BASE, 70.0, 180.0), requested_at=T0 + timedelta(seconds=7))])
    assert m.propose_one(API, NOW, session) is True
    assert session.calls[0]["url"].endswith("/requests/C/reserve") and session.calls[0]["json"]["partner_id"] == "B"
    assert m.pending_count == 0, "A và B không quay lại hàng đợi"


def test_q10_future_anchor_waits_without_being_lost(clock):
    m = InMemoryH3Matcher("s", "r")
    m.apply_states([state_event("A", 1, requested_at=NOW + timedelta(seconds=30)), state_event("B", 1, pickup=NEAR)])
    only_queue(m, "A")
    session = FakeSession()
    assert m.propose_one(API, NOW, session) is False and session.calls == []
    assert m.pending_count == 1 and m.retry_after["A"] == pytest.approx(clock.value + 0.5)
    assert m.propose_one(API, NOW + timedelta(seconds=40), session) is False  # chưa tới retry_after
    clock.advance(0.6)
    assert m.propose_one(API, NOW + timedelta(seconds=40), session) is True and len(session.calls) == 1


def test_q11_failing_api_is_hit_once_per_anchor_per_second(clock):
    m = InMemoryH3Matcher("s", "r")
    spots = [point_at(*BASE, 5.0 * i, 0.0) for i in range(50)]
    m.apply_states([state_event(f"r{i:02d}", 1, pickup=spots[i], requested_at=T0 + timedelta(milliseconds=i))
                    for i in range(50)])
    session = FakeSession(error_response(503, "unavailable"))
    for _ in range(500):  # đúng vòng ``for _ in range(limit)`` của worker
        if not m.propose_one(API, NOW, session):
            break
    assert len(session.calls) == 50
    clock.advance(0.5)
    assert m.propose_one(API, NOW, session) is False and len(session.calls) == 50
    clock.advance(0.6)
    assert m.propose_one(API, NOW, session) is True


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
