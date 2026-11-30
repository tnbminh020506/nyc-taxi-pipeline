# 2.3 | Mạnh | Kiểm tra Stream 3: kho ghép chuyến, quy tắc, vòng hạn chờ và truy vấn matching.
#
# T0 = 31/03/2025 12:00:00 UTC (08:00 New York). Thời gian trong test ghi theo giây sau T0. Hạn ban đầu
# 180 giây. Vị trí ghi theo mét: điểm đón và điểm đến dịch theo hướng bắc từ hai điểm gốc cách nhau ~7 km,
# nên khoảng cách giữa hai request đúng bằng hiệu số mét.
#
# Cách chạy
#   MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W):/workspace" nyc-taxi-spark:dev \
#       python3 -m pytest -p no:cacheprovider -q tests/test_ride_matching.py
from __future__ import annotations

import importlib.util
import json
import math
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

import archive_fixtures as AF  # noqa: E402
from ingestion_contract import FakePublisher, publish_dropoff, publish_pickup  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import ride_matching as M  # noqa: E402

R = "demo-01"
SCOPE = "replay-demo-01"
T0 = datetime(2025, 3, 31, 12, 0, tzinfo=timezone.utc)
WAIT = timedelta(seconds=180)


# ---------------------------------------------------------------------------
# Dựng đầu vào
# ---------------------------------------------------------------------------
def at(seconds):
    return T0 + timedelta(seconds=seconds)


def north(meters):
    """Số độ vĩ tương ứng một đoạn ``meters`` dọc kinh tuyến."""
    return math.degrees(meters / M.EARTH_RADIUS_M)


def req(request_id, seconds=0, pickup=0, dropoff=0, zone=161, duration=600, **over):
    row = {
        "replay_id": R, "request_id": request_id, "scope_id": SCOPE, "requested_at": at(seconds),
        "pickup_zone_id": zone, "pickup_lat": 40.75 + north(pickup), "pickup_lon": -73.98,
        "dropoff_zone_id": 230, "dropoff_lat": 40.69 + north(dropoff), "dropoff_lon": -73.95,
        "source_duration_seconds": duration, "match_eligible": True, "match_ineligible_reason": None,
    }
    row.update(over)
    return row


def make(*requests, wall=None):
    repository = M.InMemoryMatchingRepository(wall=wall or time.monotonic)
    repository.register_requests(list(requests), WAIT)
    return repository


def ver(repository, request_id):
    return repository.get_request(R, request_id)["version"]


def reserve(repository, first, second, now, key=None):
    versions = {r: ver(repository, r) for r in (first, second)}
    return repository.reserve_pair(R, [first, second], now, versions, key or f"r-{first}-{second}-{now}")


def consent(repository, request_id, now, reference=None, key=None):
    reference = reference or f"consent-{request_id}"
    version = ver(repository, request_id)
    return repository.submit_consent(R, request_id, reference, now, version, key or f"c-{request_id}-{version}")


def solo(repository, request_id, now, key=None):
    version = ver(repository, request_id)
    return repository.start_solo(R, request_id, f"solo-{request_id}", now, version, key or f"s-{request_id}")


def states(repository):
    return {r["request_id"]: r["state"] for r in repository.list_requests(R)}


def snapshot(repository):
    return (
        repository.list_requests(R), repository.list_proposals(R), repository.list_trips(R),
        repository.list_outbox(), repository.list_schedule(),
    )


def fails(code, call):
    with pytest.raises(M.DispatchError) as error:
        call()
    assert error.value.code == code, error.value
    return error.value


# ---------------------------------------------------------------------------
# 1. Ví dụ A–E
# ---------------------------------------------------------------------------
def example_requests():
    """A, B cách nhau 100 m (ghép được); C, D, E cách nhau và cách A, B ít nhất 5 km."""
    return [
        req("A", 0), req("B", 10, pickup=100, dropoff=100, duration=720),
        req("C", 20, pickup=5000, dropoff=5000), req("D", 30, pickup=10000, dropoff=10000),
        req("E", 40, pickup=15000, dropoff=15000),
    ]


def check_example(repository):
    trips = repository.list_trips(R)
    assert sorted((t["trip_mode"], tuple(t["request_ids"])) for t in trips) == [
        ("shared", ("A", "B")), ("solo", ("C",)), ("solo", ("D",)), ("solo", ("E",)),
    ]
    outbox = repository.list_outbox()
    assert len(outbox) == 4 and len(repository.list_schedule()) == 5
    [shared] = [row["event"] for row in outbox if row["event"]["trip_mode"] == "shared"]
    assert shared["request_ids"] == ["A", "B"]
    assert states(repository) == dict.fromkeys("ABCDE", "dispatched")
    return trips, shared


def test_example_a_to_e():
    repository = make(*example_requests())
    now = at(60)
    assert [c["request_id"] for c in repository.find_candidates(R, "A", now)] == ["B"]
    assert repository.find_candidates(R, "C", now) == []
    proposal = reserve(repository, "A", "B", now)
    assert consent(repository, "A", now)["trip"] is None  # mới một người đồng ý
    committed = consent(repository, "B", now)
    assert committed["trip"]["request_ids"] == ["A", "B"] and committed["proposal"]["state"] == "dispatched"
    for rid in "CDE":
        assert solo(repository, rid, now)["trip_mode"] == "solo"
    trips, event = check_example(repository)
    # Pickup của trip ghép lấy điểm đón của người chờ lâu nhất (A).
    trip_id = committed["trip"]["trip_id"]
    assert event == {
        "schema_version": 2, "event_id": event["event_id"], "replay_id": R, "scope_id": SCOPE,
        "event_type": "pickup_completed", "event_at": "2025-03-31T12:01:00+00:00",
        "picked_up_at": "2025-03-31T12:01:00+00:00", "source_kind": "dispatch", "trip_id": trip_id,
        "request_ids": ["A", "B"], "trip_mode": "shared", "pickup_zone_id": 161, "pickup_lat": 40.75,
        "pickup_lon": -73.98, "outbox_id": committed["trip"]["outbox_id"],
    }
    assert repository.get_proposal(R, proposal["proposal_id"])["trip_id"] == trip_id
    # ID tất định: kho khác, cùng đầu vào, cùng trip_id và event_id.
    again = make(*example_requests())
    reserve(again, "A", "B", now)
    consent(again, "A", now)
    assert consent(again, "B", now)["trip"]["trip_id"] == trip_id
    assert again.list_outbox()[0]["event"] == event


# ---------------------------------------------------------------------------
# 2, 3. Khoảng cách và thứ tự ứng viên
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "pickup, dropoff, matched",
    [(499, 499, True), (501, 0, False), (0, 501, False), (501, 501, False)],
)
def test_distance_limit(pickup, dropoff, matched):
    first, second = req("A"), req("B", 1, pickup=pickup, dropoff=dropoff)
    measured = M.haversine_m(first["pickup_lat"], first["pickup_lon"], second["pickup_lat"], second["pickup_lon"])
    assert measured == pytest.approx(pickup, abs=0.01)
    repository = make(first, second)
    assert bool(repository.find_candidates(R, "A", at(10))) is matched
    if matched:
        reserve(repository, "A", "B", at(10))
    else:
        fails("too_far", lambda: reserve(repository, "A", "B", at(10)))
        assert states(repository) == {"A": "waiting", "B": "waiting"}


def test_zone_does_not_matter_and_other_rules():
    repository = make(
        req("A", zone=161), req("B", 1, pickup=50, zone=230),  # khác zone nhưng gần: ghép được
        req("bad", 2, match_eligible=False, match_ineligible_reason="missing_pickup_coordinates"),
        req("lie", 3, pickup_lat=None),  # cờ nói ghép được nhưng thiếu tọa độ
        req("scope", 4, scope_id="replay-other"),
        req("future", 100),  # requested_at sau "now" của đồng hồ
        req("other", 5, replay_id="demo-02"),
    )
    assert [c["request_id"] for c in repository.find_candidates(R, "A", at(10))] == ["B"]
    assert repository.get_request(R, "lie")["match_eligible"] is False
    for other in ("bad", "lie", "scope", "future"):
        fails("not_eligible", lambda: reserve(repository, "A", other, at(10)))
    fails("not_found", lambda: repository.reserve_pair(R, ["A", "other"], at(10), {"A": 1, "other": 1}, "x"))
    assert repository.find_candidates(R, "bad", at(10)) == []
    reserve(repository, "A", "B", at(10))


def test_candidate_order():
    # (requested_at, khoảng cách đón, khoảng cách đến, request_id) so với "r".
    others = [
        req("late_close", 50),
        req("early_far", 10, pickup=400, dropoff=400),
        req("p_far", 20, pickup=20), req("p_near", 20, pickup=10, dropoff=300),
        req("d_far", 30, pickup=50, dropoff=20), req("d_near", 30, pickup=50, dropoff=10),
        req("id_b", 40, pickup=60, dropoff=60), req("id_a", 40, pickup=60, dropoff=60),
    ]
    repository = make(req("r", 100), *others)
    assert [c["request_id"] for c in repository.find_candidates(R, "r", at(110))] == [
        "early_far", "p_near", "p_far", "d_near", "d_far", "id_a", "id_b", "late_close",
    ]
    assert [r["request_id"] for r in repository.list_requests(R)][:3] == ["early_far", "p_far", "p_near"]


# ---------------------------------------------------------------------------
# 4. Đồng ý
# ---------------------------------------------------------------------------
def test_both_consents_are_required_and_checked():
    repository = make(req("A"), req("B", 1))
    proposal = reserve(repository, "A", "B", at(10))
    pid = proposal["proposal_id"]

    def commit(version=1, key="k", **refs):
        return repository.commit_dispatch(R, pid, at(20), version, key, consent_references=refs or None)

    before = snapshot(repository)
    fails("missing_consent", commit)
    fails("missing_consent", lambda: commit(A="consent-A"))
    assert snapshot(repository) == before  # lời gọi lỗi không ghi gì, kể cả đồng ý kèm theo
    assert consent(repository, "A", at(20))["trip"] is None
    before = snapshot(repository)
    fails("invalid_consent", lambda: commit(A="sai", B="consent-B"))
    fails("invalid_consent", lambda: commit(B="  "))
    fails("invalid_consent", lambda: commit(B="consent-B", Z="x"))
    fails("version_conflict", lambda: commit(version=0, B="consent-B"))
    assert snapshot(repository) == before
    # submit_consent: version cũ, đồng ý rỗng, request không tồn tại.
    fails("version_conflict", lambda: repository.submit_consent(R, "B", "consent-B", at(20), 1, "c1"))
    fails("invalid_consent", lambda: repository.submit_consent(R, "B", "", at(20), ver(repository, "B"), "c2"))
    fails("not_found", lambda: repository.submit_consent(R, "Z", "x", at(20), 1, "c3"))
    assert snapshot(repository) == before
    # Người thứ hai đồng ý: chốt ngay trong cùng lời gọi.
    result = consent(repository, "B", at(20))
    assert result["trip"]["trip_mode"] == "shared" and result["request"]["state"] == "dispatched"
    fails("invalid_state", lambda: consent(repository, "A", at(21)))


def test_commit_with_consent_in_the_call():
    repository = make(req("A"), req("B", 1))
    pid = reserve(repository, "A", "B", at(10))["proposal_id"]
    consent(repository, "A", at(10))
    trip = repository.commit_dispatch(R, pid, at(11), 1, "k", consent_references={"A": "consent-A", "B": "consent-B"})
    assert trip["request_ids"] == ["A", "B"] and repository.get_request(R, "B")["has_consent"]


def test_consent_before_proposal_is_used():
    repository = make(req("A"), req("B", 1))
    for rid in "AB":
        assert consent(repository, rid, at(5)) ["proposal"] is None
    proposal = reserve(repository, "A", "B", at(10))
    assert proposal["state"] == "pending" and repository.list_trips(R) == []  # reserve không tự chốt
    trip = repository.commit_dispatch(R, proposal["proposal_id"], at(10), 1, "k")
    assert trip["request_ids"] == ["A", "B"]


# ---------------------------------------------------------------------------
# 5. Retry và đồng thời
# ---------------------------------------------------------------------------
def test_idempotent_retry_returns_same_trip():
    repository = make(req("A"), req("B", 1))
    pid = reserve(repository, "A", "B", at(10))["proposal_id"]
    refs = {"A": "a", "B": "b"}
    trip = repository.commit_dispatch(R, pid, at(20), 1, "key-1", consent_references=refs)
    before = snapshot(repository)
    # Gọi lại muộn hơn nhiều (đã quá hạn ban đầu) vẫn ra đúng kết quả cũ.
    assert repository.commit_dispatch(R, pid, at(999), 1, "key-1", consent_references=refs) == trip
    fails("idempotency_conflict", lambda: repository.commit_dispatch(R, pid, at(20), 1, "key-1"))
    fails("idempotency_conflict", lambda: repository.reject_pair(R, pid, at(20), 1, "key-1"))
    fails("invalid_state", lambda: repository.commit_dispatch(R, pid, at(20), 1, "key-2", consent_references=refs))
    fails("invalid_request", lambda: repository.commit_dispatch(R, pid, at(20), 1, "", consent_references=refs))
    assert snapshot(repository) == before and len(repository.list_outbox()) == 1
    assert len(repository.list_schedule()) == 2


def run_together(calls):
    """Chạy các lời gọi đồng thời; trả (kết quả thành công, mã lỗi)."""
    barrier = threading.Barrier(len(calls))
    done, errors = [], []

    def worker(call):
        barrier.wait()
        try:
            done.append(call())
        except M.DispatchError as error:
            errors.append(error.code)

    threads = [threading.Thread(target=worker, args=(c,)) for c in calls]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    return done, errors


def slow_distances(repository, monkeypatch):
    """Kéo dài đoạn kiểm tra–ghi để lộ tranh chấp nếu không khóa."""
    original = repository._distances

    def slow(first, second):
        time.sleep(0.02)
        return original(first, second)

    monkeypatch.setattr(repository, "_distances", slow)


def test_concurrent_commits_create_one_trip(monkeypatch):
    repository = make(req("A"), req("B", 1))
    pid = reserve(repository, "A", "B", at(10))["proposal_id"]
    slow_distances(repository, monkeypatch)
    refs = {"A": "a", "B": "b"}
    done, errors = run_together([
        (lambda i=i: repository.commit_dispatch(R, pid, at(20), 1, f"key-{i}", consent_references=refs))
        for i in range(8)
    ])
    assert len(done) == 1 and errors == ["invalid_state"] * 7
    assert (len(repository.list_trips(R)), len(repository.list_outbox()), len(repository.list_schedule())) == (1, 1, 2)
    # Cùng key đồng thời: mọi lời gọi nhận cùng một trip.
    repository = make(req("A"), req("B", 1))
    pid = reserve(repository, "A", "B", at(10))["proposal_id"]
    slow_distances(repository, monkeypatch)
    done, errors = run_together(
        [lambda: repository.commit_dispatch(R, pid, at(20), 1, "same", consent_references=refs)] * 6
    )
    assert errors == [] and len(done) == 6 and all(trip == done[0] for trip in done)
    assert len(repository.list_outbox()) == 1


def test_request_cannot_join_two_trips(monkeypatch):
    repository = make(req("A"), req("B", 1), req("C", 2))
    versions = {r: 1 for r in "ABC"}
    slow_distances(repository, monkeypatch)
    done, errors = run_together([
        (lambda a=a, b=b: repository.reserve_pair(R, [a, b], at(10), {a: versions[a], b: versions[b]}, a + b))
        for a, b in (("A", "B"), ("A", "C"), ("B", "C"))
    ])
    assert len(done) == 1 and errors == ["invalid_state"] * 2
    first, second = done[0]["request_ids"]
    [third] = set("ABC") - {first, second}
    fails("invalid_state", lambda: solo(repository, first, at(11)))  # đang được giữ
    for rid in (first, second):
        consent(repository, rid, at(11))
    fails("invalid_state", lambda: reserve(repository, first, third, at(12)))
    fails("invalid_state", lambda: solo(repository, first, at(12), key="again"))
    members = [r for t in repository.list_trips(R) for r in t["request_ids"]]
    assert sorted(members) == sorted([first, second])


# ---------------------------------------------------------------------------
# 6. Hạn chờ
# ---------------------------------------------------------------------------
def test_deadline_extension_and_rejection():
    repository = make(req("A", 0), req("B", 60))  # hạn A = 180, hạn B = 240
    proposal = reserve(repository, "A", "B", at(70))
    pid = proposal["proposal_id"]
    assert repository.get_request(R, "A")["deadline"] == "2025-03-31T12:03:00+00:00"  # đề xuất không làm mới
    assert repository.expire_requests(R, at(179)) == []
    assert repository.expire_requests(R, at(180)) == ["A"]
    assert repository.expire_requests(R, at(180)) == []
    assert states(repository) == {"A": "expired", "B": "waiting"}
    assert repository.get_proposal(R, pid)["state"] == "cancelled" and repository.list_trips(R) == []
    fails("expired", lambda: repository.commit_dispatch(R, pid, at(181), 1, "k"))
    fails("expired", lambda: consent(repository, "A", at(181)))
    fails("invalid_state", lambda: repository.extend_request(R, "B", at(181), WAIT, ver(repository, "B"), "e-b"))
    fails("version_conflict", lambda: repository.extend_request(R, "A", at(190), WAIT, 1, "e-old"))
    extended = repository.extend_request(R, "A", at(190), timedelta(seconds=120), ver(repository, "A"), "e-a")
    assert (extended["state"], extended["deadline"]) == ("waiting", "2025-03-31T12:05:10+00:00")
    # Hết hạn không phải từ chối: cặp được đề xuất lại.
    second = reserve(repository, "A", "B", at(200))
    assert second["proposal_id"] != pid
    rejected = repository.reject_pair(R, second["proposal_id"], at(201), 1, "no")
    assert rejected["state"] == "rejected" and states(repository) == {"A": "waiting", "B": "waiting"}
    assert repository.rejected_pairs(R) == [("A", "B")]
    assert repository.find_candidates(R, "A", at(202)) == [] == repository.find_candidates(R, "B", at(202))
    fails("pair_rejected", lambda: reserve(repository, "B", "A", at(202)))
    fails("invalid_state", lambda: repository.commit_dispatch(R, second["proposal_id"], at(202), 2, "k2"))
    # Cả hai hết hạn, gia hạn lại: cặp bị từ chối vẫn bị nhớ. Không ai tự đi riêng.
    assert repository.expire_requests(R, at(10_000)) == ["A", "B"]
    for rid in "AB":
        repository.extend_request(R, rid, at(10_000), WAIT, ver(repository, rid), f"again-{rid}")
    fails("pair_rejected", lambda: reserve(repository, "A", "B", at(10_001)))
    assert repository.list_trips(R) == [] and repository.list_outbox() == []


def test_expiry_applies_even_without_the_loop():
    repository = make(req("A", 0), req("B", 60))
    pid = reserve(repository, "A", "B", at(70))["proposal_id"]
    # Chưa ai gọi expire_requests; chốt sau hạn của A vẫn bị từ chối và trạng thái được cập nhật.
    fails("expired", lambda: repository.commit_dispatch(R, pid, at(180), 1, "k", {"A": "a", "B": "b"}))
    assert states(repository) == {"A": "expired", "B": "waiting"} and repository.list_trips(R) == []
    assert repository.find_candidates(R, "B", at(181)) == []
    # Đăng ký lại cùng request không làm mới hạn.
    assert repository.register_requests([req("A", 150)], WAIT) == 0
    assert repository.get_request(R, "A")["deadline"] == "2025-03-31T12:03:00+00:00"


# ---------------------------------------------------------------------------
# 7. Đi riêng
# ---------------------------------------------------------------------------
def test_solo_rules():
    repository = make(
        req("waiting"), req("expired", -200), req("p1", pickup=5000, dropoff=5000),
        req("p2", 1, pickup=5000, dropoff=5000),
        req("nocoord", match_eligible=False, pickup_lat=None, pickup_lon=None),
        req("noduration", match_eligible=False, source_duration_seconds=None),
    )
    repository.expire_requests(R, at(10))
    assert states(repository)["expired"] == "expired"
    reserve(repository, "p1", "p2", at(10))
    fails("invalid_state", lambda: solo(repository, "p1", at(10)))
    fails("invalid_consent", lambda: repository.start_solo(R, "waiting", " ", at(10), 1, "s0"))
    fails("version_conflict", lambda: repository.start_solo(R, "waiting", "ok", at(10), 7, "s1"))
    fails("not_dispatchable", lambda: solo(repository, "noduration", at(10)))
    assert repository.list_trips(R) == []
    for rid in ("waiting", "expired", "nocoord"):
        trip = solo(repository, rid, at(10))
        assert (trip["trip_mode"], trip["request_ids"]) == ("solo", [rid])
        fails("invalid_state", lambda: solo(repository, rid, at(11), key=f"again-{rid}"))
    assert (len(repository.list_outbox()), len(repository.list_schedule())) == (3, 3)
    [event] = [o["event"] for o in repository.list_outbox() if o["event"]["request_ids"] == ["nocoord"]]
    assert (event["pickup_lat"], event["pickup_lon"], event["pickup_zone_id"]) == (None, None, 161)


# ---------------------------------------------------------------------------
# 8. Lịch trả, publisher và simulator của ingestion
# ---------------------------------------------------------------------------
def dispatched_pair(wall):
    repository = make(req("A", duration=300), req("B", 1, duration=360.5), wall=wall)
    reserve(repository, "A", "B", at(60))
    consent(repository, "A", at(60))
    trip = consent(repository, "B", at(60))["trip"]
    return repository, trip


def test_ingestion_workers_run_against_the_store():
    wall = [1000.0]
    repository, trip = dispatched_pair(lambda: wall[0])
    clock = M.FixedClock(at(30))
    publisher = FakePublisher()
    due = {r["request_id"]: r["due_at"] for r in repository.list_schedule()}
    assert due == {"A": at(360), "B": at(420.5)}  # 60 + thời lượng của từng người
    # Đồng hồ publisher còn trước giờ đón: chưa claim được.
    assert not publish_pickup(repository, publisher, clock)
    clock.advance(1000)
    assert not publish_dropoff(repository, publisher, clock)  # đến hạn nhưng pickup chưa ack

    publisher.fail = True
    with pytest.raises(TimeoutError):
        publish_pickup(repository, publisher, clock)
    publisher.fail = False
    assert not publish_pickup(repository, publisher, clock)  # lease còn hiệu lực
    wall[0] += 91
    # Kafka đã ack nhưng ghi ack vào kho hỏng: sau khi hết lease phát lại đúng sự kiện cũ.
    original = repository.acknowledge_pickup

    def broken(*args):
        repository.acknowledge_pickup = original
        raise RuntimeError("worker stopped after broker ack")

    repository.acknowledge_pickup = broken
    with pytest.raises(RuntimeError):
        publish_pickup(repository, publisher, clock)
    assert not publish_dropoff(repository, publisher, clock)
    wall[0] += 91
    assert publish_pickup(repository, publisher, clock)
    assert publisher.messages[0] == publisher.messages[1]
    assert not publish_pickup(repository, publisher, clock)

    clock = M.FixedClock(at(359))
    assert not publish_dropoff(repository, publisher, clock)
    clock.advance(1)
    assert publish_dropoff(repository, publisher, clock)
    assert not publish_dropoff(repository, publisher, clock)  # B chưa đến hạn
    clock.advance(61)
    assert publish_dropoff(repository, publisher, clock)
    wall[0] += 1000
    assert not publish_dropoff(repository, publisher, clock)  # đã ack thì không phát lại
    pickup, first, second = (event for _, event in publisher.messages[1:])
    assert pickup["trip_id"] == trip["trip_id"] and pickup["picked_up_at"] == "2025-03-31T12:01:00+00:00"
    assert [(e["request_id"], e["completed_at"], e["event_type"]) for e in (first, second)] == [
        ("A", "2025-03-31T12:06:00+00:00", "dropoff_completed"),
        ("B", "2025-03-31T12:07:00.500000+00:00", "dropoff_completed"),
    ]
    assert len({e["event_id"] for e in (pickup, first, second)}) == 3
    assert {key for key, _ in publisher.messages} == {publisher.messages[0][0]}  # cùng Kafka key theo trip


def test_lease_conflicts_and_quarantine():
    wall = [0.0]
    repository, _ = dispatched_pair(lambda: wall[0])
    old = repository.claim_pickup(now=at(100), lease_seconds=10)
    assert repository.claim_pickup(now=at(100), lease_seconds=10) is None
    wall[0] = 10
    new = repository.claim_pickup(now=at(100), lease_seconds=10)
    assert new.event == old.event and new.lease_token != old.lease_token
    ack = type("Ack", (), {"topic": "t", "partition": 0, "offset": 5})
    fails("lease_conflict", lambda: repository.acknowledge_pickup(old.event["outbox_id"], old.lease_token, ack))
    repository.acknowledge_pickup(new.event["outbox_id"], new.lease_token, ack)
    repository.acknowledge_pickup(new.event["outbox_id"], new.lease_token, ack)  # gọi lại cùng lease
    assert repository.list_outbox()[0]["ack"] == {"topic": "t", "partition": 0, "offset": 5}
    # Dòng lịch hỏng: simulator cách ly, không claim lại; dòng kia vẫn phát.
    broken = repository.list_schedule()[0]["scheduled_event_id"]
    repository._schedule[broken]["source_duration_seconds"] = -1.0
    publisher, clock = FakePublisher(), M.FixedClock(at(1000))
    assert publish_dropoff(repository, publisher, clock) and publisher.messages == []
    wall[0] = 10_000
    assert publish_dropoff(repository, publisher, clock) and len(publisher.messages) == 1
    assert not publish_dropoff(repository, publisher, clock)
    assert repository.list_schedule()[0]["quarantine_reason"] == "invalid_source_duration"
    with pytest.raises(ValueError):
        repository.claim_dropoff(now=at(0), lease_seconds=0)


# ---------------------------------------------------------------------------
# 9. Vòng đời từ sự kiện
# ---------------------------------------------------------------------------
def test_shared_trip_closes_after_both_dropoffs_without_new_requests():
    repository, trip = dispatched_pair(time.monotonic)
    tid = trip["trip_id"]
    requests = repository.list_requests(R)

    def state():
        return repository.get_trip(R, tid)["state"]

    assert state() == "dispatched"
    assert repository.record_pickup(R, tid, ["B", "A"], at(60)) == "applied" and state() == "picked_up"
    assert repository.record_pickup(R, tid, ["A", "B"], at(60)) == "duplicate"
    assert repository.record_dropoff(R, tid, "A", at(360)) == "applied" and state() == "picked_up"
    assert repository.record_dropoff(R, tid, "A", at(400)) == "duplicate"
    assert repository.record_dropoff(R, tid, "Z", at(400)) == "member_mismatch"
    assert repository.record_dropoff(R, "other", "A", at(400)) == "unknown_trip"
    assert repository.record_pickup(R, tid, ["A"], at(60)) == "member_mismatch"
    assert repository.record_pickup(R, "other", ["A"], at(60)) == "unknown_trip"
    assert repository.record_dropoff(R, tid, "B", at(420)) == "applied"
    done = repository.get_trip(R, tid)
    assert (done["state"], done["completed_at"]) == ("completed", "2025-03-31T12:07:00+00:00")
    assert repository.list_requests(R) == requests and len(repository.list_trips(R)) == 1
    # Dropoff đến trước pickup: vẫn nhận; pickup đến sau không mở lại trip.
    repository, trip = dispatched_pair(time.monotonic)
    for rid, seconds in (("B", 420), ("A", 360)):
        repository.record_dropoff(R, trip["trip_id"], rid, at(seconds))
    assert repository.get_trip(R, trip["trip_id"])["state"] == "completed"
    assert repository.record_pickup(R, trip["trip_id"], ["A", "B"], at(60)) == "applied"
    row = repository.get_trip(R, trip["trip_id"])
    assert (row["state"], row["picked_up_at"]) == ("completed", "2025-03-31T12:01:00+00:00")


# ===========================================================================
# Giai đoạn 2: micro-batch, vòng hạn chờ, stream
# ===========================================================================
CONFIG = M.MatchingConfig(extension_duration=timedelta(seconds=120))


def request_row(request):
    """Dòng ``ride_requested`` của micro-batch (``to_matching_rows``) từ dict của :func:`req`."""
    row = dict.fromkeys(M.MATCHING_COLUMNS)
    row.update({k: v for k, v in request.items() if k in row})
    row.update(event_type="ride_requested", event_time=request["requested_at"].isoformat())
    return row


def event_row(event):
    """Dòng pickup hoặc dropoff của micro-batch từ sự kiện v2."""
    row = dict.fromkeys(M.MATCHING_COLUMNS)
    row.update({k: v for k, v in event.items() if k in row})
    time_field = "picked_up_at" if event["event_type"] == "pickup_completed" else "completed_at"
    row["event_time"] = event[time_field]
    return row


def lifecycle_rows(repository):
    """Sự kiện pickup và dropoff mà publisher/simulator sẽ phát từ outbox và lịch hiện có."""
    clock, publisher = M.FixedClock(at(100_000)), FakePublisher()
    while publish_pickup(repository, publisher, clock):
        pass
    while publish_dropoff(repository, publisher, clock):
        pass
    return [event_row(event) for _, event in publisher.messages]


def play_example(repository, clock, repeat=1):
    """Lô 0: năm request; người dùng đồng ý và đi riêng; lô 1: sự kiện vòng đời. Mỗi lô chạy ``repeat`` lần."""
    first = [request_row(r) for r in example_requests()]
    results = [M.process_matching_batch(first, 0, repository, clock, CONFIG) for _ in range(repeat)]
    now = clock.now()
    consent(repository, "A", now)
    consent(repository, "B", now)
    for rid in "CDE":
        solo(repository, rid, now)
    second = lifecycle_rows(repository)
    results += [M.process_matching_batch(second, 1, repository, clock, CONFIG) for _ in range(repeat)]
    return results, first, second


def test_example_through_two_batches():
    repository, clock = M.InMemoryMatchingRepository(), M.FixedClock(at(60))
    (first, second), _, rows = play_example(repository, clock)
    assert (first.registered, len(first.tick.proposed), first.tick.dispatched) == (5, 1, [])
    assert len(rows) == 9  # 4 pickup, 5 dropoff
    assert (second.pickups, second.dropoffs) == ({"applied": 4}, {"applied": 5})
    check_example(repository)
    assert {t["state"] for t in repository.list_trips(R)} == {"completed"}
    assert len(repository.list_requests(R)) == 5  # pickup/dropoff không tạo request


def test_rerunning_batches_creates_nothing_new():
    repository, clock = M.InMemoryMatchingRepository(), M.FixedClock(at(60))
    results, first, second = play_example(repository, clock, repeat=2)
    _, again, _, repeated = results
    assert (again.registered, again.tick.proposed, again.tick.dispatched) == (0, [], [])
    assert (repeated.pickups, repeated.dropoffs) == ({"duplicate": 4}, {"duplicate": 5})
    check_example(repository)
    before = snapshot(repository)
    for batch_id, rows in ((0, first), (1, second)):
        M.process_matching_batch(rows, batch_id, repository, clock, CONFIG)
    assert snapshot(repository) == before


def test_tick_uses_earlier_consent_and_skips_ineligible():
    repository, clock = M.InMemoryMatchingRepository(), M.FixedClock(at(30))
    repository.register_requests(
        [req("A"), req("B", 1), req("bad", 2, match_eligible=False)], CONFIG.initial_wait
    )
    for rid in "AB":
        consent(repository, rid, at(30))
    result = M.matching_tick(repository, clock, CONFIG)
    assert (len(result.proposed), len(result.dispatched), result.conflicts) == (1, 1, 0)
    assert states(repository) == {"A": "dispatched", "B": "dispatched", "bad": "waiting"}
    assert M.matching_tick(repository, clock, CONFIG) == M.TickResult()


def test_tick_pairs_longest_waiting_first_and_survives_conflicts(monkeypatch):
    # A chờ lâu nhất được xét trước và lấy B (đón gần nhất trong hai ứng viên cùng thời điểm).
    repository, clock = M.InMemoryMatchingRepository(), M.FixedClock(at(30))
    repository.register_requests(
        [req("A", 0), req("B", 5, pickup=20), req("C", 5, pickup=40), req("D", 8, pickup=60)], CONFIG.initial_wait
    )
    M.matching_tick(repository, clock, CONFIG)
    assert sorted(tuple(p["request_ids"]) for p in repository.list_proposals(R)) == [("A", "B"), ("C", "D")]
    # Trạng thái đổi giữa lúc tìm và lúc giữ: bỏ qua cặp đó, không làm hỏng nhịp.
    repository = M.InMemoryMatchingRepository()
    repository.register_requests([req("A"), req("B", 1)], CONFIG.initial_wait)
    original = repository.find_candidates

    def stale(*args):
        return [{**c, "version": 99} for c in original(*args)]

    monkeypatch.setattr(repository, "find_candidates", stale)
    result = M.matching_tick(repository, clock, CONFIG)
    assert (result.proposed, result.conflicts) == ([], 2)
    assert states(repository) == {"A": "waiting", "B": "waiting"}


def test_deadlines_advance_without_events():
    repository, clock = M.InMemoryMatchingRepository(), M.FixedClock(at(0))
    rows = [request_row(r) for r in (req("A", 0), req("lonely", 0, pickup=9000, dropoff=9000))]
    M.process_matching_batch(rows, 0, repository, clock, CONFIG)
    clock.advance(179)
    assert M.matching_tick(repository, clock, CONFIG).expired == []
    clock.advance(1)
    assert M.matching_tick(repository, clock, CONFIG).expired == ["A", "lonely"]
    assert states(repository) == {"A": "expired", "lonely": "expired"} and repository.list_trips(R) == []


def wait_for(condition, seconds=10):
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, "quá thời gian chờ"
        time.sleep(0.01)


def test_matching_loop_runs_and_stops(monkeypatch):
    repository, clock = M.InMemoryMatchingRepository(), M.FixedClock(at(0))
    repository.register_requests([req("A")], CONFIG.initial_wait)
    original, failures = repository.expire_requests, [1]

    def flaky(*args):
        if failures:
            failures.pop()
            raise RuntimeError("kho tạm lỗi")  # vòng lặp phải chạy tiếp
        return original(*args)

    monkeypatch.setattr(repository, "expire_requests", flaky)
    with M.MatchingLoop(repository, clock, CONFIG, interval_seconds=0.02) as loop:
        wait_for(lambda: not failures)
        assert states(repository) == {"A": "waiting"}
        clock.advance(200)
        wait_for(lambda: states(repository) == {"A": "expired"})
    assert not loop.thread.is_alive()
    loop.stop()  # gọi lại không sao
    with pytest.raises(ValueError):
        M.run_matching_loop(repository, clock, CONFIG, 0, threading.Event())


def test_clocks_and_config():
    elapsed = [100.0]
    started = at(0)
    clock = M.ScaledClock(at(3600), speed=60, wall_now=lambda: started, monotonic=lambda: elapsed[0])
    assert clock.now() == at(3600)
    elapsed[0] += 3
    assert clock.now() == at(3600 + 180)
    # Cùng wall_start thì hai tiến trình khởi động lệch nhau 10 giây vẫn cùng giờ mô phỏng.
    late = M.ScaledClock(
        at(3600), speed=60, wall_start=started, wall_now=lambda: started + timedelta(seconds=10),
        monotonic=lambda: 0.0,
    )
    assert late.now() == at(3600 + 600)
    assert M.SystemClock().now().utcoffset() == timedelta(0)
    for bad in (dict(speed=0), dict(speed=float("inf")), dict(wall_start=datetime(2025, 1, 1))):
        with pytest.raises(ValueError):
            M.ScaledClock(at(0), **bad)
    for bad in (dict(extension_duration=timedelta(0)),
                dict(extension_duration=timedelta(1), initial_wait=timedelta(seconds=-1))):
        with pytest.raises(ValueError):
            M.MatchingConfig(**bad)
    with pytest.raises(TypeError):
        M.MatchingConfig()  # thời lượng gia hạn không có mặc định


# ---------------------------------------------------------------------------
# Stream thật qua scripts/run_stream.py
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-ride-matching",
        master="local[2]",
        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"},
        log_level="ERROR",
    )
    yield session
    session.stop()


def load_script():
    spec = importlib.util.spec_from_file_location("run_stream_matching", ROOT / "scripts" / "run_stream.py")
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    return script


def test_script_checks_matching_arguments(monkeypatch):
    script = load_script()

    def reached_spark(*args, **kwargs):
        raise RuntimeError("đã tới bước mở Spark")

    monkeypatch.setattr(script, "build_spark", reached_spark)
    base = ["--replay-id", R, "--queries", "matching"]
    ok = ["--extension-seconds", "120"]
    for extra, message in (
        ([], "extension-seconds"),
        (["--extension-seconds", "0"], "extension_duration"),
        (ok + ["--initial-wait-seconds", "0"], "initial_wait"),
        (ok + ["--matching-tick-seconds", "0"], "tick"),
        (ok + ["--clock-speed", "10"], "clock-start"),
        (ok + ["--clock-start", "2025-03-31T08:00:00"], "múi giờ"),
        (ok + ["--clock-start", "2025-03-31T08:00:00-04:00", "--clock-speed", "0"], "speed"),
    ):
        with pytest.raises(SystemExit, match=message):
            script.main(base + extra)
    for argv in (base + ok, base + ok + ["--clock-start", "2025-03-31T08:00:00-04:00", "--clock-speed", "60"],
                 ["--replay-id", R]):
        with pytest.raises(RuntimeError, match="mở Spark"):
            script.main(argv)


def stream_files():
    """Lô 0: A, B ghép được; C ở xa; D thiếu tọa độ. Lô 1: pickup, hai dropoff của trip A–B, A gửi lại."""
    trip_id = M.stable_id(AF.REPLAY, "trip", "A", "B")
    clock = AF.local
    return [
        [
            AF.ride("A", clock("08:01")), AF.ride("B", clock("08:01")),
            AF.ride("C", clock("08:01"), pickup_lat=40.9), AF.ride("D", clock("08:01"), pickup_lat=None),
        ],
        [
            AF.pickup(trip_id, ["A", "B"], clock("08:02")), AF.dropoff(trip_id, "A", clock("08:12")),
            AF.dropoff(trip_id, "B", clock("08:14")), AF.ride("A", clock("08:01")),
        ],
    ]


def test_stream_matching_through_script(spark, tmp_path, monkeypatch):
    script = load_script()
    created = []

    class Consenting(M.InMemoryMatchingRepository):
        """Người dùng A, B gửi đồng ý ngay khi request được lưu (qua API ở hệ thật)."""

        def __init__(self):
            super().__init__()
            created.append(self)

        def register_requests(self, requests, initial_wait):
            with self._lock:  # luồng ghép không chen vào giữa lúc lưu và lúc gửi đồng ý (đổi version)
                added = super().register_requests(requests, initial_wait)
                for row in requests:
                    if added and row["request_id"] in ("A", "B"):
                        now = datetime.fromisoformat(AF.local("08:02"))
                        self.submit_consent(AF.REPLAY, row["request_id"], "ok", now, 1, f"c-{row['request_id']}")
                return added

    monkeypatch.setattr(SparkSession, "stop", lambda self: None)
    monkeypatch.setattr(M, "InMemoryMatchingRepository", Consenting)
    events = tmp_path / "events"
    events.mkdir()
    for index, batch in enumerate(stream_files()):
        path = events / f"batch-{index}.jsonl"
        path.write_text("".join(json.dumps(e) + "\n" for e in batch), encoding="utf-8")
        os.utime(path, (1_700_000_000 + index, 1_700_000_000 + index))
    root, report = tmp_path / "ckpt", tmp_path / "report.json"
    code = script.main([
        "--replay-id", AF.REPLAY, "--source", "files", "--input-dir", str(events), "--checkpoint-root", str(root),
        "--queries", "matching", "--extension-seconds", "120", "--initial-wait-seconds", "3600",
        "--clock-start", AF.local("08:02"), "--clock-speed", "0.001", "--matching-tick-seconds", "0.5",
        "--available-now", "--report", str(report), "--conf", "spark.sql.shuffle.partitions=2",
    ])
    assert code == 0
    [repository] = created
    [trip] = repository.list_trips(AF.REPLAY)
    assert (trip["trip_mode"], trip["request_ids"], trip["state"]) == ("shared", ["A", "B"], "completed")
    assert trip["completed_at"] == "2025-03-31T12:14:00+00:00"
    views = {v["request_id"]: v for v in repository.list_requests(AF.REPLAY)}
    assert {r: v["state"] for r, v in views.items()} == {
        "A": "dispatched", "B": "dispatched", "C": "waiting", "D": "waiting",
    }
    assert views["D"]["match_eligible"] is False and len(repository.list_outbox()) == 1
    assert (root / "_matching" / AF.REPLAY / "offsets").exists()
    quality = json.loads(report.read_text(encoding="utf-8"))["queries"]["matching"]
    assert quality["duplicates_dropped"] == 1
    assert not [t for t in threading.enumerate() if t.name == "matching-loop" and t.is_alive()]
