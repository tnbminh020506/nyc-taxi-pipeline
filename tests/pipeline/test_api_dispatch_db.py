"""Mức 2 · ``DispatchService`` (``target=True``) trên PostgreSQL OLTP thật, kể cả tranh chấp đồng thời.

Request vào bằng đúng đường intake của worker (``dispatch_worker.intake_batch``), không INSERT tay.
Cuối mỗi ca, fixture ``world`` kiểm bất biến D08 bằng SQL.

Chạy: ``python -m pytest tests/pipeline/test_api_dispatch_db.py -q -m infra``
"""
from __future__ import annotations

import json
import random
import threading
import time
from datetime import timedelta
from uuid import uuid4

import pytest

from helpers import (BASE, T0, dispatch_invariants, http_call, outbox_problems, point_at, run_threads, summarize)
from infra import World, request_spec, require_infra, wait_until
from conftest import OLTP_DSN
from nyc_taxi_pipeline.pipeline.stream.ride_matching import DispatchError

pytestmark = pytest.mark.infra


@pytest.fixture
def world(case_tag):
    require_infra()
    created = []

    def make(**kwargs):
        w = World(f"{case_tag}{len(created)}", **kwargs)
        created.append(w)
        return w

    yield make
    problems = []
    for w in created:
        w.close()
        problems += dispatch_invariants(OLTP_DSN, w.replay) + outbox_problems(OLTP_DSN, w.scope, w.replay)
    assert not problems, f"D08 vi phạm bất biến: {problems}"


def code(error: BaseException) -> str:
    assert isinstance(error, DispatchError), repr(error)
    return error.code


def consent(w, rid, ref=None, key=None, version=None):
    return w.service.submit_consent(w.replay, rid, ref or f"ref-{rid}", version or w.version(rid), key or f"c-{rid}")


# ---------------------------------------------------------------------------
# D01: luồng đủ
# ---------------------------------------------------------------------------
def test_d01_shared_flow_reserve_consent_consent_trip(world):
    w = world()
    w.add_near("A", "B")
    reserved = w.reserve("A", "B", "res-1")
    proposal = reserved["proposal"]
    assert reserved["status"] == "pending" and proposal["request_ids"] == ["A", "B"] and proposal["version"] == 1
    assert (w.request("A")["state"], w.request("A")["version"]) == ("proposed", 2)
    first = consent(w, "A")
    assert first["trip"] is None and first["request"]["has_consent"] is True
    second = consent(w, "B")
    assert second["trip"] is None and second["proposal"]["solo_until"], "đủ hai đồng ý: chờ hết cửa sổ ưu tiên đi riêng"
    assert w.sql("SELECT count(*) AS n FROM trips WHERE replay_id = %s", (w.replay,))[0]["n"] == 0
    w.advance(2)
    assert w.repository.finalize_ready(w.replay, w.clock.now()) == 1
    trip = w.sql("SELECT trip_id, trip_mode, status FROM trips WHERE replay_id = %s", (w.replay,))
    assert len(trip) == 1 and (trip[0]["trip_mode"], trip[0]["status"]) == ("shared", "active")
    assert {w.request(r)["state"] for r in "AB"} == {"dispatched"}
    assert w.sql("SELECT count(*) AS n FROM pickup_outbox WHERE replay_id = %s", (w.replay,))[0]["n"] == 1
    view = w.service.get_trip(w.replay, trip[0]["trip_id"])["trip"]
    assert sorted(view["request_ids"]) == ["A", "B"] and view["state"] == "dispatched"
    assert w.service.get_proposal(w.replay, proposal["proposal_id"])["trip"]["trip_id"] == trip[0]["trip_id"]


def test_d01_solo_flow(world):
    w = world()
    w.add(request_spec("S"))
    done = w.service.start_solo(w.replay, "S", "ref-S", w.version("S"), "solo-1")
    assert done["status"] == "dispatched" and done["trip"]["trip_mode"] == "solo" and done["trip"]["request_ids"] == ["S"]
    assert w.sql("SELECT status FROM ride_requests WHERE request_id = 'S' AND replay_id = %s", (w.replay,))[0]["status"] == "solo"
    assert w.sql("SELECT count(*) AS n FROM pickup_outbox WHERE replay_id = %s", (w.replay,))[0]["n"] == 1


def test_d01_reject_pair_releases_both_and_blocks_the_pair(world):
    w = world()
    w.add_near("A", "B", "C")
    proposal = w.reserve("A", "B", "res-1")["proposal"]
    rejected = w.service.decide_proposal(w.replay, proposal["proposal_id"], "reject", proposal["version"], "rej-1")
    assert rejected["status"] == "rejected"
    assert {w.request(r)["state"] for r in "AB"} == {"waiting"}
    with pytest.raises(DispatchError) as error:
        w.reserve("A", "B", "res-2", versions=w.versions("A", "B"))
    assert error.value.code == "pair_rejected"
    assert w.reserve("A", "C", "res-3")["status"] == "pending", "A–C vẫn ghép được"


# ---------------------------------------------------------------------------
# D02, D03: idempotency và version
# ---------------------------------------------------------------------------
def test_d02_same_key_same_body_from_20_threads_writes_once(world):
    w = world()
    w.add_near("A", "B")
    w.reserve("A", "B", "res-1")
    version = w.version("A")
    results = run_threads(20, lambda i: consent(w, "A", "ref-A", "same-key", version))
    errors = [r for r in results if isinstance(r, BaseException)]
    assert not errors, errors[:2]
    assert all(r == results[0] for r in results), "mọi lời gọi cùng key phải thấy đúng một kết quả"
    assert w.version("A") == version + 1, "chỉ một lần ghi consent"
    consented = w.sql("""SELECT count(*) AS n FROM transition_journal WHERE replay_id = %s AND entity_id = 'A'
                          AND action = 'consented'""", (w.replay,))[0]["n"]
    assert consented == 1


def test_d02_same_key_different_body_or_target_is_a_conflict(world):
    w = world()
    w.add_near("A", "B", "C")
    w.reserve("A", "B", "res-1")
    version = w.version("A")
    consent(w, "A", "ref-A", "k", version)
    with pytest.raises(DispatchError) as other_ref:
        consent(w, "A", "ref-DIFFERENT", "k", version)
    with pytest.raises(DispatchError) as other_request:
        consent(w, "B", "ref-A", "k")
    assert (other_ref.value.code, other_request.value.code) == ("idempotency_conflict", "idempotency_conflict")
    with pytest.raises(DispatchError) as reuse:  # cùng khóa cho thao tác loại khác
        w.reserve("A", "C", "k")
    assert reuse.value.code == "idempotency_conflict"
    assert w.version("A") == version + 1


def test_d03_stale_version_is_rejected_and_changes_nothing(world):
    w = world()
    w.add_near("A", "B")
    w.reserve("A", "B", "res-1")
    stale = w.version("A") - 1
    before = (w.request("A"), w.request("B"))
    for call in (lambda: consent(w, "A", version=stale), lambda: consent(w, "A", version=2 ** 70),
                 lambda: consent(w, "A", version=-1),
                 lambda: w.service.extend_request(w.replay, "A", stale, "e-1"),
                 lambda: w.service.start_solo(w.replay, "A", "ref", stale, "s-1")):
        with pytest.raises(DispatchError) as error:
            call()
        assert error.value.code in ("version_conflict", "invalid_state"), error.value
    stale_proposal = w.pending_proposal("A")
    with pytest.raises(DispatchError) as error:
        w.service.decide_proposal(w.replay, stale_proposal["proposal_id"], "reject", stale_proposal["version"] + 5, "r-1")
    assert error.value.code == "version_conflict"
    assert (w.request("A"), w.request("B")) == before


# ---------------------------------------------------------------------------
# D04: tranh chấp reserve
# ---------------------------------------------------------------------------
def test_d04_thirty_threads_reserving_overlapping_pairs(world):
    w = world()
    w.add_near("A", "B", "C", step_m=80.0)
    pairs = [("A", "B"), ("B", "C"), ("A", "C")]
    started = time.monotonic()

    def attempt(i):
        a, b = pairs[i % 3]
        return w.service.reserve_candidate(w.replay, a, b, w.versions(a, b), f"res-{i}")

    results = run_threads(30, attempt, timeout=60)
    elapsed = time.monotonic() - started
    winners = [r for r in results if not isinstance(r, BaseException)]
    failures = [r for r in results if isinstance(r, BaseException)]
    codes = sorted({code(f) for f in failures})
    print(f"\nD04: {len(winners)} thắng, {len(failures)} thua ({codes}), {elapsed:.2f} s")
    assert elapsed < 10
    open_proposals = w.sql("""SELECT request_a_id, request_b_id FROM match_proposals
                              WHERE replay_id = %s AND status = 'pending'""", (w.replay,))
    assert len(open_proposals) == 1, open_proposals
    assert {r["proposal"]["proposal_id"] for r in winners} <= {w.pending_proposal(x)["proposal_id"] for x in "ABC"
                                                                 if w.pending_proposal(x)}
    reserved = [x for x in "ABC" if w.request(x)["state"] == "proposed"]
    assert len(reserved) == 2 and w.request(({"A", "B", "C"} - set(reserved)).pop())["state"] == "waiting"
    assert set(codes) <= {"version_conflict", "invalid_state"}


def test_d04_losers_with_fresh_versions_get_invalid_state_not_a_hang(world):
    w = world()
    w.add_near("A", "B", "C", step_m=80.0)
    w.reserve("A", "B", "res-1")
    with pytest.raises(DispatchError) as error:
        w.reserve("B", "C", "res-2")  # B đang ở proposal khác
    assert error.value.code in ("version_conflict", "invalid_state")
    with pytest.raises(DispatchError) as error:
        w.reserve("A", "C", "res-3", versions={"A": w.version("A"), "C": w.version("C")})
    assert error.value.code == "invalid_state"


# ---------------------------------------------------------------------------
# D05: quyết định tranh nhau
# ---------------------------------------------------------------------------
def test_d05_accept_races_reject_exactly_one_wins(world):
    """Accept (kèm đồng ý của cả hai) tranh với reject trên cùng một proposal, lặp 12 vòng với độ lệch ngẫu nhiên."""
    outcomes = {"rejected": 0, "accepted": 0}
    rng = random.Random(5)
    for round_ in range(12):
        w = world()
        ids = (f"A{round_}", f"B{round_}")
        w.add_near(*ids)
        proposal = w.reserve(*ids, f"res-{round_}")["proposal"]
        refs = {rid: f"ref-{rid}" for rid in ids}

        def accept(_):
            return w.service.decide_proposal(w.replay, proposal["proposal_id"], "accept", proposal["version"],
                                             f"acc-{round_}", refs)

        def reject(_):
            return w.service.decide_proposal(w.replay, proposal["proposal_id"], "reject", proposal["version"],
                                             f"rej-{round_}")

        delays = [rng.uniform(0, 0.03), rng.uniform(0, 0.03)]

        def run(i):
            time.sleep(delays[i])
            return (accept, reject)[i](i)

        out = run_threads(2, run, timeout=30)
        ok = [r for r in out if not isinstance(r, BaseException)]
        bad = [r for r in out if isinstance(r, BaseException)]
        assert len(ok) == 1 and len(bad) == 1 and isinstance(bad[0], DispatchError), out
        status = w.sql("SELECT status FROM match_proposals WHERE proposal_id = %s", (proposal["proposal_id"],))[0]["status"]
        blocked = w.sql("SELECT count(*) AS n FROM rejected_pairs WHERE replay_id = %s", (w.replay,))[0]["n"]
        trips = w.sql("SELECT count(*) AS n FROM trips WHERE replay_id = %s", (w.replay,))[0]["n"]
        if status == "rejected":
            outcomes["rejected"] += 1
            assert blocked == 1 and trips == 0 and bad[0].code in ("invalid_state", "version_conflict"), (out,)
        else:
            outcomes["accepted"] += 1  # chờ hết cửa sổ đi riêng nên chưa có trip
            assert status == "pending" and blocked == 0 and w.pending_proposal(ids[0])["solo_until"], (status, out)
    print(f"\nD05 accept/reject: {outcomes}")
    assert sum(outcomes.values()) == 12


@pytest.mark.parametrize("first", ["accept", "reject"])
def test_d05_sequential_accept_and_reject_never_both_apply(world, first):
    w = world()
    w.add_near("A", "B")
    proposal = w.reserve("A", "B", "res")["proposal"]
    refs = {"A": "rA", "B": "rB"}

    def accept():
        return w.service.decide_proposal(w.replay, proposal["proposal_id"], "accept", proposal["version"], "acc", refs)

    def reject():
        return w.service.decide_proposal(w.replay, proposal["proposal_id"], "reject", proposal["version"], "rej")

    calls = {"accept": accept, "reject": reject}
    second = "reject" if first == "accept" else "accept"
    assert calls[first]()["status"] in ("pending", "rejected")
    with pytest.raises(DispatchError) as error:
        calls[second]()
    assert error.value.code in ("invalid_state", "version_conflict"), error.value
    status = w.sql("SELECT status FROM match_proposals WHERE proposal_id = %s", (proposal["proposal_id"],))[0]["status"]
    assert status == ("rejected" if first == "reject" else "pending")


def test_d05_solo_inside_the_priority_window_beats_the_commit(world):
    w = world()
    w.add_near("A", "B")
    w.reserve("A", "B", "res-1")
    consent(w, "A")
    consent(w, "B")
    proposal = w.pending_proposal("A")
    assert proposal["solo_until"] is not None
    done = w.service.start_solo(w.replay, "A", "ref-A", w.version("A"), "solo-A")
    assert done["trip"]["trip_mode"] == "solo"
    assert w.request("B")["state"] == "waiting" and w.request("B")["has_consent"] is False
    w.advance(5)
    assert w.repository.finalize_ready(w.replay, w.clock.now()) == 0, "đề xuất đã hủy nên không còn gì để chốt"
    assert w.sql("SELECT count(*) AS n FROM trips WHERE replay_id = %s", (w.replay,))[0]["n"] == 1


def test_d05_solo_after_the_window_is_refused(world):
    w = world()
    w.add_near("A", "B")
    w.reserve("A", "B", "res-1")
    consent(w, "A")
    consent(w, "B")
    w.advance(2)  # qua solo_until (1 s)
    version = w.version("A")
    with pytest.raises(DispatchError) as error:
        w.service.start_solo(w.replay, "A", "ref-A", version, "solo-late")
    assert error.value.code == "invalid_state"
    assert w.repository.finalize_ready(w.replay, w.clock.now()) == 1


def test_d05_extension_boundary_and_race(world):
    w = world()
    w.add(request_spec("E1"), request_spec("E2", pickup=point_at(*BASE, 3000.0, 90.0)))
    expiry = T0 + timedelta(seconds=World.INITIAL_WAIT)
    w.clock._now = expiry - timedelta(microseconds=1)
    assert w.service.get_request(w.replay, "E1")["status"] == "waiting"
    with pytest.raises(DispatchError) as early:
        w.service.extend_request(w.replay, "E1", w.version("E1"), "ext-early")
    assert early.value.code == "invalid_state"
    w.clock._now = expiry  # đúng hạn: expires_at <= now
    view = w.service.get_request(w.replay, "E1")
    assert view["status"] == "expired", view
    version = view["version"]
    out = run_threads(10, lambda i: w.service.extend_request(w.replay, "E1", version, f"ext-{i}"), timeout=30)
    ok = [r for r in out if not isinstance(r, BaseException)]
    assert len(ok) == 1 and ok[0]["status"] == "waiting", out
    assert {code(r) for r in out if isinstance(r, BaseException)} <= {"version_conflict", "invalid_state"}
    assert w.sql("SELECT extension_count FROM ride_requests WHERE replay_id = %s AND request_id = 'E1'",
                 (w.replay,))[0]["extension_count"] == 1


# ---------------------------------------------------------------------------
# D06: quá hạn và sai trạng thái
# ---------------------------------------------------------------------------
def test_d06_consent_after_expiry_and_solo_after_dispatch(world):
    w = world()
    w.add_near("A", "B", "S")
    w.reserve("A", "B", "res-1")
    w.advance(World.INITIAL_WAIT + 60)
    w.service.get_request(w.replay, "A")  # áp dụng hết hạn
    assert w.request("A")["state"] == "expired"
    with pytest.raises(DispatchError) as error:
        consent(w, "A")
    assert error.value.code == "expired"
    w2 = world()
    w2.add(request_spec("S"))
    w2.service.start_solo(w2.replay, "S", "ref-S", w2.version("S"), "solo-1")
    with pytest.raises(DispatchError) as error:
        w2.service.start_solo(w2.replay, "S", "ref-S", w2.version("S"), "solo-2")
    assert error.value.code == "invalid_state"
    with pytest.raises(DispatchError) as error:
        consent(w2, "S")
    assert error.value.code == "invalid_state"


def test_d06_unknown_replay_request_and_proposal(world):
    w = world()
    w.add(request_spec("A"))
    for call, expected in (
        (lambda: w.service.get_request("other-replay", "A"), "not_found"),
        (lambda: w.service.get_request(w.replay, "ghost"), "not_found"),
        (lambda: w.service.get_proposal(w.replay, "ghost"), "not_found"),
        (lambda: w.service.get_trip(w.replay, "ghost"), "not_found"),
        (lambda: w.service.decide_proposal(w.replay, "ghost", "reject", 1, "k"), "not_found"),
        (lambda: w.service.submit_consent(w.replay, "ghost", "r", 1, "k"), "not_found"),
    ):
        with pytest.raises(DispatchError) as error:
            call()
        assert error.value.code == expected


def test_d09_reserve_with_extreme_versions_and_missing_partner(world):
    w = world()
    w.add_near("A", "B")
    for versions in ({"A": 2 ** 70, "B": 1}, {"A": -1, "B": 1}, {"A": 0, "B": 0}):
        with pytest.raises(DispatchError) as error:
            w.service.reserve_candidate(w.replay, "A", "B", versions, "k-" + str(random.random()))
        assert error.value.code == "version_conflict"
    with pytest.raises(DispatchError) as error:
        w.service.reserve_candidate(w.replay, "A", "ghost", {"A": 1, "ghost": 1}, "k-ghost")
    assert error.value.code == "not_found"


# ---------------------------------------------------------------------------
# D07: bão kết nối qua HTTP với API chạy như process thật
# ---------------------------------------------------------------------------
def test_d07_two_hundred_threads_against_a_pool_of_eight(case_tag, run_dir):
    """API là ``run_api.py --dispatch`` (có intake nhúng), đồng hồ ``SharedClock`` chạy 40×, client ở tiến trình riêng."""
    import os

    from helpers import storm
    from infra import LiveStack

    require_infra(kafka=True)
    seconds = float(os.environ.get("PIPELINE_D07_SECONDS", "60"))
    stack = LiveStack(f"d7{case_tag}", run_dir, roles=("api",), shared_clock=True, speed=40.0, pool=8).start()
    try:
        world = World(stack.tag, replay=stack.tag)
        count = 400
        sim_now = stack.clock.now()
        world.add(*[request_spec(f"L{i:03d}", pickup=point_at(*BASE, 1000.0 * i, i * 7 % 360),
                                 requested_at=sim_now - timedelta(seconds=1)) for i in range(count)])
        ids = [f"L{i:03d}" for i in range(count)]
        base = f"http://127.0.0.1:{stack.port}"
        phases = {}
        for threads in (1, 8, 32, 128):  # đường cong thông lượng theo số luồng
            phases[threads] = storm(base, stack.tag, ids, threads=threads, seconds=10, procs=min(4, threads))
            print(f"\nD07 {threads:>3} luồng: {phases[threads]['per_second']:.0f} lời gọi/s, "
                  f"p50 {phases[threads]['latency_s']['p50'] * 1000:.0f} ms, p95 {phases[threads]['latency_s']['p95'] * 1000:.0f} ms")
        main = storm(base, stack.tag, ids, threads=200, seconds=seconds, procs=4)
        stack.assert_alive()
        problems = dispatch_invariants(OLTP_DSN, stack.tag) + outbox_problems(OLTP_DSN, stack.tag, stack.tag)
    finally:
        stack.stop()
    summary = {"pool": os.environ.get("WAREHOUSE_POOL_SIZE"), "api_pool": 8, "speed": 40, "main": main,
               "curve": {str(t): {k: v for k, v in r.items() if k in ("per_second", "latency_s", "statuses")}
                         for t, r in phases.items()}}
    print("D07 200 luồng:", json.dumps({k: main[k] for k in ("calls", "per_second", "statuses", "client_errors", "latency_s")}))
    (run_dir / "d07_http_storm.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    assert not problems, problems
    assert not any(code >= 500 for code in main["statuses"]), summary
    assert main["statuses"].get(200, 0) > 0
    assert main["client_errors"] <= main["calls"] * 0.01, main["errors"]


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
