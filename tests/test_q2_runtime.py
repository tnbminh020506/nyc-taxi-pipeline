"""Regression coverage for bounded Q2 proposals and shutdown draining."""
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import pytest
from requests import Timeout

from nyc_taxi_pipeline.pipeline import dispatch_worker
from nyc_taxi_pipeline.pipeline.stream import h3_matching
from scripts import parallel_runtime

NOW = datetime(2025, 1, 1, tzinfo=timezone.utc)


def waiting(rid, *, version=1, age=0, status="waiting"):
    return dict(
        scope_id="s", type="request_state", request_id=rid, version=version,
        status=status, match_eligible=True, requested_at=NOW - timedelta(seconds=age),
        expires_at=NOW + timedelta(minutes=1), pickup_lat=40.75, pickup_lon=-73.98,
        dropoff_lat=40.76, dropoff_lon=-73.97,
    )


def response(status, code=None):
    return Mock(status_code=status, **{"json.return_value": {"error": {"code": code}}})


def posted_partners(session):
    return [call.kwargs["json"]["partner_id"] for call in session.post.call_args_list]


@pytest.mark.parametrize("status,code", [
    (400, "invalid_request"), (409, "version_conflict"), (409, "invalid_state"),
    (409, "pair_rejected"), (422, "not_eligible"), (422, "too_far"),
])
def test_rejected_candidate_tries_next_from_same_heap(status, code):
    matcher = h3_matching.InMemoryH3Matcher("s", "r")
    matcher.apply_states([waiting("A"), waiting("B", age=2), waiting("C", age=1)])
    session = Mock()
    session.post.side_effect = [response(status, code), response(200)]

    assert matcher.propose_one("http://api", NOW, session)
    assert posted_partners(session) == ["B", "C"]


def test_failed_pair_is_not_retried_and_new_candidate_wakes_parked_anchor():
    matcher = h3_matching.InMemoryH3Matcher("s", "r")
    matcher.apply_states([waiting("A"), waiting("B", age=2)])
    session = Mock()
    session.post.side_effect = [response(409, "invalid_state"), response(200)]

    assert matcher.propose_one("http://api", NOW, session)
    assert matcher.propose_one("http://api", NOW, session)
    assert not matcher.propose_one("http://api", NOW, session)
    assert posted_partners(session) == ["B"]
    assert matcher.parked == {"A", "B"}

    matcher.apply_states([waiting("C", age=1)])
    assert matcher.propose_one("http://api", NOW, session)
    assert posted_partners(session) == ["B", "C"]
    assert session.post.call_args.args[0].split("/")[-2] in {"A", "B"}


def test_malformed_id_is_filtered_in_either_position():
    matcher = h3_matching.InMemoryH3Matcher("s", "r")
    matcher.apply_states([waiting("x" * 201, age=3), waiting("A"), waiting("B", age=2)])
    session = Mock()
    session.post.return_value = response(200)
    assert matcher.propose_one("http://api", NOW, session)
    assert session.post.call_args.args[0].endswith("/requests/A/reserve")
    assert posted_partners(session) == ["B"]


def test_proposal_budget_yields_without_retrying_a_failed_pair():
    matcher = h3_matching.InMemoryH3Matcher("s", "r")
    matcher.apply_states([waiting("A"), waiting("B", age=2), waiting("C", age=1)])
    session = Mock()
    session.post.return_value = response(409, "invalid_state")

    assert matcher.propose_one("http://api", NOW, session, max_proposals=1)
    assert posted_partners(session) == ["B"]
    assert list(matcher.queue) == ["B", "C", "A"]
    assert not matcher.propose_one("http://api", NOW, session, deadline=0)
    assert posted_partners(session) == ["B"]


def test_ambiguous_result_waits_for_newer_state(monkeypatch):
    clock = Mock(return_value=10.0)
    monkeypatch.setattr(h3_matching.time, "monotonic", clock)
    matcher = h3_matching.InMemoryH3Matcher("s", "r")
    matcher.apply_states([waiting("A"), waiting("B", age=2), waiting("C", age=1)])
    session = Mock()
    session.post.side_effect = [Timeout(), response(200)]

    assert matcher.propose_one("http://api", NOW, session)
    clock.return_value = 12.0
    matcher.apply_states([waiting("A"), waiting("B", age=2)])
    while matcher.propose_one("http://api", NOW, session):
        pass
    assert posted_partners(session) == ["B"]
    assert matcher.awaiting_state == {"A": 1, "B": 1}

    matcher.apply_states([waiting("A", version=2), waiting("B", version=2, status="reserved")])
    assert matcher.propose_one("http://api", NOW, session)
    assert {session.post.call_args.args[0].split("/")[-2], posted_partners(session)[-1]} == {"A", "C"}
    assert session.post.call_count == 2


def test_drain_deadline_survives_reload_and_reports_remaining(monkeypatch):
    store = Mock(replay_id="r")
    monkeypatch.setattr(dispatch_worker, "transaction", lambda _: nullcontext())
    monkeypatch.setattr(dispatch_worker, "rows", lambda *args: [{"total": 3}])
    update = dispatch_worker.q2_drain_status

    assert update(store, None, False, seconds=10, now=99) is None
    status = update(store, None, True, seconds=10, now=100)
    assert status == {"deadline": 110, "finished": False}
    assert update(store, dict(status), True, seconds=10, now=109) == status
    finished = update(store, dict(status), True, seconds=10, now=110)
    assert finished == {"deadline": 110, "finished": True, "remaining_requests": 3}
    assert update(store, finished, True, seconds=10, now=111) == finished
    assert store.put.call_count == 2


def test_supervisor_waits_for_q2_drain(monkeypatch):
    ops = Mock(scope_id="scope", replay_id="r")
    ops.get.side_effect = [{"finished": False}, {"finished": True}]
    monkeypatch.setattr(parallel_runtime, "transaction", lambda _: nullcontext())
    read = Mock(return_value=[{"pending": False}])
    monkeypatch.setattr(parallel_runtime, "rows", read)
    monkeypatch.setattr(parallel_runtime, "writers_ready", lambda *args: True)

    assert not parallel_runtime.drained(ops, None, [], "policy", NOW, wait_for_q2=True)
    read.assert_not_called()
    assert parallel_runtime.drained(ops, None, [], "policy", NOW, wait_for_q2=True)


def test_customer_keeps_working_only_within_q2_drain_window(monkeypatch):
    monkeypatch.setattr(dispatch_worker, "worker_active", lambda _: True)
    monkeypatch.setattr(dispatch_worker, "clock_frozen", lambda _: True)
    stamp = Mock(return_value=109)
    monkeypatch.setattr(dispatch_worker.time, "time", stamp)
    status = {"deadline": 110, "finished": False}

    assert not dispatch_worker.customer_matching_open(None, None)
    assert dispatch_worker.customer_matching_open(None, status)
    stamp.return_value = 110
    assert not dispatch_worker.customer_matching_open(None, status)
