"""Mức 2 · Q2 chạy thật: ``api`` (intake nhúng) + ``outbox`` + ``q2`` qua Kafka và PostgreSQL.

Request đã được chấp nhận được đẩy vào topic ``accepted`` (như ``tests/e2e_parallel_dispatch.py``). Không có
Admission, S1/S2, customer, pickup, dropoff: chỉ kiểm đoạn ``accepted → intake → outbox → state topic → H3 → reserve``.

Chạy: ``python -m pytest tests/pipeline/test_q2_live.py -q -m infra``
"""
from __future__ import annotations

import json
import random
import threading
import time
from datetime import datetime, timedelta, timezone

import pytest

from conftest import OLTP_DSN
from helpers import BASE, point_at, sql_rows, summarize
from infra import LiveStack, require_infra, wait_until

pytestmark = pytest.mark.infra

SPACING_M = 1500.0  # khoảng cách giữa hai nhóm: lớn hơn 500 + 2×400 nên nhóm khác nhau không bao giờ ghép nhầm
GRID = 60


def grid_point(index: int):
    row, col = divmod(index, GRID)
    return point_at(*point_at(*BASE, SPACING_M * row, 0.0), SPACING_M * col, 90.0)


def layout(pairs: int, singles: int, seed: int = 1):
    """Danh sách (id, đón, trả, id cặp hoặc None). Cặp cách 100–400 m cả hai đầu; lẻ nằm riêng một ô."""
    rng = random.Random(seed)
    people, group = [], 0
    for i in range(pairs):
        pickup, dropoff = grid_point(group), grid_point(GRID * GRID - 1 - group)
        group += 1
        d1, d2 = rng.uniform(100, 400), rng.uniform(100, 400)
        people.append((f"p{i:05d}a", pickup, dropoff, f"p{i:05d}"))
        people.append((f"p{i:05d}b", point_at(*pickup, d1, rng.uniform(0, 360)), point_at(*dropoff, d2, rng.uniform(0, 360)),
                       f"p{i:05d}"))
    for i in range(singles):
        pickup, dropoff = grid_point(group), grid_point(GRID * GRID - 1 - group)
        group += 1
        people.append((f"s{i:05d}", pickup, dropoff, None))
    return people


@pytest.fixture
def stack_factory(case_tag, run_dir):
    require_infra(kafka=True)
    made = []

    def make(**kwargs):
        stack = LiveStack(f"q{case_tag}{len(made)}", run_dir, **kwargs)
        made.append(stack)
        return stack.start()

    yield make
    for stack in made:
        stack.stop()


def reserved_pairs(stack):
    return {frozenset((p["request_a_id"], p["request_b_id"])) for p in stack.proposals()}


# ---------------------------------------------------------------------------
# F01
# ---------------------------------------------------------------------------
def test_f01_twenty_certain_pairs_and_twenty_loners(stack_factory):
    stack = stack_factory()
    people = layout(20, 20)
    now = datetime.now(timezone.utc)
    stack.send([stack.event(rid, pickup, dropoff, requested_at=now - timedelta(seconds=2)) for rid, pickup, dropoff, _ in people])
    expected = {frozenset((f"p{i:05d}a", f"p{i:05d}b")) for i in range(20)}
    started = time.monotonic()
    try:
        wait_until(lambda: len(stack.proposals()) >= 20, timeout=30, interval=0.5, what="20 proposal")
    finally:
        print(f"\nF01: {len(stack.proposals())} proposal sau {time.monotonic() - started:.1f} s thật")
    stack.assert_alive()
    got = reserved_pairs(stack)
    assert got == expected, {"thiếu": sorted(map(sorted, expected - got))[:3], "thừa": sorted(map(sorted, got - expected))[:3]}
    assert not any(rid.startswith("s") for pair in got for rid in pair), "request lẻ không được vào proposal"
    assert len(stack.proposals()) == 20, "không có proposal trùng"


# ---------------------------------------------------------------------------
# F02
# ---------------------------------------------------------------------------
def test_f02_five_thousand_requests_in_one_simulated_minute(stack_factory, run_dir):
    stack = stack_factory(pool=6)
    pairs, singles = 1500, 2000  # 3.000 request có partner (60%)
    people = layout(pairs, singles, seed=2)
    rng = random.Random(3)
    rng.shuffle(people)
    now = datetime.now(timezone.utc)
    lags = []
    stop = threading.Event()

    def sample_lag():
        while not stop.is_set():
            try:
                lags.append((time.time(), stack.state_lag()))
            except Exception:  # noqa: BLE001
                pass
            stop.wait(3)

    sampler = threading.Thread(target=sample_lag, daemon=True)
    sampler.start()
    begin = time.time()
    events = [stack.event(rid, pickup, dropoff, requested_at=now - timedelta(seconds=rng.uniform(0, 60)))
              for rid, pickup, dropoff, _ in people]
    for index in range(0, len(events), 500):  # đẩy theo lô để mô phỏng nguồn đến liên tục
        stack.send(events[index:index + 500])
    sent_in = time.time() - begin
    try:
        wait_until(lambda: len(stack.proposals()) >= pairs or not stack.alive("q2"), timeout=170, interval=2.0,
                   what=f"{pairs} proposal")
    except TimeoutError:
        pass
    finally:
        stop.set()
    proposals = stack.proposals()
    stack.assert_alive()
    latencies = [float(p["created"]) - max(stack.sent_at[p["request_a_id"]], stack.sent_at[p["request_b_id"]]) for p in proposals]
    expected = {frozenset((f"p{i:05d}a", f"p{i:05d}b")) for i in range(pairs)}
    got = reserved_pairs(stack)
    summary = {"requests": len(people), "pairs_expected": pairs, "proposals": len(proposals), "send_seconds": round(sent_in, 1),
               "latency_s": summarize(latencies), "state_lag_max": max((v for _, v in lags), default=None),
               "state_lag_last": lags[-1][1] if lags else None, "wrong_pairs": len(got - expected)}
    print("\nF02:", json.dumps(summary))
    (run_dir / "f02_q2_latency.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    assert not (got - expected), "không được ghép nhầm"
    assert len(proposals) >= 0.9 * pairs, f"chỉ {len(proposals)}/{pairs} cặp có proposal sau 170 s"


# ---------------------------------------------------------------------------
# F03
# ---------------------------------------------------------------------------
def test_f03_q2_killed_mid_run_rebuilds_ram_and_finishes_without_duplicates(stack_factory):
    stack = stack_factory()
    pairs = 150
    people = layout(pairs, 0, seed=4)
    rng = random.Random(5)
    now = datetime.now(timezone.utc)
    rng.shuffle(people)  # xáo để thành viên của một cặp nằm rải ở hai nửa
    first, second = people[: len(people) // 2], people[len(people) // 2:]
    stack.send([stack.event(rid, pk, dr, requested_at=now - timedelta(seconds=1)) for rid, pk, dr, _ in first])
    wait_until(lambda: len(stack.proposals()) >= 5, timeout=60, interval=0.5, what="vài proposal đầu")
    stack.kill("q2")
    before = len(stack.proposals())
    stack.send([stack.event(rid, pk, dr, requested_at=now - timedelta(seconds=1)) for rid, pk, dr, _ in second])
    time.sleep(3)
    mid = len(stack.proposals())
    stack.spawn("q2")  # RAM dựng lại bằng warmup_from_store và state topic
    wait_until(lambda: len(stack.proposals()) >= pairs, timeout=120, interval=1.0, what=f"{pairs} proposal sau khi khởi động lại")
    stack.assert_alive()
    got = stack.proposals()
    print(f"\nF03: proposal trước khi kill {before}, trong lúc q2 chết {mid}, sau khi chạy lại {len(got)}")
    assert len(got) == pairs and len(reserved_pairs(stack)) == pairs, "không proposal trùng"
    assert reserved_pairs(stack) == {frozenset((f"p{i:05d}a", f"p{i:05d}b")) for i in range(pairs)}
    members = [rid for p in got for rid in (p["request_a_id"], p["request_b_id"])]
    assert len(members) == len(set(members)), "một request nằm trong hai proposal"


# ---------------------------------------------------------------------------
# F04
# ---------------------------------------------------------------------------
def test_f04_clock_reaches_until_how_many_pairs_miss_the_match(stack_factory, run_dir):
    """Ghi nhận: tốc độ 30×, ``until`` sau 90 giây mô phỏng (3 giây thật), 100 cặp phát ngay sau khi đồng hồ chạy."""
    stack = stack_factory(shared_clock=True, speed=30.0, until_seconds=90, defer_clock=True)
    pairs = 100
    people = layout(pairs, 0, seed=6)
    sim_now = stack.clock.now()
    stack.send([stack.event(rid, pk, dr, requested_at=sim_now - timedelta(seconds=1)) for rid, pk, dr, _ in people])
    began = time.monotonic()
    stack.start_clock()  # worker đang chờ; từ đây còn 3 giây thật tới ``until``
    time.sleep(25)
    stack.assert_alive()
    proposals = stack.proposals()
    registered = sql_rows(OLTP_DSN, "SELECT status, count(*) AS n FROM ride_requests WHERE replay_id = %s GROUP BY status",
                          (stack.tag,))
    summary = {"pairs_sent": pairs, "proposals": len(proposals), "missed_pairs": pairs - len(proposals),
               "status": stack.clock.status()["status"], "request_status": {r["status"]: r["n"] for r in registered},
               "seconds_since_start": round(time.monotonic() - began, 1)}
    print("\nF04:", json.dumps(summary))
    (run_dir / "f04_clock_until.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    assert summary["status"] in ("RUNNING", "STOPPING", "STOPPED")


# ---------------------------------------------------------------------------
# F05
# ---------------------------------------------------------------------------
@pytest.mark.xfail(strict=True, reason="BUG-02: request_id dài hơn 200 ký tự làm API trả 400 và worker q2 thoát (HTTPError không được bắt)")
def test_f05_one_malformed_request_must_not_kill_q2(stack_factory):
    stack = stack_factory()
    pickup, dropoff = grid_point(0), grid_point(1)
    long_id = "x" * 201
    now = datetime.now(timezone.utc)
    stack.send([stack.event(long_id, pickup, dropoff, requested_at=now - timedelta(seconds=2)),
                stack.event("short", point_at(*pickup, 100.0, 0.0), point_at(*dropoff, 100.0, 0.0),
                            requested_at=now - timedelta(seconds=1))])
    time.sleep(15)
    assert stack.alive("q2"), stack.tail("q2")
    healthy = [stack.event(f"ok{i}", grid_point(10 + i), grid_point(100 + i), requested_at=now - timedelta(seconds=1))
               for i in range(2)]
    stack.send([healthy[0], stack.event("ok0b", point_at(*grid_point(10), 100.0, 0.0), point_at(*grid_point(100), 100.0, 0.0),
                                        requested_at=now - timedelta(seconds=1))])
    wait_until(lambda: any(p["request_a_id"] == "ok0" for p in stack.proposals()), timeout=30, what="cặp bình thường vẫn ghép được")


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
