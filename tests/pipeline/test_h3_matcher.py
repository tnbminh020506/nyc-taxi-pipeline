"""Mức 1 · Cụm H3 trên RAM (``InMemoryH3Matcher``): bán kính 500 m, độ phủ ô, xếp hạng, version, rò bộ nhớ.

Chạy: ``python -m pytest tests/pipeline/test_h3_matcher.py -q -m unit``
"""
from __future__ import annotations

import itertools
import json
import math
import random
import time
from datetime import timedelta

import pytest

from helpers import (BASE, T0, brute_force_partner, haversine_meters, percentile, point_at, rejected_event,
                     state_event, summarize)
from nyc_taxi_pipeline.pipeline.stream.h3_matching import InMemoryH3Matcher, covered_cells

pytestmark = pytest.mark.unit

NOW = T0 + timedelta(seconds=30)
DROP = (40.70, -73.90)


def matcher(**kwargs) -> InMemoryH3Matcher:
    return InMemoryH3Matcher("s", "r", **kwargs)


def waiting(m: InMemoryH3Matcher, *events) -> None:
    m.apply_states(list(events), enqueue=False)


# ---------------------------------------------------------------------------
# H01, H02: bán kính 500 m ở cả hai đầu
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("meters, expected", [(499.0, "B"), (501.0, None), (499.999, "B"), (500.001, None), (0.0, "B")])
def test_h01_pickup_radius_boundary(meters, expected):
    """H01: 499 m ghép, 501 m không; sát biên 499,999 m và 500,001 m."""
    other = point_at(*BASE, meters, 33.0)
    assert haversine_meters(*BASE, *other) == pytest.approx(meters, abs=1e-5)
    m = matcher()
    waiting(m, state_event("A", pickup=BASE, dropoff=DROP), state_event("B", pickup=other, dropoff=DROP))
    partner = m.find_partner("A", NOW)
    assert (partner or {}).get("request_id") == expected
    back = m.find_partner("B", NOW)  # đối xứng
    assert (back or {}).get("request_id") == ("A" if expected else None)


@pytest.mark.parametrize("pickup_m, dropoff_m, matched", [
    (100.0, 600.0, False), (600.0, 100.0, False), (600.0, 600.0, False), (499.0, 499.0, True), (100.0, 499.9, True),
])
def test_h02_both_ends_must_fit(pickup_m, dropoff_m, matched):
    """H02: phải thỏa cả điểm đón lẫn điểm trả."""
    m = matcher()
    waiting(m, state_event("A", pickup=BASE, dropoff=DROP),
            state_event("B", pickup=point_at(*BASE, pickup_m, 10.0), dropoff=point_at(*DROP, dropoff_m, 200.0)))
    assert bool(m.find_partner("A", NOW)) is matched


# ---------------------------------------------------------------------------
# H03, H13: độ phủ của covered_cells
# ---------------------------------------------------------------------------
LAT_RANGE, LON_RANGE = (40.49, 40.92), (-74.27, -73.68)


def _boundary_points(h3, rng):
    cell = h3.latlng_to_cell(rng.uniform(*LAT_RANGE), rng.uniform(*LON_RANGE), 9)
    boundary = h3.cell_to_boundary(cell)
    kind = rng.random()
    if kind < 0.3:  # đỉnh ô
        return rng.choice(boundary)
    if kind < 0.7:  # trên cạnh ô
        a, b = rng.choice(list(zip(boundary, boundary[1:] + boundary[:1])))
        t = rng.random()
        return a[0] + (b[0] - a[0]) * t, a[1] + (b[1] - a[1]) * t
    if kind < 0.85:  # sát đỉnh 1 m
        v = rng.choice(boundary)
        return point_at(v[0], v[1], rng.uniform(0.0, 1.0), rng.uniform(0, 360))
    return h3.cell_to_latlng(cell)  # tâm ô


def _h03_chunk(seed, count):
    """Chạy ở tiến trình con: trả (số cặp, tổng số ô, số ô lớn nhất, danh sách cặp bị sót)."""
    import h3

    rng = random.Random(seed)
    misses, total, biggest, tested = [], 0, 0, 0
    while tested < count:
        lat, lon = _boundary_points(h3, rng)
        distance = rng.choice([rng.uniform(0, 500), 499.9999, 500.0, rng.uniform(450, 500)])
        other = point_at(lat, lon, distance, rng.uniform(0, 360))
        if haversine_meters(lat, lon, *other) > 500.0:
            continue
        tested += 1
        cells = covered_cells(lat, lon)
        total += len(cells)
        biggest = max(biggest, len(cells))
        if h3.latlng_to_cell(*other, 9) not in cells:
            misses.append((lat, lon, other, distance))
    return tested, total, biggest, misses


def test_h03_covered_cells_never_miss_a_partner_cell():
    """H03: ô nhà của điểm thứ hai (cách ≤ 500 m) luôn nằm trong ``covered_cells`` của điểm thứ nhất.

    20.000 cặp chia cho 4 tiến trình để giữ tổng thời gian mức 1 dưới 2 phút.
    """
    from concurrent.futures import ProcessPoolExecutor

    with ProcessPoolExecutor(max_workers=4) as pool:
        parts = list(pool.map(_h03_chunk, [20250331 + i for i in range(4)], [5000] * 4))
    tested = sum(p[0] for p in parts)
    misses = [m for p in parts for m in p[3]]
    print(f"\nH03: {tested} cặp, số ô trung bình {sum(p[1] for p in parts) / tested:.2f}, "
          f"lớn nhất {max(p[2] for p in parts)}, sót {len(misses)}")
    assert tested == 20000
    assert not misses, f"{len(misses)} cặp có ô nhà nằm ngoài covered_cells, ví dụ {misses[:3]}"


def test_h13_covered_cells_at_extremes_of_nyc():
    """H13: bốn góc của vùng NYC, tám hướng, khoảng cách sát 500 m."""
    import h3

    for lat, lon in itertools.product(LAT_RANGE, LON_RANGE):
        cells = covered_cells(lat, lon)
        for bearing in range(0, 360, 45):
            other = point_at(lat, lon, 499.99, bearing)
            assert h3.latlng_to_cell(*other, 9) in cells, (lat, lon, bearing)
        assert h3.latlng_to_cell(lat, lon, 9) in cells


# ---------------------------------------------------------------------------
# H04: so với brute force
# ---------------------------------------------------------------------------
def _clustered_events(rng, n=2000):
    centers = [(40.758, -73.985), (40.690, -73.990), (40.740, -73.870), (40.850, -73.880), (40.60, -74.05)]
    hubs = [(40.70, -73.90), (40.80, -73.95), (40.65, -73.80)]
    events = []
    for i in range(n):
        c, h = rng.choice(centers[: rng.randint(3, 5)]), rng.choice(hubs)
        pickup = point_at(*c, abs(rng.gauss(0, 450)), rng.uniform(0, 360))
        dropoff = point_at(*h, abs(rng.gauss(0, 350)), rng.uniform(0, 360))
        requested_at = T0 + timedelta(seconds=rng.randint(0, 120))  # nhiều request trùng giây
        events.append(state_event(f"r{i:04d}", 1, "waiting", pickup=pickup, dropoff=dropoff, requested_at=requested_at,
                                  expires_at=requested_at + timedelta(seconds=rng.choice([20, 90, 180, 300]))))
    return events


def test_h04_find_partner_equals_brute_force():
    """H04: 2.000 request ở 3–5 cụm dày, kết quả ``find_partner`` trùng 100% lời giải O(n²)."""
    rng = random.Random(7)
    m = matcher()
    events = _clustered_events(rng)
    waiting(m, *events)
    ids = [e["request_id"] for e in events]
    pairs = {tuple(sorted(rng.sample(ids, 2))) for _ in range(150)}
    for low, high in pairs:
        m.apply_states([rejected_event(low, high)])
    now = T0 + timedelta(seconds=100)
    mismatches, with_partner = [], 0
    for rid in ids:
        got = m.find_partner(rid, now)
        want = brute_force_partner(m.requests, rid, now, rejected=m.rejected_pairs)
        with_partner += want is not None
        if (got or {}).get("request_id") != want:
            mismatches.append((rid, (got or {}).get("request_id"), want))
    print(f"\nH04: {len(ids)} anchor, {with_partner} có partner theo brute force, lệch {len(mismatches)}")
    assert with_partner > 500, "dữ liệu thử phải đủ dày"
    assert not mismatches, mismatches[:5]


# ---------------------------------------------------------------------------
# H05, H06: hòa và biên thời gian
# ---------------------------------------------------------------------------
def test_h05_ranking_order_is_requested_at_then_distance_then_id():
    anchor = state_event("Z", requested_at=T0 + timedelta(seconds=10))
    near, far = point_at(*BASE, 50.0, 0.0), point_at(*BASE, 200.0, 90.0)
    m = matcher()
    # (1) request cũ hơn thắng dù xa hơn
    waiting(m, anchor, state_event("old-far", pickup=far, requested_at=T0),
            state_event("new-near", pickup=near, requested_at=T0 + timedelta(seconds=5)))
    assert m.find_partner("Z", NOW)["request_id"] == "old-far"
    # (2) cùng requested_at: gần hơn ở điểm đón thắng
    m = matcher()
    waiting(m, anchor, state_event("far", pickup=far), state_event("near", pickup=near))
    assert m.find_partner("Z", NOW)["request_id"] == "near"
    # (3) cùng requested_at và cùng khoảng cách điểm đón: gần hơn ở điểm trả thắng
    m = matcher()
    waiting(m, anchor, state_event("drop-far", pickup=near, dropoff=point_at(*DROP, 300.0, 0.0)),
            state_event("drop-near", pickup=near, dropoff=point_at(*DROP, 100.0, 0.0)))
    assert m.find_partner("Z", NOW)["request_id"] == "drop-near"
    # (4) hòa hoàn toàn: request_id nhỏ hơn thắng, bất kể thứ tự đến
    for order in (("b", "a", "c"), ("c", "b", "a"), ("a", "c", "b")):
        m = matcher()
        waiting(m, anchor, *[state_event(rid, pickup=near) for rid in order])
        assert m.find_partner("Z", NOW)["request_id"] == "a", order


def test_h06_time_boundaries():
    """H06: ``requested_at == now`` còn hiệu lực; ``expires_at == now`` thì hết hạn; ``requested_at > now`` bị loại."""
    now = T0 + timedelta(seconds=60)
    cases = {
        "cand requested == now": (dict(requested_at=now), True),
        "cand requested > now": (dict(requested_at=now + timedelta(microseconds=1)), False),
        "cand expires == now": (dict(requested_at=T0, expires_at=now), False),
        "cand expires > now": (dict(requested_at=T0, expires_at=now + timedelta(microseconds=1)), True),
    }
    for name, (over, expected) in cases.items():
        m = matcher()
        waiting(m, state_event("A", requested_at=T0, expires_at=now + timedelta(minutes=5)), state_event("B", **over))
        assert bool(m.find_partner("A", now)) is expected, name
    for name, over, expected in (
        ("anchor requested > now", dict(requested_at=now + timedelta(seconds=1)), False),
        ("anchor requested == now", dict(requested_at=now), True),
        ("anchor expires == now", dict(requested_at=T0, expires_at=now), False),
    ):
        m = matcher()
        waiting(m, state_event("A", **over), state_event("B", requested_at=T0, expires_at=now + timedelta(minutes=5)))
        assert bool(m.find_partner("A", now)) is expected, name


# ---------------------------------------------------------------------------
# H07, H08, H14, H15, H16: version, trạng thái, đổi ô
# ---------------------------------------------------------------------------
def test_h07_versions_and_state_changes():
    m = matcher()
    assert m.apply_states([state_event("A", 5), state_event("B", 1)], enqueue=False) == 2
    # event cũ hơn hoặc bằng không có tác dụng
    assert m.apply_states([state_event("A", 4, "dispatched"), state_event("A", 5, "dispatched")], enqueue=False) == 0
    assert "A" in m.requests
    # mới hơn nhưng không còn waiting → gỡ khỏi requests và cells
    assert m.apply_states([state_event("A", 6, "reserved")], enqueue=False) == 1
    assert "A" not in m.requests and "A" not in set().union(*m.cells.values())
    assert m.versions["A"] == 6
    # scope khác bị bỏ qua
    assert m.apply_states([state_event("C", 1, scope="other")], enqueue=False) == 0 and "C" not in m.requests
    # match_eligible false hoặc thiếu tọa độ → gỡ
    waiting(m, state_event("D", 1), state_event("E", 1))
    waiting(m, state_event("D", 2, eligible=False), state_event("E", 2, dropoff_lat=None))
    assert "D" not in m.requests and "E" not in m.requests
    # waiting quay lại với version mới → vào lại
    waiting(m, state_event("A", 7, "waiting"))
    assert "A" in m.requests and m.requests["A"]["version"] == 7


def test_h08_h14_moving_cells_leaves_no_trace():
    import h3

    m = matcher()
    spots = [point_at(*BASE, 2000.0 * i, 45.0) for i in range(4)]
    for version, spot in enumerate(spots, start=1):
        waiting(m, state_event("A", version, pickup=spot))
        homes = [c for c, ids in m.cells.items() if "A" in ids]
        assert homes == [h3.latlng_to_cell(*spot, 9)], (version, homes)
    assert sum(len(ids) for ids in m.cells.values()) == 1
    assert all(ids for ids in m.cells.values()), "ô rỗng phải bị xóa"


def test_h15_unknown_types_are_ignored():
    m = matcher()
    assert m.apply_states([{"type": "dispatch_committed", "scope_id": "s", "request_id": "A"},
                           {"scope_id": "s", "type": "request_state", "request_id": "A", "version": 1,
                            "status": "waiting", "match_eligible": True, "pickup_lat": 40.7, "pickup_lon": -73.9,
                            "dropoff_lat": 40.7, "dropoff_lon": -73.9, "requested_at": T0.isoformat(),
                            "expires_at": (T0 + timedelta(minutes=3)).isoformat()},
                           rejected_event("A", "B", scope="other")], enqueue=False) == 1
    assert m.rejected_pairs == set() and "A" in m.requests  # chuỗi ISO cũng được nhận


def test_h16_rejection_is_per_pair():
    m = matcher()
    close = point_at(*BASE, 40.0, 0.0)
    waiting(m, state_event("A"), state_event("B", pickup=close, requested_at=T0 - timedelta(seconds=5)),
            state_event("C", pickup=close, requested_at=T0))
    assert m.find_partner("A", NOW)["request_id"] == "B"
    m.apply_states([rejected_event("B", "A")], enqueue=False)  # thứ tự id đảo vẫn chuẩn hóa
    assert m.find_partner("A", NOW)["request_id"] == "C"
    assert m.find_partner("C", NOW)["request_id"] == "B"


# ---------------------------------------------------------------------------
# H09: pair_rejected và request_state đến lệch thứ tự
# ---------------------------------------------------------------------------
H09_EVENTS = {
    "A reserved v2": state_event("A", 2, "reserved"), "A waiting v3": state_event("A", 3, "waiting"),
    "B reserved v2": state_event("B", 2, "reserved"), "B waiting v3": state_event("B", 3, "waiting"),
    "pair_rejected": rejected_event("A", "B"),
}


def _h09_run(order):
    m = matcher()
    waiting(m, state_event("A", 1), state_event("B", 1, pickup=point_at(*BASE, 30.0, 0.0)))
    for name in order:
        m.apply_states([H09_EVENTS[name]], enqueue=False)
    return m


def test_h09_in_order_delivery_keeps_the_rejection():
    """Thứ tự thật của outbox: reserved → pair_rejected → waiting."""
    m = _h09_run(["A reserved v2", "B reserved v2", "pair_rejected", "A waiting v3", "B waiting v3"])
    assert m.find_partner("A", NOW) is None and m.find_partner("B", NOW) is None


@pytest.mark.xfail(strict=True, reason="BUG-11: request_state reserved đến sau pair_rejected làm _evict xóa cặp bị từ chối")
def test_h09_any_delivery_order_keeps_the_rejection():
    """H09: với mọi hoán vị, cặp đã bị từ chối không bao giờ được đề xuất lại ở tầng RAM."""
    bad = []
    for order in itertools.permutations(H09_EVENTS):
        m = _h09_run(order)
        if m.find_partner("A", NOW) is not None:
            bad.append(order)
    print(f"\nH09: {len(bad)}/120 hoán vị làm mất cặp bị từ chối, ví dụ {bad[:1]}")
    assert not bad


# ---------------------------------------------------------------------------
# H10, H11: bóng ma sau TTL và rò bộ nhớ
# ---------------------------------------------------------------------------
def test_h10_replay_inside_ttl_is_ignored():
    m = matcher()
    waiting(m, state_event("A", 1), state_event("A", 2, "dispatched"))
    waiting(m, state_event("A", 1))
    assert m.active_count == 0


@pytest.mark.xfail(strict=True, reason="BUG-01: prune_stale_versions xóa version nên event waiting v1 cũ làm request đã dispatched sống lại")
def test_h10_stale_waiting_event_after_prune_does_not_resurrect():
    m = matcher(version_ttl_seconds=0.0)
    waiting(m, state_event("A", 1), state_event("A", 2, "dispatched"), state_event("B", 1))
    assert m.prune_stale_versions(time.monotonic() + 10) == 1  # A (đã dispatched) bị dọn version
    waiting(m, state_event("A", 1))  # Kafka giao lại event cũ
    assert m.active_count == 1, "chỉ B còn waiting"
    assert "A" not in m.requests


def test_h11_no_leak_after_full_lifecycle():
    """H11: 50.000 request đi hết vòng waiting → dispatched thì mọi cấu trúc về rỗng."""
    m = matcher(version_ttl_seconds=0.0)
    total = 50000
    chunk = []
    for i in range(total):
        spot = point_at(*BASE, (i % 400) * 40.0, (i // 400) * 7.0 % 360)
        chunk.append(state_event(f"r{i}", 1, pickup=spot, requested_at=T0))
        if i % 500 == 0 and i:
            chunk.append(rejected_event(f"r{i}", f"r{i - 1}"))  # từ chối khi request còn trong RAM
        chunk.append(state_event(f"r{i}", 2, "dispatched"))
        if len(chunk) >= 5000:
            m.apply_states(chunk)
            chunk = []
    m.apply_states(chunk)
    assert m.active_count == 0
    assert not m.cells and not m._rejected_by_req and not m.rejected_pairs and not m.retry_after and not m.queued
    assert m.prune_stale_versions(time.monotonic() + 10) == total
    assert not m.versions and not m._version_seen_at


@pytest.mark.xfail(strict=True, reason="BUG-12: pair_rejected của request không còn trong RAM (hoặc nạp lúc warmup) không bao giờ bị dọn")
def test_h11_rejected_pairs_of_absent_requests_are_dropped():
    """``warmup_from_store`` nạp mọi cặp bị từ chối của phiên, kể cả khi không request nào còn waiting."""
    m = matcher(version_ttl_seconds=0.0)
    m.apply_states([rejected_event(f"gone{i}", f"gone{i + 1}") for i in range(1000)], enqueue=False)
    m.prune_stale_versions(time.monotonic() + 10)
    assert m.active_count == 0
    assert not m.rejected_pairs and not m._rejected_by_req, f"{len(m.rejected_pairs)} cặp mồ côi"


def test_h11_stale_queue_entries_drain_without_a_request():
    """Hàng đợi giữ id của request đã rời RAM (``_evict`` không xóa khỏi deque) cho tới khi ``propose_one`` bóc ra."""
    from helpers import FakeSession

    m = matcher()
    m.apply_states([state_event(f"r{i}", 1) for i in range(1000)] + [state_event(f"r{i}", 2, "dispatched")
                                                                      for i in range(1000)])
    assert m.pending_count == 1000 and m.active_count == 0
    session = FakeSession()
    assert m.propose_one("http://api", NOW, session) is False and m.pending_count == 0
    assert session.calls == []


# ---------------------------------------------------------------------------
# H12: hiệu năng ô nóng
# ---------------------------------------------------------------------------
def _hot_zone(n, rng):
    events = []
    for i in range(n):
        spot = point_at(*BASE, 300.0 * math.sqrt(rng.random()), rng.uniform(0, 360))
        events.append(state_event(f"h{i}", 1, pickup=spot, dropoff=point_at(*DROP, i * 1e-3, 0.0),
                                  requested_at=T0 + timedelta(milliseconds=i)))
    return events


@pytest.mark.parametrize("n, samples, hard_limit_ms", [(10000, 100, 200.0), (50000, 20, None)])
def test_h12_hot_cell_find_partner_latency(n, samples, hard_limit_ms, run_dir):
    rng = random.Random(n)
    m = matcher()
    start = time.perf_counter()
    m.apply_states(_hot_zone(n, rng), enqueue=False)
    build = time.perf_counter() - start
    latencies = []
    for rid in rng.sample(sorted(m.requests), samples):
        t = time.perf_counter()
        m.find_partner(rid, NOW)
        latencies.append((time.perf_counter() - t) * 1000)
    stats = summarize(latencies)
    print(f"\nH12 n={n}: dựng {build:.2f}s, find_partner ms {stats}")
    with (run_dir / "h3_hot_cell.jsonl").open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"n": n, "build_seconds": round(build, 3), **stats}) + "\n")
    if hard_limit_ms is not None:
        assert stats["p99"] <= hard_limit_ms, stats


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
