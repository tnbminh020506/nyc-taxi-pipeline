"""Mức 2 · S1/S2 trên kho analytics thật: ``process_s1_events`` và ``process_s2_events``.

Event có dạng như sau Admission (có ``raw_topic``, ``raw_partition``, ``raw_offset``, ``event_time``).
Spark chia partition theo vùng (S1) và theo trip/request (S2); các ca ở đây tự mô phỏng việc chia đó.

Chạy: ``python -m pytest tests/pipeline/test_stream_s1_s2_db.py -q -m infra``
"""
from __future__ import annotations

import itertools
import random
import threading
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import pytest

from helpers import run_threads, sql_execute, sql_rows
from infra import olap_store, require_infra
from conftest import OLAP_DSN
from nyc_taxi_pipeline.pipeline.stream.stream_s1_alerts import process_s1_events
from nyc_taxi_pipeline.pipeline.stream.stream_s2_traffic import evict_serving_60m, process_s2_events

pytestmark = pytest.mark.infra

DAY0 = datetime(2025, 3, 31, 12, 0, tzinfo=timezone.utc)  # 08:00 New York
TOPIC = "accepted"


@pytest.fixture
def store(case_tag):
    require_infra()
    return olap_store(case_tag)


def iso(at: datetime) -> str:
    return at.astimezone(timezone.utc).isoformat()


class Feed:
    """Cấp offset tăng dần (một partition) cho event của một replay."""

    def __init__(self, store, partition=0):
        self.store, self.partition, self.next = store, partition, 0

    def _base(self, kind, at, **fields):
        event = {"event_type": kind, "scope_id": self.store.scope_id, "replay_id": self.store.replay_id,
                 "event_time": iso(at), "raw_topic": TOPIC, "raw_partition": self.partition,
                 "raw_offset": self.next}
        self.next += 1
        event.update(fields)
        return event

    def ride(self, rid, at, zone=161):
        return self._base("ride_requested", at, request_id=rid, pickup_zone_id=zone)

    def pickup(self, trip, members, at, zone=161, ordered=False):
        return self._base("pickup_completed", at, trip_id=trip, request_ids=list(members), pickup_zone_id=zone,
                          dropoff_ordered=ordered)

    def dropoff(self, trip, rid, at, zone=230):
        return self._base("dropoff_completed", at, trip_id=trip, request_id=rid, dropoff_zone_id=zone)


def s1_config(tag, *, k=2.0, m=5, grace=15):
    return {"baseline_scope_id": f"hist{tag}", "hyperparameters": {"spike_k": k, "spike_m": m, "spike_grace_seconds": grace}}


def seed_baseline(tag, zone, window_start, all_days, same_weekday):
    """Công bố một baseline cho cửa sổ ``window_start`` trong scope lịch sử ``hist<tag>``."""
    scope = f"hist{tag}"
    local = window_start.astimezone(timezone(timedelta(hours=-4)))
    sql_execute(OLAP_DSN, """
        INSERT INTO batch_runs(scope_id, batch_version, input_snapshot_id, cutoff, admission_policy_version,
                               publication_status, published_at)
        VALUES (%s, 'v1', 'snap', %s, 'p', 'published', now()) ON CONFLICT DO NOTHING
    """, (scope, window_start - timedelta(hours=1)))
    slot = local.hour * 4 + local.minute // 15
    for kind, key, value in (("all_days", 0, all_days), ("same_weekday", local.isoweekday(), same_weekday)):
        if value is None:
            continue
        sql_execute(OLAP_DSN, """
            INSERT INTO historical_baseline(scope_id, batch_version, baseline_type, zone_id, slot_15m, weekday_key,
                                            applies_on, request_sum, reference_windows, baseline_value, cutoff)
            VALUES (%s, 'v1', %s, %s, %s, %s, %s, %s, 4, %s, %s) ON CONFLICT DO NOTHING
        """, (scope, kind, zone, slot, key, local.date(), int(value * 4), value, window_start - timedelta(hours=1)))


def tables(store):
    """Ảnh chụp các bảng S2 (bỏ cột version và thời gian cập nhật, vốn khác nhau theo cách chia lô)."""
    minute = sql_rows(OLAP_DSN, """SELECT zone_id, minute_start, request_count, pickup_trip_count, dropoff_request_count,
        completed_trip_count, shared_trip_count FROM stream_minute_counts WHERE replay_id = %s ORDER BY 1, 2""",
                      (store.replay_id,))
    window = sql_rows(OLAP_DSN, """SELECT zone_id, window_start, pickup_trip_count, dropoff_request_count,
        completed_trip_count, shared_trip_count FROM stream_window_counts WHERE scope_id = %s ORDER BY 1, 2""",
                      (store.scope_id,))
    serving = sql_rows(OLAP_DSN, """SELECT zone_id, minute_start, request_count, pickup_trip_count, dropoff_request_count,
        completed_trip_count, shared_trip_count FROM stream_serving_60m WHERE replay_id = %s ORDER BY 1, 2""",
                       (store.replay_id,))
    return {"minute": minute, "window": window, "serving": serving}


def run_s2(store, events, *, evict=True):
    done = process_s2_events(store, events)
    if evict:
        evict_serving_60m(store.dsn, store.scope_id, store.replay_id)
    return done


# ---------------------------------------------------------------------------
# Bộ dữ liệu cho E02, E03 và lời giải độc lập (oracle)
# ---------------------------------------------------------------------------
def floor_minute(at):
    return at.replace(second=0, microsecond=0)


def floor_window(at):
    return at.replace(minute=at.minute // 15 * 15, second=0, microsecond=0)


class Dataset:
    """Chuyến solo và shared, dropoff đến trước pickup, sai thành viên, trả khác vùng, bản gửi lại giống hệt."""

    def __init__(self, store, seed, trips=50, span_minutes=48, prefix="t"):
        rng = random.Random(seed)
        feed = Feed(store, partition=seed)
        self.events, self.trips = [], []
        for i in range(trips):
            shared = rng.random() < 0.55
            members = [f"{prefix}{i}-r{j}" for j in range(2 if shared else 1)]
            pickup_at = DAY0 + timedelta(seconds=rng.randint(60, span_minutes * 60 - 1500))
            pickup_zone = rng.choice([161, 162, 163])
            ordered = rng.random() < 0.5
            drops, finish = {}, rng.random() < 0.85
            for rid in members:
                if finish or rid == members[0]:
                    drops[rid] = (pickup_at + timedelta(seconds=rng.randint(60, 1300), microseconds=rng.choice([0, 999999])),
                                  rng.choice([230, 231, 232]))
            if shared and finish and rng.random() < 0.3:  # cùng thời điểm, khác vùng
                tie = drops[members[0]][0]
                drops[members[1]] = (tie, 233)
            trip = {"trip": f"{prefix}{i}", "members": members, "ordered": ordered, "pickup_at": pickup_at,
                    "pickup_zone": pickup_zone, "drops": drops}
            self.trips.append(trip)
            for rid in members:
                self.events.append(feed.ride(rid, pickup_at - timedelta(seconds=rng.randint(5, 50)), pickup_zone))
            self.events.append(feed.pickup(trip["trip"], members, pickup_at, pickup_zone, ordered))
            if rng.random() < 0.5:  # pickup gửi lại giống hệt
                self.events.append(feed.pickup(trip["trip"], members, pickup_at, pickup_zone, ordered))
            for rid, (at, zone) in drops.items():
                self.events.append(feed.dropoff(trip["trip"], rid, at, zone))
                if rng.random() < 0.4:  # bản gửi lại giống hệt, offset khác
                    self.events.append(feed.dropoff(trip["trip"], rid, at, zone))
            if rng.random() < 0.4:  # dropoff của người không thuộc chuyến
                self.events.append(feed.dropoff(trip["trip"], f"{prefix}{i}-stranger", pickup_at + timedelta(seconds=90), 240))
        self.expected = self._oracle()

    def _oracle(self):
        minute = defaultdict(lambda: [0, 0, 0, 0, 0])
        window = defaultdict(lambda: [0, 0, 0, 0])

        def add(zone, at, *, r=0, p=0, d=0, c=0, s=0):
            m = minute[(zone, floor_minute(at))]
            for index, value in enumerate((r, p, d, c, s)):
                m[index] += value
            if p or d or c or s:
                w = window[(zone, floor_window(at))]
                for index, value in enumerate((p, d, c, s)):
                    w[index] += value

        for trip in self.trips:
            for _ in trip["members"]:
                pass
            add(trip["pickup_zone"], trip["pickup_at"], p=1, s=1 if len(trip["members"]) > 1 else 0)
            for rid, (at, zone) in trip["drops"].items():
                add(zone, at, d=1)
            if set(trip["drops"]) == set(trip["members"]):
                last = trip["members"][-1]
                primary_at = max(
                    ((1 if trip["ordered"] and rid == last else 0), at, rid) for rid, (at, _) in trip["drops"].items())
                primary_time = primary_at[1]
                for zone in sorted({z for _, (t, z) in trip["drops"].items() if t == primary_time}):
                    add(zone, primary_time, c=1)
        return minute, window

    def requests_by_minute(self):
        return None


def table_rows(store, expected):
    minute, window = expected
    got = tables(store)
    return got, minute, window


def counts_of(rows, keys, fields):
    return {(r[keys[0]], r[keys[1]]): [r[f] for f in fields] for r in rows}


MINUTE_FIELDS = ("request_count", "pickup_trip_count", "dropoff_request_count", "completed_trip_count", "shared_trip_count")
WINDOW_FIELDS = ("pickup_trip_count", "dropoff_request_count", "completed_trip_count", "shared_trip_count")


def request_minutes(dataset, feed_events):
    """Số request theo (vùng, phút) lấy thẳng từ event ``ride_requested``."""
    totals = defaultdict(int)
    for ev in feed_events:
        if ev["event_type"] == "ride_requested":
            totals[(ev["pickup_zone_id"], floor_minute(datetime.fromisoformat(ev["event_time"])))] += 1
    return totals


def assert_matches_oracle(store, dataset):
    got = tables(store)
    minute, window = dataset.expected
    requests = request_minutes(dataset, dataset.events)
    expected_minute = {k: list(v) for k, v in minute.items()}
    for key, n in requests.items():
        expected_minute.setdefault(key, [0, 0, 0, 0, 0])[0] = n
    assert counts_of(got["minute"], ("zone_id", "minute_start"), MINUTE_FIELDS) == expected_minute
    assert counts_of(got["window"], ("zone_id", "window_start"), WINDOW_FIELDS) == {k: v for k, v in window.items()
                                                                                    if any(v)}
    assert got["serving"] == got["minute"], "serving_60m phải trùng minute trong khoảng 48 phút"


def split_batches(events, rng, biggest=60):
    batches, index = [], 0
    while index < len(events):
        size = rng.randint(1, biggest)
        batches.append(events[index:index + size])
        index += size
    return batches


# ---------------------------------------------------------------------------
# E01: chạy lại cùng một lô
# ---------------------------------------------------------------------------
def test_e01_s2_replaying_a_batch_does_not_double_count(store):
    data = Dataset(store, 1, trips=12)
    batches = split_batches(data.events, random.Random(1), 25)
    for batch in batches:
        run_s2(store, batch)
    first = tables(store)
    for batch in batches:
        assert run_s2(store, batch) == 0, "mọi offset đã có receipt"
    assert tables(store) == first
    assert_matches_oracle(store, data)


def test_e01_s1_replay_counts_once_and_alerts_once(store, case_tag):
    feed = Feed(store)
    window = DAY0
    seed_baseline(case_tag, 161, window, all_days=2.0, same_weekday=None)
    config, sent = s1_config(case_tag), []
    first = [feed.ride(f"a{i}", window + timedelta(seconds=10 * i)) for i in range(3)]  # 3 > baseline 2 → báo
    assert process_s1_events(store, config, first, sent.extend) == 3
    assert len(sent) == 1 and sent[0]["alert_type"] == "baseline_crossing" and sent[0]["previous_count"] == 0
    row = sql_rows(OLAP_DSN, "SELECT request_count FROM stream_window_counts WHERE scope_id = %s", (store.scope_id,))[0]
    assert row["request_count"] == 3
    # Spark chạy lại đúng lô đó: không đếm lại, không báo lại
    assert process_s1_events(store, config, first, sent.extend) == 0 and len(sent) == 1
    assert sql_rows(OLAP_DSN, "SELECT request_count FROM stream_window_counts WHERE scope_id = %s",
                    (store.scope_id,))[0]["request_count"] == 3
    # lô sau cộng thêm, đúng một lần
    more = [feed.ride("a3", window + timedelta(seconds=100))]
    assert process_s1_events(store, config, more, sent.extend) == 1 and len(sent) == 1
    assert sql_rows(OLAP_DSN, "SELECT request_count FROM stream_window_counts WHERE scope_id = %s",
                    (store.scope_id,))[0]["request_count"] == 4


def test_e01_s1_alert_publish_failure_is_retryable_with_the_same_ids(store, case_tag):
    feed = Feed(store)
    seed_baseline(case_tag, 161, DAY0, all_days=1.0, same_weekday=None)
    config, attempts = s1_config(case_tag), []
    batch = [feed.ride(f"a{i}", DAY0 + timedelta(seconds=i)) for i in range(2)]

    def broken(messages):
        attempts.append([m["message_id"] for m in messages])
        raise ConnectionError("Kafka không ack")

    with pytest.raises(ConnectionError):
        process_s1_events(store, config, batch, broken)
    stored = sql_rows(OLAP_DSN, "SELECT request_count FROM stream_window_counts WHERE scope_id = %s", (store.scope_id,))
    assert stored[0]["request_count"] == 0, "chưa ghi số vượt ngưỡng khi Kafka chưa ack"
    sent = []
    assert process_s1_events(store, config, batch, sent.extend) == 2
    assert [m["message_id"] for m in sent] == attempts[0], "retry gửi lại đúng cảnh báo cũ"
    assert sql_rows(OLAP_DSN, "SELECT request_count FROM stream_window_counts WHERE scope_id = %s",
                    (store.scope_id,))[0]["request_count"] == 2


# ---------------------------------------------------------------------------
# E02: không phụ thuộc thứ tự và cách chia lô
# ---------------------------------------------------------------------------
def test_e02_s2_totals_do_not_depend_on_order_or_batching(case_tag):
    require_infra()
    seed = 20250331
    reference_store = olap_store(case_tag + "ref")
    reference = Dataset(reference_store, seed, trips=50)
    assert len(reference.events) >= 260
    for batch in split_batches(sorted(reference.events, key=lambda e: e["event_time"]), random.Random(0), 40):
        run_s2(reference_store, batch)
    baseline = tables(reference_store)
    assert_matches_oracle(reference_store, reference)
    differences = []
    for run in range(20):
        rng = random.Random(run)
        store = olap_store(f"{case_tag}p{run}")
        data = Dataset(store, seed, trips=50)  # cùng nội dung, store khác
        events = list(data.events)
        rng.shuffle(events)
        for batch in split_batches(events, rng, 60):
            run_s2(store, batch)
        got = tables(store)
        if got != baseline:
            differences.append((run, {k: len(v) for k, v in got.items()}))
    print(f"\nE02: 20 hoán vị, {len(differences)} lần khác kết quả chuẩn; tổng {len(reference.events)} event")
    assert not differences, differences[:3]


# ---------------------------------------------------------------------------
# E03: ghi đồng thời
# ---------------------------------------------------------------------------
def test_e03_s2_concurrent_partitions_never_lose_an_update(case_tag):
    require_infra()
    for round_ in range(3):
        store = olap_store(f"{case_tag}c{round_}")
        parts = [Dataset(store, 100 + i, trips=20, prefix=f"p{i}-") for i in range(4)]  # 4 partition, trip riêng

        def feed_part(i):
            rng = random.Random(i)
            events = list(parts[i].events)
            rng.shuffle(events)
            for batch in split_batches(events, rng, 15):
                run_s2(store, batch)
            return len(events)

        results = run_threads(4, feed_part, timeout=120)
        assert all(isinstance(r, int) for r in results), results
        minute, window, requests = defaultdict(lambda: [0] * 5), defaultdict(lambda: [0] * 4), defaultdict(int)
        for part in parts:
            for key, v in part.expected[0].items():
                for index, value in enumerate(v):
                    minute[key][index] += value
            for key, v in part.expected[1].items():
                for index, value in enumerate(v):
                    window[key][index] += value
            for key, n in request_minutes(part, part.events).items():
                requests[key] += n
        for key, n in requests.items():
            minute[key][0] = n
        got = tables(store)
        assert counts_of(got["minute"], ("zone_id", "minute_start"), MINUTE_FIELDS) == {k: v for k, v in minute.items()}
        assert counts_of(got["window"], ("zone_id", "window_start"), WINDOW_FIELDS) == {
            k: v for k, v in window.items() if any(v)}


def test_e03_s1_two_batches_on_one_zone_both_land(store, case_tag):
    """Không có cảnh báo (nhánh một giao dịch): khóa vùng phải chặn mất cập nhật."""
    feeds = [Feed(store, partition=i) for i in range(4)]
    config, alerts = s1_config(case_tag), []

    def work(i):
        for step in range(15):  # mỗi sự kiện cách nhau 20 s: không bucket 15 s nào quá 4 request, nên không có cảnh báo
            batch = [feeds[i].ride(f"w{i}-{step}-{n}", DAY0 + timedelta(seconds=(step * 4 + n) * 20 + i), zone=161)
                     for n in range(4)]
            process_s1_events(store, config, batch, alerts.extend)
        return True

    results = run_threads(4, work, timeout=120)
    assert all(r is True for r in results), results
    total = sql_rows(OLAP_DSN, "SELECT sum(request_count) AS n FROM stream_window_counts WHERE scope_id = %s", (store.scope_id,))[0]["n"]
    assert not alerts, alerts[:1]
    assert total == 4 * 15 * 4


@pytest.mark.xfail(strict=True, reason="BUG-05: S1 nhánh có cảnh báo nhả khóa vùng khi gửi Kafka rồi ghi đè request_count bằng giá trị tính ở đầu lô")
def test_e03_s1_alert_path_does_not_overwrite_a_concurrent_batch(store, case_tag):
    """Lô A có cảnh báo đang chờ Kafka ack; lô B cùng vùng, cùng cửa sổ chen vào và commit xong; A tiếp tục."""
    feed_a, feed_b = Feed(store, partition=0), Feed(store, partition=1)
    config = s1_config(case_tag)
    seed_baseline(case_tag, 161, DAY0, all_days=2.0, same_weekday=None)
    a_events = [feed_a.ride(f"a{i}", DAY0 + timedelta(seconds=i)) for i in range(4)]  # 4 > baseline 2: có cảnh báo
    b_events = [feed_b.ride(f"b{i}", DAY0 + timedelta(minutes=5, seconds=i)) for i in range(6)]
    entered, release, outcome = threading.Event(), threading.Event(), {}

    def slow_publish(messages):
        entered.set()
        assert release.wait(30), "lô B không xong"

    def run_a():
        outcome["a"] = process_s1_events(store, config, a_events, slow_publish)

    thread = threading.Thread(target=run_a)
    thread.start()
    assert entered.wait(30)
    assert process_s1_events(store, config, b_events, lambda messages: None) == 6  # B chen vào và xong
    release.set()
    thread.join(60)
    total = sql_rows(OLAP_DSN, "SELECT request_count FROM stream_window_counts WHERE scope_id = %s", (store.scope_id,))[0]["request_count"]
    assert outcome["a"] == 4 and total == 10, f"tổng đúng là 10 nhưng kho có {total}: lô B bị ghi đè"


# ---------------------------------------------------------------------------
# E04: biên thời gian và serving 60 phút
# ---------------------------------------------------------------------------
def test_e04_minute_and_window_boundaries(store):
    feed = Feed(store)
    t = DAY0  # 08:00
    events = [
        feed.ride("r-1", t + timedelta(minutes=14, seconds=59, microseconds=999999)),  # 08:14:59.999999
        feed.ride("r-2", t + timedelta(minutes=15)),  # 08:15:00
        feed.pickup("p-1", ["r-1"], t + timedelta(minutes=14, seconds=59, microseconds=999999)),
        feed.pickup("p-2", ["r-2"], t + timedelta(minutes=15)),
        feed.pickup("p-3", ["r-3", "r-4"], t + timedelta(minutes=29, seconds=59, microseconds=999999)),
    ]
    run_s2(store, events)
    got = tables(store)
    minutes = {r["minute_start"]: r for r in got["minute"]}
    assert minutes[t + timedelta(minutes=14)]["request_count"] == 1 and minutes[t + timedelta(minutes=14)]["pickup_trip_count"] == 1
    assert minutes[t + timedelta(minutes=15)]["request_count"] == 1 and minutes[t + timedelta(minutes=15)]["pickup_trip_count"] == 1
    windows = {r["window_start"]: r for r in got["window"]}
    assert windows[t]["pickup_trip_count"] == 1, "08:14:59.999999 thuộc cửa sổ 08:00"
    assert windows[t + timedelta(minutes=15)]["pickup_trip_count"] == 2, "08:15:00 và 08:29:59.999999 thuộc cửa sổ 08:15"
    assert windows[t + timedelta(minutes=15)]["shared_trip_count"] == 1


def test_e04_serving_view_keeps_exactly_the_recent_minutes(store):
    from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV
    from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

    feed = Feed(store)
    events = [feed.pickup(f"m{m}", [f"m{m}-r"], DAY0 + timedelta(minutes=m, seconds=30)) for m in range(0, 91)]
    for batch in split_batches(events, random.Random(3), 10):
        run_s2(store, batch)
    minutes = sql_rows(OLAP_DSN, "SELECT minute_start FROM stream_serving_60m WHERE replay_id = %s ORDER BY 1", (store.replay_id,))
    newest = DAY0 + timedelta(minutes=90)
    oldest_kept = min(r["minute_start"] for r in minutes)
    assert oldest_kept == newest - timedelta(minutes=61) and len(minutes) == 62, (oldest_kept, len(minutes))
    history = sql_rows(OLAP_DSN, "SELECT count(*) AS n FROM stream_minute_counts WHERE replay_id = %s", (store.replay_id,))[0]["n"]
    assert history == 91, "lịch sử phút vẫn đủ trong kho"
    repo = StreamRepository(store, None)
    as_of = newest + timedelta(minutes=1)
    view = TV.serving_view(repo.read_traffic_minutes(store.replay_id, as_of), as_of, zones=[161])
    assert view[0]["pickup_trip_count_60m"] == 60, view[0]


# ---------------------------------------------------------------------------
# E05: ngưỡng spike
# ---------------------------------------------------------------------------
SPIKE_CASES = [
    (3, 7, "ratio"), (3, 6, None), (0, 6, "zero"), (0, 5, None), (1, 6, "ratio"), (2, 5, None), (2, 6, "ratio"),
    (3, 3, None),
]


@pytest.mark.parametrize("previous, current, reason", SPIKE_CASES)
def test_e05_spike_thresholds_k2_m5(store, case_tag, previous, current, reason):
    from nyc_taxi_pipeline.pipeline.stream import demand_spikes as spikes

    feed = Feed(store)
    config, sent = s1_config(case_tag), []
    zone = 161
    t = DAY0
    events = [feed.ride("anchor", t, zone)]  # bucket đầu phiên, không được xét
    events += [feed.ride(f"p{i}", t + timedelta(seconds=15, milliseconds=i), zone) for i in range(previous)]
    events += [feed.ride(f"c{i}", t + timedelta(seconds=30, milliseconds=i), zone) for i in range(current)]
    events += [feed.ride("tail", t + timedelta(seconds=75), zone)]  # đẩy tiến độ qua grace
    process_s1_events(store, config, events, sent.extend)
    spike = [m for m in sent if m["alert_type"] == spikes.ALERT_TYPE
             and m["current_interval_start"] == t + timedelta(seconds=30)]
    if reason is None:
        assert not spike, spike
    else:
        assert len(spike) == 1, sent
        expected = spikes.REASON_FROM_ZERO if reason == "zero" else spikes.REASON_RATIO
        assert (spike[0]["previous_count"], spike[0]["current_count"], spike[0]["reason"]) == (previous, current, expected)


def test_e05_spike_alert_id_is_stable_across_retry(store, case_tag):
    from nyc_taxi_pipeline.pipeline.stream import demand_spikes as spikes

    feed = Feed(store)
    config, sent = s1_config(case_tag), []
    t = DAY0
    events = ([feed.ride("anchor", t)] + [feed.ride(f"c{i}", t + timedelta(seconds=30, milliseconds=i)) for i in range(8)]
              + [feed.ride("tail", t + timedelta(seconds=75))])
    attempts = []

    def flaky(messages):
        attempts.append([m["alert_id"] for m in messages if "alert_id" in m])
        if len(attempts) == 1:
            raise ConnectionError("Kafka không ack")

    with pytest.raises(ConnectionError):
        process_s1_events(store, config, events, flaky)
    process_s1_events(store, config, events, flaky)
    assert attempts[0] == attempts[1] and attempts[0], attempts
    assert process_s1_events(store, config, events, flaky) == 0 and len(attempts) == 2


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
