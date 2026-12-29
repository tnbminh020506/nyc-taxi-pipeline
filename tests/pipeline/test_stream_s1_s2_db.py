"""Mức 2 · S1/S2 trên kho analytics thật: ``process_s1_events`` và ``process_s2_events``.

Event có dạng như sau Admission (có ``raw_topic``, ``raw_partition``, ``raw_offset``, ``event_time``).
Spark chia partition theo vùng (S1) và theo trip/request (S2); các ca ở đây tự mô phỏng việc chia đó.

Chạy: ``python -m pytest tests/pipeline/test_stream_s1_s2_db.py -q -m infra``
"""
from __future__ import annotations

import itertools
import json
import random
import threading
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import pytest

from helpers import run_threads, sql_execute, sql_rows
from infra import olap_store, require_infra
from conftest import OLAP_DSN
from spike_tools import (STEP, T0, bucket_events, bucket_index, bucket_table, episodes_in_store, median_of, model_openings,
                         pending_in_store, spike_config)
from nyc_taxi_pipeline.pipeline.stream import demand_spikes as spikes
from nyc_taxi_pipeline.pipeline.stream.demand_spikes import exceeds
from nyc_taxi_pipeline.pipeline.stream.spike_finalizer import finalize_spikes, publish_pending_spikes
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
# E05: spike theo bộ chốt đồng hồ (``finalize_spikes`` + ``publish_pending_spikes``)
#
# ``process_s1_events`` chỉ ghi số đếm bucket 15 s. Cảnh báo sinh khi đồng hồ chốt qua bucket: so với trung vị 4
# bucket trước, mở một "đợt" và đóng sau 4 bucket liên tiếp ``<= max(M, tham chiếu)``.
# ---------------------------------------------------------------------------
def load_zone(store, config, feed, zone, counts, **kwargs):
    events = bucket_events(feed, zone, counts, **kwargs)
    if events:
        process_s1_events(store, config, events, lambda messages: None)


def seal(store, config, steps, *, start=T0):
    """Chốt mọi bucket nằm trước ``T0 + steps × 15 s``."""
    finalize_spikes(store, config, start, T0 + steps * STEP)


def sent_after_publish(store):
    sent = []
    publish_pending_spikes(store, sent.extend)
    return sent


def random_tables(rng, zones, buckets):
    """Số đếm ngẫu nhiên (nền thấp, thỉnh thoảng bùng) cho ``zones`` vùng, ``buckets`` bucket."""
    tables = {}
    for index in range(zones):
        base, counts = rng.choice([0, 1, 2, 3]), {}
        for bucket in range(buckets):
            count = max(0, base + rng.randint(-1, 2))
            if rng.random() < 0.10:
                count = rng.randint(6, 30)
            if count:
                counts[bucket] = count
        tables[1001 + index] = counts
    return tables


def load_tables(store, config, tables, chunk=500):
    feed, events = Feed(store), []
    for zone, counts in tables.items():
        events += bucket_events(feed, zone, [counts.get(b, 0) for b in range(max(counts, default=-1) + 1)])
    for at in range(0, len(events), chunk):
        process_s1_events(store, config, events[at:at + chunk], lambda messages: None)


def compare_with_model(store, tables, steps, *, k=2.0, m=5):
    """So các đợt trong kho với mô hình độc lập: cùng tập (vùng, bucket mở), cùng trạng thái đóng và ``ended_at``."""
    got = {(p["zone_id"], bucket_index(p["current_interval_start"])): p for p in episodes_in_store(store)}
    want = {(zone, ep["opened"]): ep for zone, counts in tables.items() for ep in model_openings(counts, steps, k, m)}
    assert set(got) == set(want), {"thiếu": sorted(set(want) - set(got))[:5], "thừa": sorted(set(got) - set(want))[:5]}
    for key, ep in want.items():
        payload = got[key]
        assert (payload["status"] == "closed") == (ep["closed_at"] is not None), (key, payload["status"], ep)
        if ep["ended"] is not None:
            assert bucket_index(payload["ended_at"]) == ep["ended"], (key, payload["ended_at"], ep)
    return got


def test_e05a_all_zero_reference_is_increase_from_zero(store, case_tag):
    feed, config = Feed(store), spike_config(case_tag)
    load_zone(store, config, feed, 161, [0, 0, 0, 0, 6])
    seal(store, config, 5)
    sent = sent_after_publish(store)
    assert len(sent) == 1, sent
    alert = sent[0]
    assert alert["alert_type"] == spikes.ALERT_TYPE and alert["reason"] == spikes.REASON_FROM_ZERO
    assert alert["reference_count"] == 0 and alert["ratio"] is None and alert["reference_counts"] == [0, 0, 0, 0]
    assert alert["current_count"] == 6 and alert["zone_id"] == 161
    assert alert["current_interval_start"] == (T0 + 4 * STEP).isoformat()
    assert alert["alert_id"] == spikes.alert_id(store.replay_id, 161, T0 + 4 * STEP)


def test_e05a_exactly_m_requests_is_not_a_spike(store, case_tag):
    feed, config = Feed(store), spike_config(case_tag)
    load_zone(store, config, feed, 161, [0, 0, 0, 0, 5])  # 5 > M = 5 là sai
    seal(store, config, 5)
    assert not sent_after_publish(store) and not episodes_in_store(store)


# (bốn bucket tham chiếu, bucket hiện tại, lý do mong đợi; None = không báo)
MEDIAN_CASES = [
    ([3, 3, 3, 3], 7, "ratio"), ([3, 3, 3, 3], 6, None), ([1, 2, 3, 10], 6, "ratio"), ([3, 3, 3, 4], 7, "ratio"),
    ([0, 0, 5, 5], 6, "ratio"), ([10, 10, 10, 10], 20, None), ([10, 10, 10, 10], 21, "ratio"),
    ([0, 0, 0, 4], 6, "zero"), ([9, 9, 0, 0], 6, None), ([9, 9, 0, 0], 10, "ratio"),
]


@pytest.mark.parametrize("reference, current, reason", MEDIAN_CASES)
def test_e05b_compares_with_the_median_of_four_previous_buckets(store, case_tag, reference, current, reason):
    feed, config = Feed(store), spike_config(case_tag)
    load_zone(store, config, feed, 161, reference + [current])
    seal(store, config, 5)
    sent = sent_after_publish(store)
    expected = exceeds(median_of(reference), current, 2.0, 5)
    assert expected == (reason is not None), "bảng ca tự mâu thuẫn với exceeds"
    if reason is None:
        assert not sent, sent
        return
    assert len(sent) == 1, sent
    assert sent[0]["reason"] == (spikes.REASON_FROM_ZERO if reason == "zero" else spikes.REASON_RATIO)
    assert sent[0]["reference_counts"] == reference and float(sent[0]["reference_count"]) == float(median_of(reference))
    assert sent[0]["current_count"] == current and sent[0]["previous_count"] == reference[-1]


def test_e05b_decimal_k_is_compared_exactly(store, case_tag):
    """k = 1.15, tham chiếu 20: 23 = k × 20 đúng, nên 23 không vượt, 24 vượt (số thực cho 22.999…)."""
    config = spike_config(case_tag, k=1.15, m=5)
    for current, expect in ((23, 0), (24, 1)):
        other = olap_store(f"{case_tag}k{current}")
        load_zone(other, config, Feed(other), 161, [20, 20, 20, 20, current])
        seal(other, config, 5)
        assert len(sent_after_publish(other)) == expect, (current, expect)


@pytest.mark.parametrize("spike_bucket, alerts", [(2, 0), (3, 0), (4, 1)])
def test_e05c_spike_inside_the_first_four_buckets_is_ignored(store, case_tag, spike_bucket, alerts):
    feed, config = Feed(store), spike_config(case_tag)
    counts = [1] * 8
    counts[spike_bucket] = 20
    load_zone(store, config, feed, 161, counts)
    seal(store, config, 8)
    assert len(sent_after_publish(store)) == alerts, episodes_in_store(store)


def test_e05c_first_bucket_is_counted_from_the_session_start_not_from_the_first_event(store, case_tag):
    """Phiên bắt đầu giữa bucket (T0 + 7 s): bucket đầu tiên được xét là T0 + 15 s, nên bucket đủ điều kiện sớm nhất là T0 + 75 s."""
    feed, config = Feed(store), spike_config(case_tag)
    start = T0 + timedelta(seconds=7)
    counts = [1, 1, 1, 1, 20, 1, 1, 1]  # bucket 4 (T0 + 60 s) vẫn thiếu một bucket tham chiếu sau điểm bắt đầu
    load_zone(store, config, feed, 161, counts)
    seal(store, config, 8, start=start)
    assert not sent_after_publish(store)
    other = olap_store(case_tag + "b")
    counts = [1, 1, 1, 1, 1, 20, 1, 1]  # bucket 5 (T0 + 75 s) đủ bốn bucket tham chiếu
    load_zone(other, config, Feed(other), 161, counts)
    seal(other, config, 8, start=start)
    assert len(sent_after_publish(other)) == 1


def test_e05d_episode_stays_open_through_the_peak_and_closes_after_four_low_buckets(store, case_tag):
    feed, config = Feed(store), spike_config(case_tag)
    #          tham chiếu    đợt 1 (3 bucket cao)   4 bucket thấp   đợt 2
    counts = [3, 3, 3, 3,   10, 12, 11,           2, 2, 2, 2,     10, 2]
    load_zone(store, config, feed, 161, counts)
    seal(store, config, len(counts))
    sent = sent_after_publish(store)
    assert [p["current_interval_start"] for p in sent] == [(T0 + 4 * STEP).isoformat(), (T0 + 11 * STEP).isoformat()]
    assert len({p["alert_id"] for p in sent}) == 2, "mỗi đợt đúng một cảnh báo"
    first, second = episodes_in_store(store)
    assert first["status"] == "closed" and bucket_index(first["ended_at"]) == 7, first
    assert first["peak_count"] == 12 and bucket_index(first["peak_at"]) == 5
    assert second["status"] == "open" and "ended_at" not in second
    assert [row["payload"]["alert_id"] for row in store.select("spike_open")] == [second["alert_id"]]
    # bốn bucket thấp nữa thì đợt 2 đóng, ended_at là bucket thấp đầu tiên (bucket 12)
    seal(store, config, 17)
    assert not sent_after_publish(store), "đóng đợt không gửi cảnh báo mới"
    closed = episodes_in_store(store)[1]
    assert closed["status"] == "closed" and bucket_index(closed["ended_at"]) == 12 and not store.select("spike_open")
    assert len(episodes_in_store(store)) == 2


def test_e05d_high_bucket_inside_the_recovery_window_resets_it(store, case_tag):
    """Ba bucket thấp rồi một bucket cao (> max(M, tham chiếu)): đếm phục hồi về 0, đợt chưa đóng."""
    feed, config = Feed(store), spike_config(case_tag)
    counts = [3, 3, 3, 3, 10, 2, 2, 2, 9, 2, 2, 2]  # sau bucket 8 (=9 > 5) cần thêm 4 bucket thấp mới đóng
    load_zone(store, config, feed, 161, counts)
    seal(store, config, len(counts))
    (episode,) = episodes_in_store(store)
    assert episode["status"] == "open" and episode["recovery_buckets"] == 3, episode
    seal(store, config, len(counts) + 1)
    (episode,) = episodes_in_store(store)
    assert episode["status"] == "closed" and bucket_index(episode["ended_at"]) == 9, episode


def test_e05e_publish_failure_retries_the_same_alert_ids_then_clears_pending(store, case_tag):
    feed, config = Feed(store), spike_config(case_tag)
    for zone in (161, 162):
        load_zone(store, config, feed, zone, [2, 2, 2, 2, 12])
    seal(store, config, 5)
    expected = sorted(p["alert_id"] for p in pending_in_store(store))
    assert len(expected) == 2
    attempts = []

    def broken(messages):
        attempts.append(sorted(m["alert_id"] for m in messages))
        raise ConnectionError("Kafka không ack")

    with pytest.raises(ConnectionError):
        publish_pending_spikes(store, broken)
    assert sorted(p["alert_id"] for p in pending_in_store(store)) == expected, "lỗi gửi không được xóa hàng chờ"
    sent = sent_after_publish(store)
    assert sorted(m["alert_id"] for m in sent) == expected == attempts[0]
    assert not pending_in_store(store)
    calls = []
    publish_pending_spikes(store, calls.append)
    assert not calls, "lần gọi thứ ba không có gì để gửi"
    seal(store, config, 5)  # chốt lại cùng mốc không sinh lại cảnh báo đã gửi
    assert not pending_in_store(store)


def test_e05f_finalize_is_idempotent_and_never_moves_the_clock_back(store, case_tag):
    feed, config = Feed(store), spike_config(case_tag)
    load_zone(store, config, feed, 161, [3, 3, 3, 3, 10, 12])
    seal(store, config, 6)
    cursor = store.get("spike_clock", store.replay_id)
    snapshot, pending = episodes_in_store(store), pending_in_store(store)
    assert cursor["cutoff"] == (T0 + 6 * STEP).isoformat() and len(snapshot) == 1
    for steps, extra in ((6, 0), (3, 0), (5, 0), (6, 7)):  # cùng mốc, lùi, lùi, cùng bucket nhưng muộn hơn 7 s
        finalize_spikes(store, config, T0, T0 + steps * STEP + timedelta(seconds=extra))
        assert store.get("spike_clock", store.replay_id) == cursor, (steps, extra)
        assert episodes_in_store(store) == snapshot and pending_in_store(store) == pending
    finalize_spikes(store, config, T0, T0 + 7 * STEP)  # tiến một bucket: cursor đi tới
    assert store.get("spike_clock", store.replay_id)["cutoff"] == (T0 + 7 * STEP).isoformat()
    fresh = olap_store(case_tag + "x")
    finalize_spikes(fresh, config, T0, T0 - STEP)  # đồng hồ còn trước bucket đầu tiên: không tạo trạng thái
    assert fresh.get("spike_clock", fresh.replay_id) is None


def test_e05g_incremental_and_single_shot_seals_agree_with_the_model(case_tag):
    """Chốt một lần, chốt từng bucket và chốt theo bước ngẫu nhiên đều cho đúng các đợt của mô hình độc lập."""
    require_infra()
    rng = random.Random(20250331)
    tables = random_tables(rng, zones=30, buckets=48)
    config = spike_config(case_tag)
    layouts = {"once": [48], "each": list(range(5, 49)), "random": sorted(rng.sample(range(5, 48), 9)) + [48]}
    got = {}
    for name, steps in layouts.items():
        target = olap_store(f"{case_tag}{name}")
        load_tables(target, config, tables)
        for step in steps:
            seal(target, config, step)
        got[name] = compare_with_model(target, tables, 48)
        assert len(sent_after_publish(target)) == len(got[name])
    assert len(got["once"]) >= 15, "dữ liệu ngẫu nhiên phải sinh đủ đợt để phép so sánh có ý nghĩa"
    assert set(got["once"]) == set(got["each"]) == set(got["random"])


# ---------------------------------------------------------------------------
# E07: bộ chốt trong điều kiện thật
# ---------------------------------------------------------------------------
def late_event_scenario(store, case_tag):
    feed, config = Feed(store), spike_config(case_tag)
    load_zone(store, config, feed, 161, [1, 1, 1, 1, 3])  # bucket 4 có 3 request (<= M)
    seal(store, config, 5)  # bucket 4 đã chốt
    late = [feed.ride(f"late{i}", T0 + 4 * STEP + timedelta(milliseconds=500 + i), 161) for i in range(4)]
    assert process_s1_events(store, config, late, lambda messages: None) == 4, "Admission đã nhận, S1 vẫn xử lý"
    seal(store, config, 6)
    return sent_after_publish(store)


def test_e07a_late_event_counts_in_the_15_minute_window_but_not_in_the_sealed_bucket(store, case_tag):
    """Ghi nhận hành vi: đếm 15 phút của S1 có đủ 11 request, bucket spike đã chốt giữ nguyên 3."""
    late_event_scenario(store, case_tag)
    window = sql_rows(OLAP_DSN, "SELECT sum(request_count) AS n FROM stream_window_counts WHERE scope_id = %s", (store.scope_id,))
    assert window[0]["n"] == 4 + 3 + 4
    assert bucket_table(store)[161][4] == 3, "bucket đã chốt không nhận thêm"
    assert sum(bucket_table(store)[161].values()) == 4 + 3


@pytest.mark.xfail(strict=True, reason="BUG-21: event đến sau khi bucket spike đã chốt bị bỏ khỏi q1_spike_bucket, nên bucket 7 request không bao giờ báo dù đã được Admission nhận")
def test_e07a_spike_that_only_exists_with_late_events_is_not_lost(store, case_tag):
    sent = late_event_scenario(store, case_tag)
    assert [m["current_count"] for m in sent] == [7], "bucket có 3 + 4 request trễ (7 > M, > 2 × 1) phải báo"


@pytest.mark.parametrize("mode", ["follow", "hot"])
def test_e07b_four_writers_and_the_sealer_never_deadlock_and_never_lose_a_sealed_row(store, case_tag, mode):
    """4 luồng ``process_s1_events`` cùng vùng, cùng bucket, đồng thời với luồng chốt.

    ``follow``: bộ chốt chỉ chốt bucket mà cả 4 luồng đã gửi xong, nên không event nào bị bỏ (tổng đúng bằng đã gửi).
    ``hot``: bộ chốt chạy sát luồng chậm nhất, nên có event bị bỏ vì đến sau khi chốt; yêu cầu là các đợt đã báo khớp
    với mô hình áp trên bảng cuối cùng (không có hàng nào chen vào bucket đã chốt mà không được xét).
    """
    config, buckets = spike_config(case_tag), 28
    feeds = [Feed(store, partition=i) for i in range(4)]
    plan = {b: (4 if b in (6, 13, 20) else 1) for b in range(buckets)}  # mỗi luồng; bucket 6, 13, 20 tổng 16 request
    progress, cond = [0] * 4, threading.Condition()

    def writer(index):
        for bucket in range(buckets):
            events = bucket_events(feeds[index], 161, [plan[bucket]], first_index=bucket, prefix=f"w{index}-")
            process_s1_events(store, config, events, lambda messages: None)
            with cond:
                progress[index] = bucket + 1
                cond.notify_all()
        return True

    def sealer():
        last = 0
        while True:
            with cond:
                if mode == "follow":
                    target = last + 1
                    assert cond.wait_for(lambda: min(progress) >= target or min(progress) >= buckets, timeout=90), "writer đứng"
                else:
                    cond.wait(timeout=0.002)
                    target = min(progress) + 1
                finished = min(progress) >= buckets
            if target > last and target >= 1:
                seal(store, config, target)
                last = target
            if finished:
                return True

    results = run_threads(5, lambda i: writer(i) if i < 4 else sealer(), timeout=180)
    assert all(r is True for r in results), results
    seal(store, config, buckets + 6)
    table = bucket_table(store)
    sent_total = sum(plan.values()) * 4
    if mode == "follow":
        assert sum(table[161].values()) == sent_total, "mọi event gửi trước cutoff phải còn trong bảng"
    else:
        assert sum(table[161].values()) <= sent_total
    compare_with_model(store, {161: table[161]}, buckets + 6)


def test_e07c_two_processes_sealing_the_same_clock_advance_it_once(store, case_tag):
    require_infra()
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor

    import spike_tools

    tables = random_tables(random.Random(7), zones=20, buckets=40)
    config = spike_config(case_tag)
    load_tables(store, config, tables)
    nows = [(T0 + n * STEP).isoformat() for n in range(5, 41)]
    with ProcessPoolExecutor(2, mp_context=multiprocessing.get_context("spawn")) as pool:
        list(pool.map(spike_tools.ping, range(2)))  # nạp xong module ở cả hai tiến trình trước khi đo
        futures = [pool.submit(spike_tools.seal_worker, OLAP_DSN, store.scope_id, store.replay_id, config, nows)
                   for _ in range(2)]
        outcomes = [f.result(timeout=300) for f in futures]
    assert store.get("spike_clock", store.replay_id)["cutoff"] == (T0 + 40 * STEP).isoformat()
    got = compare_with_model(store, tables, 40)
    assert len(pending_in_store(store)) == len(got), "mỗi đợt đúng một cảnh báo chờ, không trùng"
    assert len(sent_after_publish(store)) == len(got) and len(got) >= 5, outcomes


@pytest.mark.parametrize("gap_seconds", [6 * 3600, 30 * 86400])
def test_e07d_clock_jump_closes_an_open_episode_with_empty_buckets(store, case_tag, gap_seconds):
    feed, config = Feed(store), spike_config(case_tag)
    load_zone(store, config, feed, 161, [3, 3, 3, 3, 10])
    seal(store, config, 6)  # đợt mở ở bucket 4, bucket 5 trống: mới 1 bucket phục hồi
    (episode,) = episodes_in_store(store)
    assert episode["status"] == "open" and episode["recovery_buckets"] == 1
    began = time.monotonic()
    finalize_spikes(store, config, T0, T0 + timedelta(seconds=gap_seconds))  # đồng hồ nhảy rất xa
    elapsed = time.monotonic() - began
    (episode,) = episodes_in_store(store)
    assert episode["status"] == "closed" and bucket_index(episode["ended_at"]) == 5, episode
    assert not store.select("spike_open") and elapsed < 15, f"chốt khoảng trống {gap_seconds} s mất {elapsed:.1f} s"
    assert store.get("spike_clock", store.replay_id)["cutoff"] == (T0 + timedelta(seconds=gap_seconds)).isoformat()
    assert len(sent_after_publish(store)) == 1, "đóng đợt không sinh cảnh báo thứ hai"


@pytest.mark.parametrize("zones", [200, 1000])
def test_e07e_many_zones_each_with_one_spike(store, case_tag, run_dir, zones):
    config, feed = spike_config(case_tag), Feed(store)
    events = []
    for zone in range(1, zones + 1):
        events += bucket_events(feed, zone, [2, 2, 2, 2, 12])
    began = time.monotonic()
    for at in range(0, len(events), 2000):
        process_s1_events(store, config, events[at:at + 2000], lambda messages: None)
    ingest = time.monotonic() - began
    began = time.monotonic()
    seal(store, config, 5)
    finalize_seconds = time.monotonic() - began
    began = time.monotonic()
    sent = sent_after_publish(store)
    publish_seconds = time.monotonic() - began
    (run_dir / f"e07e-{zones}.json").write_text(json.dumps(
        {"zones": zones, "events": len(events), "ingest_s": round(ingest, 2), "finalize_s": round(finalize_seconds, 3),
         "publish_s": round(publish_seconds, 3)}, indent=2), encoding="utf-8")
    assert len(sent) == zones and len({m["alert_id"] for m in sent}) == zones
    assert {m["zone_id"] for m in sent} == set(range(1, zones + 1))
    assert all(m["current_count"] == 12 and m["reference_count"] == 2 for m in sent)
    assert finalize_seconds < 30, f"một lần chốt {zones} vùng mất {finalize_seconds:.1f} s"


def test_e03_s1_dense_bursts_do_not_enter_an_alert_path_any_more(store, case_tag):
    """Trước 1586f5c, 4 luồng bùng nổ cùng bucket sinh cảnh báo spike trong ``process_s1_events`` và mất cập nhật
    (240 → 192). Nay spike không còn ở đường đó: mọi request phải vào cả đếm 15 phút lẫn bucket 15 s."""
    config, alerts = s1_config(case_tag), []
    feeds = [Feed(store, partition=i) for i in range(4)]

    def work(index):
        for step in range(15):
            batch = [feeds[index].ride(f"d{index}-{step}-{n}", DAY0 + timedelta(seconds=step * 3 + n * 0.1), zone=161)
                     for n in range(8)]
            process_s1_events(store, config, batch, alerts.extend)
        return True

    assert all(r is True for r in run_threads(4, work, timeout=120))
    total = sql_rows(OLAP_DSN, "SELECT sum(request_count) AS n FROM stream_window_counts WHERE scope_id = %s", (store.scope_id,))[0]["n"]
    assert not alerts and total == 4 * 15 * 8
    assert sum(bucket_table(store)[161].values()) == total


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
