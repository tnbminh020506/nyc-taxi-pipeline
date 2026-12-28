"""Hàm dùng chung cho bộ test pipeline: tọa độ theo khoảng cách, event giả, HTTP, kiểm bất biến SQL."""
from __future__ import annotations

import contextlib
import http.client
import json
import math
import socket
import threading
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple
from urllib.parse import urlsplit

from nyc_taxi_pipeline.warehouse.matching.requests import EARTH_RADIUS_M, haversine_meters

T0 = datetime(2025, 3, 31, 12, 0, tzinfo=timezone.utc)
BASE = (40.75, -73.98)  # trung tâm Manhattan


# ---------------------------------------------------------------------------
# Tọa độ theo khoảng cách
# ---------------------------------------------------------------------------
def destination(lat: float, lon: float, meters: float, bearing_deg: float) -> Tuple[float, float]:
    """Điểm cách ``(lat, lon)`` ``meters`` mét theo hướng ``bearing_deg`` (công thức mặt cầu)."""
    delta = meters / EARTH_RADIUS_M
    theta = math.radians(bearing_deg)
    p1, l1 = math.radians(lat), math.radians(lon)
    p2 = math.asin(math.sin(p1) * math.cos(delta) + math.cos(p1) * math.sin(delta) * math.cos(theta))
    l2 = l1 + math.atan2(math.sin(theta) * math.sin(delta) * math.cos(p1),
                         math.cos(delta) - math.sin(p1) * math.sin(p2))
    return math.degrees(p2), (math.degrees(l2) + 540) % 360 - 180


def point_at(lat: float, lon: float, meters: float, bearing_deg: float = 0.0) -> Tuple[float, float]:
    """Như :func:`destination` nhưng chỉnh để ``haversine_meters`` khớp ``meters`` trong 1e-6 m."""
    target = float(meters)
    point = destination(lat, lon, target, bearing_deg)
    for _ in range(4):
        error = haversine_meters(lat, lon, *point) - target
        if abs(error) < 1e-7:
            break
        point = destination(lat, lon, target - error, bearing_deg)
    return point


# ---------------------------------------------------------------------------
# Event trạng thái cho InMemoryH3Matcher
# ---------------------------------------------------------------------------
def state_event(
    rid: str, version: int = 1, status: str = "waiting", *, scope: str = "s", pickup: Tuple[float, float] = BASE,
    dropoff: Tuple[float, float] = (40.70, -73.90), requested_at: Optional[datetime] = None,
    expires_at: Optional[datetime] = None, eligible: bool = True, **over: Any,
) -> Dict[str, Any]:
    requested_at = requested_at or T0
    event = {
        "type": "request_state", "scope_id": scope, "request_id": rid, "version": version, "status": status,
        "match_eligible": eligible, "pickup_lat": pickup[0], "pickup_lon": pickup[1],
        "dropoff_lat": dropoff[0], "dropoff_lon": dropoff[1], "requested_at": requested_at,
        "expires_at": expires_at or requested_at + timedelta(minutes=3),
    }
    event.update(over)
    return event


def rejected_event(a: str, b: str, *, scope: str = "s") -> Dict[str, Any]:
    low, high = sorted((a, b))
    return {"type": "pair_rejected", "scope_id": scope, "request_low_id": low, "request_high_id": high}


def brute_force_partner(requests: Dict[str, Dict], anchor_id: str, now: datetime, rejected=frozenset(),
                        radius: float = 500.0) -> Optional[str]:
    """Lời giải O(n²) theo đúng khóa xếp hạng ``(requested_at, p_dist, d_dist, request_id)``."""
    anchor = requests.get(anchor_id)
    if anchor is None or anchor["requested_at"] > now or anchor["expires_at"] <= now:
        return None
    best, best_key = None, None
    for rid, cand in requests.items():
        if rid == anchor_id or tuple(sorted((anchor_id, rid))) in rejected:
            continue
        if cand["requested_at"] > now or cand["expires_at"] <= now:
            continue
        p_dist = haversine_meters(anchor["pickup_lat"], anchor["pickup_lon"], cand["pickup_lat"], cand["pickup_lon"])
        if p_dist > radius:
            continue
        d_dist = haversine_meters(anchor["dropoff_lat"], anchor["dropoff_lon"], cand["dropoff_lat"], cand["dropoff_lon"])
        if d_dist > radius:
            continue
        key = (cand["requested_at"], p_dist, d_dist, rid)
        if best_key is None or key < best_key:
            best, best_key = rid, key
    return best


# ---------------------------------------------------------------------------
# Session HTTP giả cho propose_one
# ---------------------------------------------------------------------------
class FakeResponse:
    def __init__(self, status: int, body: Optional[dict] = None, *, text: Optional[str] = None):
        self.status_code = status
        self._body = body
        self.text = text if text is not None else json.dumps(body)

    def json(self):
        if self._body is None:
            raise ValueError("không phải JSON")
        return self._body

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            raise requests.HTTPError(f"{self.status_code} lỗi giả lập", response=self)


def error_response(status: int, code: str) -> FakeResponse:
    return FakeResponse(status, {"error": {"code": code, "message": code}})


class FakeSession:
    """``post`` trả lần lượt các phản hồi cấu hình sẵn (phản hồi cuối lặp lại). Ghi mọi lời gọi."""

    def __init__(self, *responses):
        self.responses = list(responses) or [FakeResponse(200, {"status": "proposed"})]
        self.calls: List[Dict[str, Any]] = []

    def post(self, url, json=None, timeout=None, **kwargs):
        self.calls.append({"url": url, "json": json, "timeout": timeout})
        response = self.responses[min(len(self.calls) - 1, len(self.responses) - 1)]
        if isinstance(response, BaseException):
            raise response
        return response


class FakeClock:
    """Thay ``time`` trong module ``h3_matching`` để điều khiển ``monotonic``."""

    def __init__(self, start: float = 1000.0):
        self.value = start

    def monotonic(self) -> float:
        return self.value

    def advance(self, seconds: float) -> None:
        self.value += seconds


# ---------------------------------------------------------------------------
# HTTP qua socket thật
# ---------------------------------------------------------------------------
class HttpResult:
    def __init__(self, status: int, headers: Dict[str, str], raw: bytes):
        self.status, self.headers, self.raw = status, headers, raw
        try:
            self.json = json.loads(raw.decode("utf-8")) if raw else None
        except ValueError:
            self.json = None

    @property
    def error_code(self) -> Optional[str]:
        return ((self.json or {}).get("error") or {}).get("code") if isinstance(self.json, dict) else None

    def __repr__(self) -> str:
        return f"HttpResult({self.status}, {self.raw[:200]!r})"


def http_call(base: str, method: str, path: str, body: Any = None, *, headers: Optional[dict] = None,
              raw_body: Optional[bytes] = None, timeout: float = 15.0) -> HttpResult:
    parts = urlsplit(base)
    connection = http.client.HTTPConnection(parts.hostname, parts.port, timeout=timeout)
    try:
        send_headers = dict(headers or {})
        data = raw_body
        if data is None and body is not None:
            data = json.dumps(body).encode("utf-8")
            send_headers.setdefault("Content-Type", "application/json")
        connection.request(method, path, body=data, headers=send_headers)
        response = connection.getresponse()
        return HttpResult(response.status, dict(response.getheaders()), response.read())
    finally:
        connection.close()


def raw_exchange(host: str, port: int, payload: bytes, *, timeout: float = 15.0) -> HttpResult:
    """Gửi nguyên byte (để thử thiếu Content-Length, thân quá lớn…) và đọc phản hồi đầu tiên."""
    with socket.create_connection((host, port), timeout=timeout) as sock:
        try:
            sock.sendall(payload)
        except (BrokenPipeError, ConnectionResetError):
            pass  # máy chủ đóng sớm (413): vẫn đọc phản hồi đã gửi
        chunks = []
        with contextlib.suppress(socket.timeout, ConnectionResetError):
            while True:
                data = sock.recv(65536)
                if not data:
                    break
                chunks.append(data)
    blob = b"".join(chunks)
    head, _, body = blob.partition(b"\r\n\r\n")
    lines = head.decode("latin-1").split("\r\n")
    status = int(lines[0].split()[1]) if lines and len(lines[0].split()) > 1 else 0
    headers = dict(line.split(": ", 1) for line in lines[1:] if ": " in line)
    return HttpResult(status, headers, body)


# ---------------------------------------------------------------------------
# Kho giả cho SharedClock
# ---------------------------------------------------------------------------
class FakeStore:
    """Đủ giao diện ``locked/get/put`` để chạy ``SharedClock`` thật mà không cần PostgreSQL."""

    def __init__(self):
        self.data: Dict[Tuple[str, str], Any] = {}
        self._lock = threading.RLock()
        self.scope_id = self.replay_id = "fake"

    @contextlib.contextmanager
    def locked(self, name):
        with self._lock:
            yield self

    def get(self, kind, key, *, conn=None):
        value = self.data.get((kind, json.dumps(key)))
        return json.loads(json.dumps(value)) if value is not None else None

    def put(self, kind, entries, *, conn=None, replace=False):
        for key, payload, _at, _entity in entries:
            self.data[(kind, json.dumps(key))] = json.loads(json.dumps(payload, default=str))


# ---------------------------------------------------------------------------
# Thống kê
# ---------------------------------------------------------------------------
def percentile(values: Sequence[float], q: float) -> float:
    ordered = sorted(values)
    if not ordered:
        return float("nan")
    return ordered[min(len(ordered) - 1, int(math.ceil(q * len(ordered))) - 1)]


def summarize(values: Sequence[float]) -> Dict[str, float]:
    return {"n": len(values), "p50": percentile(values, 0.50), "p95": percentile(values, 0.95),
            "p99": percentile(values, 0.99), "max": max(values) if values else float("nan")}


# ---------------------------------------------------------------------------
# PostgreSQL (mức 2)
# ---------------------------------------------------------------------------
def sql_rows(dsn: str, statement: str, parameters: Sequence = ()) -> List[Dict[str, Any]]:
    from nyc_taxi_pipeline.warehouse.connection import transaction
    from nyc_taxi_pipeline.warehouse.replay_state import rows

    with transaction(dsn) as conn:
        return rows(conn, statement, tuple(parameters))


def sql_execute(dsn: str, statement: str, parameters: Sequence = ()) -> int:
    from nyc_taxi_pipeline.warehouse.connection import transaction
    from nyc_taxi_pipeline.warehouse.replay_state import execute

    with transaction(dsn) as conn:
        return execute(conn, statement, tuple(parameters))


def dispatch_invariants(dsn: str, replay_id: str) -> List[str]:
    """Bất biến của kho điều phối. Trả danh sách vi phạm (rỗng nghĩa là đạt)."""
    problems: List[str] = []
    twice = sql_rows(dsn, """
        SELECT request_id, count(DISTINCT trip_id) AS trips FROM trip_requests
        WHERE replay_id = %s GROUP BY request_id HAVING count(DISTINCT trip_id) > 1
    """, (replay_id,))
    problems += [f"request {r['request_id']} thuộc {r['trips']} trip" for r in twice]
    bad_shared = sql_rows(dsn, """
        SELECT t.trip_id, count(tr.request_id) AS members FROM trips t
        LEFT JOIN trip_requests tr USING (trip_id)
        WHERE t.replay_id = %s AND t.trip_mode = 'shared' GROUP BY t.trip_id HAVING count(tr.request_id) <> 2
    """, (replay_id,))
    problems += [f"trip shared {r['trip_id']} có {r['members']} thành viên" for r in bad_shared]
    bad_solo = sql_rows(dsn, """
        SELECT t.trip_id, count(tr.request_id) AS members FROM trips t
        LEFT JOIN trip_requests tr USING (trip_id)
        WHERE t.replay_id = %s AND t.trip_mode = 'solo' GROUP BY t.trip_id HAVING count(tr.request_id) <> 1
    """, (replay_id,))
    problems += [f"trip solo {r['trip_id']} có {r['members']} thành viên" for r in bad_solo]
    multi = sql_rows(dsn, """
        SELECT request_id, count(*) AS n FROM (
            SELECT request_a_id AS request_id FROM match_proposals WHERE replay_id = %s AND status = 'pending'
            UNION ALL SELECT request_b_id FROM match_proposals WHERE replay_id = %s AND status = 'pending'
        ) open_ids GROUP BY request_id HAVING count(*) > 1
    """, (replay_id, replay_id))
    problems += [f"request {r['request_id']} nằm trong {r['n']} proposal đang mở" for r in multi]
    orphan = sql_rows(dsn, """
        SELECT t.trip_id FROM trips t LEFT JOIN pickup_outbox p USING (trip_id)
        WHERE t.replay_id = %s AND p.trip_id IS NULL
    """, (replay_id,))
    problems += [f"trip {r['trip_id']} không có dòng pickup_outbox" for r in orphan]
    dup_outbox = sql_rows(dsn, """
        SELECT trip_id, count(*) AS n FROM pickup_outbox WHERE replay_id = %s GROUP BY trip_id HAVING count(*) > 1
    """, (replay_id,))
    problems += [f"trip {r['trip_id']} có {r['n']} dòng pickup_outbox" for r in dup_outbox]
    return problems


def outbox_problems(dsn: str, scope_id: str, replay_id: str) -> List[str]:
    """Mỗi lần đổi trạng thái request phải có đúng một dòng ``dispatch_state_outbox`` (version 1..N, không trùng)."""
    problems: List[str] = []
    for r in sql_rows(dsn, """
        SELECT r.request_id, r.version,
               count(o.sequence) AS emitted, count(DISTINCT o.payload->>'version') AS distinct_versions,
               coalesce(max((o.payload->>'version')::int), 0) AS newest
        FROM ride_requests r LEFT JOIN dispatch_state_outbox o
          ON o.scope_id = coalesce(r.scope_id, r.replay_id) AND o.message_key = r.request_id
         AND o.payload->>'type' = 'request_state'
        WHERE r.replay_id = %s GROUP BY r.request_id, r.version
    """, (replay_id,)):
        if not (r["emitted"] == r["version"] == r["distinct_versions"] == r["newest"]):
            problems.append(f"request {r['request_id']}: version {r['version']}, outbox {r['emitted']} dòng "
                            f"({r['distinct_versions']} version khác nhau, mới nhất {r['newest']})")
    committed = sql_rows(dsn, """
        SELECT count(*) AS trips,
               (SELECT count(*) FROM dispatch_state_outbox WHERE scope_id = %s AND payload->>'type' = 'dispatch_committed') AS emitted
        FROM trips WHERE replay_id = %s
    """, (scope_id, replay_id))[0]
    if committed["trips"] != committed["emitted"]:
        problems.append(f"{committed['trips']} trip nhưng {committed['emitted']} dòng dispatch_committed")
    membership = sql_rows(dsn, """
        SELECT r.request_id, r.status, count(tr.trip_id) AS trips FROM ride_requests r
        LEFT JOIN trip_requests tr USING (replay_id, request_id) WHERE r.replay_id = %s
        GROUP BY r.request_id, r.status
        HAVING (r.status IN ('matched', 'solo')) <> (count(tr.trip_id) = 1)
    """, (replay_id,))
    problems += [f"request {r['request_id']} trạng thái {r['status']} nhưng thuộc {r['trips']} trip" for r in membership]
    return problems


def _storm_worker(args):
    """Chạy ở tiến trình con: ``threads`` luồng gọi GET (và POST extension khi request đã hết hạn) trong ``seconds`` giây."""
    base, replay, ids, seconds, threads, seed, extend = args
    import random as _random
    from uuid import uuid4

    stop = time.monotonic() + seconds
    latencies, statuses, errors = [], {}, []
    lock = threading.Lock()

    def run(index):
        rng = _random.Random(seed * 1000 + index)
        while time.monotonic() < stop:
            rid = rng.choice(ids)
            started = time.monotonic()
            try:
                result = http_call(base, "GET", f"/replays/{replay}/requests/{rid}", timeout=60)
                if (extend and result.status == 200 and result.json["status"] == "expired" and rng.random() < 0.7):
                    result = http_call(base, "POST", f"/replays/{replay}/requests/{rid}/extension",
                                       {"expected_version": result.json["version"], "idempotency_key": uuid4().hex},
                                       timeout=60)
                with lock:
                    latencies.append(time.monotonic() - started)
                    statuses[result.status] = statuses.get(result.status, 0) + 1
            except Exception as error:  # noqa: BLE001
                with lock:
                    errors.append(repr(error)[:160])

    pool = [threading.Thread(target=run, args=(i,)) for i in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join(seconds + 90)
    return latencies, statuses, errors


def storm(base: str, replay: str, ids: Sequence[str], *, threads: int, seconds: float, procs: int = 4,
          extend: bool = True) -> Dict[str, Any]:
    """``threads`` luồng client chia cho ``procs`` tiến trình riêng (không tranh GIL với server)."""
    import multiprocessing
    from concurrent.futures import ProcessPoolExecutor

    per_proc = max(1, threads // procs)
    procs = max(1, min(procs, threads))
    jobs = [(base, replay, list(ids), seconds, per_proc, seed, extend) for seed in range(procs)]
    with ProcessPoolExecutor(max_workers=procs, mp_context=multiprocessing.get_context("spawn")) as pool:
        results = list(pool.map(_storm_worker, jobs))
    latencies = [x for r in results for x in r[0]]
    statuses: Dict[int, int] = {}
    for r in results:
        for code, n in r[1].items():
            statuses[code] = statuses.get(code, 0) + n
    errors = [e for r in results for e in r[2]]
    return {"threads": per_proc * procs, "seconds": seconds, "calls": len(latencies), "per_second": len(latencies) / seconds,
            "statuses": statuses, "client_errors": len(errors), "latency_s": summarize(latencies), "errors": errors[:3]}


def run_threads(count: int, target: Callable[[int], Any], *, timeout: float = 120.0) -> List[Any]:
    """Chạy ``count`` luồng cùng lúc (rào chắn bắt đầu), trả kết quả hoặc ngoại lệ theo thứ tự."""
    barrier = threading.Barrier(count)
    results: List[Any] = [None] * count

    def work(index: int) -> None:
        try:
            barrier.wait(timeout=30)
            results[index] = target(index)
        except BaseException as error:  # trả về để test phân loại
            results[index] = error

    threads = [threading.Thread(target=work, args=(i,), daemon=True) for i in range(count)]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + timeout
    for thread in threads:
        thread.join(max(0.0, deadline - time.monotonic()))
    if any(thread.is_alive() for thread in threads):
        raise TimeoutError(f"{sum(t.is_alive() for t in threads)} luồng còn chạy sau {timeout}s (nghi deadlock)")
    return results


if __name__ == "__main__":
    # Thử nhanh: điểm cách 499 m theo haversine.
    print(haversine_meters(*BASE, *point_at(*BASE, 499.0, 17.0)))
