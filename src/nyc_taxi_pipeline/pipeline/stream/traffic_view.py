# 2.3 · Stream 2: bản ghi phút, số đếm vòng đời 15 phút và view đón khách 60 phút.
# Guide: docs/guide/pipeline/08-traffic-spikes.md; docs/guide/contracts.md (stream_minute_counts,
# stream_window_counts, "Bản ghi phút và serving view 60 phút")
#
# TODO (task sau):
# - Cảnh báo spike theo bucket 15 giây (demand_spikes.py).
# - Thay InMemoryTrafficRepository bằng kho của warehouse/ (Bảo). Chữ ký là đề xuất, chờ chốt B5, G19,
#   G20, G21 (docs/guide/pipeline/decisions.md).
# - is_final của stream_window_counts cần Stream 1 chốt cửa sổ (chưa làm).
"""Spark Structured Streaming: số đếm vòng đời theo phút và theo cửa sổ 15 phút.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.traffic_view``

Một truy vấn, một writer (G19)
------------------------------
::

    router.route_events(...) ─ requests ─┐
                             ─ pickups  ─┼─ chiếu về LIFECYCLE_COLUMNS ─ union ─ foreachBatch
                             ─ dropoffs ─┘                                       ─► process_lifecycle_batch

Writer này là writer duy nhất của ``stream_minute_counts`` (cả ``request_count``). Với
``stream_window_counts`` nó chỉ ghi các cột vòng đời; ``request_count`` và snapshot baseline thuộc
Stream 1.

Một micro-batch (:func:`process_lifecycle_batch`), cho từng ``replay_id``
------------------------------------------------------------------------
1. Sự kiện đã lưu (theo khóa nghiệp vụ) thì bỏ qua. Sự kiện mới rơi vào **bucket phút đã chốt từ
   trước** thì bỏ (``late_dropped``). Còn lại thì lưu; đã lưu thì không bao giờ gỡ.
2. Trip của lô: có pickup và đủ dropoff của mọi ``request_ids`` thì lưu trip hoàn tất, tại
   thời điểm và vùng của thành viên xếp cuối trong pickup (G14, cùng nghĩa
   với ``batch/window_summary.py``).
3. Watermark mới = thời điểm sự kiện lớn nhất đã lưu trừ ``watermark_delay`` (G20), không bao giờ lùi.
4. Tính lại **tổng tuyệt đối** từ kho cho mọi bucket bị ảnh hưởng và mọi bucket vừa được chốt. Bucket
   vừa chốt có thêm dòng 0 cho mọi vùng trong ``config.zones``.
5. Ghi bảng phút, ghi cột vòng đời của bảng 15 phút, **rồi mới** ghi watermark đã chốt.

Vì watermark đã chốt chỉ được ghi sau cùng, một lô chạy lại sau khi sập giữa chừng thấy cùng mốc
chốt như lần đầu: cùng sự kiện bị bỏ, cùng bucket được chốt, cùng ``update_version``.

Bucket phút và cửa sổ 15 phút đều là ``[start, end)`` theo event time. Mốc thời gian ghi vào kho là
``datetime`` UTC (cùng quy ước với kết quả batch).
"""
from __future__ import annotations

import logging
import re
import threading
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, Iterable, List, Optional, Protocol, Sequence, Set, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline.stream import router as R
from nyc_taxi_pipeline.pipeline.stream.request_repository import InMemoryStreamRepository
from nyc_taxi_pipeline.pipeline.stream.writer_version import update_version
from nyc_taxi_pipeline.shared import events as E
from nyc_taxi_pipeline.shared.windows import MINUTE_BUCKET_SECONDS, WINDOW_SECONDS

log = logging.getLogger(__name__)

Row = Dict[str, Any]
Event = Dict[str, Any]
EventKey = Tuple[str, ...]  # (event_type, khóa nghiệp vụ không gồm replay_id...)
Sink = Callable[[List[Row], int], None]

# Schema chung của ba nhánh.
LIFECYCLE_COLUMNS = (
    "event_type", "replay_id", "scope_id", "event_time", "zone_id", "trip_id", "request_id", "request_ids",
    "dropoff_ordered",
)
_EVENT_TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"  # giữ micro giây để chọn lượt trả cuối như batch

REQUEST_COUNT = "request_count"
PICKUP_TRIP_COUNT = "pickup_trip_count"
DROPOFF_REQUEST_COUNT = "dropoff_request_count"
COMPLETED_TRIP_COUNT = "completed_trip_count"
SHARED_TRIP_COUNT = "shared_trip_count"
LIFECYCLE_COUNTS = (PICKUP_TRIP_COUNT, DROPOFF_REQUEST_COUNT, COMPLETED_TRIP_COUNT, SHARED_TRIP_COUNT)
MINUTE_COUNTS = (REQUEST_COUNT,) + LIFECYCLE_COUNTS

COVERAGE_CONFIRMED = "confirmed"
COVERAGE_PROVISIONAL = "provisional"
VIEW_COMPLETE = "complete"
VIEW_PARTIAL = "partial"
VIEW_MINUTES = 60

MINUTE_ROW_COLUMNS = ("zone_id", "minute_start") + MINUTE_COUNTS + ("coverage", "is_final")
WINDOW_ROW_COLUMNS = (
    ("zone_id", "window_start", "window_end") + LIFECYCLE_COUNTS + ("lifecycle_coverage", "lifecycle_is_final")
)
MINUTE_VERSION = "update_version"
LIFECYCLE_VERSION = "lifecycle_update_version"

_DELAY_UNITS = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
_DELAY_PART = re.compile(r"\s*([0-9]+)\s*(second|minute|hour|day)s?")


# ---------------------------------------------------------------------------
# Giao diện kho
# ---------------------------------------------------------------------------
class LifecycleRepository(Protocol):
    """Phần kho mà Stream 2 cần. **Đề xuất cho Bảo** (G19), chờ chốt.

    Sự kiện là dict gồm :data:`LIFECYCLE_COLUMNS` (``event_time`` là ``datetime`` có múi giờ,
    ``request_ids`` là tuple). Khóa của sự kiện: :func:`event_key`. Mỗi ``(replay_id, bucket)`` chỉ có
    một writer logic.
    """

    def read_lifecycle_state(self, replay_id: str) -> Row:
        """``earliest_event_time``, ``latest_event_time`` (của sự kiện đã lưu), ``scope_ids`` và
        ``closed_through`` (watermark đã ghi xong, ``None`` nếu chưa có)."""
        ...

    def find_lifecycle_events(self, replay_id: str, keys: Sequence[EventKey]) -> Dict[EventKey, Event]:
        """Các khóa đã lưu, kèm sự kiện **đã lưu**."""
        ...

    def record_lifecycle_events(self, replay_id: str, events: Sequence[Event]) -> None:
        """Thêm theo khóa nghiệp vụ: chưa có thì thêm, đã có thì bỏ qua. Một giao dịch."""
        ...

    def read_lifecycle_events(self, replay_id: str, start: datetime, end: datetime) -> List[Event]:
        """Sự kiện có ``event_time`` trong ``[start, end)``."""
        ...

    def read_trip_members(self, replay_id: str, trip_ids: Sequence[str]) -> Dict[str, Row]:
        """Mỗi trip: ``pickup`` (hoặc ``None``), ``dropoffs`` (list), ``completed`` (hoặc ``None``)."""
        ...

    def record_completed_trips(self, replay_id: str, trips: Sequence[Row]) -> None:
        """Trip gồm ``trip_id``, ``scope_id``, ``completed_at``, ``zone_id``. Chưa có thì thêm."""
        ...

    def read_completed_trips(self, replay_id: str, start: datetime, end: datetime) -> List[Row]:
        """Trip hoàn tất có ``completed_at`` trong ``[start, end)``."""
        ...

    def commit_lifecycle_watermark(self, replay_id: str, watermark: datetime) -> None:
        """Ghi ``closed_through``; không bao giờ lùi."""
        ...

    def upsert_minute_total(self, replay_id: str, rows: Sequence[Row], update_version: int) -> None:
        """``stream_minute_counts``: gán tổng tuyệt đối (:data:`MINUTE_ROW_COLUMNS`) theo
        ``(replay_id, zone_id, minute_start)``; bỏ qua version cũ hơn bản đã lưu. Một giao dịch."""
        ...

    def upsert_stream_lifecycle_totals(self, scope_id: str, rows: Sequence[Row], update_version: int) -> None:
        """Cột vòng đời (:data:`WINDOW_ROW_COLUMNS`) của ``stream_window_counts`` theo
        ``(scope_id, zone_id, window_start)``, version riêng ``lifecycle_update_version``. **Không** đè
        ``request_count``, snapshot baseline hay ``request_update_version``. ``is_final`` của dòng chỉ
        đúng khi cả hai writer cùng chốt. Một giao dịch."""
        ...

    def read_minute_counts(self, replay_id: str) -> List[Row]:
        """Mọi bản ghi phút của phiên (không xóa sau 60 phút)."""
        ...


def event_key(event: Event) -> EventKey:
    """``(event_type, ...)`` theo khóa nghiệp vụ của contracts, bỏ ``replay_id``."""
    names = E.BUSINESS_KEY[event["event_type"]]
    return (event["event_type"],) + tuple(event[n] for n in names if n != "replay_id")


class InMemoryTrafficRepository(InMemoryStreamRepository):
    """Kho giả cho cả hai writer stream. Mất dữ liệu khi tiến trình dừng.

    Kế thừa kho của Stream 1 vì hai writer cùng ghi **một** bảng ``stream_window_counts``; nhờ vậy
    không phải sửa file của Stream 1. Có khóa vì hai truy vấn gọi kho từ hai luồng khác nhau. Giữ mọi
    sự kiện, không dọn.
    """

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.RLock()
        self._events: Dict[str, Dict[EventKey, Event]] = {}
        self._by_minute: Dict[str, Dict[int, List[Event]]] = {}
        self._trips: Dict[Tuple[str, str], Row] = {}
        self._completed_by_minute: Dict[str, Dict[int, List[Row]]] = {}
        self._state: Dict[str, Row] = {}
        self._minutes: Dict[Tuple[str, int, datetime], Row] = {}

    def upsert_stream_request_total(self, scope_id: str, rows: Sequence[Row], update_version: int) -> None:
        with self._lock:
            super().upsert_stream_request_total(scope_id, rows, update_version)

    def _session(self, replay_id: str) -> Row:
        return self._state.setdefault(
            replay_id,
            {"earliest_event_time": None, "latest_event_time": None, "scope_ids": set(), "closed_through": None},
        )

    def _trip(self, replay_id: str, trip_id: str) -> Row:
        return self._trips.setdefault((replay_id, trip_id), {"pickup": None, "dropoffs": {}, "completed": None})

    def replay_scopes(self, replay_id: str) -> List[str]:
        with self._lock:
            seen = self._state.get(replay_id, {}).get("scope_ids", set())
            return sorted(set(super().replay_scopes(replay_id)) | seen)

    def read_lifecycle_state(self, replay_id: str) -> Row:
        with self._lock:
            state = self._session(replay_id)
            return {**state, "scope_ids": sorted(state["scope_ids"])}

    def find_lifecycle_events(self, replay_id: str, keys: Sequence[EventKey]) -> Dict[EventKey, Event]:
        with self._lock:
            events = self._events.get(replay_id, {})
            return {k: dict(events[k]) for k in keys if k in events}

    def record_lifecycle_events(self, replay_id: str, events: Sequence[Event]) -> None:
        with self._lock:
            stored = self._events.setdefault(replay_id, {})
            state = self._session(replay_id)
            for event in events:
                key = event_key(event)
                if key in stored:
                    continue
                item = stored[key] = dict(event)
                at = item["event_time"]
                minute = _floor(at, MINUTE_BUCKET_SECONDS)
                self._by_minute.setdefault(replay_id, {}).setdefault(minute, []).append(item)
                if state["earliest_event_time"] is None or at < state["earliest_event_time"]:
                    state["earliest_event_time"] = at
                if state["latest_event_time"] is None or at > state["latest_event_time"]:
                    state["latest_event_time"] = at
                state["scope_ids"].add(item["scope_id"])
                if item["event_type"] == E.PICKUP_COMPLETED:
                    self._trip(replay_id, item["trip_id"])["pickup"] = item
                elif item["event_type"] == E.DROPOFF_COMPLETED:
                    self._trip(replay_id, item["trip_id"])["dropoffs"][item["request_id"]] = item

    @staticmethod
    def _in_range(index: Dict[int, List[Row]], start: datetime, end: datetime) -> List[Row]:
        first, last = int(start.timestamp()), int(end.timestamp())
        return [dict(item) for minute in sorted(index) if first <= minute < last for item in index[minute]]

    def read_lifecycle_events(self, replay_id: str, start: datetime, end: datetime) -> List[Event]:
        with self._lock:
            return self._in_range(self._by_minute.get(replay_id, {}), start, end)

    def read_trip_members(self, replay_id: str, trip_ids: Sequence[str]) -> Dict[str, Row]:
        with self._lock:
            found = {}
            for trip_id in trip_ids:
                trip = self._trips.get((replay_id, trip_id))
                if trip is not None:
                    found[trip_id] = {
                        "pickup": trip["pickup"] and dict(trip["pickup"]),
                        "dropoffs": [dict(d) for d in trip["dropoffs"].values()],
                        "completed": trip["completed"] and dict(trip["completed"]),
                    }
            return found

    def record_completed_trips(self, replay_id: str, trips: Sequence[Row]) -> None:
        with self._lock:
            for trip in trips:
                stored = self._trip(replay_id, trip["trip_id"])
                if stored["completed"] is not None:
                    continue
                item = stored["completed"] = dict(trip)
                minute = _floor(item["completed_at"], MINUTE_BUCKET_SECONDS)
                self._completed_by_minute.setdefault(replay_id, {}).setdefault(minute, []).append(item)

    def read_completed_trips(self, replay_id: str, start: datetime, end: datetime) -> List[Row]:
        with self._lock:
            return self._in_range(self._completed_by_minute.get(replay_id, {}), start, end)

    def commit_lifecycle_watermark(self, replay_id: str, watermark: datetime) -> None:
        with self._lock:
            state = self._session(replay_id)
            if state["closed_through"] is None or watermark > state["closed_through"]:
                state["closed_through"] = watermark

    @staticmethod
    def _check_columns(rows: Sequence[Row], allowed: Sequence[str], writer: str) -> None:
        for row in rows:
            if set(row) != set(allowed):
                raise ValueError(f"{writer} chỉ ghi đúng các cột {sorted(allowed)}, nhận {sorted(row)}")

    def upsert_minute_total(self, replay_id: str, rows: Sequence[Row], update_version: int) -> None:
        self._check_columns(rows, MINUTE_ROW_COLUMNS, "Bảng phút")
        with self._lock:
            for row in rows:
                key = (replay_id, row["zone_id"], row["minute_start"])
                stored = self._minutes.get(key)
                if stored is not None and update_version < stored[MINUTE_VERSION]:
                    continue
                self._minutes[key] = {**row, "replay_id": replay_id, MINUTE_VERSION: update_version}

    def upsert_stream_lifecycle_totals(self, scope_id: str, rows: Sequence[Row], update_version: int) -> None:
        self._check_columns(rows, WINDOW_ROW_COLUMNS, "Writer vòng đời")
        with self._lock:
            for row in rows:
                key = (scope_id, row["zone_id"], row["window_start"])
                stored = self._windows.get(key, {})
                if stored.get(LIFECYCLE_VERSION) is not None and update_version < stored[LIFECYCLE_VERSION]:
                    continue
                # Cột khóa đã có thì giữ nguyên cách biểu diễn của writer ghi trước.
                merged = {**row, **{c: stored[c] for c in ("window_start", "window_end") if c in stored}}
                merged = {**stored, **merged, "scope_id": scope_id, LIFECYCLE_VERSION: update_version}
                self._set_row_final(merged)  # final chỉ khi cả writer request cũng đã chốt
                self._windows[key] = merged

    def read_minute_counts(self, replay_id: str) -> List[Row]:
        with self._lock:
            keys = sorted((k for k in self._minutes if k[0] == replay_id), key=lambda k: (k[2], k[1]))
            return [dict(self._minutes[k]) for k in keys]


# ---------------------------------------------------------------------------
# Một micro-batch
# ---------------------------------------------------------------------------
def parse_delay(text: str) -> timedelta:
    """Đổi chuỗi interval kiểu Spark (``"1 hour"``, ``"1 hour 30 minutes"``) thành ``timedelta``."""
    total, position = 0, 0
    value = str(text).strip().lower()
    for match in _DELAY_PART.finditer(value):
        if match.start() != position:
            break
        total += int(match.group(1)) * _DELAY_UNITS[match.group(2)]
        position = match.end()
    if not value or position != len(value):
        raise ValueError(f"Độ trễ watermark cần dạng '<số> second|minute|hour|day', nhận {text!r}")
    return timedelta(seconds=total)


@dataclass(frozen=True)
class LifecycleConfig:
    """Cấu hình của writer vòng đời.

    ``writer_generation`` lấy từ checkpoint của **truy vấn này**. ``watermark_delay = None`` thì không
    chốt bucket nào và không bỏ sự kiện muộn. ``zones``: vùng được ghi dòng 0 khi bucket chốt.
    """

    writer_generation: int
    watermark_delay: Optional[timedelta] = timedelta(hours=1)
    zones: Tuple[int, ...] = ()

    def __post_init__(self) -> None:
        delay = self.watermark_delay
        if delay is not None and (not isinstance(delay, timedelta) or delay < timedelta(0)):
            raise ValueError(f"watermark_delay phải là timedelta không âm hoặc None, nhận {delay!r}")
        zones = tuple(sorted(set(self.zones)))
        if any(type(z) is not int or z <= 0 for z in zones):
            raise ValueError(f"zones phải là mã vùng nguyên dương, nhận {self.zones!r}")
        object.__setattr__(self, "zones", zones)


@dataclass
class LifecycleBatchResult:
    batch_id: int
    update_version: int
    received: int = 0
    stored: int = 0  # sự kiện mới được lưu
    duplicates: int = 0  # trùng khóa trong lô hoặc đã lưu từ trước
    late_dropped: int = 0  # rơi vào bucket phút đã chốt từ trước
    late_dropped_by_type: Dict[str, int] = field(default_factory=dict)
    trips_completed: int = 0
    completions_in_closed_bucket: int = 0  # không ghi vì bucket của lượt trả cuối đã chốt
    minute_rows: int = 0
    window_rows: int = 0
    watermarks: Dict[str, datetime] = field(default_factory=dict)  # replay_id → mốc đã chốt


def _floor(at: datetime, seconds: int) -> int:
    """Epoch giây của mốc đầu bucket chứa ``at``."""
    return int(at.timestamp() // seconds) * seconds


def _utc(epoch: int) -> datetime:
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def _closed(at: datetime, closed_through: Optional[datetime]) -> bool:
    """Bucket phút chứa ``at`` đã kết thúc trước hoặc đúng mốc đã chốt."""
    return closed_through is not None and _utc(_floor(at, MINUTE_BUCKET_SECONDS) + MINUTE_BUCKET_SECONDS) <= closed_through


def _parse_event(row: Row) -> Event:
    missing = [c for c in ("event_type", "replay_id", "scope_id", "event_time", "zone_id") if row.get(c) in (None, "")]
    if missing or row["event_type"] not in E.EVENT_TYPES:
        raise ValueError(f"Dòng vòng đời thiếu {missing} hoặc sai event_type: {row!r}")
    at = datetime.fromisoformat(row["event_time"])
    if at.utcoffset() is None:
        raise ValueError(f"event_time phải có offset, nhận {row['event_time']!r}")
    ids = row.get("request_ids")
    event = {c: row.get(c) for c in LIFECYCLE_COLUMNS}
    event.update(event_time=at, request_ids=None if ids is None else tuple(ids))
    if any(part in (None, "") for part in event_key(event)):
        raise ValueError(f"Dòng vòng đời thiếu khóa nghiệp vụ: {row!r}")
    return event


def _completion(trip: Row) -> Optional[Row]:
    """Trip hoàn tất khi có pickup và dropoff của **mọi** request_id; thời điểm và vùng theo G14."""
    pickup = trip["pickup"]
    if pickup is None or not pickup["request_ids"]:
        return None
    members = set(pickup["request_ids"])
    returned = [d for d in trip["dropoffs"] if d["request_id"] in members]
    if {d["request_id"] for d in returned} != members:
        return None
    last_member = pickup["request_ids"][-1] if pickup.get("dropoff_ordered") else None
    last = max(returned, key=lambda d: (d["request_id"] == last_member, d["event_time"], d["request_id"]))
    return {
        "trip_id": pickup["trip_id"], "scope_id": pickup["scope_id"],
        "completed_at": last["event_time"], "zone_id": last["zone_id"],
        "zone_ids": sorted({d["zone_id"] for d in returned if d["event_time"] == last["event_time"]}),
    }


def _newly_closed(seconds: int, earliest: datetime, before: Optional[datetime], now: Optional[datetime]) -> Set[int]:
    """Bucket (epoch đầu) có ``end`` trong ``(before, now]``, tính từ bucket của sự kiện sớm nhất."""
    if now is None:
        return set()
    start = _floor(earliest, seconds)
    if before is not None:
        start = max(start, _floor(before, seconds))
    found = set()
    while _utc(start + seconds) <= now:
        if before is None or _utc(start + seconds) > before:
            found.add(start)
        start += seconds
    return found


def _read_windows(repository: LifecycleRepository, replay_id: str, windows: Iterable[int]) -> Tuple[List[Event], List[Row]]:
    """(sự kiện, trip hoàn tất) của các cửa sổ 15 phút; cửa sổ liền nhau đọc một lần."""
    spans: List[List[int]] = []
    for start in sorted(windows):
        if spans and spans[-1][1] == start:
            spans[-1][1] = start + WINDOW_SECONDS
        else:
            spans.append([start, start + WINDOW_SECONDS])
    events: List[Event] = []
    trips: List[Row] = []
    for first, end in spans:
        events.extend(repository.read_lifecycle_events(replay_id, _utc(first), _utc(end)))
        trips.extend(repository.read_completed_trips(replay_id, _utc(first), _utc(end)))
    return events, trips


def _facts(events: Sequence[Event], trips: Sequence[Row]) -> Iterable[Tuple[str, int, datetime, Tuple[str, ...]]]:
    """(scope, vùng đếm, thời điểm, các số đếm được cộng 1) của từng sự kiện và trip hoàn tất."""
    for event in events:
        kind = event["event_type"]
        if kind == E.RIDE_REQUESTED:
            measures: Tuple[str, ...] = (REQUEST_COUNT,)
        elif kind == E.DROPOFF_COMPLETED:
            measures = (DROPOFF_REQUEST_COUNT,)
        elif len(set(event["request_ids"] or ())) == 2:
            measures = (PICKUP_TRIP_COUNT, SHARED_TRIP_COUNT)
        else:
            measures = (PICKUP_TRIP_COUNT,)
        yield event["scope_id"], event["zone_id"], event["event_time"], measures
    for trip in trips:
        for zone in trip.get("zone_ids", [trip["zone_id"]]):
            yield trip["scope_id"], zone, trip["completed_at"], (COMPLETED_TRIP_COUNT,)


def _process_session(
    replay_id: str,
    events: Sequence[Event],
    repository: LifecycleRepository,
    config: LifecycleConfig,
    result: LifecycleBatchResult,
) -> None:
    before = repository.read_lifecycle_state(replay_id)["closed_through"]

    # 1. Lưu sự kiện. Bản trùng trong lô lấy bản (thời điểm, vùng) nhỏ nhất để chạy lại ra cùng kết quả.
    unique: Dict[EventKey, Event] = {}
    for event in sorted(events, key=lambda e: (e["event_time"], e["zone_id"])):
        unique.setdefault(event_key(event), event)
    existing = repository.find_lifecycle_events(replay_id, list(unique))
    new: List[Event] = []
    for key, event in unique.items():
        if key in existing:
            continue
        if _closed(event["event_time"], before):
            result.late_dropped += 1
            kind = event["event_type"]
            result.late_dropped_by_type[kind] = result.late_dropped_by_type.get(kind, 0) + 1
        else:
            new.append(event)
    repository.record_lifecycle_events(replay_id, new)
    result.stored += len(new)
    result.duplicates += len(events) - len(unique) + len(existing)
    # Sự kiện đã lưu vẫn được tính lại bucket: lô trước có thể đã lưu rồi sập trước khi ghi tổng.
    touched = new + list(existing.values())

    # 2. Trip hoàn tất.
    trip_ids = sorted({e["trip_id"] for e in touched if e["event_type"] != E.RIDE_REQUESTED})
    completed: List[Row] = []
    touched_times = [e["event_time"] for e in touched]
    for trip in repository.read_trip_members(replay_id, trip_ids).values():
        if trip["completed"] is not None:
            touched_times.append(trip["completed"]["completed_at"])
            continue
        done = _completion(trip)
        if done is None:
            continue
        if _closed(done["completed_at"], before):
            result.completions_in_closed_bucket += 1
            continue
        completed.append(done)
        touched_times.append(done["completed_at"])
    repository.record_completed_trips(replay_id, completed)
    result.trips_completed += len(completed)

    # 3. Watermark.
    state = repository.read_lifecycle_state(replay_id)
    watermark = before
    if config.watermark_delay is not None and state["latest_event_time"] is not None:
        candidate = state["latest_event_time"].astimezone(timezone.utc) - config.watermark_delay
        watermark = candidate if before is None else max(before, candidate)
    if state["earliest_event_time"] is None:
        return  # mọi sự kiện của phiên đều bị bỏ
    newly = {
        seconds: _newly_closed(seconds, state["earliest_event_time"], before, watermark)
        for seconds in (MINUTE_BUCKET_SECONDS, WINDOW_SECONDS)
    }

    # 4. Tổng tuyệt đối của bucket bị ảnh hưởng và bucket vừa chốt.
    minutes = {_floor(t, MINUTE_BUCKET_SECONDS) for t in touched_times} | newly[MINUTE_BUCKET_SECONDS]
    windows = {_floor(t, WINDOW_SECONDS) for t in touched_times} | newly[WINDOW_SECONDS]
    needed = windows | {m - m % WINDOW_SECONDS for m in minutes}
    minute_totals: Dict[Tuple[int, int], Dict[str, int]] = {}
    window_totals: Dict[Tuple[str, int, int], Dict[str, int]] = {}
    for scope_id, zone_id, at, measures in _facts(*_read_windows(repository, replay_id, needed)):
        minute, window = _floor(at, MINUTE_BUCKET_SECONDS), _floor(at, WINDOW_SECONDS)
        targets = []
        if minute in minutes:
            targets.append(minute_totals.setdefault((minute, zone_id), dict.fromkeys(MINUTE_COUNTS, 0)))
        if window in windows:
            targets.append(window_totals.setdefault((scope_id, window, zone_id), dict.fromkeys(MINUTE_COUNTS, 0)))
        for totals in targets:
            for measure in measures:
                totals[measure] += 1
    for zone_id in config.zones:  # dòng 0 cho bucket vừa chốt
        for minute in newly[MINUTE_BUCKET_SECONDS]:
            minute_totals.setdefault((minute, zone_id), dict.fromkeys(MINUTE_COUNTS, 0))
        for window in newly[WINDOW_SECONDS]:
            for scope_id in state["scope_ids"]:
                window_totals.setdefault((scope_id, window, zone_id), dict.fromkeys(MINUTE_COUNTS, 0))

    def finality(start: int, seconds: int) -> Tuple[str, bool]:
        final = watermark is not None and _utc(start + seconds) <= watermark
        return (COVERAGE_CONFIRMED if final else COVERAGE_PROVISIONAL), final

    minute_rows = []
    for (minute, zone_id), totals in sorted(minute_totals.items()):
        coverage, final = finality(minute, MINUTE_BUCKET_SECONDS)
        minute_rows.append(
            {"zone_id": zone_id, "minute_start": _utc(minute), **totals, "coverage": coverage, "is_final": final}
        )
    window_rows: Dict[str, List[Row]] = {}
    for (scope_id, window, zone_id), totals in sorted(window_totals.items()):
        coverage, final = finality(window, WINDOW_SECONDS)
        window_rows.setdefault(scope_id, []).append(
            {
                "zone_id": zone_id,
                "window_start": _utc(window),
                "window_end": _utc(window + WINDOW_SECONDS),
                **{name: totals[name] for name in LIFECYCLE_COUNTS},
                "lifecycle_coverage": coverage,
                "lifecycle_is_final": final,
            }
        )

    # 5. Ghi tổng rồi mới ghi mốc đã chốt.
    if minute_rows:
        repository.upsert_minute_total(replay_id, minute_rows, update_version=result.update_version)
    for scope_id, rows in window_rows.items():
        repository.upsert_stream_lifecycle_totals(scope_id, rows, update_version=result.update_version)
    if watermark is not None:
        repository.commit_lifecycle_watermark(replay_id, watermark)
        result.watermarks[replay_id] = watermark
    result.minute_rows += len(minute_rows)
    result.window_rows += sum(len(rows) for rows in window_rows.values())


def process_lifecycle_batch(
    rows: Sequence[Row], batch_id: int, repository: LifecycleRepository, config: LifecycleConfig
) -> LifecycleBatchResult:
    """Xử lý một micro-batch (định dạng của :func:`to_lifecycle_rows`). Xem docstring module.

    ``event_time`` là chuỗi ISO 8601 có offset. Mọi lỗi để exception bay ra; chạy lại cùng
    ``batch_id`` cho cùng kết quả.
    """
    result = LifecycleBatchResult(batch_id, update_version(config.writer_generation, batch_id), received=len(rows))
    sessions: Dict[str, List[Event]] = {}
    for row in rows:
        event = _parse_event(row)
        sessions.setdefault(event["replay_id"], []).append(event)
    for replay_id, events in sorted(sessions.items()):
        _process_session(replay_id, events, repository, config, result)
    log.info(
        "vòng đời micro-batch %s (update_version %s): %d sự kiện, %d mới, %d trùng, %d muộn bị bỏ, "
        "%d trip hoàn tất, %d dòng phút, %d dòng 15 phút",
        batch_id, result.update_version, result.received, result.stored, result.duplicates, result.late_dropped,
        result.trips_completed, result.minute_rows, result.window_rows,
    )
    return result


# ---------------------------------------------------------------------------
# View đón khách 60 phút
# ---------------------------------------------------------------------------
def serving_view(minute_rows: Sequence[Row], as_of: datetime, zones: Optional[Sequence[int]] = None) -> List[Row]:
    """View 60 phút tại mốc phút ``as_of`` từ bản ghi phút của **một** phiên (G21).

    Mỗi vùng (``zones`` hợp với vùng có trong ``minute_rows``):

    * ``pickup_trip_count_60m``: tổng ``pickup_trip_count`` của ``[as_of − 60 phút, as_of)``, ``None``
      khi không có bản ghi phút nào trong khoảng (không giả 0);
    * ``final_minutes``: số phút đã chốt trong khoảng; ``coverage`` = ``complete`` khi đủ 60;
    * ``provisional_current_minute``: ``pickup_trip_count`` của phút ``[as_of, as_of + 1)``, ``None``
      khi chưa có bản ghi.

    Chỉ cộng tổng phát sinh của từng phút; không xóa gì khỏi kho.
    """
    if as_of.utcoffset() is None or as_of.timestamp() % MINUTE_BUCKET_SECONDS:
        raise ValueError(f"as_of phải là mốc phút có múi giờ, nhận {as_of!r}")
    if len({r["replay_id"] for r in minute_rows if "replay_id" in r}) > 1:
        raise ValueError("View chỉ tính cho một phiên replay, nhận bản ghi của nhiều phiên")
    by_key: Dict[Tuple[int, datetime], Row] = {}
    for row in minute_rows:
        key = (row["zone_id"], row["minute_start"])
        if key in by_key:
            raise ValueError(f"Hai bản ghi phút cho cùng (zone_id, minute_start) {key}")
        by_key[key] = row
    start = as_of - timedelta(minutes=VIEW_MINUTES)
    in_range: Dict[int, List[Row]] = {}
    for (zone_id, minute), row in by_key.items():
        if start <= minute < as_of:
            in_range.setdefault(zone_id, []).append(row)
    view = []
    for zone_id in sorted(set(zones or ()) | {zone for zone, _ in by_key}):
        rows = in_range.get(zone_id, [])
        final = sum(1 for r in rows if r["is_final"])
        current = by_key.get((zone_id, as_of))
        view.append(
            {
                "zone_id": zone_id,
                "as_of": as_of,
                "window_start": start,
                "pickup_trip_count_60m": sum(r[PICKUP_TRIP_COUNT] for r in rows) if rows else None,
                "final_minutes": final,
                "coverage": VIEW_COMPLETE if final == VIEW_MINUTES else VIEW_PARTIAL,
                "provisional_current_minute": None if current is None else current[PICKUP_TRIP_COUNT],
            }
        )
    return view


# ---------------------------------------------------------------------------
# Truy vấn stream
# ---------------------------------------------------------------------------
def build_lifecycle_events(
    raw: DataFrame, replay_id: str, watermark: Optional[str] = R.DEFAULT_WATERMARK, value_col: str = "value"
) -> DataFrame:
    """Ba nhánh đã khử trùng của router, chiếu về :data:`LIFECYCLE_COLUMNS` rồi ``union``."""
    routed = R.route_events(raw, replay_id, watermark=watermark, value_col=value_col)
    text = F.lit(None).cast("string")
    ids = F.lit(None).cast("array<string>")

    def project(branch: DataFrame, event_type: str, zone: str, trip: Any, request: Any, members: Any) -> DataFrame:
        values = {
            "event_type": F.lit(event_type),
            "replay_id": F.col("replay_id"),
            "scope_id": F.col("scope_id"),
            "event_time": F.col(E.EVENT_TIME_COLUMN[event_type]),
            "zone_id": F.col(zone),
            "trip_id": trip,
            "request_id": request,
            "request_ids": members,
            "dropoff_ordered": F.col("dropoff_ordered") if event_type == E.PICKUP_COMPLETED else F.lit(None),
        }
        return branch.select(*[values[name].alias(name) for name in LIFECYCLE_COLUMNS])

    return (
        project(routed.requests, E.RIDE_REQUESTED, "pickup_zone_id", text, F.col("request_id"), ids)
        .unionByName(
            project(routed.pickups, E.PICKUP_COMPLETED, "pickup_zone_id", F.col("trip_id"), text, F.col("request_ids"))
        )
        .unionByName(
            project(routed.dropoffs, E.DROPOFF_COMPLETED, "dropoff_zone_id", F.col("trip_id"), F.col("request_id"), ids)
        )
    )


def to_lifecycle_rows(batch_df: DataFrame) -> List[Row]:
    """Gom một micro-batch về driver; ``event_time`` là chuỗi ISO có offset New York.

    Khác Stream 1, mỗi dòng là một sự kiện (không phải ô đã gộp): đọc dồn dữ liệu cũ thì nên giới hạn
    ``maxOffsetsPerTrigger``.
    """
    columns = [
        F.date_format(F.col(c), _EVENT_TIME_FORMAT).alias(c) if c == "event_time" else F.col(c)
        for c in LIFECYCLE_COLUMNS
    ]
    return [r.asDict() for r in batch_df.select(*columns).collect()]


def lifecycle_sink(repository: LifecycleRepository, config: LifecycleConfig) -> Sink:
    """Sink cho :func:`start_lifecycle_counts`: mỗi micro-batch qua :func:`process_lifecycle_batch`."""

    def sink(rows: List[Row], batch_id: int) -> None:
        process_lifecycle_batch(rows, batch_id, repository, config)

    return sink


def start_lifecycle_counts(
    events: DataFrame,
    sink: Sink,
    checkpoint_location: str,
    trigger_interval: Optional[str] = "10 seconds",
    available_now: bool = False,
    query_name: Optional[str] = None,
) -> StreamingQuery:
    """Khởi động truy vấn vòng đời trên kết quả của :func:`build_lifecycle_events`."""

    def _process(batch_df: DataFrame, batch_id: int) -> None:
        sink(to_lifecycle_rows(batch_df), batch_id)

    writer = (
        events.writeStream.outputMode("append")
        .foreachBatch(_process)
        .option("checkpointLocation", checkpoint_location)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    elif trigger_interval:
        writer = writer.trigger(processingTime=trigger_interval)
    if query_name:
        writer = writer.queryName(query_name)
    return writer.start()


def _demo() -> None:
    from datetime import timedelta

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    def event(kind, clock, zone=161, trip_id=None, request_id=None, request_ids=None):
        return {"event_type": kind, "replay_id": D.REPLAY, "scope_id": D.SCOPE, "event_time": D.local(clock),
                "zone_id": zone, "trip_id": trip_id, "request_id": request_id, "request_ids": request_ids}

    repository = InMemoryTrafficRepository()
    config = LifecycleConfig(1, timedelta(0), ())
    number, seen = 0, []
    for batch_id, size in enumerate((2, 1, 3, 2)):
        rows = [event("ride_requested", f"09:00:{10 * batch_id + i:02d}", request_id=f"r{number + i}")
                for i in range(size)]
        number += size
        process_lifecycle_batch(rows, batch_id, repository, config)
        seen.append(repository.read_minute_counts(D.REPLAY)[0]["request_count"])
    print(f"delta 2, 1, 3, 2 → tổng tuyệt đối {seen}")
    assert seen == [2, 3, 6, 8]
    process_lifecycle_batch(rows, 3, repository, config)  # retry lô cuối
    [stored_row] = repository.read_minute_counts(D.REPLAY)
    stale = {k: v for k, v in stored_row.items() if k in MINUTE_ROW_COLUMNS}
    repository.upsert_minute_total(D.REPLAY, [{**stale, "request_count": 0}], update_version=1)  # writer cũ
    after = repository.read_minute_counts(D.REPLAY)[0]["request_count"]
    print(f"sau retry và một lần ghi version cũ: {after}")
    assert after == 8

    repository = InMemoryTrafficRepository()
    rows = [event("pickup_completed", f"{8 + m // 60:02d}:{m % 60:02d}:30", trip_id=f"m{m}", request_ids=["x"])
            for m in range(61)]
    process_lifecycle_batch(rows, 0, repository, config)
    [view] = serving_view(repository.read_minute_counts(D.REPLAY), D.at("09:00"))
    stored = len(repository.read_minute_counts(D.REPLAY))
    print(f"61 phút dữ liệu, view lúc 09:00: {view['pickup_trip_count_60m']} pickup trong 60 phút "
          f"({view['final_minutes']} phút chốt); kho còn {stored} phút")
    assert (view["pickup_trip_count_60m"], view["final_minutes"], stored) == (60, 60, 61)

    repository = InMemoryTrafficRepository()
    rows = [event("pickup_completed", "08:05", trip_id="t", request_ids=["a", "b"]),
            event("dropoff_completed", "08:10", 230, trip_id="t", request_id="a"),
            event("dropoff_completed", "08:20", 42, trip_id="t", request_id="b")]
    process_lifecycle_batch(rows, 0, repository, config)
    totals = [sum(r[name] for r in repository.read_minute_counts(D.REPLAY)) for name in MINUTE_COUNTS]
    print(f"trip ghép: {dict(zip(MINUTE_COUNTS, totals))}")
    assert totals == [0, 1, 2, 1, 1], totals

    repository = InMemoryTrafficRepository()
    patient = LifecycleConfig(1, timedelta(hours=1), ())
    process_lifecycle_batch(rows[1:], 0, repository, patient)  # hai dropoff đến trước
    early = sum(r["completed_trip_count"] for r in repository.read_minute_counts(D.REPLAY))
    process_lifecycle_batch(rows[:1], 1, repository, patient)
    late = sum(r["completed_trip_count"] for r in repository.read_minute_counts(D.REPLAY))
    print(f"dropoff đến trước pickup: completed_trip {early} → {late}")
    assert (early, late) == (0, 1)
    print("OK")


if __name__ == "__main__":
    _demo()
