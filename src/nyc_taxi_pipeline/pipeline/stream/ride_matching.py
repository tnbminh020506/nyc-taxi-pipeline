# 2.3 · Stream 3: ghép chuyến và điều phối.
# Guide: docs/guide/pipeline/05-ride-matching.md; docs/guide/contracts.md ("Điều phối, pickup outbox và lịch trả")
#
# TODO (task sau): kho PostgreSQL/PostGIS thật thuộc warehouse/ (Bảo) thay InMemoryMatchingRepository.
# Chữ ký là đề xuất, chờ chốt B7, C10, G24, G25 (docs/guide/pipeline/decisions.md).
#
# Cập nhật trip từ pickup/dropoff nằm ở record_pickup/record_dropoff của kho, không tách sang lifecycle.py:
# chuyển trạng thái trip phải xảy ra dưới cùng khóa/giao dịch với dữ liệu điều phối.
"""Ghép hai request, chốt trip và theo dõi vòng đời.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.ride_matching``

Trạng thái (G25)
----------------
::

    request:  waiting ──reserve_pair──► proposed ──commit_dispatch──► dispatched
                 │  ▲                      │
        quá hạn  │  │ extend_request        │ quá hạn (đề xuất bị hủy, người còn hạn về waiting)
                 ▼  │                       │ reject_pair (cả hai về waiting, cặp bị nhớ)
              expired ◄─────────────────────┘
    waiting / expired ──start_solo──► dispatched

    proposal: pending ─► dispatched | rejected | cancelled
    trip:     dispatched ─► picked_up ─► completed

* Hạn ban đầu là ``requested_at + initial_wait``; "còn hạn" khi ``now < deadline``. Đề xuất không làm mới
  hạn. Không có chuyển trạng thái nào tự cho đi riêng.
* ``now`` luôn là giờ của đồng hồ mô phỏng do nơi gọi truyền vào (:class:`Clock`).
* Mọi thao tác thay đổi áp dụng hết hạn tại ``now`` trước khi kiểm tra, nên không phụ thuộc việc vòng lặp
  đã chạy hay chưa.

Hai nhịp
--------
::

    router: requests / pickups / dropoffs ─ union ─ foreachBatch ─► process_matching_batch ─┐
    run_matching_loop (mỗi vài giây, không cần sự kiện) ───────────────────────────────────┴► matching_tick

:func:`matching_tick` cho hết hạn, chốt đề xuất đã đủ đồng ý rồi ghép các request đang chờ, người chờ lâu
nhất trước. Kho là nơi quyết định: lời gọi bị từ chối do trạng thái vừa đổi (API chạy song song) được bỏ
qua và xét lại ở lần sau.
"""
from __future__ import annotations

import copy
import json
import logging
import math
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Mapping, Optional, Protocol, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline.stream import router as R
from nyc_taxi_pipeline.shared import events as E

log = logging.getLogger(__name__)

Row = Dict[str, Any]
Sink = Callable[[List[Row], int], None]

EARTH_RADIUS_M = 6_371_008.8
MATCH_RADIUS_M = 500.0

WAITING = "waiting"
PROPOSED = "proposed"
DISPATCHED = "dispatched"
EXPIRED = "expired"
PENDING = "pending"
REJECTED = "rejected"
CANCELLED = "cancelled"
PICKED_UP = "picked_up"
COMPLETED = "completed"

# Mã lỗi của DispatchError.
NOT_FOUND = "not_found"
INVALID_REQUEST = "invalid_request"
INVALID_STATE = "invalid_state"
EXPIRED_ERROR = "expired"
VERSION_CONFLICT = "version_conflict"
INVALID_CONSENT = "invalid_consent"
MISSING_CONSENT = "missing_consent"
IDEMPOTENCY_CONFLICT = "idempotency_conflict"
NOT_ELIGIBLE = "not_eligible"
TOO_FAR = "too_far"
PAIR_REJECTED = "pair_rejected"
NOT_DISPATCHABLE = "not_dispatchable"
LEASE_CONFLICT = "lease_conflict"

# Kết quả của record_pickup / record_dropoff.
APPLIED = "applied"
DUPLICATE = "duplicate"
UNKNOWN_TRIP = "unknown_trip"
MEMBER_MISMATCH = "member_mismatch"

REQUEST_FIELDS = (
    "replay_id", "request_id", "scope_id", "requested_at", "pickup_zone_id", "pickup_lat", "pickup_lon",
    "dropoff_zone_id", "dropoff_lat", "dropoff_lon", "source_duration_seconds", "match_eligible",
    "match_ineligible_reason",
)
_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "nyc-taxi-pipeline/dispatch")


class DispatchError(Exception):
    """Thao tác bị từ chối; trạng thái điều phối không đổi (trừ việc áp dụng hết hạn). ``code`` ổn định."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


# ---------------------------------------------------------------------------
# Đồng hồ
# ---------------------------------------------------------------------------
class Clock(Protocol):
    """Chỉ cần ``now()`` trả ``datetime`` có múi giờ.

    ``SimulationClock`` của ingestion (``shared/clock.py``, nhánh demo/ingestion) đã thỏa giao diện này nên
    dùng thẳng được khi Chính ghép vào (C10).
    """

    def now(self) -> datetime:
        ...


class FixedClock:
    """Đồng hồ đứng yên cho test; ``advance`` để tiến."""

    def __init__(self, now: datetime) -> None:
        if now.utcoffset() is None:
            raise ValueError("Đồng hồ cần datetime có múi giờ")
        self._now = now

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float = 0, **delta: float) -> datetime:
        self._now += timedelta(seconds=seconds, **delta)
        return self._now


class SystemClock:
    """Giờ thực UTC."""

    def now(self) -> datetime:
        return datetime.now(timezone.utc)


class ScaledClock:
    """Đồng hồ mô phỏng cùng công thức với ``SimulationClock`` của ingestion.

    ``now = simulation_start + (giờ thực đã trôi kể từ wall_start) × speed``. Muốn trùng giờ với publisher và
    simulator ở tiến trình khác thì phải dùng **cùng** ``wall_start``; bỏ trống là lúc tạo đồng hồ.
    """

    def __init__(
        self, simulation_start: datetime, speed: float = 1.0, wall_start: Optional[datetime] = None,
        wall_now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        for name, value in (("simulation_start", simulation_start), ("wall_start", wall_start)):
            if value is not None and value.utcoffset() is None:
                raise ValueError(f"{name} phải có múi giờ")
        if type(speed) not in (int, float) or not math.isfinite(speed) or speed <= 0:
            raise ValueError(f"speed phải là số dương hữu hạn, nhận {speed!r}")
        started = wall_now()
        self.simulation_start = simulation_start.astimezone(timezone.utc)
        self.speed = float(speed)
        self._monotonic = monotonic
        self._started = monotonic()
        self._offset = (started - (wall_start or started)).total_seconds()

    def now(self) -> datetime:
        elapsed = self._offset + self._monotonic() - self._started
        return self.simulation_start + timedelta(seconds=elapsed * self.speed)


# ---------------------------------------------------------------------------
# Khoảng cách và ID
# ---------------------------------------------------------------------------
def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Khoảng cách theo mét trên mặt cầu bán kính :data:`EARTH_RADIUS_M`."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dlat, dlon = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dlat / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlon / 2) ** 2
    return 2 * EARTH_RADIUS_M * math.asin(min(1.0, math.sqrt(a)))


def stable_id(*parts: str) -> str:
    """ID tất định từ các thành phần, để chạy lại sinh cùng ID."""
    return str(uuid.uuid5(_ID_NAMESPACE, json.dumps(list(parts), ensure_ascii=False)))


def pair_key(first: str, second: str) -> Tuple[str, str]:
    """Cặp không thứ tự, ID nhỏ đứng trước."""
    return (first, second) if first <= second else (second, first)


def _valid_point(lat: Any, lon: Any) -> bool:
    return (
        type(lat) in (int, float) and type(lon) in (int, float)
        and -90 <= lat <= 90 and -180 <= lon <= 180
    )


def _valid_duration(value: Any) -> bool:
    return type(value) in (int, float) and math.isfinite(value) and value >= 0


def _text(name: str, value: Any, code: str = INVALID_REQUEST) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DispatchError(code, f"{name} phải là chuỗi không rỗng")
    return value


def _utc_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


# ---------------------------------------------------------------------------
# Lease cho publisher và simulator của ingestion
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class PickupLease:
    """Cùng thuộc tính với ``PickupLease`` của ``ingestion/pickup_publisher.py``."""

    lease_token: str
    event: Row


@dataclass(frozen=True)
class DropoffLease:
    """Cùng thuộc tính với ``DropoffLease`` của ``ingestion/dropoff_simulator.py``."""

    lease_token: str
    event: Row
    trip_started_at: datetime
    due_at: datetime
    source_duration_seconds: float
    pickup_acked: bool


# ---------------------------------------------------------------------------
# Giao diện kho (đề xuất B7)
# ---------------------------------------------------------------------------
class MatchingRepository(Protocol):
    """Kho điều phối. **Đề xuất B7 cho Bảo.** Cache của stream không quyết định gì: kho kiểm lại dưới khóa.

    Quy ước chung cho các thao tác thay đổi trạng thái:

    * **Một giao dịch**; khóa các dòng request theo thứ tự ``request_id`` để tránh deadlock.
    * Áp dụng hết hạn tại ``now`` trước khi kiểm tra.
    * ``expected_version`` là version của đối tượng bị thao tác (request, hoặc proposal); lệch thì
      ``version_conflict``.
    * ``idempotency_key`` duy nhất trong phiên: gọi lại cùng thao tác, cùng nội dung (không tính ``now``)
      trả **đúng kết quả cũ**; khác nội dung thì ``idempotency_conflict``. Lời gọi bị lỗi không được nhớ.
    * Lỗi ném :class:`DispatchError`.

    Kết quả là dict thuần: *request view* (``replay_id, request_id, state, version, deadline,
    match_eligible, has_consent, proposal_id, trip_id``), *proposal view* (``replay_id, proposal_id,
    request_ids, state, version, cancel_reason, trip_id``), *trip view* (``replay_id, trip_id, scope_id,
    trip_mode, request_ids, state, version, picked_up_at, completed_at, dropoffs, outbox_id``).
    """

    def register_requests(self, requests: Sequence[Row], initial_wait: timedelta) -> int:
        """Lưu request mới (:data:`REQUEST_FIELDS`) ở ``waiting``, hạn ``requested_at + initial_wait``.
        Khóa ``(replay_id, request_id)`` đã có thì bỏ qua, **không** làm mới hạn. Trả số request mới."""
        ...

    def find_candidates(self, replay_id: str, request_id: str, now: datetime) -> List[Row]:
        """Ứng viên ghép của một request, theo thứ tự ``requested_at``, khoảng cách đón, khoảng cách đến,
        ``request_id``. Chỉ đọc; rỗng nếu request không ghép được lúc này. Điều kiện: cùng phiên và scope,
        cả hai ``match_eligible``, ``waiting``, còn hạn, ``requested_at <= now``, hai khoảng cách <= 500 m,
        cặp chưa bị từ chối."""
        ...

    def reserve_pair(
        self, replay_id: str, request_ids: Sequence[str], now: datetime,
        expected_versions: Mapping[str, int], idempotency_key: str,
    ) -> Row:
        """Giữ cặp: kiểm lại mọi điều kiện của ``find_candidates`` và version từng request, tạo proposal
        ``pending``, hai request sang ``proposed``. Lỗi: ``not_found``, ``invalid_state``, ``expired``,
        ``version_conflict``, ``not_eligible``, ``too_far``, ``pair_rejected``."""
        ...

    def submit_consent(
        self, replay_id: str, request_id: str, consent_reference: str, now: datetime,
        expected_version: int, idempotency_key: str,
    ) -> Row:
        """Ghi đồng ý của một người (``waiting`` hoặc ``proposed``). Nếu đề xuất của người đó đã đủ đồng ý
        hai bên thì **chốt ngay trong cùng giao dịch**. Trả ``{"request", "proposal", "trip"}``.
        Lỗi: ``not_found``, ``expired``, ``invalid_state``, ``version_conflict``, ``invalid_consent``."""
        ...

    def commit_dispatch(
        self, replay_id: str, proposal_id: str, now: datetime, expected_version: int, idempotency_key: str,
        consent_references: Optional[Mapping[str, str]] = None,
    ) -> Row:
        """Chốt cặp. Kiểm dưới khóa: proposal ``pending`` đúng version, hai request ``proposed`` còn hạn,
        điều kiện ghép, và đồng ý của **cả hai**: ``consent_references`` (tùy chọn) phải trùng đồng ý đã
        lưu nếu có, người chưa lưu thì phải có trong đó. Tạo trong một giao dịch: trip ``shared``, hai
        thành viên, một pickup outbox, hai dòng lịch trả. Trả trip view. Lỗi thêm: ``missing_consent``,
        ``invalid_consent``."""
        ...

    def reject_pair(
        self, replay_id: str, proposal_id: str, now: datetime, expected_version: int, idempotency_key: str,
    ) -> Row:
        """Từ chối đề xuất ``pending``: nhớ cặp không thứ tự, hai request về ``waiting``. Trả proposal view."""
        ...

    def extend_request(
        self, replay_id: str, request_id: str, now: datetime, extension: timedelta,
        expected_version: int, idempotency_key: str,
    ) -> Row:
        """Chỉ từ ``expired``: về ``waiting`` với hạn ``now + extension``. Trả request view."""
        ...

    def start_solo(
        self, replay_id: str, request_id: str, consent_reference: str, now: datetime,
        expected_version: int, idempotency_key: str,
    ) -> Row:
        """Chỉ từ ``waiting`` hoặc ``expired``: trip ``solo``, một pickup, một dòng lịch. Cần
        ``consent_reference`` cho quyết định đi riêng, thời lượng nguồn và vùng trả. Trả trip view."""
        ...

    def expire_requests(self, replay_id: str, now: datetime) -> List[str]:
        """``waiting``/``proposed`` có ``deadline <= now`` thành ``expired``; đề xuất chứa họ bị hủy, người
        còn hạn về ``waiting``. Gọi lại không đổi gì thêm. Trả các request vừa hết hạn."""
        ...

    def record_pickup(self, replay_id: str, trip_id: str, request_ids: Sequence[str], picked_up_at: datetime) -> str:
        """Sự kiện ``pickup_completed`` quay lại: đánh dấu trip đã đón. Trả ``applied``, ``duplicate``,
        ``unknown_trip`` hoặc ``member_mismatch``. Không tạo request hay trip."""
        ...

    def record_dropoff(self, replay_id: str, trip_id: str, request_id: str, completed_at: datetime) -> str:
        """Sự kiện ``dropoff_completed``: đánh dấu thành viên đã trả; đủ mọi thành viên thì trip
        ``completed``. Nhận cả khi đến trước pickup. Kết quả như ``record_pickup``."""
        ...

    def replay_ids(self) -> List[str]:
        ...

    def get_request(self, replay_id: str, request_id: str) -> Row:
        """Request view; không có thì ``not_found``."""
        ...

    def get_proposal(self, replay_id: str, proposal_id: str) -> Row:
        ...

    def get_trip(self, replay_id: str, trip_id: str) -> Row:
        ...

    def list_requests(self, replay_id: str, state: Optional[str] = None) -> List[Row]:
        """Request view theo thứ tự chờ lâu nhất trước (``requested_at``, ``request_id``)."""
        ...

    def list_proposals(self, replay_id: str, state: Optional[str] = None) -> List[Row]:
        ...

    def claim_pickup(self, *, now: datetime, lease_seconds: int) -> Optional[PickupLease]:
        """Một pickup chưa ack, ``picked_up_at <= now``, không ai đang giữ. Lease tính theo **giờ thực**;
        hết lease thì claim lại được với cùng payload và ``event_id``."""
        ...

    def acknowledge_pickup(self, outbox_id: str, lease_token: str, ack: Any) -> None:
        """Ghi ack Kafka (``topic, partition, offset``). Token không phải lease hiện tại: ``lease_conflict``."""
        ...

    def claim_dropoff(self, *, now: datetime, lease_seconds: int) -> Optional[DropoffLease]:
        """Một dòng lịch đến hạn (``due_at <= now``) **chỉ khi pickup của trip đã ack**."""
        ...

    def acknowledge_dropoff(self, scheduled_event_id: str, lease_token: str, ack: Any) -> None:
        ...

    def quarantine_dropoff(self, scheduled_event_id: str, lease_token: str, reason: str) -> None:
        """Simulator loại một dòng lịch hỏng; không claim lại."""
        ...


# ---------------------------------------------------------------------------
# Kho giả
# ---------------------------------------------------------------------------
class InMemoryMatchingRepository:
    """Kho giả trong bộ nhớ: một khóa cho mọi thao tác (kho thật khóa theo dòng). Mất khi tiến trình dừng.

    Khoảng cách dùng :func:`haversine_m`. Với PostGIS (cột ``geography``), điều kiện tương đương là::

        ST_DWithin(a.pickup_geog, b.pickup_geog, 500, false)
        AND ST_DWithin(a.dropoff_geog, b.dropoff_geog, 500, false)

    Tham số cuối ``false`` tính trên mặt cầu như ở đây; mặc định (``true``) tính trên ellipsoid nên lệch
    vài mét ở sát ngưỡng. Điểm đưa vào theo thứ tự ``(lon, lat)``.
    """

    def __init__(self, wall: Callable[[], float] = time.monotonic) -> None:
        self._lock = threading.RLock()
        self._wall = wall  # giờ thực cho lease
        self._requests: Dict[Tuple[str, str], Row] = {}
        self._proposals: Dict[Tuple[str, str], Row] = {}
        self._trips: Dict[Tuple[str, str], Row] = {}
        self._rejected: set = set()  # (replay_id, id nhỏ, id lớn)
        self._outbox: Dict[str, Row] = {}
        self._schedule: Dict[str, Row] = {}
        self._idempotency: Dict[Tuple[str, str], Tuple[str, Any]] = {}

    # -- Chung ---------------------------------------------------------------
    def _once(self, replay_id: str, key: str, operation: str, content: Sequence[Any], action: Callable[[], Any]) -> Any:
        """Chạy ``action`` dưới khóa, đúng một lần cho mỗi ``idempotency_key``."""
        _text("idempotency_key", key)
        fingerprint = json.dumps([operation, list(content)], sort_keys=True, ensure_ascii=False)
        with self._lock:
            stored = self._idempotency.get((replay_id, key))
            if stored is not None:
                if stored[0] != fingerprint:
                    raise DispatchError(IDEMPOTENCY_CONFLICT, f"idempotency_key {key!r} đã dùng cho nội dung khác")
                return copy.deepcopy(stored[1])
            result = action()
            self._idempotency[(replay_id, key)] = (fingerprint, copy.deepcopy(result))
            return result

    def _request(self, replay_id: str, request_id: str) -> Row:
        row = self._requests.get((replay_id, request_id))
        if row is None:
            raise DispatchError(NOT_FOUND, f"Không có request {request_id!r} trong phiên {replay_id!r}")
        return row

    def _proposal(self, replay_id: str, proposal_id: str) -> Row:
        row = self._proposals.get((replay_id, proposal_id))
        if row is None:
            raise DispatchError(NOT_FOUND, f"Không có đề xuất {proposal_id!r} trong phiên {replay_id!r}")
        return row

    @staticmethod
    def _check_version(row: Row, expected: int) -> None:
        if type(expected) is not int:
            raise DispatchError(INVALID_REQUEST, "expected_version phải là số nguyên")
        if row["version"] != expected:
            raise DispatchError(VERSION_CONFLICT, f"version hiện tại là {row['version']}, nhận {expected}")

    @staticmethod
    def _touch(row: Row, **changes: Any) -> None:
        row.update(changes)
        row["version"] += 1

    @staticmethod
    def _require_state(row: Row, *allowed: str) -> None:
        if row["state"] in allowed:
            return
        if row["state"] == EXPIRED:
            raise DispatchError(EXPIRED_ERROR, f"request {row['request_id']!r} đã hết hạn")
        raise DispatchError(
            INVALID_STATE, f"request {row['request_id']!r} đang {row['state']!r}, cần {' hoặc '.join(allowed)}"
        )

    # -- Views ---------------------------------------------------------------
    @staticmethod
    def _request_view(row: Row) -> Row:
        view = {k: row[k] for k in (
            "replay_id", "request_id", "state", "version", "match_eligible", "proposal_id", "trip_id")}
        view["deadline"] = _utc_text(row["deadline"])
        view["has_consent"] = row["consent_reference"] is not None
        return view

    @staticmethod
    def _proposal_view(row: Row) -> Row:
        view = dict(row)
        view["request_ids"] = list(row["request_ids"])
        return view

    @staticmethod
    def _trip_view(row: Row) -> Row:
        view = {k: row[k] for k in ("replay_id", "trip_id", "scope_id", "trip_mode", "state", "version", "outbox_id")}
        view["request_ids"] = list(row["request_ids"])
        view["picked_up_at"] = row["picked_up_at"] and _utc_text(row["picked_up_at"])
        view["completed_at"] = row["completed_at"] and _utc_text(row["completed_at"])
        view["dropoffs"] = {r: at and _utc_text(at) for r, at in row["dropoffs"].items()}
        return view

    # -- Request -------------------------------------------------------------
    def register_requests(self, requests: Sequence[Row], initial_wait: timedelta) -> int:
        prepared = []
        for item in requests:
            for name in ("replay_id", "request_id", "scope_id"):
                _text(name, item.get(name))
            at = item.get("requested_at")
            if not isinstance(at, datetime) or at.utcoffset() is None or type(item.get("pickup_zone_id")) is not int:
                raise DispatchError(INVALID_REQUEST, f"Request thiếu requested_at có múi giờ hoặc pickup_zone_id: {item}")
            row = {name: item.get(name) for name in REQUEST_FIELDS}
            # Kiểm lại dữ liệu ghép: kho không tin riêng cờ của nơi gửi.
            row["match_eligible"] = bool(
                item.get("match_eligible")
                and _valid_point(row["pickup_lat"], row["pickup_lon"])
                and _valid_point(row["dropoff_lat"], row["dropoff_lon"])
                and _valid_duration(row["source_duration_seconds"])
                and type(row["dropoff_zone_id"]) is int
            )
            row.update(
                state=WAITING, version=1, deadline=at + initial_wait, consent_reference=None,
                proposal_id=None, trip_id=None,
            )
            prepared.append(row)
        added = 0
        with self._lock:
            for row in prepared:
                key = (row["replay_id"], row["request_id"])
                if key not in self._requests:
                    self._requests[key] = row
                    added += 1
        return added

    def _pair_problem(self, first: Row, second: Row, now: datetime) -> Optional[Tuple[str, str]]:
        """(mã lỗi, lý do) nếu hai request không ghép được, không xét trạng thái."""
        if first["request_id"] == second["request_id"] or first["replay_id"] != second["replay_id"]:
            return NOT_ELIGIBLE, "cần hai request khác nhau của cùng phiên"
        if first["scope_id"] != second["scope_id"]:
            return NOT_ELIGIBLE, "hai request khác scope"
        if not (first["match_eligible"] and second["match_eligible"]):
            return NOT_ELIGIBLE, "request không đủ dữ liệu để ghép"
        if max(first["requested_at"], second["requested_at"]) > now:
            return NOT_ELIGIBLE, "request chưa tới thời điểm yêu cầu theo đồng hồ"
        if (first["replay_id"],) + pair_key(first["request_id"], second["request_id"]) in self._rejected:
            return PAIR_REJECTED, "cặp đã bị từ chối trong phiên"
        pickup, dropoff = self._distances(first, second)
        if pickup > MATCH_RADIUS_M or dropoff > MATCH_RADIUS_M:
            return TOO_FAR, f"khoảng cách đón {pickup:.1f} m, đến {dropoff:.1f} m (tối đa {MATCH_RADIUS_M:.0f} m)"
        return None

    @staticmethod
    def _distances(first: Row, second: Row) -> Tuple[float, float]:
        return tuple(
            haversine_m(first[f"{leg}_lat"], first[f"{leg}_lon"], second[f"{leg}_lat"], second[f"{leg}_lon"])
            for leg in ("pickup", "dropoff")
        )

    def find_candidates(self, replay_id: str, request_id: str, now: datetime) -> List[Row]:
        with self._lock:
            mine = self._request(replay_id, request_id)

            def open_for_match(row: Row) -> bool:
                return row["state"] == WAITING and now < row["deadline"]

            if not open_for_match(mine):
                return []
            found = []
            for (replay, _), other in self._requests.items():
                if replay != replay_id or not open_for_match(other) or self._pair_problem(mine, other, now):
                    continue
                pickup, dropoff = self._distances(mine, other)
                found.append((other["requested_at"], pickup, dropoff, other["request_id"], other["version"]))
            return [
                {"request_id": rid, "requested_at": at, "pickup_distance_m": pickup,
                 "dropoff_distance_m": dropoff, "version": version}
                for at, pickup, dropoff, rid, version in sorted(found)
            ]

    # -- Hết hạn ------------------------------------------------------------
    def _expire(self, replay_id: str, now: datetime) -> List[str]:
        due = [
            row for (replay, _), row in self._requests.items()
            if replay == replay_id and row["state"] in (WAITING, PROPOSED) and now >= row["deadline"]
        ]
        due_ids = sorted(row["request_id"] for row in due)
        for row in sorted(due, key=lambda r: r["request_id"]):
            proposal_id = row["proposal_id"]
            self._touch(row, state=EXPIRED, proposal_id=None)
            if proposal_id is None:
                continue
            proposal = self._proposals[(replay_id, proposal_id)]
            if proposal["state"] != PENDING:
                continue
            self._touch(proposal, state=CANCELLED, cancel_reason=EXPIRED_ERROR)
            for other_id in proposal["request_ids"]:
                other = self._requests[(replay_id, other_id)]
                if other["state"] == PROPOSED and other_id not in due_ids:
                    self._touch(other, state=WAITING, proposal_id=None)
        return due_ids

    def expire_requests(self, replay_id: str, now: datetime) -> List[str]:
        with self._lock:
            return self._expire(replay_id, now)

    # -- Đề xuất, đồng ý, chốt -----------------------------------------------
    def reserve_pair(
        self, replay_id: str, request_ids: Sequence[str], now: datetime,
        expected_versions: Mapping[str, int], idempotency_key: str,
    ) -> Row:
        if len(set(request_ids)) != 2 or len(request_ids) != 2:
            raise DispatchError(INVALID_REQUEST, "Đề xuất cần đúng hai request khác nhau")
        first_id, second_id = pair_key(*request_ids)

        def action() -> Row:
            self._expire(replay_id, now)
            rows = [self._request(replay_id, r) for r in (first_id, second_id)]
            for row in rows:
                self._require_state(row, WAITING)
                self._check_version(row, expected_versions.get(row["request_id"]))
            problem = self._pair_problem(rows[0], rows[1], now)
            if problem:
                raise DispatchError(*problem)
            proposal_id = stable_id(
                replay_id, "proposal", first_id, str(rows[0]["version"]), second_id, str(rows[1]["version"])
            )
            proposal = {
                "replay_id": replay_id, "proposal_id": proposal_id, "request_ids": (first_id, second_id),
                "state": PENDING, "version": 1, "cancel_reason": None, "trip_id": None,
            }
            self._proposals[(replay_id, proposal_id)] = proposal
            for row in rows:
                self._touch(row, state=PROPOSED, proposal_id=proposal_id)
            return self._proposal_view(proposal)

        content = [first_id, second_id, dict(expected_versions)]
        return self._once(replay_id, idempotency_key, "reserve_pair", content, action)

    def _commit(self, proposal: Row, now: datetime, consent_references: Mapping[str, str]) -> Row:
        """Kiểm mọi điều kiện rồi mới tạo trip. Gọi khi đang giữ khóa."""
        replay_id = proposal["replay_id"]
        rows = [self._requests[(replay_id, r)] for r in proposal["request_ids"]]
        for row in rows:
            self._require_state(row, PROPOSED)
        problem = self._pair_problem(rows[0], rows[1], now)
        if problem:
            raise DispatchError(*problem)
        unknown = sorted(set(consent_references) - set(proposal["request_ids"]))
        if unknown:
            raise DispatchError(INVALID_CONSENT, f"đồng ý của request ngoài đề xuất: {unknown}")
        agreed = {}
        for row in rows:
            rid, saved = row["request_id"], row["consent_reference"]
            given = consent_references.get(rid)
            if given is not None:
                _text(f"consent_reference của {rid}", given, INVALID_CONSENT)
                if saved is not None and given != saved:
                    raise DispatchError(INVALID_CONSENT, f"consent_reference của {rid!r} không khớp bản đã gửi")
            if saved is None and given is None:
                raise DispatchError(MISSING_CONSENT, f"request {rid!r} chưa có đồng ý")
            agreed[rid] = saved if saved is not None else given
        for row in rows:
            row["consent_reference"] = agreed[row["request_id"]]
        trip = self._create_trip(rows, E.TRIP_SHARED, now)
        self._touch(proposal, state=DISPATCHED, trip_id=trip["trip_id"])
        return trip

    def submit_consent(
        self, replay_id: str, request_id: str, consent_reference: str, now: datetime,
        expected_version: int, idempotency_key: str,
    ) -> Row:
        def action() -> Row:
            self._expire(replay_id, now)
            row = self._request(replay_id, request_id)
            self._require_state(row, WAITING, PROPOSED)
            self._check_version(row, expected_version)
            _text("consent_reference", consent_reference, INVALID_CONSENT)
            self._touch(row, consent_reference=consent_reference)
            proposal, trip = None, None
            if row["proposal_id"] is not None:
                proposal = self._proposals[(replay_id, row["proposal_id"])]
                members = [self._requests[(replay_id, r)] for r in proposal["request_ids"]]
                # Đủ đồng ý thì chốt ngay, không hỏi lại.
                if all(m["consent_reference"] is not None for m in members) and not self._pair_problem(*members, now):
                    trip = self._commit(proposal, now, {})
            return {
                "request": self._request_view(row),
                "proposal": proposal and self._proposal_view(proposal),
                "trip": trip and self._trip_view(trip),
            }

        content = [request_id, consent_reference, expected_version]
        return self._once(replay_id, idempotency_key, "submit_consent", content, action)

    def _open_proposal(self, replay_id: str, proposal_id: str, expected_version: int) -> Row:
        proposal = self._proposal(replay_id, proposal_id)
        if proposal["state"] == CANCELLED and proposal["cancel_reason"] == EXPIRED_ERROR:
            raise DispatchError(EXPIRED_ERROR, f"đề xuất {proposal_id!r} đã hủy vì có người hết hạn")
        if proposal["state"] != PENDING:
            raise DispatchError(INVALID_STATE, f"đề xuất {proposal_id!r} đang {proposal['state']!r}")
        self._check_version(proposal, expected_version)
        return proposal

    def commit_dispatch(
        self, replay_id: str, proposal_id: str, now: datetime, expected_version: int, idempotency_key: str,
        consent_references: Optional[Mapping[str, str]] = None,
    ) -> Row:
        given = dict(consent_references or {})

        def action() -> Row:
            self._expire(replay_id, now)
            proposal = self._open_proposal(replay_id, proposal_id, expected_version)
            return self._trip_view(self._commit(proposal, now, given))

        content = [proposal_id, expected_version, given]
        return self._once(replay_id, idempotency_key, "commit_dispatch", content, action)

    def reject_pair(
        self, replay_id: str, proposal_id: str, now: datetime, expected_version: int, idempotency_key: str,
    ) -> Row:
        def action() -> Row:
            self._expire(replay_id, now)
            proposal = self._open_proposal(replay_id, proposal_id, expected_version)
            self._rejected.add((replay_id,) + pair_key(*proposal["request_ids"]))
            self._touch(proposal, state=REJECTED)
            for rid in proposal["request_ids"]:
                row = self._requests[(replay_id, rid)]
                self._touch(row, state=WAITING, proposal_id=None)
            return self._proposal_view(proposal)

        return self._once(replay_id, idempotency_key, "reject_pair", [proposal_id, expected_version], action)

    def extend_request(
        self, replay_id: str, request_id: str, now: datetime, extension: timedelta,
        expected_version: int, idempotency_key: str,
    ) -> Row:
        if extension <= timedelta(0):
            raise DispatchError(INVALID_REQUEST, "Thời lượng gia hạn phải dương")

        def action() -> Row:
            self._expire(replay_id, now)
            row = self._request(replay_id, request_id)
            if row["state"] != EXPIRED:
                raise DispatchError(INVALID_STATE, f"chỉ gia hạn request đã hết hạn, đang {row['state']!r}")
            self._check_version(row, expected_version)
            self._touch(row, state=WAITING, deadline=now + extension)
            return self._request_view(row)

        return self._once(replay_id, idempotency_key, "extend_request", [request_id, expected_version], action)

    def start_solo(
        self, replay_id: str, request_id: str, consent_reference: str, now: datetime,
        expected_version: int, idempotency_key: str,
    ) -> Row:
        def action() -> Row:
            self._expire(replay_id, now)
            row = self._request(replay_id, request_id)
            if row["state"] not in (WAITING, EXPIRED):
                raise DispatchError(INVALID_STATE, f"chỉ đi riêng từ waiting hoặc expired, đang {row['state']!r}")
            self._check_version(row, expected_version)
            _text("consent_reference", consent_reference, INVALID_CONSENT)
            if not _valid_duration(row["source_duration_seconds"]) or type(row["dropoff_zone_id"]) is not int:
                raise DispatchError(NOT_DISPATCHABLE, "thiếu thời lượng nguồn hoặc vùng trả nên không lập được lịch trả")
            if row["requested_at"] > now:
                raise DispatchError(NOT_ELIGIBLE, "request chưa tới thời điểm yêu cầu theo đồng hồ")
            row["consent_reference"] = consent_reference
            return self._trip_view(self._create_trip([row], E.TRIP_SOLO, now))

        content = [request_id, consent_reference, expected_version]
        return self._once(replay_id, idempotency_key, "start_solo", content, action)

    def _create_trip(self, rows: Sequence[Row], mode: str, now: datetime) -> Row:
        """Trip, thành viên, một pickup outbox và lịch trả từng người. Gọi khi đang giữ khóa."""
        members = sorted(rows, key=lambda r: (r["requested_at"], r["request_id"]))  # chờ lâu nhất trước
        first, replay_id = members[0], members[0]["replay_id"]
        request_ids = [m["request_id"] for m in members]
        trip_id = stable_id(replay_id, "trip", *sorted(request_ids))
        outbox_id = stable_id(trip_id, "pickup-outbox")
        picked_up_at = now.astimezone(timezone.utc)

        def point(row: Row, leg: str) -> Dict[str, Optional[float]]:
            lat, lon = row[f"{leg}_lat"], row[f"{leg}_lon"]
            valid = _valid_point(lat, lon)  # tọa độ hỏng thì gửi cả hai là null
            return {f"{leg}_lat": lat if valid else None, f"{leg}_lon": lon if valid else None}

        pickup = {
            "schema_version": E.SCHEMA_VERSION, "event_id": stable_id(trip_id, "pickup-event"),
            "replay_id": replay_id, "scope_id": first["scope_id"], "event_type": E.PICKUP_COMPLETED,
            "event_at": picked_up_at.isoformat(), "picked_up_at": picked_up_at.isoformat(),
            "source_kind": E.SOURCE_DISPATCH, "trip_id": trip_id, "request_ids": request_ids, "trip_mode": mode,
            "pickup_zone_id": first["pickup_zone_id"], **point(first, "pickup"), "outbox_id": outbox_id,
        }
        schedule = []
        for member in members:
            rid = member["request_id"]
            scheduled_id = stable_id(trip_id, "dropoff", rid)
            duration = float(member["source_duration_seconds"])
            schedule.append({
                "scheduled_event_id": scheduled_id, "replay_id": replay_id, "trip_id": trip_id, "request_id": rid,
                "trip_started_at": picked_up_at, "source_duration_seconds": duration,
                "due_at": picked_up_at + timedelta(seconds=duration),
                "event": {
                    "event_id": stable_id(trip_id, "dropoff-event", rid), "replay_id": replay_id,
                    "scope_id": member["scope_id"], "trip_id": trip_id, "request_id": rid,
                    "dropoff_zone_id": member["dropoff_zone_id"], **point(member, "dropoff"),
                    "scheduled_event_id": scheduled_id,
                },
                "ack": None, "quarantine_reason": None, "lease_token": None, "lease_until": 0.0,
            })
        trip = {
            "replay_id": replay_id, "trip_id": trip_id, "scope_id": first["scope_id"], "trip_mode": mode,
            "request_ids": tuple(request_ids), "state": DISPATCHED, "version": 1, "outbox_id": outbox_id,
            "picked_up_at": None, "completed_at": None, "dropoffs": dict.fromkeys(request_ids),
        }
        self._trips[(replay_id, trip_id)] = trip
        self._outbox[outbox_id] = {
            "outbox_id": outbox_id, "trip_id": trip_id, "replay_id": replay_id, "event": pickup,
            "picked_up_at": picked_up_at, "ack": None, "lease_token": None, "lease_until": 0.0,
        }
        for item in schedule:
            self._schedule[item["scheduled_event_id"]] = item
        for member in members:
            self._touch(member, state=DISPATCHED, trip_id=trip_id)
        return trip

    # -- Vòng đời từ sự kiện --------------------------------------------------
    def record_pickup(self, replay_id: str, trip_id: str, request_ids: Sequence[str], picked_up_at: datetime) -> str:
        with self._lock:
            trip = self._trips.get((replay_id, trip_id))
            if trip is None:
                return UNKNOWN_TRIP
            if sorted(request_ids) != sorted(trip["request_ids"]):
                return MEMBER_MISMATCH
            if trip["picked_up_at"] is not None:
                return DUPLICATE
            changes: Row = {"picked_up_at": picked_up_at}
            if trip["state"] == DISPATCHED:
                changes["state"] = PICKED_UP
            self._touch(trip, **changes)
            return APPLIED

    def record_dropoff(self, replay_id: str, trip_id: str, request_id: str, completed_at: datetime) -> str:
        with self._lock:
            trip = self._trips.get((replay_id, trip_id))
            if trip is None:
                return UNKNOWN_TRIP
            if request_id not in trip["dropoffs"]:
                return MEMBER_MISMATCH
            if trip["dropoffs"][request_id] is not None:
                return DUPLICATE
            dropoffs = {**trip["dropoffs"], request_id: completed_at}
            changes: Row = {"dropoffs": dropoffs}
            if all(at is not None for at in dropoffs.values()):
                changes.update(state=COMPLETED, completed_at=max(dropoffs.values()))
            self._touch(trip, **changes)
            return APPLIED

    # -- Đọc ------------------------------------------------------------------
    def replay_ids(self) -> List[str]:
        with self._lock:
            return sorted({replay for replay, _ in self._requests})

    def get_request(self, replay_id: str, request_id: str) -> Row:
        with self._lock:
            return self._request_view(self._request(replay_id, request_id))

    def get_proposal(self, replay_id: str, proposal_id: str) -> Row:
        with self._lock:
            return self._proposal_view(self._proposal(replay_id, proposal_id))

    def get_trip(self, replay_id: str, trip_id: str) -> Row:
        with self._lock:
            trip = self._trips.get((replay_id, trip_id))
            if trip is None:
                raise DispatchError(NOT_FOUND, f"Không có trip {trip_id!r} trong phiên {replay_id!r}")
            return self._trip_view(trip)

    def list_requests(self, replay_id: str, state: Optional[str] = None) -> List[Row]:
        with self._lock:
            rows = [
                r for (replay, _), r in self._requests.items()
                if replay == replay_id and (state is None or r["state"] == state)
            ]
            return [self._request_view(r) for r in sorted(rows, key=lambda r: (r["requested_at"], r["request_id"]))]

    def list_proposals(self, replay_id: str, state: Optional[str] = None) -> List[Row]:
        with self._lock:
            return [
                self._proposal_view(p) for (replay, _), p in sorted(self._proposals.items())
                if replay == replay_id and (state is None or p["state"] == state)
            ]

    def list_trips(self, replay_id: str) -> List[Row]:
        with self._lock:
            return [self._trip_view(t) for (replay, _), t in sorted(self._trips.items()) if replay == replay_id]

    def list_outbox(self) -> List[Row]:
        """Bản sao pickup outbox, theo thời điểm đón."""
        with self._lock:
            return copy.deepcopy(sorted(self._outbox.values(), key=lambda r: (r["picked_up_at"], r["outbox_id"])))

    def list_schedule(self) -> List[Row]:
        """Bản sao lịch trả, theo hạn."""
        with self._lock:
            return copy.deepcopy(sorted(self._schedule.values(), key=lambda r: (r["due_at"], r["request_id"])))

    def rejected_pairs(self, replay_id: str) -> List[Tuple[str, str]]:
        with self._lock:
            return sorted((a, b) for replay, a, b in self._rejected if replay == replay_id)

    # -- Publisher và simulator ----------------------------------------------
    def _lease(self, row: Row, lease_seconds: int) -> str:
        row["lease_token"] = uuid.uuid4().hex
        row["lease_until"] = self._wall() + lease_seconds
        return row["lease_token"]

    def _free(self, row: Row) -> bool:
        return row["ack"] is None and (row["lease_token"] is None or self._wall() >= row["lease_until"])

    @staticmethod
    def _check_lease_seconds(value: int) -> None:
        if type(value) is not int or value <= 0:
            raise ValueError(f"lease_seconds phải là số nguyên dương, nhận {value!r}")

    def claim_pickup(self, *, now: datetime, lease_seconds: int) -> Optional[PickupLease]:
        self._check_lease_seconds(lease_seconds)
        with self._lock:
            for row in sorted(self._outbox.values(), key=lambda r: (r["picked_up_at"], r["outbox_id"])):
                if self._free(row) and row["picked_up_at"] <= now:
                    return PickupLease(self._lease(row, lease_seconds), copy.deepcopy(row["event"]))
            return None

    def claim_dropoff(self, *, now: datetime, lease_seconds: int) -> Optional[DropoffLease]:
        self._check_lease_seconds(lease_seconds)
        with self._lock:
            for row in sorted(self._schedule.values(), key=lambda r: (r["due_at"], r["scheduled_event_id"])):
                trip = self._trips[(row["replay_id"], row["trip_id"])]
                acked = self._outbox[trip["outbox_id"]]["ack"] is not None
                if acked and row["quarantine_reason"] is None and self._free(row) and row["due_at"] <= now:
                    return DropoffLease(
                        self._lease(row, lease_seconds), copy.deepcopy(row["event"]), row["trip_started_at"],
                        row["due_at"], row["source_duration_seconds"], True,
                    )
            return None

    def _leased(self, table: Dict[str, Row], key: str, lease_token: str) -> Row:
        row = table.get(key)
        if row is None:
            raise DispatchError(NOT_FOUND, f"Không có việc {key!r}")
        if row["lease_token"] != lease_token:
            raise DispatchError(LEASE_CONFLICT, f"{key!r}: lease đã thuộc lượt claim khác")
        return row

    def _acknowledge(self, table: Dict[str, Row], key: str, lease_token: str, ack: Any) -> None:
        receipt = {name: getattr(ack, name) for name in ("topic", "partition", "offset")}
        with self._lock:
            row = self._leased(table, key, lease_token)
            if row.get("quarantine_reason") is not None:
                raise DispatchError(LEASE_CONFLICT, f"{key!r} đã bị cách ly")
            if row["ack"] is None:  # gọi lại cùng lease thì giữ ack đầu tiên
                row["ack"] = receipt

    def acknowledge_pickup(self, outbox_id: str, lease_token: str, ack: Any) -> None:
        self._acknowledge(self._outbox, outbox_id, lease_token, ack)

    def acknowledge_dropoff(self, scheduled_event_id: str, lease_token: str, ack: Any) -> None:
        self._acknowledge(self._schedule, scheduled_event_id, lease_token, ack)

    def quarantine_dropoff(self, scheduled_event_id: str, lease_token: str, reason: str) -> None:
        with self._lock:
            row = self._leased(self._schedule, scheduled_event_id, lease_token)
            if row["ack"] is not None:
                raise DispatchError(LEASE_CONFLICT, f"{scheduled_event_id!r} đã được ack")
            row["quarantine_reason"] = reason


# ---------------------------------------------------------------------------
# Vòng ghép
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class MatchingConfig:
    """``extension_duration`` bắt buộc cấu hình; chỉ thao tác gia hạn dùng nó."""

    extension_duration: timedelta
    initial_wait: timedelta = timedelta(seconds=180)

    @classmethod
    def from_replay_config(cls, config):
        settings = config["hyperparameters"]
        return cls(extension_duration=timedelta(seconds=settings["extension_duration_seconds"]),
                   initial_wait=timedelta(seconds=settings["initial_wait_seconds"]))

    def __post_init__(self) -> None:
        for name in ("initial_wait", "extension_duration"):
            value = getattr(self, name)
            if not isinstance(value, timedelta) or value <= timedelta(0):
                raise ValueError(f"{name} phải là timedelta dương, nhận {value!r}")


@dataclass
class TickResult:
    expired: List[str] = field(default_factory=list)  # request_id
    proposed: List[str] = field(default_factory=list)  # proposal_id
    dispatched: List[str] = field(default_factory=list)  # trip_id
    conflicts: int = 0  # kho từ chối vì trạng thái vừa đổi


def _commit_if_consented(
    repository: MatchingRepository, proposal: Row, now: datetime, result: TickResult
) -> None:
    replay_id = proposal["replay_id"]
    if not all(repository.get_request(replay_id, r)["has_consent"] for r in proposal["request_ids"]):
        return
    try:
        trip = repository.commit_dispatch(
            replay_id, proposal["proposal_id"], now, proposal["version"], f"system:commit:{proposal['proposal_id']}"
        )
    except DispatchError as error:
        log.info("không chốt được đề xuất %s: %s", proposal["proposal_id"], error)
        result.conflicts += 1
        return
    result.dispatched.append(trip["trip_id"])


def matching_tick(repository: MatchingRepository, clock: Clock, config: MatchingConfig) -> TickResult:
    """Một nhịp ghép trên mọi phiên: hết hạn → chốt đề xuất đủ đồng ý → ghép request đang chờ.

    Gọi lại khi không có gì đổi thì không làm gì. ``config`` hiện chỉ để giữ chung chữ ký với
    :func:`process_matching_batch`.
    """
    now = clock.now()
    result = TickResult()
    for replay_id in repository.replay_ids():
        result.expired.extend(repository.expire_requests(replay_id, now))
        for proposal in repository.list_proposals(replay_id, PENDING):
            _commit_if_consented(repository, proposal, now, result)
        for waiting in repository.list_requests(replay_id, WAITING):  # chờ lâu nhất trước
            request_id = waiting["request_id"]
            candidates = repository.find_candidates(replay_id, request_id, now) if waiting["match_eligible"] else []
            if not candidates:
                continue
            other = candidates[0]
            versions = {
                request_id: repository.get_request(replay_id, request_id)["version"],
                other["request_id"]: other["version"],
            }
            key = "system:reserve:" + ":".join(f"{r}@{v}" for r, v in sorted(versions.items()))
            try:
                proposal = repository.reserve_pair(replay_id, sorted(versions), now, versions, key)
            except DispatchError as error:
                log.info("không giữ được cặp %s: %s", sorted(versions), error)
                result.conflicts += 1
                continue
            result.proposed.append(proposal["proposal_id"])
            _commit_if_consented(repository, proposal, now, result)
    return result


def run_matching_loop(
    repository: MatchingRepository, clock: Clock, config: MatchingConfig, interval_seconds: float,
    stop: threading.Event,
) -> None:
    """Gọi :func:`matching_tick` mỗi ``interval_seconds`` giờ thực tới khi ``stop`` được đặt.

    Nhờ vòng này hạn chờ vẫn tiến khi không có sự kiện mới. Một nhịp lỗi được ghi log và không dừng vòng.
    """
    if not interval_seconds > 0:
        raise ValueError(f"interval_seconds phải dương, nhận {interval_seconds!r}")
    while not stop.is_set():
        try:
            result = matching_tick(repository, clock, config)
            if result.expired or result.proposed or result.dispatched:
                log.info(
                    "nhịp ghép: %d hết hạn, %d đề xuất, %d trip", len(result.expired), len(result.proposed),
                    len(result.dispatched),
                )
        except Exception:
            log.exception("Nhịp ghép lỗi, thử lại ở nhịp sau")
        stop.wait(interval_seconds)


class MatchingLoop:
    """:func:`run_matching_loop` trong một luồng riêng. Dùng ``start``/``stop`` hoặc khối ``with``."""

    def __init__(
        self, repository: MatchingRepository, clock: Clock, config: MatchingConfig, interval_seconds: float = 1.0
    ) -> None:
        self._stop = threading.Event()
        self.thread = threading.Thread(
            target=run_matching_loop, args=(repository, clock, config, interval_seconds, self._stop),
            name="matching-loop", daemon=True,
        )

    def start(self) -> "MatchingLoop":
        self.thread.start()
        return self

    def stop(self, timeout: float = 10.0) -> None:
        """Báo dừng và chờ nhịp đang chạy xong."""
        self._stop.set()
        if self.thread.is_alive():
            self.thread.join(timeout)

    def __enter__(self) -> "MatchingLoop":
        return self.start()

    def __exit__(self, *exc: Any) -> None:
        self.stop()


# ---------------------------------------------------------------------------
# Một micro-batch
# ---------------------------------------------------------------------------
MATCHING_COLUMNS = (
    "event_type", "replay_id", "scope_id", "event_time", "request_id", "trip_id", "request_ids",
    "pickup_zone_id", "pickup_lat", "pickup_lon", "dropoff_zone_id", "dropoff_lat", "dropoff_lon",
    "source_duration_seconds", "match_eligible", "match_ineligible_reason",
)
_EVENT_TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"


@dataclass
class MatchingBatchResult:
    batch_id: int
    received: int = 0
    registered: int = 0  # request mới
    pickups: Dict[str, int] = field(default_factory=dict)  # kết quả record_pickup → số lượng
    dropoffs: Dict[str, int] = field(default_factory=dict)
    tick: TickResult = field(default_factory=TickResult)


def process_matching_batch(
    rows: Sequence[Row], batch_id: int, repository: MatchingRepository, clock: Clock, config: MatchingConfig
) -> MatchingBatchResult:
    """Đăng ký request, ghi pickup và dropoff vào vòng đời, rồi chạy :func:`matching_tick`.

    ``rows`` có các cột :data:`MATCHING_COLUMNS`, ``event_time`` là chuỗi ISO có offset. Chạy lại cùng lô
    không tạo thêm gì: request đã có bị bỏ qua, pickup/dropoff đã ghi trả ``duplicate``.
    """
    result = MatchingBatchResult(batch_id, received=len(rows))
    events = []
    for row in rows:
        if row.get("event_type") not in E.EVENT_TYPES:
            raise ValueError(f"event_type không hợp lệ: {row!r}")
        events.append((datetime.fromisoformat(row["event_time"]), row))
    events.sort(key=lambda item: (item[0], str(item[1].get("request_id")), str(item[1].get("trip_id"))))

    requests = [
        {**{name: row.get(name) for name in REQUEST_FIELDS}, "requested_at": at}
        for at, row in events if row["event_type"] == E.RIDE_REQUESTED
    ]
    result.registered = repository.register_requests(requests, config.initial_wait)
    for at, row in events:
        kind = row["event_type"]
        if kind == E.PICKUP_COMPLETED:
            status = repository.record_pickup(row["replay_id"], row["trip_id"], row["request_ids"] or [], at)
            result.pickups[status] = result.pickups.get(status, 0) + 1
        elif kind == E.DROPOFF_COMPLETED:
            status = repository.record_dropoff(row["replay_id"], row["trip_id"], row["request_id"], at)
            result.dropoffs[status] = result.dropoffs.get(status, 0) + 1
    result.tick = matching_tick(repository, clock, config)
    log.info(
        "matching micro-batch %s: %d sự kiện, %d request mới, pickup %s, dropoff %s, %d đề xuất, %d trip",
        batch_id, result.received, result.registered, result.pickups, result.dropoffs, len(result.tick.proposed),
        len(result.tick.dispatched),
    )
    return result


# ---------------------------------------------------------------------------
# Truy vấn stream
# ---------------------------------------------------------------------------
def build_matching_events(
    raw: DataFrame, replay_id: str, watermark: Optional[str] = R.DEFAULT_WATERMARK, value_col: str = "value"
) -> DataFrame:
    """Ba nhánh đã khử trùng của router, chiếu về :data:`MATCHING_COLUMNS` rồi ``union``."""
    routed = R.route_events(raw, replay_id, watermark=watermark, value_col=value_col)
    types = {
        "request_ids": "array<string>", "pickup_zone_id": "int", "dropoff_zone_id": "int", "pickup_lat": "double",
        "pickup_lon": "double", "dropoff_lat": "double", "dropoff_lon": "double",
        "source_duration_seconds": "double", "match_eligible": "boolean",
    }

    def project(branch: DataFrame, event_type: str) -> DataFrame:
        columns = []
        for name in MATCHING_COLUMNS:
            if name == "event_type":
                value = F.lit(event_type)
            elif name == "event_time":
                value = F.col(E.EVENT_TIME_COLUMN[event_type])
            elif name in branch.columns:
                value = F.col(name)
            else:
                value = F.lit(None).cast(types.get(name, "string"))
            columns.append(value.alias(name))
        return branch.select(*columns)

    return (
        project(routed.requests, E.RIDE_REQUESTED)
        .unionByName(project(routed.pickups, E.PICKUP_COMPLETED))
        .unionByName(project(routed.dropoffs, E.DROPOFF_COMPLETED))
    )


def to_matching_rows(batch_df: DataFrame) -> List[Row]:
    """Gom một micro-batch về driver; ``event_time`` là chuỗi ISO có offset."""
    columns = [
        F.date_format(F.col(c), _EVENT_TIME_FORMAT).alias(c) if c == "event_time" else F.col(c)
        for c in MATCHING_COLUMNS
    ]
    return [r.asDict() for r in batch_df.select(*columns).collect()]


def matching_sink(repository: MatchingRepository, clock: Clock, config: MatchingConfig) -> Sink:
    """Sink cho :func:`start_matching`: mỗi micro-batch qua :func:`process_matching_batch`."""

    def sink(rows: List[Row], batch_id: int) -> None:
        process_matching_batch(rows, batch_id, repository, clock, config)

    return sink


def start_matching(
    events: DataFrame,
    sink: Sink,
    checkpoint_location: str,
    trigger_interval: Optional[str] = "10 seconds",
    available_now: bool = False,
    query_name: Optional[str] = None,
) -> StreamingQuery:
    """Khởi động truy vấn trên kết quả của :func:`build_matching_events`."""

    def _process(batch_df: DataFrame, batch_id: int) -> None:
        sink(to_matching_rows(batch_df), batch_id)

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
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    repository = InMemoryMatchingRepository()
    config = MatchingConfig(extension_duration=timedelta(seconds=120))
    clock = FixedClock(D.utc("08:01"))
    requests = [
        {"replay_id": D.REPLAY, "request_id": rid, "scope_id": D.SCOPE, "requested_at": D.utc("08:00"),
         "pickup_zone_id": 161, "pickup_lat": lat, "pickup_lon": -73.98, "dropoff_zone_id": 230,
         "dropoff_lat": 40.69, "dropoff_lon": -73.95, "source_duration_seconds": 600, "match_eligible": True,
         "match_ineligible_reason": None}
        for rid, lat in (("A", 40.75), ("B", 40.751))  # cách nhau khoảng 111 m
    ]
    repository.register_requests(requests, config.initial_wait)
    [proposal_id] = matching_tick(repository, clock, config).proposed
    print(f"đề xuất {repository.get_proposal(D.REPLAY, proposal_id)['request_ids']}")
    versions = {rid: repository.get_request(D.REPLAY, rid)["version"] for rid in "AB"}

    def consent(rid):
        try:
            repository.submit_consent(D.REPLAY, rid, f"consent-{rid}", clock.now(), versions[rid], f"c-{rid}")
        except DispatchError as error:  # version đổi do người kia: đọc lại rồi gửi
            assert error.code == "version_conflict", error
            version = repository.get_request(D.REPLAY, rid)["version"]
            repository.submit_consent(D.REPLAY, rid, f"consent-{rid}", clock.now(), version, f"c2-{rid}")

    threads = [threading.Thread(target=consent, args=(rid,)) for rid in "AB"]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    matching_tick(repository, clock, config)
    matching_tick(repository, clock, config)  # gọi lặp không tạo thêm
    [trip] = repository.list_trips(D.REPLAY)
    print(f"trip {trip['trip_mode']} {trip['request_ids']}, outbox pickup: {len(repository.list_outbox())}, "
          f"lịch trả: {len(repository.list_schedule())}")
    assert (trip["trip_mode"], trip["request_ids"]) == ("shared", ["A", "B"])
    assert len(repository.list_outbox()) == 1 and len(repository.list_schedule()) == 2
    assert repository.record_pickup(D.REPLAY, trip["trip_id"], ["A", "B"], clock.now()) == "applied"
    assert repository.record_pickup(D.REPLAY, trip["trip_id"], ["A", "B"], clock.now()) == "duplicate"
    alone = {**requests[0], "request_id": "C", "pickup_lat": 40.9, "requested_at": D.utc("08:00")}
    repository.register_requests([alone], config.initial_wait)
    clock.advance(minutes=10)
    expired = matching_tick(repository, clock, config).expired  # không có sự kiện mới nào
    print(f"sau 10 phút không có sự kiện: hết hạn {expired}")
    assert expired == ["C"]
    other = InMemoryMatchingRepository()
    other.register_requests([requests[0], {**requests[1], "pickup_lat": 40.756}], config.initial_wait)  # ~670 m
    assert matching_tick(other, FixedClock(D.utc("08:01")), config).proposed == []
    print("cách nhau hơn 500 m: không đề xuất")

    early = InMemoryMatchingRepository()
    early.register_requests(requests, config.initial_wait)
    for rid in "AB":  # đồng ý trước khi có đề xuất
        version = early.get_request(D.REPLAY, rid)["version"]
        early.submit_consent(D.REPLAY, rid, f"consent-{rid}", D.utc("08:01"), version, f"early-{rid}")
    matching_tick(early, FixedClock(D.utc("08:01")), config)
    print(f"đồng ý trước đề xuất: {len(early.list_trips(D.REPLAY))} trip, không hỏi lại")
    assert len(early.list_trips(D.REPLAY)) == 1
    print("OK")


if __name__ == "__main__":
    _demo()
