# Sơ đồ · API quản trị, đọc dashboard và nhận quyết định người dùng.
# Guide: docs/guide/pipeline/06-service-api.md; docs/guide/contracts.md ("Điều phối, pickup outbox và lịch trả")
#
# TODO (task sau): chưa có xác thực người gọi (T34); người triển khai thật có thể thay lớp HTTP mà giữ hợp
# đồng DispatchService và ReadService (decisions.md G26).
"""API điều phối (nhận quyết định đã có từ phía người dùng) và API đọc cho dashboard.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.service.api``

:class:`DispatchService` và :class:`ReadService` là hợp đồng chính (Python thuần). Mọi quyết định được kho
kiểm lại dưới khóa; dịch vụ không tự phát pickup và không hỏi lại đồng ý.

API đọc
-------
Chỉ GET. Thời gian là ISO 8601 **có offset** (trong URL, ``+`` phải viết ``%2B``). Thiếu, thừa hoặc sai tham
số thì ``invalid_request``. Phản hồi giữ nguyên trạng thái và coverage: ``null`` nghĩa là thiếu dữ liệu, khác
với 0.

=============================================================  =============================================
Đường dẫn                                                      Nguồn
=============================================================  =============================================
``/replays/{replay_id}/zones/{zone_id}/baselines?window_start=``  ``read_baseline_pair``
``/replays/{replay_id}/zones/{zone_id}/trend?as_of=``          ``read_latest_trend``
``/replays/{replay_id}/traffic?as_of=``                        ``serving_view`` của bản ghi phút
``/replays/{replay_id}/daily-pickups?date=``                   ``daily_pickup_averages`` đã công bố mới nhất
``/replays/{replay_id}/alerts?since=``                         cảnh báo đã được ack
``/batch-runs?scope_id=``                                      ``batch_runs`` đã công bố
=============================================================  =============================================

``traffic`` và ``alerts`` cần kho của tiến trình stream; chạy riêng (``run_api.py``) thì ``not_available``.

Đầu vào và đầu ra
-----------------
* Thao tác thay đổi cần ``expected_version`` (version của đối tượng bị thao tác) và ``idempotency_key``
  (không bắt đầu bằng ``system:``). Cùng key, cùng nội dung trả lại **đúng kết quả cũ**; khác nội dung thì
  ``idempotency_conflict``.
* Kết quả: ``status`` và ``version`` của đối tượng chính, kèm ``request``, ``proposal``, ``trip`` hiện có
  (không có thì ``null``). Không trả nội dung ``consent_reference``, chỉ ``has_consent``.
* Lỗi: :class:`~nyc_taxi_pipeline.pipeline.stream.ride_matching.DispatchError` với ``code`` ổn định.

HTTP JSON (:func:`make_server`)
-------------------------------
=====  ============================================  ==================================================
Cách   Đường dẫn (dưới ``/replays/{replay_id}``)     Thân JSON
=====  ============================================  ==================================================
GET    ``/requests/{request_id}``
GET    ``/proposals/{proposal_id}``
GET    ``/trips/{trip_id}``
POST   ``/requests/{request_id}/consent``            consent_reference, expected_version, idempotency_key
POST   ``/requests/{request_id}/extension``          expected_version, idempotency_key
POST   ``/requests/{request_id}/solo``               consent_reference, expected_version, idempotency_key
POST   ``/proposals/{proposal_id}/decision``         decision (accept|reject), expected_version,
                                                     idempotency_key, consent_references (chỉ accept)
=====  ============================================  ==================================================

ID trong đường dẫn được mã hóa phần trăm. POST cần ``Content-Type: application/json``; trường lạ bị từ chối.
Lỗi trả ``{"error": {"code", "message"}}`` với mã HTTP theo :data:`HTTP_STATUS`.

**Không có xác thực:** mặc định chỉ nghe ``127.0.0.1``, không mở ra mạng ngoài.
"""
from __future__ import annotations

import hashlib
import json
from decimal import Decimal
import logging
import time
import threading
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.parse import parse_qs, unquote, urlsplit

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA
from nyc_taxi_pipeline.pipeline.stream import ride_matching as M
from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV
from nyc_taxi_pipeline.pipeline.stream.request_repository import SNAPSHOT_FIELDS, snapshot_column
from nyc_taxi_pipeline.shared.windows import WINDOW_SECONDS

log = logging.getLogger(__name__)

Row = Dict[str, Any]

ACCEPT = "accept"
REJECT = "reject"
DECISIONS = (ACCEPT, REJECT)
SYSTEM_PREFIX = "system:"  # dành cho vòng ghép
MAX_TEXT = 200
MAX_BODY_BYTES = 64 * 1024
NOT_AVAILABLE = "not_available"  # tiến trình này không có nguồn cho endpoint

HTTP_STATUS = {
    M.INVALID_REQUEST: 400,
    M.INVALID_CONSENT: 403,
    M.NOT_FOUND: 404,
    M.INVALID_STATE: 409,
    M.EXPIRED_ERROR: 409,
    M.VERSION_CONFLICT: 409,
    M.MISSING_CONSENT: 409,
    M.IDEMPOTENCY_CONFLICT: 409,
    M.PAIR_REJECTED: 409,
    M.LEASE_CONFLICT: 409,
    M.NOT_ELIGIBLE: 422,
    M.TOO_FAR: 422,
    M.NOT_DISPATCHABLE: 422,
    NOT_AVAILABLE: 404,
}


def _text(name: str, value: Any) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > MAX_TEXT:
        raise M.DispatchError(M.INVALID_REQUEST, f"{name} phải là chuỗi không rỗng, tối đa {MAX_TEXT} ký tự")
    return value


def _version(value: Any) -> int:
    if type(value) is not int:
        raise M.DispatchError(M.INVALID_REQUEST, "expected_version phải là số nguyên")
    return value


def _key(value: Any) -> str:
    if _text("idempotency_key", value).startswith(SYSTEM_PREFIX):
        raise M.DispatchError(M.INVALID_REQUEST, f"idempotency_key không được bắt đầu bằng {SYSTEM_PREFIX!r}")
    return value


class DispatchService:
    """Hợp đồng điều phối. ``clock`` là đồng hồ mô phỏng dùng chung với vòng ghép."""

    def __init__(self, repository: M.MatchingRepository, clock: M.Clock, config: M.MatchingConfig) -> None:
        self.repository = repository
        self.clock = clock
        self.config = config

    @staticmethod
    def _response(primary: Row, request: Optional[Row] = None, proposal: Optional[Row] = None,
                  trip: Optional[Row] = None) -> Row:
        return {
            "status": primary["state"], "version": primary["version"],
            "request": request, "proposal": proposal, "trip": trip,
        }

    # -- Đọc ------------------------------------------------------------------
    def _read(self, replay_id: str) -> None:
        """Áp dụng hết hạn trước khi đọc, nên trạng thái đúng cả khi vòng ghép chưa chạy."""
        self.repository.expire_requests(_text("replay_id", replay_id), self.clock.now())

    def get_request(self, replay_id: str, request_id: str) -> Row:
        self._read(replay_id)
        request = self.repository.get_request(replay_id, _text("request_id", request_id))
        proposal = request["proposal_id"] and self.repository.get_proposal(replay_id, request["proposal_id"])
        trip = request["trip_id"] and self.repository.get_trip(replay_id, request["trip_id"])
        return self._response(request, request, proposal, trip)

    def get_proposal(self, replay_id: str, proposal_id: str) -> Row:
        self._read(replay_id)
        proposal = self.repository.get_proposal(replay_id, _text("proposal_id", proposal_id))
        trip = proposal["trip_id"] and self.repository.get_trip(replay_id, proposal["trip_id"])
        return self._response(proposal, proposal=proposal, trip=trip)

    def get_trip(self, replay_id: str, trip_id: str) -> Row:
        self._read(replay_id)
        trip = self.repository.get_trip(replay_id, _text("trip_id", trip_id))
        return self._response(trip, trip=trip)

    # -- Quyết định -----------------------------------------------------------
    # Kết quả chỉ dựng từ giá trị kho trả cho chính lời gọi đó, hoặc từ đối tượng đã ở trạng thái cuối,
    # nên gọi lại cùng idempotency_key ra đúng kết quả cũ.
    def reserve_candidate(self, replay_id, request_id, partner_id, versions, idempotency_key):
        pair = sorted((_text("request_id", request_id), _text("partner_id", partner_id)))
        if pair[0] == pair[1] or not isinstance(versions, dict) or set(versions) != set(pair):
            raise M.DispatchError(M.INVALID_REQUEST, "Two distinct request IDs and their versions are required")
        if getattr(self.repository, "target", False):
            return self.repository.reserve_candidate(replay_id,pair,self.clock.now(),
                {request:_version(versions[request]) for request in pair},_key(idempotency_key))
        proposal = self.repository.reserve_pair(replay_id, pair, self.clock.now(),
            {request: _version(versions[request]) for request in pair}, _key(idempotency_key))
        if all(self.repository.get_request(replay_id, request)["has_consent"] for request in pair):
            return self.decide_proposal(replay_id, proposal["proposal_id"], "accept", proposal["version"],
                                        "q2:commit:" + proposal["proposal_id"])
        return self._response(proposal, proposal=proposal)

    def submit_consent(
        self, replay_id: str, request_id: str, consent_reference: str, expected_version: int, idempotency_key: str,
    ) -> Row:
        result = self.repository.submit_consent(
            _text("replay_id", replay_id), _text("request_id", request_id),
            _text("consent_reference", consent_reference), self.clock.now(), _version(expected_version),
            _key(idempotency_key),
        )
        return self._response(result["request"], result["request"], result["proposal"], result["trip"])

    def decide_proposal(
        self, replay_id: str, proposal_id: str, decision: str, expected_version: int, idempotency_key: str,
        consent_references: Optional[Mapping[str, str]] = None,
    ) -> Row:
        """``accept``: chốt khi đủ đồng ý của cả hai (gửi kèm hoặc đã gửi trước). ``reject``: từ chối cặp,
        không nhận ``consent_references``."""
        _text("replay_id", replay_id), _text("proposal_id", proposal_id)
        _version(expected_version), _key(idempotency_key)
        if decision not in DECISIONS:
            raise M.DispatchError(M.INVALID_REQUEST, f"decision phải là một trong {list(DECISIONS)}")
        if decision == REJECT:
            if consent_references:
                raise M.DispatchError(M.INVALID_REQUEST, "từ chối không nhận consent_references")
            proposal = self.repository.reject_pair(
                replay_id, proposal_id, self.clock.now(), expected_version, idempotency_key
            )
            return self._response(proposal, proposal=proposal)
        if consent_references is not None:
            if not isinstance(consent_references, Mapping):
                raise M.DispatchError(M.INVALID_REQUEST, "consent_references phải là đối tượng {request_id: đồng ý}")
            for request_id, reference in consent_references.items():
                _text("request_id", request_id), _text(f"consent_references[{request_id}]", reference)
        args = (replay_id, proposal_id, self.clock.now(), expected_version, idempotency_key)
        if getattr(self.repository, "target", False):
            result = self.repository.commit_dispatch(*args, consent_references=consent_references, with_proposal=True)
            return self._response(result["proposal"], proposal=result["proposal"], trip=result["trip"])
        trip = self.repository.commit_dispatch(*args, consent_references=consent_references)
        proposal = self.repository.get_proposal(replay_id, proposal_id)  # đã dispatched: không đổi nữa
        return self._response(proposal, proposal=proposal, trip=trip)

    def extend_request(self, replay_id: str, request_id: str, expected_version: int, idempotency_key: str) -> Row:
        request = self.repository.extend_request(
            _text("replay_id", replay_id), _text("request_id", request_id), self.clock.now(),
            self.config.extension_duration, _version(expected_version), _key(idempotency_key),
        )
        return self._response(request, request)

    def start_solo(
        self, replay_id: str, request_id: str, consent_reference: str, expected_version: int, idempotency_key: str,
    ) -> Row:
        trip = self.repository.start_solo(
            _text("replay_id", replay_id), _text("request_id", request_id),
            _text("consent_reference", consent_reference), self.clock.now(), _version(expected_version),
            _key(idempotency_key),
        )
        request = self.repository.get_request(replay_id, request_id)  # đã dispatched: không đổi nữa
        return self._response(request, request, trip=trip)


# ---------------------------------------------------------------------------
# Đọc cho dashboard
# ---------------------------------------------------------------------------
def _invalid(message: str) -> M.DispatchError:
    return M.DispatchError(M.INVALID_REQUEST, message)


def _instant(name: str, value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise _invalid(f"{name} phải là ISO 8601 có offset (trong URL viết '+' là %2B), nhận {value!r}")
    if parsed.utcoffset() is None:
        raise _invalid(f"{name} thiếu offset: {value!r}")
    return parsed


def _serving_minute(instant: datetime) -> datetime:
    return instant.replace(second=0, microsecond=0)


def _zone(value: str) -> int:
    if not (value.isascii() and value.isdigit() and 0 < int(value) <= 2147483647):
        raise _invalid(f"zone_id phải là số nguyên dương, nhận {value!r}")
    return int(value)


class ReadService:
    """Hợp đồng đọc.

    ``repository`` là kho stream (đã nạp bản công bố của batch). ``replay_id`` đặt thì chỉ phục vụ phiên đó.
    Scope của phiên lấy theo thứ tự: ``scope_id`` cấu hình → scope mà writer stream đã thấy → scope duy nhất
    trong các bản đã công bố. ``live = False`` khi tiến trình không chạy stream. ``refresh`` nạp bản công bố
    mới trước khi đọc dữ liệu batch.
    """

    def __init__(
        self, repository: Any, replay_id: Optional[str] = None, scope_id: Optional[str] = None,
        baseline_scope_id: Optional[str] = None, zones: Sequence[int] = (),
        refresh: Optional[Callable[[], Any]] = None, live: bool = True,
    ) -> None:
        self.repository = repository
        self.replay_id = replay_id
        self.scope_id = scope_id
        self.baseline_scope_id = baseline_scope_id
        self.zones = tuple(zones)
        self.refresh = refresh
        self.live = live

    def _replay(self, replay_id: str) -> str:
        _text("replay_id", replay_id)
        if self.replay_id is not None and replay_id != self.replay_id:
            raise M.DispatchError(M.NOT_FOUND, f"API này chỉ phục vụ phiên {self.replay_id!r}")
        return replay_id

    def _scope(self, replay_id: str) -> str:
        self._replay(replay_id)
        if self.scope_id:
            return self.scope_id
        for scopes in (self.repository.replay_scopes(replay_id), self.repository.published_scopes()):
            if len(scopes) == 1:
                return scopes[0]
            if scopes:
                break
        raise M.DispatchError(M.NOT_FOUND, f"Chưa xác định được scope của phiên {replay_id!r}; đặt --scope-id")

    def _fresh(self) -> None:
        if self.refresh is not None:
            self.refresh()

    def _stream(self, method: str) -> Callable[..., Any]:
        found = getattr(self.repository, method, None) if self.live else None
        if found is None:
            raise M.DispatchError(NOT_AVAILABLE, "tiến trình này không có dữ liệu stream cho endpoint")
        return found

    def get_baselines(self, replay_id: str, zone_id: str, window_start: str) -> Row:
        zone, at = _zone(zone_id), _instant("window_start", window_start)
        if at.timestamp() % WINDOW_SECONDS:
            raise _invalid("window_start phải đúng mốc 15 phút")
        self._fresh()
        scope = self.baseline_scope_id or self._scope(replay_id)
        self._replay(replay_id)
        local = DA.new_york_time(at)  # kho chọn slot và ngày theo giờ New York
        pair = self.repository.read_baseline_pair(scope, [(zone, local)]).get((zone, local), {})
        baselines = {}
        for kind in HB.BASELINE_TYPES:
            values = {f: pair.get(snapshot_column(kind, f)) for f in SNAPSHOT_FIELDS}
            baselines[kind] = values if values["batch_version"] is not None else None
        return {
            "replay_id": replay_id, "scope_id": scope, "zone_id": zone, "window_start": local.isoformat(),
            "baselines": baselines,
        }

    def get_trend(self, replay_id: str, zone_id: str, as_of: str) -> Row:
        zone, at = _zone(zone_id), _instant("as_of", as_of)
        self._fresh()
        scope = self._scope(replay_id)
        trend = self.repository.read_latest_trend(scope, zone, at)
        payload = dict(DA.TREND_UNAVAILABLE) if trend is None else {"status": "available", **trend}
        return {"replay_id": replay_id, "scope_id": scope, "zone_id": zone, "as_of": as_of, "trend": payload}

    def get_traffic(self, replay_id: str, as_of: str) -> Row:
        self._replay(replay_id)
        at = _serving_minute(_instant("as_of", as_of))
        read = self._stream("read_minute_counts")
        try:
            bounded = getattr(self.repository,"read_traffic_minutes",None)
            minutes = bounded(replay_id, at) if bounded else read(replay_id)
            view = TV.serving_view(minutes, at, zones=self.zones or None)
        except ValueError as error:
            raise _invalid(str(error))
        zones = [{k: v for k, v in row.items() if k not in ("as_of", "window_start")} for row in view]
        start = view[0]["window_start"] if view else None
        return {"replay_id": replay_id, "as_of": at, "window_start": start, "zones": zones}

    def get_daily_pickups(self, replay_id: str, date_text: str) -> Row:
        try:
            day = date.fromisoformat(date_text)
        except ValueError:
            raise _invalid(f"date phải dạng YYYY-MM-DD, nhận {date_text!r}")
        self._fresh()
        scope = self._scope(replay_id)
        found = self.repository.latest_daily_pickups(scope, day)
        base = {"replay_id": replay_id, "scope_id": scope, "business_date": day}
        if found is None:
            return {**base, "status": "unavailable", "batch_version": None, "rows": []}
        run, rows = found
        refreshed = run.get("daily_refreshed_at")
        return {
            **base, "status": "available", "batch_version": run["batch_version"], "cutoff": run["cutoff"],
            "b3_status": "succeeded" if refreshed else run["b3_status"],
            "refreshed_at": refreshed, "refresh_pending": bool(refreshed and run["daily_requested_at"] > refreshed),
            "snapshot_coverage": run["coverage"], "rows": rows,
        }

    def get_alerts(self, replay_id: str, since: str) -> Row:
        self._replay(replay_id)
        at = _instant("since", since)
        return {"replay_id": replay_id, "since": at, "alerts": self._stream("read_alerts")(replay_id, at)}

    def get_batch_runs(self, scope_id: str) -> Row:
        _text("scope_id", scope_id)
        self._fresh()
        return {"scope_id": scope_id, "batch_runs": self.repository.published_batch_runs(scope_id)}

    def get_reconciliation(self, replay_id: str, window_start: str) -> Row:
        at = _instant("window_start", window_start)
        if at.timestamp() % WINDOW_SECONDS:
            raise _invalid("window_start phải đúng mốc 15 phút")
        read = self._stream("read_reconciliation")
        result = read(self._scope(replay_id), at)
        if result.get("outside_replay"):
            raise M.DispatchError(M.NOT_FOUND, "Cửa sổ nằm ngoài phạm vi replay")
        return {"replay_id": replay_id, **result}


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
# (tập con, hành động) → (tên hàm của DispatchService, trường bắt buộc, trường tùy chọn)
_GET = {"requests": "get_request", "proposals": "get_proposal", "trips": "get_trip"}
_POST: Dict[Tuple[str, str], Tuple[str, Tuple[str, ...], Tuple[str, ...]]] = {
    ("requests", "consent"): ("submit_consent", ("consent_reference", "expected_version", "idempotency_key"), ()),
    ("requests", "extension"): ("extend_request", ("expected_version", "idempotency_key"), ()),
    ("requests", "reserve"): ("reserve_candidate", ("partner_id", "versions", "idempotency_key"), ()),
    ("requests", "solo"): ("start_solo", ("consent_reference", "expected_version", "idempotency_key"), ()),
    ("proposals", "decision"): (
        "decide_proposal", ("decision", "expected_version", "idempotency_key"), ("consent_references",)
    ),
}


class _HttpError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


# (đoạn cuối đường dẫn) → (hàm của ReadService, tham số truy vấn, đối số của hàm theo tham số đó)
_ZONE_READS = {"baselines": ("get_baselines", "window_start"), "trend": ("get_trend", "as_of")}
_REPLAY_READS = {
    "traffic": ("get_traffic", "as_of"), "daily-pickups": ("get_daily_pickups", "date"),
    "alerts": ("get_alerts", "since"),
    "reconciliation": ("get_reconciliation", "window_start"),
}


def _read_route(parts: List[str]) -> Optional[Tuple[str, Tuple[str, ...], str]]:
    """(tên hàm, đối số từ đường dẫn, tham số truy vấn) nếu đường dẫn là một endpoint đọc."""
    if parts == ["batch-runs"]:
        return "get_batch_runs", (), "scope_id"
    if len(parts) == 3 and parts[0] == "replays" and parts[1] and parts[2] in _REPLAY_READS:
        name, parameter = _REPLAY_READS[parts[2]]
        return name, (unquote(parts[1]),), parameter
    if len(parts) == 5 and parts[0] == "replays" and parts[2] == "zones" and all(parts) and parts[4] in _ZONE_READS:
        name, parameter = _ZONE_READS[parts[4]]
        return name, (unquote(parts[1]), unquote(parts[3])), parameter
    return None


_DASHBOARD_DIR = Path(__file__).resolve().parent / "dashboard"
_DASHBOARD_ASSETS = {
    "/": ("index.html", "text/html; charset=utf-8"),
    "/dashboard": ("index.html", "text/html; charset=utf-8"),
    "/dashboard/": ("index.html", "text/html; charset=utf-8"),
    "/dashboard/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/dashboard/app.js": ("app.js", "application/javascript; charset=utf-8"),
    "/styles.css": ("styles.css", "text/css; charset=utf-8"),
    "/app.js": ("app.js", "application/javascript; charset=utf-8"),
}


def _latest_run_summary(replay_id: Optional[str] = None) -> Optional[Row]:
    """Read summary.json from output/runs. If replay_id is given, only match that exact replay."""
    runs_dir = Path(__file__).resolve().parents[4] / "output" / "runs"
    if not runs_dir.is_dir():
        return None
    if replay_id:
        candidate = runs_dir / replay_id / "summary.json"
        if candidate.is_file():
            try:
                return json.loads(candidate.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                return None
        return None
    summaries = sorted(runs_dir.glob("*/summary.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    for path in summaries[:3]:
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
    return None


def _floor_window(instant: datetime) -> datetime:
    utc = instant.astimezone(timezone.utc)
    epoch = int(utc.timestamp())
    return datetime.fromtimestamp(epoch - (epoch % WINDOW_SECONDS), tz=timezone.utc)


def _as_datetime(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.utcoffset() is not None else value.replace(tzinfo=timezone.utc)
    try:
        return _instant("timestamp", str(value))
    except M.DispatchError:
        return None


_ZONE_META_LOCK = threading.Lock()
_ZONE_META_CACHE: Dict[str, Tuple[float, Dict[int, Row]]] = {}
_ZONE_META_EMPTY_TTL_SECONDS = 30.0
_OVERVIEW_ALERTS_LIMIT = 500
_SINGLEFLIGHT_INIT_LOCK = threading.Lock()


class _OverviewSingleflight:
    """Coalesce concurrent identical /api/dashboard/overview computations."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._inflight: Dict[Tuple[Optional[str], Optional[str], Optional[str]], Dict[str, Any]] = {}

    def run(self, key: Tuple[Optional[str], Optional[str], Optional[str]], fn: Callable[[], Row]) -> Row:
        with self._lock:
            entry = self._inflight.get(key)
            if entry is None:
                entry = {"event": threading.Event(), "result": None, "error": None}
                self._inflight[key] = entry
                owner = True
            else:
                owner = False
        if not owner:
            entry["event"].wait()
            if entry["error"] is not None:
                raise entry["error"]
            return entry["result"]
        try:
            result = fn()
            entry["result"] = result
            return result
        except BaseException as exc:
            entry["error"] = exc
            raise
        finally:
            with self._lock:
                if self._inflight.get(key) is entry:
                    self._inflight.pop(key, None)
            entry["event"].set()


def _get_overview_singleflight(server: Any) -> _OverviewSingleflight:
    sf = getattr(server, "_overview_singleflight", None)
    if sf is None:
        with _SINGLEFLIGHT_INIT_LOCK:
            sf = getattr(server, "_overview_singleflight", None)
            if sf is None:
                sf = _OverviewSingleflight()
                server._overview_singleflight = sf
    return sf


def _etag_matches(header_value: Optional[str], etag: str) -> bool:
    if not header_value or not etag:
        return False
    target = etag.strip()
    if target.startswith("W/"):
        target = target[2:].strip()
    for candidate in header_value.split(","):
        token = candidate.strip()
        if token == "*":
            return True
        if token.startswith("W/"):
            token = token[2:].strip()
        if token == target:
            return True
    return False


def _zone_metadata(reads: ReadService, zone_ids: Sequence[int]) -> Dict[int, Row]:
    if not zone_ids:
        return {}
    store = getattr(reads.repository, "store", None)
    dsn = getattr(store, "dsn", None)
    if not dsn:
        return {}
    wanted = {int(z) for z in zone_ids}
    with _ZONE_META_LOCK:
        entry = _ZONE_META_CACHE.get(dsn)
        if entry is not None:
            loaded_at, cached = entry
            if cached or (time.monotonic() - loaded_at) < _ZONE_META_EMPTY_TTL_SECONDS:
                return {z: cached[z] for z in wanted if z in cached}
    try:
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import rows as query_rows

        with transaction(dsn) as conn:
            found = query_rows(
                conn,
                """
                SELECT zone_id,
                       COALESCE(NULLIF(btrim(zone_name), ''), zone_id::TEXT) AS zone_name,
                       COALESCE(NULLIF(btrim(borough), ''), 'Unknown') AS borough
                FROM taxi_zones
                """,
            )
        all_zones = {int(r["zone_id"]): {"zone_name": r["zone_name"], "borough": r["borough"]} for r in found}
        with _ZONE_META_LOCK:
            _ZONE_META_CACHE[dsn] = (time.monotonic(), all_zones)
        return {z: all_zones[z] for z in wanted if z in all_zones}
    except Exception:
        return {}


def _oltp_snapshot(server: Any, replay_id: Optional[str]) -> Optional[Row]:
    """Best-effort read-only OLTP 3A status breakdown for the active replay."""
    if not replay_id:
        return None
    dispatch_repo = getattr(server, "dispatch_repository", None)
    store = getattr(dispatch_repo, "store", None)
    dsn = getattr(store, "dsn", None)
    if not dsn:
        return None
    try:
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import rows as query_rows

        with transaction(dsn) as conn:
            req_rows = query_rows(
                conn,
                """
                SELECT status, count(*)::int AS total, coalesce(sum(extension_count), 0)::int AS extensions
                FROM ride_requests WHERE replay_id = %s GROUP BY status ORDER BY status
                """,
                (replay_id,),
            )
            trip_rows = query_rows(
                conn,
                """
                SELECT trip_mode, status, count(*)::int AS total
                FROM trips WHERE replay_id = %s GROUP BY trip_mode, status ORDER BY trip_mode, status
                """,
                (replay_id,),
            )
            prop_rows = query_rows(
                conn,
                """
                SELECT status, count(*)::int AS total
                FROM match_proposals WHERE replay_id = %s GROUP BY status ORDER BY status
                """,
                (replay_id,),
            )
            backlog_state = query_rows(
                conn,
                "SELECT count(*)::int AS total FROM dispatch_state_outbox WHERE scope_id = %s",
                (store.scope_id,),
            )[0]["total"]
            backlog_pickups = query_rows(
                conn,
                "SELECT count(*)::int AS total FROM pickup_outbox WHERE replay_id = %s AND status <> 'acked'",
                (replay_id,),
            )[0]["total"]
        return {
            "requests": req_rows,
            "trips": trip_rows,
            "proposals": prop_rows,
            "backlog": {"state_outbox": backlog_state, "pickups": backlog_pickups},
        }
    except Exception:
        return None


def _dashboard_overview(server: Any, reads: Optional[ReadService], query: Mapping[str, List[str]]) -> Row:
    sim = getattr(server, "simulation", None)
    simulation = sim.status() if sim else None

    if reads is None:
        return {
            "architecture": "v2-parallel",
            "mode": "offline",
            "simulation": simulation,
            "latest_summary": _latest_run_summary(),
            "live": None,
        }

    try:
        reads._fresh()
    except Exception:
        log.debug("Dashboard refresh skipped", exc_info=True)

    replay_id = (query.get("replay_id") or [None])[0] or reads.replay_id or (simulation or {}).get("replay_id")
    scope_id = reads.scope_id
    if not scope_id and replay_id:
        try:
            scope_id = reads._scope(replay_id)
        except M.DispatchError:
            scope_id = None
    if not scope_id:
        try:
            scopes = reads.repository.published_scopes()
            if len(scopes) == 1:
                scope_id = scopes[0]
        except Exception:
            scope_id = None

    batch_runs: List[Row] = []
    if scope_id:
        try:
            batch_runs = list(reads.get_batch_runs(scope_id).get("batch_runs") or [])
        except Exception:
            batch_runs = []

    raw_minutes: List[Row] = []
    raw_minutes_loaded = False
    as_of = _as_datetime((query.get("as_of") or [None])[0])
    if as_of is None and simulation:
        as_of = _as_datetime(simulation.get("now") or simulation.get("simulation_at"))

    if reads.live and replay_id:
        try:
            if as_of is not None and hasattr(reads.repository, "read_traffic_minutes"):
                raw_minutes = list(reads.repository.read_traffic_minutes(replay_id, _serving_minute(as_of)))
                raw_minutes_loaded = True
            elif hasattr(reads.repository, "read_minute_counts"):
                raw_minutes = list(reads.repository.read_minute_counts(replay_id))
                raw_minutes_loaded = True
        except Exception:
            raw_minutes = []

    if as_of is None:
        latest_cutoffs = [dt for r in batch_runs if (dt := _as_datetime(r.get("cutoff"))) is not None]
        latest_mins = [dt + timedelta(minutes=1) for r in raw_minutes if (dt := _as_datetime(r.get("minute_start"))) is not None]
        candidates = latest_cutoffs + latest_mins
        as_of = max(candidates) if candidates else datetime.now(timezone.utc)

    # Filter minutes to rolling [as_of - 60m, as_of] for time-series charts
    window_floor = as_of - timedelta(minutes=60)
    minutes_by_ts: Dict[datetime, Row] = {}
    for row in raw_minutes:
        m_start = _as_datetime(row.get("minute_start"))
        if m_start is None or m_start < window_floor or m_start > as_of:
            continue
        bucket = minutes_by_ts.setdefault(
            m_start,
            {
                "minute_start": m_start,
                "request_count": 0,
                "pickup_trip_count": 0,
                "dropoff_request_count": 0,
                "completed_trip_count": 0,
                "shared_trip_count": 0,
                "is_final": True,
            },
        )
        for metric in TV.MINUTE_COUNTS:
            bucket[metric] += int(row.get(metric) or 0)
        if not row.get("is_final", False):
            bucket["is_final"] = False
    minutes_series = [minutes_by_ts[ts] for ts in sorted(minutes_by_ts)]

    # Build available 15-minute windows (published batch cutoffs + active window)
    window_map: Dict[datetime, Row] = {}
    for run in batch_runs:
        cutoff = _as_datetime(run.get("cutoff"))
        if cutoff is None:
            continue
        ws = cutoff - timedelta(seconds=WINDOW_SECONDS)
        published_at = _as_datetime(run.get("published_at"))
        created_at = _as_datetime(run.get("created_at"))
        seconds = round((published_at - created_at).total_seconds(), 2) if (published_at and created_at) else None
        window_map[ws] = {
            "window_start": ws,
            "window_end": cutoff,
            "batch_version": run.get("batch_version"),
            "publication_status": run.get("publication_status"),
            "b1_status": run.get("b1_status"),
            "b2_status": run.get("b2_status"),
            "b3_status": run.get("b3_status"),
            "coverage": run.get("coverage"),
            "seconds": seconds,
            "global_counts": run.get("global_counts"),
        }
    active_ws = _floor_window(as_of)
    has_active_minute = any(
        (m := _as_datetime(r.get("minute_start"))) is not None and m >= active_ws
        for r in raw_minutes
    )
    if active_ws not in window_map and (not window_map or as_of > active_ws or has_active_minute):
        window_map[active_ws] = {
            "window_start": active_ws,
            "window_end": active_ws + timedelta(seconds=WINDOW_SECONDS),
            "batch_version": None,
            "publication_status": "open",
            "b1_status": None,
            "b2_status": None,
            "b3_status": None,
            "coverage": None,
            "seconds": None,
            "global_counts": None,
        }
    windows = [window_map[ws] for ws in sorted(window_map)]

    selected_ws = _as_datetime((query.get("window_start") or [None])[0])
    if selected_ws is not None:
        selected_ws = _floor_window(selected_ws)
    elif batch_runs:
        published_ws = [
            _as_datetime(r.get("cutoff")) - timedelta(seconds=WINDOW_SECONDS)
            for r in batch_runs
            if _as_datetime(r.get("cutoff")) is not None
        ]
        selected_ws = max(published_ws) if published_ws else active_ws
    else:
        selected_ws = active_ws

    # Serving View 60m (reused from raw_minutes to avoid duplicate DB queries)
    traffic = None
    if reads.live and replay_id and raw_minutes_loaded:
        try:
            reads._replay(replay_id)
            at = _serving_minute(as_of)
            view = TV.serving_view(raw_minutes, at, zones=reads.zones or None)
            zones = [{k: v for k, v in row.items() if k not in ("as_of", "window_start")} for row in view]
            start = view[0]["window_start"] if view else None
            traffic = {"replay_id": replay_id, "as_of": at, "window_start": start, "zones": zones}
        except Exception:
            traffic = None

    # Reconciliation for selected 15m window
    reconciliation = None
    reconciliation_error = None
    if reads.live and replay_id and selected_ws is not None:
        try:
            reconciliation = reads.get_reconciliation(replay_id, selected_ws.isoformat())
        except Exception:
            reconciliation_error = "Unable to load reconciliation for this window."

    # Fill provisional counts without dropping snapshot readiness metadata.
    if (not reconciliation or (
        not reconciliation.get("rows") and reconciliation.get("snapshot", {}).get("status") != "committed"
    )) and raw_minutes and selected_ws is not None:
        selected_we = selected_ws + timedelta(seconds=WINDOW_SECONDS)
        by_zone: Dict[int, Row] = {}
        for row in raw_minutes:
            m_start = _as_datetime(row.get("minute_start"))
            if m_start is None or m_start < selected_ws or m_start >= selected_we:
                continue
            zid = int(row["zone_id"])
            acc = by_zone.setdefault(
                zid,
                {
                    "zone_id": zid,
                    "zone_name": str(zid),
                    "borough": "Unknown",
                    "window_start": selected_ws,
                    "window_end": selected_we,
                    "batch_request_count": None,
                    "batch_pickup_trip_count": None,
                    "batch_dropoff_request_count": None,
                    "batch_completed_trip_count": None,
                    "batch_shared_trip_count": None,
                    "stream_request_count": 0,
                    "stream_pickup_trip_count": 0,
                    "stream_dropoff_request_count": 0,
                    "stream_completed_trip_count": 0,
                    "stream_shared_trip_count": 0,
                    "delta_request_count": None,
                    "delta_pickup_trip_count": None,
                    "delta_dropoff_request_count": None,
                    "delta_completed_trip_count": None,
                    "delta_shared_trip_count": None,
                    "reconciliation_status": "pending",
                    "reconciliation_reason": "window_open_or_awaiting_batch",
                },
            )
            for metric in TV.MINUTE_COUNTS:
                acc["stream_" + metric] += int(row.get(metric) or 0)
        if by_zone:
            zmeta = _zone_metadata(reads, list(by_zone))
            for zid, acc in by_zone.items():
                if zid in zmeta:
                    acc["zone_name"] = zmeta[zid]["zone_name"]
                    acc["borough"] = zmeta[zid]["borough"]
            global_totals = {
                "batch_request_count": None,
                "stream_request_count": sum(r["stream_request_count"] for r in by_zone.values()),
                "delta_request_count": None,
                "batch_pickup_trip_count": None,
                "stream_pickup_trip_count": sum(r["stream_pickup_trip_count"] for r in by_zone.values()),
                "delta_pickup_trip_count": None,
                "batch_dropoff_request_count": None,
                "stream_dropoff_request_count": sum(r["stream_dropoff_request_count"] for r in by_zone.values()),
                "delta_dropoff_request_count": None,
                "batch_completed_trip_count": None,
                "stream_completed_trip_count": None,
                "delta_completed_trip_count": None,
                "batch_shared_trip_count": None,
                "stream_shared_trip_count": None,
                "delta_shared_trip_count": None,
                "reconciliation_status": "pending",
                "reconciliation_reason": "awaiting_global_evidence",
            }
            reconciliation = {
                **(reconciliation or {}),
                "replay_id": replay_id,
                "scope_id": scope_id,
                "window_start": selected_ws,
                "batch_version": None,
                "global": global_totals,
                "reconciliation_status": "pending",
                "rows": [by_zone[z] for z in sorted(by_zone)],
            }

    # Enrich traffic zones with zone names/boroughs if available
    all_zone_ids = set()
    if traffic and traffic.get("zones"):
        all_zone_ids.update(int(z["zone_id"]) for z in traffic["zones"] if z.get("zone_id") is not None)
    if reconciliation and reconciliation.get("rows"):
        all_zone_ids.update(int(r["zone_id"]) for r in reconciliation["rows"] if r.get("zone_id") is not None)
    zmeta_all = _zone_metadata(reads, list(all_zone_ids))
    if traffic and traffic.get("zones"):
        for z in traffic["zones"]:
            zid = int(z["zone_id"])
            if zid in zmeta_all:
                z.setdefault("zone_name", zmeta_all[zid]["zone_name"])
                z.setdefault("borough", zmeta_all[zid]["borough"])

    # Enrich baselines for observed zones at selected_ws
    baselines_by_zone: Dict[str, Any] = {}
    if all_zone_ids and selected_ws is not None and scope_id and hasattr(reads.repository, "read_baseline_pair"):
        try:
            b_scope = reads.baseline_scope_id or scope_id
            local_ws = DA.new_york_time(selected_ws)
            keys = [(zid, local_ws) for zid in sorted(all_zone_ids)]
            pairs = reads.repository.read_baseline_pair(b_scope, keys) or {}
            for zid in sorted(all_zone_ids):
                pair = pairs.get((zid, local_ws), {})
                if pair:
                    baselines_by_zone[str(zid)] = {
                        "all_days": pair.get("all_days_baseline_value"),
                        "same_weekday": pair.get("same_weekday_baseline_value"),
                        "all_days_reference_windows": pair.get("all_days_reference_windows"),
                    }
        except Exception:
            baselines_by_zone = {}

    # Alerts (last 24h up to as_of, capped to most recent rows)
    alerts: List[Row] = []
    if reads.live and replay_id:
        try:
            since = as_of - timedelta(hours=24)
            alerts = list(reads.get_alerts(replay_id, since.isoformat()).get("alerts") or [])
            if len(alerts) > _OVERVIEW_ALERTS_LIMIT:
                alerts = alerts[-_OVERVIEW_ALERTS_LIMIT:]
        except Exception:
            alerts = []

    # Daily pickups (B3) for current NY business date
    daily_pickups = None
    if replay_id and scope_id:
        try:
            business_day = DA.new_york_time(as_of).date().isoformat()
            daily_pickups = reads.get_daily_pickups(replay_id, business_day)
        except Exception:
            daily_pickups = None

    oltp = _oltp_snapshot(server, replay_id)

    return {
        "architecture": "v2-parallel",
        "mode": "live" if reads.live else "batch-only",
        "simulation": simulation,
        "latest_summary": _latest_run_summary(replay_id=replay_id),
        "live": {
            "replay_id": replay_id,
            "scope_id": scope_id,
            "as_of": as_of,
            "selected_window_start": selected_ws,
            "windows": windows,
            "minutes_60m": minutes_series,
            "traffic": traffic,
            "reconciliation": reconciliation,
            "reconciliation_error": reconciliation_error,
            "baselines": baselines_by_zone,
            "alerts": alerts,
            "daily_pickups": daily_pickups,
            "batch_runs": batch_runs,
            "oltp": oltp,
        },
    }


def _handler(service: Optional[DispatchService], reads: Optional[ReadService]) -> type:
    class Handler(BaseHTTPRequestHandler):
        server_version = "taxi-dispatch"
        sys_version = ""
        timeout = 30  # không giữ luồng chờ một client im lặng

        def log_message(self, format: str, *args: Any) -> None:
            log.info("%s %s", self.address_string(), format % args)

        def log_request(self, code="-", size="-"):
            started = getattr(self, "_started", None)
            elapsed = (time.monotonic() - started) * 1000 if started else 0
            self.log_message('"%s" %s latency_ms=%.2f', self.requestline, code, elapsed)

        def _send_asset(self, head_only: bool = False) -> bool:
            path = urlsplit(self.path).path
            if path not in _DASHBOARD_ASSETS:
                return False
            filename, content_type = _DASHBOARD_ASSETS[path]
            asset = _DASHBOARD_DIR / filename
            if not asset.is_file():
                return False
            data = asset.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            if not head_only:
                self.wfile.write(data)
            return True

        def do_HEAD(self) -> None:
            if not self._send_asset(head_only=True):
                self.send_response(404)
                self.end_headers()

        def do_GET(self) -> None:
            if self._send_asset(head_only=False):
                return
            self._serve(self._get)

        def do_POST(self) -> None:
            self._serve(self._post)

        def _serve(self, route: Callable[[], Row]) -> None:
            self._started = time.monotonic()
            try:
                status, body = 200, route()
            except _HttpError as error:
                status, body = error.status, {"error": {"code": error.code, "message": error.message}}
            except M.DispatchError as error:
                status = HTTP_STATUS.get(error.code, 400)
                body = {"error": {"code": error.code, "message": error.message}}
            except Exception:
                log.exception("Lỗi xử lý %s %s", self.command, self.path)
                status, body = 500, {"error": {"code": "internal_error", "message": "lỗi máy chủ"}}
            data = json.dumps(body, ensure_ascii=False, default=serialize).encode("utf-8")
            is_overview = self.command == "GET" and urlsplit(self.path).path == "/api/dashboard/overview"
            if is_overview and status == 200:
                etag = f'"{hashlib.sha256(data).hexdigest()[:24]}"'
                if _etag_matches(self.headers.get("If-None-Match"), etag):
                    self.send_response(304)
                    self.send_header("ETag", etag)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("ETag", etag)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                return
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _path(self) -> Tuple[str, str, str, Optional[str]]:
            """(replay_id, tập con, id, hành động)."""
            parts = urlsplit(self.path).path.split("/")[1:]
            if len(parts) not in (4, 5) or parts[0] != "replays" or not all(parts) or parts[2] not in _GET:
                raise _HttpError(404, M.NOT_FOUND, "không có đường dẫn này")
            return unquote(parts[1]), parts[2], unquote(parts[3]), parts[4] if len(parts) == 5 else None

        def _read(self, route: Tuple[str, Tuple[str, ...], str]) -> Row:
            name, arguments, parameter = route
            if reads is None:
                raise _HttpError(404, NOT_AVAILABLE, "tiến trình này không mở API đọc")
            query = parse_qs(urlsplit(self.path).query, keep_blank_values=True)
            if set(query) != {parameter} or len(query[parameter]) != 1:
                raise _HttpError(400, M.INVALID_REQUEST, f"cần đúng một tham số {parameter!r}, nhận {sorted(query)}")
            return getattr(reads, name)(*arguments, query[parameter][0])

        def _dispatch(self) -> DispatchService:
            if service is None:
                raise _HttpError(404, NOT_AVAILABLE, "tiến trình này không mở API điều phối")
            return service

        def _get(self) -> Row:
            split = urlsplit(self.path)
            path = split.path
            if path == "/api/dashboard/overview":
                query = parse_qs(split.query, keep_blank_values=True)
                sf_key = (
                    (query.get("replay_id") or [None])[0],
                    (query.get("window_start") or [None])[0],
                    (query.get("as_of") or [None])[0],
                )
                return _get_overview_singleflight(self.server).run(
                    sf_key, lambda: _dashboard_overview(self.server, reads, query)
                )
            if path == "/simulation/status" and getattr(self.server, "simulation", None):
                return self.server.simulation.status()
            route = _read_route(path.split("/")[1:])
            if route is not None:
                return self._read(route)
            replay_id, kind, item, action = self._path()
            if action is not None:
                if (kind, action) in _POST:
                    raise _HttpError(405, "method_not_allowed", "đường dẫn này chỉ nhận POST")
                raise _HttpError(404, M.NOT_FOUND, "không có đường dẫn này")
            return getattr(self._dispatch(), _GET[kind])(replay_id, item)

        def _post(self) -> Row:
            path = urlsplit(self.path).path
            control = getattr(self.server, "simulation", None)
            if path.startswith("/simulation/"):
                if not control:
                    raise _HttpError(404, "not_available", "Simulation control is not available in live mode")
                action = path[len("/simulation/"):]
                if action not in ("start", "pause", "resume", "speed", "stop"):
                    raise _HttpError(404, M.NOT_FOUND, "Unknown simulation command")
                body = self._body() if self.headers.get("Content-Length", "0") != "0" else {}
                if set(body) != ({"speed"} if action == "speed" else set()):
                    raise _invalid("Only speed takes a parameter, named speed")
                try:
                    return control.command(action, **body)
                except (ValueError, OverflowError) as exc:
                    raise _invalid(str(exc))
                except RuntimeError as exc:
                    raise _HttpError(409, M.INVALID_STATE, str(exc))
            if control and control.state()["status"] not in ("RUNNING", "STOPPING"):
                raise _HttpError(409, M.INVALID_STATE, "Simulation is not running")
            body = self._body()  # đọc hết thân trước khi trả lỗi đường dẫn
            if _read_route(path.split("/")[1:]) is not None:
                raise _HttpError(405, "method_not_allowed", "đường dẫn này chỉ nhận GET")
            replay_id, kind, item, action = self._path()
            if action is None:
                raise _HttpError(405, "method_not_allowed", "đường dẫn này chỉ nhận GET")
            if (kind, action) not in _POST:
                raise _HttpError(404, M.NOT_FOUND, "không có đường dẫn này")
            name, required, optional = _POST[(kind, action)]
            missing = [f for f in required if f not in body]
            unknown = sorted(set(body) - set(required) - set(optional))
            if missing or unknown:
                raise _HttpError(400, M.INVALID_REQUEST, f"thiếu trường {missing}, trường lạ {unknown}")
            return getattr(self._dispatch(), name)(replay_id, item, **body)

        def _body(self) -> Row:
            length = self.headers.get("Content-Length", "")
            if not length.isdigit():
                raise _HttpError(400, M.INVALID_REQUEST, "thiếu Content-Length")
            if int(length) > MAX_BODY_BYTES:
                self.close_connection = True
                raise _HttpError(413, M.INVALID_REQUEST, f"thân quá {MAX_BODY_BYTES} byte")
            raw = self.rfile.read(int(length))
            if self.headers.get_content_type() != "application/json":
                raise _HttpError(415, M.INVALID_REQUEST, "cần Content-Type: application/json")
            try:
                body = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise _HttpError(400, M.INVALID_REQUEST, "thân không phải JSON hợp lệ")
            if not isinstance(body, dict):
                raise _HttpError(400, M.INVALID_REQUEST, "thân phải là một đối tượng JSON")
            return body

    return Handler


def serialize(value):
    return float(value) if isinstance(value, Decimal) else value.isoformat()


def make_server(
    service: Optional[DispatchService], host: str = "127.0.0.1", port: int = 0, reads: Optional[ReadService] = None,
) -> ThreadingHTTPServer:
    """Máy chủ HTTP đã gắn cổng (``port = 0`` để hệ điều hành chọn). Gọi ``serve_forever`` để chạy.

    ``service`` hoặc ``reads`` bỏ trống thì phần tương ứng trả ``not_available``.
    """
    server = ThreadingHTTPServer((host, port), _handler(service, reads))
    server.daemon_threads = True
    server._overview_singleflight = _OverviewSingleflight()
    return server


def start_server(
    service: Optional[DispatchService], host: str = "127.0.0.1", port: int = 0, reads: Optional[ReadService] = None,
) -> Tuple[ThreadingHTTPServer, threading.Thread]:
    """Chạy máy chủ trong một luồng. Dừng bằng ``server.shutdown()`` rồi ``server.server_close()``."""
    server = make_server(service, host, port, reads=reads)
    thread = threading.Thread(target=server.serve_forever, name="dispatch-api", daemon=True)
    thread.start()
    return server, thread


def _demo() -> None:
    import json
    from datetime import timedelta
    from urllib.error import HTTPError
    from urllib.request import ProxyHandler, Request, build_opener

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    repository = M.InMemoryMatchingRepository()
    config = M.MatchingConfig(extension_duration=timedelta(seconds=120))
    clock = M.FixedClock(D.utc("08:01"))
    repository.register_requests([
        {"replay_id": D.REPLAY, "request_id": rid, "scope_id": D.SCOPE, "requested_at": D.utc("08:00"),
         "pickup_zone_id": 161, "pickup_lat": 40.75, "pickup_lon": -73.98, "dropoff_zone_id": 230,
         "dropoff_lat": 40.69, "dropoff_lon": -73.95, "source_duration_seconds": 600, "match_eligible": True,
         "match_ineligible_reason": None}
        for rid in "AB"
    ], config.initial_wait)
    repository.register_requests([
        {"replay_id": D.REPLAY, "request_id": "C", "scope_id": D.SCOPE, "requested_at": D.utc("08:00"),
         "pickup_zone_id": 161, "pickup_lat": 40.9, "pickup_lon": -73.98, "dropoff_zone_id": 230,
         "dropoff_lat": 40.69, "dropoff_lon": -73.95, "source_duration_seconds": 600, "match_eligible": True,
         "match_ineligible_reason": None}
    ], config.initial_wait)
    M.matching_tick(repository, clock, config)

    class Store:  # kho đọc tối thiểu cho GET /batch-runs
        def published_batch_runs(self, scope_id):
            return [{"scope_id": scope_id, "batch_version": "v1"}]

    server, thread = start_server(DispatchService(repository, clock, config), port=0, reads=ReadService(Store()))
    base = f"http://127.0.0.1:{server.server_address[1]}"
    opener = build_opener(ProxyHandler({}))

    def rejected(path, body):
        try:
            call(path, body)
        except HTTPError as error:
            code = json.loads(error.read())["error"]["code"]
            print(f"POST {path} → HTTP {error.code} {code}")
            return code
        raise AssertionError(f"{path} phải bị từ chối")

    def call(path, body=None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        request = Request(base + path, data=data, headers={"Content-Type": "application/json"})
        with opener.open(request, timeout=10) as response:
            answer = json.loads(response.read())
        print(f"{'GET' if body is None else 'POST'} {path} → status {answer.get('status', '-')}")
        return answer

    try:
        for rid in "AB":
            current = call(f"/replays/{D.REPLAY}/requests/{rid}")
            done = call(f"/replays/{D.REPLAY}/requests/{rid}/consent", {
                "consent_reference": f"ref-{rid}", "expected_version": current["version"],
                "idempotency_key": f"k-{rid}"})
        assert done["status"] == "dispatched" and done["trip"]["request_ids"] == ["A", "B"]
        again = call(f"/replays/{D.REPLAY}/requests/B/consent", {
            "consent_reference": "ref-B", "expected_version": current["version"], "idempotency_key": "k-B"})
        assert again["trip"]["trip_id"] == done["trip"]["trip_id"] and len(repository.list_trips(D.REPLAY)) == 1

        path = f"/replays/{D.REPLAY}/requests/C"
        clock.advance(minutes=5)  # quá hạn chờ 180 giây
        M.matching_tick(repository, clock, config)
        current = call(path)
        version = current["version"]
        assert current["status"] == "expired"
        assert rejected(f"{path}/consent", {
            "consent_reference": " ", "expected_version": version, "idempotency_key": "bad"}) == "invalid_request"
        assert rejected(f"{path}/extension", {"expected_version": 99, "idempotency_key": "old"}) == "version_conflict"
        extended = call(f"{path}/extension", {"expected_version": version, "idempotency_key": "ext"})
        solo = {"consent_reference": "ref-C", "expected_version": extended["version"], "idempotency_key": "solo"}
        alone = call(f"{path}/solo", solo)
        assert call(f"{path}/solo", solo)["trip"] == alone["trip"] and alone["trip"]["trip_mode"] == "solo"
        clock.advance(minutes=10)
        M.matching_tick(repository, clock, config)  # quá hạn: request đã đi thì không đổi nữa
        assert call(path)["status"] == "dispatched" and len(repository.list_trips(D.REPLAY)) == 2
        runs = call(f"/batch-runs?scope_id={D.SCOPE}")
        assert runs["batch_runs"][0]["batch_version"] == "v1"
        print("OK")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


if __name__ == "__main__":
    _demo()
