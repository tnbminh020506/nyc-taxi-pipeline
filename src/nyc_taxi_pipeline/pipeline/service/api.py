# Sơ đồ · API quản trị và nhận quyết định người dùng.
# Guide: docs/guide/pipeline/06-service-api.md; docs/guide/contracts.md ("Điều phối, pickup outbox và lịch trả")
#
# TODO (task sau): endpoint đọc dashboard (baseline, gradient, view 60 phút, cảnh báo) thuộc Task 10.
# Chưa có xác thực người gọi; người triển khai thật có thể thay lớp HTTP mà giữ hợp đồng DispatchService
# (decisions.md G26).
"""API điều phối: nhận các quyết định đã có từ phía người dùng.

:class:`DispatchService` là hợp đồng chính (Python thuần). Mọi quyết định được kho kiểm lại dưới khóa;
dịch vụ không tự phát pickup và không hỏi lại đồng ý.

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

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable, Dict, Mapping, Optional, Tuple
from urllib.parse import unquote, urlsplit

from nyc_taxi_pipeline.pipeline.stream import ride_matching as M

log = logging.getLogger(__name__)

Row = Dict[str, Any]

ACCEPT = "accept"
REJECT = "reject"
DECISIONS = (ACCEPT, REJECT)
SYSTEM_PREFIX = "system:"  # dành cho vòng ghép
MAX_TEXT = 200
MAX_BODY_BYTES = 64 * 1024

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
        trip = self.repository.commit_dispatch(
            replay_id, proposal_id, self.clock.now(), expected_version, idempotency_key,
            consent_references=consent_references,
        )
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
# HTTP
# ---------------------------------------------------------------------------
# (tập con, hành động) → (tên hàm của DispatchService, trường bắt buộc, trường tùy chọn)
_GET = {"requests": "get_request", "proposals": "get_proposal", "trips": "get_trip"}
_POST: Dict[Tuple[str, str], Tuple[str, Tuple[str, ...], Tuple[str, ...]]] = {
    ("requests", "consent"): ("submit_consent", ("consent_reference", "expected_version", "idempotency_key"), ()),
    ("requests", "extension"): ("extend_request", ("expected_version", "idempotency_key"), ()),
    ("requests", "solo"): ("start_solo", ("consent_reference", "expected_version", "idempotency_key"), ()),
    ("proposals", "decision"): (
        "decide_proposal", ("decision", "expected_version", "idempotency_key"), ("consent_references",)
    ),
}


class _HttpError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def _handler(service: DispatchService) -> type:
    class Handler(BaseHTTPRequestHandler):
        server_version = "taxi-dispatch"
        sys_version = ""
        timeout = 30  # không giữ luồng chờ một client im lặng

        def log_message(self, format: str, *args: Any) -> None:
            log.info("%s %s", self.address_string(), format % args)

        def do_GET(self) -> None:
            self._serve(self._get)

        def do_POST(self) -> None:
            self._serve(self._post)

        def _serve(self, route: Callable[[], Row]) -> None:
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
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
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

        def _get(self) -> Row:
            replay_id, kind, item, action = self._path()
            if action is not None:
                if (kind, action) in _POST:
                    raise _HttpError(405, "method_not_allowed", "đường dẫn này chỉ nhận POST")
                raise _HttpError(404, M.NOT_FOUND, "không có đường dẫn này")
            return getattr(service, _GET[kind])(replay_id, item)

        def _post(self) -> Row:
            body = self._body()  # đọc hết thân trước khi trả lỗi đường dẫn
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
            return getattr(service, name)(replay_id, item, **body)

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


def make_server(service: DispatchService, host: str = "127.0.0.1", port: int = 0) -> ThreadingHTTPServer:
    """Máy chủ HTTP đã gắn cổng (``port = 0`` để hệ điều hành chọn). Gọi ``serve_forever`` để chạy."""
    server = ThreadingHTTPServer((host, port), _handler(service))
    server.daemon_threads = True
    return server


def start_server(
    service: DispatchService, host: str = "127.0.0.1", port: int = 0
) -> Tuple[ThreadingHTTPServer, threading.Thread]:
    """Chạy máy chủ trong một luồng. Dừng bằng ``server.shutdown()`` rồi ``server.server_close()``."""
    server = make_server(service, host, port)
    thread = threading.Thread(target=server.serve_forever, name="dispatch-api", daemon=True)
    thread.start()
    return server, thread
