# Sơ đồ · API quản trị và nhận quyết định người dùng — client.
# Guide: docs/guide/pipeline/06-service-api.md
#
"""Client HTTP, cùng tên hàm và kết quả với :class:`~.api.DispatchService` và :class:`~.api.ReadService`.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.service.client``

Hàm đọc nhận mốc thời gian là ``datetime`` có múi giờ hoặc chuỗi ISO có offset.

Lỗi nghiệp vụ ném :class:`~nyc_taxi_pipeline.pipeline.stream.ride_matching.DispatchError` với ``code`` của
máy chủ. Lỗi kết nối để nguyên ``urllib.error.URLError``; sau lỗi đó gọi lại với **cùng**
``idempotency_key`` là an toàn.
"""
from __future__ import annotations

import json
from datetime import date
from typing import Any, Dict, Mapping, Optional, Sequence, Union
from urllib.error import HTTPError
from urllib.parse import quote, urlencode
from urllib.request import ProxyHandler, Request, build_opener

from nyc_taxi_pipeline.pipeline.stream.ride_matching import DispatchError

Row = Dict[str, Any]


class DispatchClient:
    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._opener = build_opener(ProxyHandler({}))  # dịch vụ nội bộ: không đi qua proxy của môi trường

    def _url(self, parts: Sequence[str]) -> str:
        return "/".join([self.base_url] + [quote(str(p), safe="") for p in parts])

    def _call(self, replay_id: str, kind: str, item: str, action: str = "", body: Optional[Row] = None) -> Row:
        parts = ["replays", replay_id, kind, item] + ([action] if action else [])
        return self._send(self._url(parts), body)

    def _read(self, parts: Sequence[str], **query: Union[str, date]) -> Row:
        values = {k: v.isoformat() if hasattr(v, "isoformat") else v for k, v in query.items()}
        return self._send(f"{self._url(parts)}?{urlencode(values)}", None)

    def _send(self, url: str, body: Optional[Row]) -> Row:
        data = None if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers = {} if body is None else {"Content-Type": "application/json"}
        request = Request(url, data=data, headers=headers, method="GET" if body is None else "POST")
        try:
            with self._opener.open(request, timeout=self.timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except HTTPError as error:
            try:
                detail = json.loads(error.read().decode("utf-8"))["error"]
                code, message = detail["code"], detail["message"]
            except (ValueError, KeyError, TypeError):
                code, message = "http_error", f"HTTP {error.code}"
            raise DispatchError(code, message) from None

    # -- Đọc cho dashboard ----------------------------------------------------
    def get_baselines(self, replay_id: str, zone_id: int, window_start: Union[str, date]) -> Row:
        return self._read(["replays", replay_id, "zones", zone_id, "baselines"], window_start=window_start)

    def get_trend(self, replay_id: str, zone_id: int, as_of: Union[str, date]) -> Row:
        return self._read(["replays", replay_id, "zones", zone_id, "trend"], as_of=as_of)

    def get_traffic(self, replay_id: str, as_of: Union[str, date]) -> Row:
        return self._read(["replays", replay_id, "traffic"], as_of=as_of)

    def get_daily_pickups(self, replay_id: str, date_: Union[str, date]) -> Row:
        return self._read(["replays", replay_id, "daily-pickups"], date=date_)

    def get_alerts(self, replay_id: str, since: Union[str, date]) -> Row:
        return self._read(["replays", replay_id, "alerts"], since=since)

    def get_batch_runs(self, scope_id: str) -> Row:
        return self._read(["batch-runs"], scope_id=scope_id)

    # -- Điều phối --------------------------------------------------------------
    def get_request(self, replay_id: str, request_id: str) -> Row:
        return self._call(replay_id, "requests", request_id)

    def get_proposal(self, replay_id: str, proposal_id: str) -> Row:
        return self._call(replay_id, "proposals", proposal_id)

    def get_trip(self, replay_id: str, trip_id: str) -> Row:
        return self._call(replay_id, "trips", trip_id)

    def submit_consent(
        self, replay_id: str, request_id: str, consent_reference: str, expected_version: int, idempotency_key: str,
    ) -> Row:
        return self._call(replay_id, "requests", request_id, "consent", {
            "consent_reference": consent_reference, "expected_version": expected_version,
            "idempotency_key": idempotency_key,
        })

    def decide_proposal(
        self, replay_id: str, proposal_id: str, decision: str, expected_version: int, idempotency_key: str,
        consent_references: Optional[Mapping[str, str]] = None,
    ) -> Row:
        body: Row = {"decision": decision, "expected_version": expected_version, "idempotency_key": idempotency_key}
        if consent_references is not None:
            body["consent_references"] = dict(consent_references)
        return self._call(replay_id, "proposals", proposal_id, "decision", body)

    def extend_request(self, replay_id: str, request_id: str, expected_version: int, idempotency_key: str) -> Row:
        return self._call(replay_id, "requests", request_id, "extension", {
            "expected_version": expected_version, "idempotency_key": idempotency_key,
        })

    def start_solo(
        self, replay_id: str, request_id: str, consent_reference: str, expected_version: int, idempotency_key: str,
    ) -> Row:
        return self._call(replay_id, "requests", request_id, "solo", {
            "consent_reference": consent_reference, "expected_version": expected_version,
            "idempotency_key": idempotency_key,
        })


def _demo() -> None:
    from datetime import timedelta

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.service import api as A
    from nyc_taxi_pipeline.pipeline.stream import ride_matching as M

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
    M.matching_tick(repository, clock, config)

    class Store:
        def published_batch_runs(self, scope_id):
            return [{"scope_id": scope_id, "batch_version": "v1"}]

    server, thread = A.start_server(A.DispatchService(repository, clock, config), reads=A.ReadService(Store()))
    client = DispatchClient(f"http://127.0.0.1:{server.server_address[1]}")
    try:
        for rid in "AB":
            mine = client.get_request(D.REPLAY, rid)
            print(f"{rid}: {mine['status']} v{mine['version']}")
            done = client.submit_consent(D.REPLAY, rid, f"ref-{rid}", mine["version"], f"k-{rid}")
        trip = client.get_trip(D.REPLAY, done["trip"]["trip_id"])["trip"]
        print(f"trip {trip['trip_mode']} {trip['request_ids']}; batch-runs: {client.get_batch_runs(D.SCOPE)}")
        assert (trip["trip_mode"], trip["request_ids"]) == ("shared", ["A", "B"])
        print("OK")
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


if __name__ == "__main__":
    _demo()
