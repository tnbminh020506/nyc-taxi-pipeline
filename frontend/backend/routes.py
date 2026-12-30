import asyncio
import hashlib
import json
import os
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Literal

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response

router = APIRouter(prefix="/api")

_RUNNING_STATUSES = frozenset({"RUNNING", "WARMING_UP", "STOPPING"})


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = float(raw)
    except ValueError:
        return default
    return value if value >= 0 else default


def _etag_matches(header_value: str | None, etag: str) -> bool:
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


def _compute_etag(content: bytes) -> str:
    return f'"{hashlib.sha256(content).hexdigest()[:24]}"'


@dataclass
class _CacheEntry:
    body: bytes
    content_type: str
    etag: str
    ttl: float
    expires_at: float


class OverviewCache:
    """TTL snapshot cache with asyncio singleflight coalescing for /api/dashboard/overview."""

    def __init__(
        self,
        *,
        ttl_running: float | None = None,
        ttl_idle: float | None = None,
        ttl_final: float | None = None,
        max_entries: int = 64,
    ) -> None:
        self.ttl_running = _env_float("TAXIFLOW_OVERVIEW_TTL_RUNNING", 3.0) if ttl_running is None else ttl_running
        self.ttl_idle = _env_float("TAXIFLOW_OVERVIEW_TTL_IDLE", 15.0) if ttl_idle is None else ttl_idle
        self.ttl_final = _env_float("TAXIFLOW_OVERVIEW_TTL_FINAL", 60.0) if ttl_final is None else ttl_final
        self.max_entries = max(1, max_entries)
        self._entries: OrderedDict[tuple, _CacheEntry] = OrderedDict()
        self._inflight: dict[tuple, asyncio.Task] = {}
        self._generation = 0

    def clear(self) -> None:
        self._entries.clear()
        self._generation += 1

    def _ttl_for(self, key: tuple, body: bytes) -> float:
        try:
            payload = json.loads(body)
        except ValueError:
            return self.ttl_idle
        status = str((payload.get("simulation") or {}).get("status") or "").upper()
        if status in _RUNNING_STATUSES:
            return self.ttl_running
        explicit_window = any(k == "window_start" and v for k, v in key)
        live = payload.get("live") or {}
        recon = live.get("reconciliation") or {}
        batch = recon.get("batch") or {}
        if (
            explicit_window
            and recon.get("reconciliation_status") == "equal"
            and batch.get("status") == "published"
        ):
            return self.ttl_final
        return self.ttl_idle

    def _store(self, key: tuple, entry: _CacheEntry, generation: int) -> None:
        if generation != self._generation or entry.ttl <= 0:
            return
        self._entries[key] = entry
        self._entries.move_to_end(key)
        while len(self._entries) > self.max_entries:
            self._entries.popitem(last=False)

    def _build_response(
        self,
        *,
        body: bytes,
        content_type: str,
        etag: str,
        cache_state: str,
        if_none_match: str | None,
    ) -> Response:
        headers = {
            "ETag": etag,
            "Cache-Control": "private, max-age=0, must-revalidate",
            "X-Dashboard-Cache": cache_state,
        }
        if _etag_matches(if_none_match, etag):
            return Response(status_code=304, headers=headers)
        headers["Content-Type"] = content_type
        return Response(body, status_code=200, headers=headers)

    async def get_overview(self, request: Request) -> Response:
        raw_params = list(request.query_params.multi_items())
        force = request.query_params.get("refresh", "").lower() in ("1", "true", "yes")
        filtered_params = [(k, v) for k, v in raw_params if k != "refresh"]
        key = tuple(sorted(filtered_params))
        if_none_match = request.headers.get("if-none-match")

        stale_entry = self._entries.get(key)
        now = time.monotonic()
        if not force and stale_entry is not None and now < stale_entry.expires_at:
            self._entries.move_to_end(key)
            return self._build_response(
                body=stale_entry.body,
                content_type=stale_entry.content_type,
                etag=stale_entry.etag,
                cache_state="hit",
                if_none_match=if_none_match,
            )

        flight_key = (key, force)
        task = self._inflight.get(flight_key)
        if task is None and not force:
            task = self._inflight.get((key, True))
        coalesced = task is not None

        if task is None:
            generation = self._generation
            prior = None if force else stale_entry

            async def _fetch():
                headers = {"Accept": "application/json"}
                if prior is not None and prior.etag:
                    headers["If-None-Match"] = prior.etag
                try:
                    upstream = await request.app.state.pipeline.request(
                        "GET",
                        "/api/dashboard/overview",
                        params=filtered_params,
                        headers=headers,
                    )
                except httpx.RequestError as exc:
                    timeout = isinstance(exc, httpx.TimeoutException)
                    return ("error", JSONResponse(
                        {"error": {
                            "code": "pipeline_timeout" if timeout else "pipeline_unreachable",
                            "message": "Pipeline API timed out." if timeout else "Could not reach the pipeline API.",
                        }},
                        status_code=504 if timeout else 502,
                    ))

                if upstream.status_code == 304 and prior is not None:
                    refreshed = _CacheEntry(
                        body=prior.body,
                        content_type=prior.content_type,
                        etag=upstream.headers.get("etag") or prior.etag,
                        ttl=prior.ttl,
                        expires_at=time.monotonic() + prior.ttl,
                    )
                    self._store(key, refreshed, generation)
                    return ("ok", refreshed, "revalidated")

                if upstream.status_code != 200:
                    return ("error", Response(
                        upstream.content,
                        status_code=upstream.status_code,
                        headers={
                            "Content-Type": upstream.headers.get("Content-Type", "application/json"),
                            "Cache-Control": "no-store",
                        },
                    ))

                content_type = upstream.headers.get("Content-Type", "application/json")
                etag = upstream.headers.get("etag") or _compute_etag(upstream.content)
                ttl = self._ttl_for(key, upstream.content)
                entry = _CacheEntry(
                    body=upstream.content,
                    content_type=content_type,
                    etag=etag,
                    ttl=ttl,
                    expires_at=time.monotonic() + ttl,
                )
                self._store(key, entry, generation)
                return ("ok", entry, "miss")

            task = asyncio.create_task(_fetch())
            self._inflight[flight_key] = task

            def _cleanup(_t: asyncio.Task, fk: tuple = flight_key, expected: asyncio.Task = task) -> None:
                if self._inflight.get(fk) is expected:
                    self._inflight.pop(fk, None)

            task.add_done_callback(_cleanup)

        outcome = await asyncio.shield(task)
        if outcome[0] == "error":
            return outcome[1]
        _, entry, state = outcome
        return self._build_response(
            body=entry.body,
            content_type=entry.content_type,
            etag=entry.etag,
            cache_state="coalesced" if coalesced else state,
            if_none_match=if_none_match,
        )


def _get_cache(request: Request) -> OverviewCache:
    cache = getattr(request.app.state, "overview_cache", None)
    if cache is None:
        cache = OverviewCache()
        request.app.state.overview_cache = cache
    return cache


async def forward(request: Request, path: str) -> Response:
    headers = {"Accept": "application/json"}
    if "content-type" in request.headers:
        headers["Content-Type"] = request.headers["content-type"]
    try:
        upstream = await request.app.state.pipeline.request(
            request.method, path, params=list(request.query_params.multi_items()),
            content=await request.body(), headers=headers,
        )
    except httpx.RequestError as exc:
        timeout = isinstance(exc, httpx.TimeoutException)
        return JSONResponse(
            {"error": {
                "code": "pipeline_timeout" if timeout else "pipeline_unreachable",
                "message": "Pipeline API timed out." if timeout else "Could not reach the pipeline API.",
            }},
            status_code=504 if timeout else 502,
        )
    return Response(
        upstream.content, status_code=upstream.status_code,
        headers={"Content-Type": upstream.headers.get("Content-Type", "application/json"),
                 "Cache-Control": "no-store"},
    )


@router.get("/dashboard/overview")
async def overview(request: Request):
    return await _get_cache(request).get_overview(request)


@router.post("/simulation/{action}")
async def simulation_command(request: Request, action: Literal["start", "pause", "resume", "stop", "speed"]):
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/json":
        return JSONResponse({"error": {"code": "invalid_request", "message": "Expected application/json."}}, status_code=415)
    response = await forward(request, f"/simulation/{action}")
    if response.status_code < 400:
        _get_cache(request).clear()
    return response

