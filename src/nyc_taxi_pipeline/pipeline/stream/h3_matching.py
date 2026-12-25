"""In-memory H3 spatial grid + Haversine 500m matcher (0 PostGIS, 0 DB state polling)."""
from __future__ import annotations

import hashlib
import json
import math
import time
from collections import defaultdict, deque
from datetime import datetime
from urllib.parse import quote

from requests import RequestException

from ...warehouse.connection import parse_iso_timestamp, transaction
from ...warehouse.matching_repository import haversine_meters
from ...warehouse.replay_state import rows

RADIUS_METERS = 500.0


def covered_cells(lat: float, lon: float) -> list[str]:
    """Cover the entire 500m disk, including H3 res-9 cells cut by its boundary."""
    import h3

    # Spherical cap bounding box inflated by 1% to guarantee zero boundary misses.
    delta = 505 / 6_370_000
    dy = math.degrees(delta)
    dx = math.degrees(math.asin(math.sin(delta) / max(1e-9, math.cos(math.radians(lat)))))
    box = h3.LatLngPoly([
        (lat - dy, lon - dx),
        (lat - dy, lon + dx),
        (lat + dy, lon + dx),
        (lat + dy, lon - dx),
    ])
    return list(h3.h3shape_to_cells_experimental(box, 9, contain="overlap"))


def _pair_key(a: str, b: str) -> tuple[str, str]:
    return (a, b) if a < b else (b, a)


def _as_dt(value) -> datetime:
    return value if isinstance(value, datetime) else parse_iso_timestamp(value)


class InMemoryH3Matcher:
    """Maintain waiting ride candidates purely in RAM indexed by H3 res-9 home cell.

    Synchronized asynchronously from the OLTP ``state`` topic (``taxi.dispatch.v1``).
    Never writes ``q2_request_state`` or calls PostGIS ``ST_DWithin`` on the hot path.
    """

    def __init__(
        self,
        scope_id: str,
        replay_id: str,
        *,
        radius_m: float = RADIUS_METERS,
        version_ttl_seconds: float = 7200.0,
    ):
        self.scope_id = scope_id
        self.replay_id = replay_id
        self.radius_m = float(radius_m)
        self.version_ttl_seconds = float(version_ttl_seconds)
        self.requests: dict[str, dict] = {}
        self.versions: dict[str, int] = {}
        self._version_seen_at: dict[str, float] = {}
        self.cells: dict[str, set[str]] = defaultdict(set)
        self.rejected_pairs: set[tuple[str, str]] = set()
        self._rejected_by_req: dict[str, set[tuple[str, str]]] = defaultdict(set)
        self.queue: deque[str] = deque()
        self.queued: set[str] = set()
        self.retry_after: dict[str, float] = {}
        self._last_prune: float = time.monotonic()

    def _record_rejected_pair(self, a: str, b: str) -> None:
        pair = _pair_key(a, b)
        self.rejected_pairs.add(pair)
        self._rejected_by_req[pair[0]].add(pair)
        self._rejected_by_req[pair[1]].add(pair)

    def _evict(self, request_id: str) -> None:
        existing = self.requests.pop(request_id, None)
        if existing is not None:
            home = existing["home"]
            bucket = self.cells.get(home)
            if bucket is not None:
                bucket.discard(request_id)
                if not bucket:
                    self.cells.pop(home, None)
        for pair in self._rejected_by_req.pop(request_id, ()):
            self.rejected_pairs.discard(pair)
            other = pair[1] if pair[0] == request_id else pair[0]
            other_pairs = self._rejected_by_req.get(other)
            if other_pairs is not None:
                other_pairs.discard(pair)
                if not other_pairs:
                    self._rejected_by_req.pop(other, None)
        self.queued.discard(request_id)
        self.retry_after.pop(request_id, None)

    def prune_stale_versions(self, now_mono: float | None = None) -> int:
        """Evict version tombstones for non-active requests older than version_ttl_seconds."""
        now_m = time.monotonic() if now_mono is None else now_mono
        cutoff = now_m - self.version_ttl_seconds
        stale = [
            rid
            for rid, seen_at in self._version_seen_at.items()
            if seen_at < cutoff and rid not in self.requests
        ]
        for rid in stale:
            self._version_seen_at.pop(rid, None)
            self.versions.pop(rid, None)
        self._last_prune = now_m
        return len(stale)

    def _enqueue(self, request_id: str) -> None:
        if request_id not in self.queued:
            self.queued.add(request_id)
            self.queue.append(request_id)

    def clear_work(self) -> int:
        cleared = len(self.queue)
        self.queue.clear()
        self.queued.clear()
        self.retry_after.clear()
        return cleared

    def apply_states(self, events: list[dict], *, enqueue: bool = True) -> int:
        """Apply ``request_state`` and ``pair_rejected`` events in RAM."""
        import h3

        now_mono = time.monotonic()
        changed = 0
        for event in events:
            if event.get("scope_id") != self.scope_id:
                continue
            kind = event.get("type", "request_state")
            if kind == "pair_rejected":
                low = event.get("request_low_id")
                high = event.get("request_high_id")
                if low and high:
                    self._record_rejected_pair(low, high)
                    changed += 1
                continue
            if kind != "request_state":
                continue
            rid = event["request_id"]
            version = int(event["version"])
            if version <= self.versions.get(rid, 0):
                continue
            self.versions[rid] = version
            self._version_seen_at[rid] = now_mono
            changed += 1
            coords = (
                event.get("pickup_lat"),
                event.get("pickup_lon"),
                event.get("dropoff_lat"),
                event.get("dropoff_lon"),
            )
            waiting = bool(
                event.get("status") == "waiting"
                and event.get("match_eligible")
                and None not in coords
            )
            if not waiting:
                self._evict(rid)
                continue
            p_lat, p_lon, d_lat, d_lon = (float(c) for c in coords)
            home = h3.latlng_to_cell(p_lat, p_lon, 9)
            old = self.requests.get(rid)
            if old is not None and old["home"] != home:
                self._evict(rid)
            self.requests[rid] = {
                "request_id": rid,
                "version": version,
                "home": home,
                "requested_at": _as_dt(event["requested_at"]),
                "expires_at": _as_dt(event["expires_at"]),
                "pickup_lat": p_lat,
                "pickup_lon": p_lon,
                "dropoff_lat": d_lat,
                "dropoff_lon": d_lon,
            }
            self.cells[home].add(rid)
            self.retry_after.pop(rid, None)
            if enqueue:
                self._enqueue(rid)
        if now_mono - self._last_prune >= 60.0:
            self.prune_stale_versions(now_mono)
        return changed

    def warmup_from_store(self, store, *, enqueue: bool = True) -> int:
        """One-time startup recovery: rebuild RAM H3 grid from waiting OLTP rows."""
        with transaction(store.dsn) as conn:
            waiting_rows = rows(
                conn,
                """
                SELECT COALESCE(scope_id, replay_id) AS scope_id, replay_id, request_id, version,
                       status, match_eligible, requested_at, expires_at,
                       pickup_lat, pickup_lon, dropoff_lat, dropoff_lon
                FROM ride_requests
                WHERE replay_id = %s AND status = 'waiting' AND match_eligible = TRUE
                ORDER BY requested_at ASC, request_id ASC
                """,
                (self.replay_id,),
            )
            rejected_rows = rows(
                conn,
                "SELECT request_low_id, request_high_id FROM rejected_pairs WHERE replay_id = %s",
                (self.replay_id,),
            )
        events = [dict(r, type="request_state") for r in waiting_rows]
        events.extend(
            {
                "type": "pair_rejected",
                "scope_id": self.scope_id,
                "request_low_id": r["request_low_id"],
                "request_high_id": r["request_high_id"],
            }
            for r in rejected_rows
        )
        return self.apply_states(events, enqueue=enqueue)

    def find_partner(self, request_id: str, now: datetime) -> dict | None:
        """Pure CPU H3 + Haversine 500m search on RAM (0 DB calls, 0 PostGIS)."""
        anchor = self.requests.get(request_id)
        if anchor is None:
            return None
        now_dt = _as_dt(now)
        if anchor["requested_at"] > now_dt or anchor["expires_at"] <= now_dt:
            return None
        best = None
        best_key = None
        p_lat, p_lon = anchor["pickup_lat"], anchor["pickup_lon"]
        d_lat, d_lon = anchor["dropoff_lat"], anchor["dropoff_lon"]
        for cell in covered_cells(p_lat, p_lon):
            for cand_id in self.cells.get(cell, ()):
                if cand_id == request_id:
                    continue
                if _pair_key(request_id, cand_id) in self.rejected_pairs:
                    continue
                cand = self.requests.get(cand_id)
                if cand is None:
                    continue
                if cand["requested_at"] > now_dt or cand["expires_at"] <= now_dt:
                    continue
                p_dist = haversine_meters(p_lat, p_lon, cand["pickup_lat"], cand["pickup_lon"])
                if p_dist > self.radius_m:
                    continue
                d_dist = haversine_meters(d_lat, d_lon, cand["dropoff_lat"], cand["dropoff_lon"])
                if d_dist > self.radius_m:
                    continue
                rank = (cand["requested_at"], p_dist, d_dist, cand_id)
                if best_key is None or rank < best_key:
                    best_key = rank
                    best = cand
        return best

    def propose_one(self, api: str, now: datetime, session) -> bool:
        """Pop one ready waiting request from RAM and submit a match proposal to Dispatch API."""
        now_mono = time.monotonic()
        scanned = len(self.queue)
        for _ in range(scanned):
            rid = self.queue.popleft()
            self.queued.discard(rid)
            anchor = self.requests.get(rid)
            if anchor is None:
                continue
            due_retry = self.retry_after.get(rid, 0.0)
            if due_retry > now_mono:
                self._enqueue(rid)
                continue
            now_dt = _as_dt(now)
            if anchor["requested_at"] > now_dt:
                self.retry_after[rid] = now_mono + 0.5
                self._enqueue(rid)
                continue
            partner = self.find_partner(rid, now_dt)
            if partner is None:
                return True
            versions = {rid: anchor["version"], partner["request_id"]: partner["version"]}
            identity = hashlib.sha256(json.dumps(versions, sort_keys=True).encode()).hexdigest()
            path = f"/replays/{quote(self.replay_id, safe='')}/requests/{quote(rid, safe='')}/reserve"
            try:
                response = session.post(
                    api.rstrip("/") + path,
                    json={
                        "partner_id": partner["request_id"],
                        "versions": versions,
                        "idempotency_key": "q2:" + identity,
                    },
                    timeout=10,
                )
            except RequestException:
                response = None
            if response is None or response.status_code == 404 or response.status_code >= 500:
                self.retry_after[rid] = time.monotonic() + 1.0
                self._enqueue(rid)
                return True
            if response.status_code in (409, 422):
                # Record pair rejection locally if API returned pair_rejected, or retry with another partner.
                try:
                    code = response.json().get("error", {}).get("code")
                except ValueError:
                    code = None
                if code == "pair_rejected":
                    self._record_rejected_pair(rid, partner["request_id"])
                    self._enqueue(rid)
                elif code in ("version_conflict", "invalid_state", "partner_unavailable", "already_reserved"):
                    self.retry_after[rid] = time.monotonic() + 0.25
                    self._enqueue(rid)
                return True
            response.raise_for_status()
            return True
        return False

    @property
    def active_count(self) -> int:
        return len(self.requests)

    @property
    def pending_count(self) -> int:
        return len(self.queue)
