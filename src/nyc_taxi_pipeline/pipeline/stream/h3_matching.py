"""In-memory H3 spatial grid + Haversine 500m matcher (0 PostGIS, 0 DB state polling)."""
from __future__ import annotations

import hashlib
import heapq
import json
import logging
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
MAX_REQUEST_ID_LENGTH = 200
LOG = logging.getLogger(__name__)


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
        self.parked: set[str] = set()
        self.failed_pairs: dict[tuple[str, str], tuple[int, int]] = {}
        self.awaiting_state: dict[str, int] = {}
        self.api_pause_until = 0.0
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
        self.parked.discard(request_id)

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
        self.failed_pairs = {
            pair: versions for pair, versions in self.failed_pairs.items()
            if tuple(self.versions.get(rid) for rid in pair) == versions
        }
        for rid in stale:
            self.awaiting_state.pop(rid, None)
        self._last_prune = now_m
        return len(stale)

    def _enqueue(self, request_id: str) -> None:
        if request_id in self.requests and request_id not in self.awaiting_state and request_id not in self.queued:
            self.parked.discard(request_id)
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
            if not isinstance(rid, str) or not rid.strip() or len(rid) > MAX_REQUEST_ID_LENGTH:
                LOG.warning("Ignoring invalid ride request ID in Q2")
                continue
            version = int(event["version"])
            if version <= self.versions.get(rid, 0):
                continue
            self.versions[rid] = version
            self.awaiting_state.pop(rid, None)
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
                if self.parked:
                    for cell in covered_cells(p_lat, p_lon):
                        for neighbor in self.cells.get(cell, ()):
                            if neighbor in self.parked:
                                self._enqueue(neighbor)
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

    def _ranked_candidates(self, request_id: str, now: datetime):
        anchor = self.requests.get(request_id)
        if anchor is None or request_id in self.awaiting_state:
            return
        if anchor["requested_at"] > now or anchor["expires_at"] <= now:
            return
        p_lat, p_lon = anchor["pickup_lat"], anchor["pickup_lon"]
        d_lat, d_lon = anchor["dropoff_lat"], anchor["dropoff_lon"]
        for cell in covered_cells(p_lat, p_lon):
            for cand_id in self.cells.get(cell, ()):
                if cand_id == request_id or cand_id in self.awaiting_state:
                    continue
                pair = _pair_key(request_id, cand_id)
                if pair in self.rejected_pairs:
                    continue
                failed_versions = self.failed_pairs.get(pair)
                if failed_versions and failed_versions == (self.versions[pair[0]], self.versions[pair[1]]):
                    continue
                cand = self.requests[cand_id]
                if cand["requested_at"] > now or cand["expires_at"] <= now:
                    continue
                p_dist = haversine_meters(p_lat, p_lon, cand["pickup_lat"], cand["pickup_lon"])
                if p_dist > self.radius_m:
                    continue
                d_dist = haversine_meters(d_lat, d_lon, cand["dropoff_lat"], cand["dropoff_lon"])
                if d_dist <= self.radius_m:
                    yield cand["requested_at"], p_dist, d_dist, cand_id

    def find_partner(self, request_id: str, now: datetime) -> dict | None:
        """Return the best current candidate without allocating a heap for a single lookup."""
        rank = min(self._ranked_candidates(request_id, _as_dt(now)), default=None)
        return self.requests[rank[-1]] if rank is not None else None

    def propose_one(self, api: str, now: datetime, session, *, deadline=None, max_proposals=4) -> bool:
        """Process one anchor, trying each candidate at most once for the current versions."""
        now_mono = time.monotonic()
        if now_mono < self.api_pause_until:
            return False
        now_dt = _as_dt(now)
        for _ in range(len(self.queue)):
            if deadline is not None and time.monotonic() >= deadline:
                return False
            rid = self.queue.popleft()
            if rid not in self.queued:
                continue
            self.queued.remove(rid)
            anchor = self.requests.get(rid)
            if anchor is None or rid in self.awaiting_state or anchor["expires_at"] <= now_dt:
                continue
            if self.retry_after.get(rid, 0.0) > now_mono:
                self._enqueue(rid)
                continue
            if anchor["requested_at"] > now_dt:
                self.retry_after[rid] = now_mono + 0.5
                self._enqueue(rid)
                continue
            candidates = list(self._ranked_candidates(rid, now_dt))
            heapq.heapify(candidates)
            path = f"/replays/{quote(self.replay_id, safe='')}/requests/{quote(rid, safe='')}/reserve"
            for _ in range(min(max_proposals, len(candidates))):
                remaining = 10.0 if deadline is None else deadline - time.monotonic()
                if remaining <= 0:
                    break
                partner_id = heapq.heappop(candidates)[-1]
                pair = _pair_key(rid, partner_id)
                versions = {member: self.versions[member] for member in pair}
                identity = hashlib.sha256(json.dumps(versions, sort_keys=True).encode()).hexdigest()
                try:
                    response = session.post(
                        api.rstrip("/") + path,
                        json={
                            "partner_id": partner_id,
                            "versions": versions,
                            "idempotency_key": "q2:" + identity,
                        },
                        timeout=min(10.0, remaining),
                    )
                except RequestException:
                    response = None
                if response is None or response.status_code >= 500:
                    # The reservation may have committed. Wait for newer authoritative state,
                    # which also arrives on deadline expiry, before proposing either member again.
                    LOG.warning("Q2 reservation outcome unknown for %s; awaiting state", identity)
                    self.awaiting_state.update(versions)
                    self.api_pause_until = time.monotonic() + 1.0
                    return True
                if 200 <= response.status_code < 300:
                    self.awaiting_state.update(versions)
                    return True

                self.failed_pairs[pair] = tuple(versions.values())
                try:
                    code = response.json().get("error", {}).get("code")
                except (ValueError, AttributeError):
                    code = None
                if code == "pair_rejected":
                    self._record_rejected_pair(*pair)
                if response.status_code in (400, 404):
                    LOG.warning("Q2 reservation rejected: HTTP %s (%s)", response.status_code, code)
                if response.status_code in (400, 404, 409, 422):
                    continue
                LOG.warning("Q2 reservation rejected: HTTP %s (%s)", response.status_code, code)
                if response.status_code in (401, 403, 429):
                    self.api_pause_until = time.monotonic() + 1.0
                self.parked.add(rid)
                return True
            if candidates:
                self._enqueue(rid)
            else:
                self.parked.add(rid)
            return True
        return False

    @property
    def active_count(self) -> int:
        return len(self.requests)

    @property
    def pending_count(self) -> int:
        return len(self.queue)
