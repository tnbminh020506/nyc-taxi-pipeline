"""In-memory Timing Wheel / Min-Heap dropoff simulator (0 DB poll on hot path)."""
from __future__ import annotations

import heapq
import logging
import math
from collections import deque
from datetime import datetime, timedelta

from ..common import aware_time
from ..kafka_publisher import event_key

LOG = logging.getLogger(__name__)


class InMemoryDropoffWheel:
    """Schedule and emit simulated ``dropoff_completed`` events purely in RAM.

    Correlates ``dispatch_committed`` plans (from Kafka ``state`` topic) with
    Kafka-acknowledged ``pickup_completed`` events (from Kafka ``raw`` topic),
    and deduplicates against already observed ``dropoff_completed`` events so
    process restarts recover purely from Kafka with zero OLTP DB polling.
    """

    def __init__(self, *, max_history: int = 200_000) -> None:
        self._max_history = max(1000, int(max_history))
        self._plans: dict[str, dict] = {}
        self._acked_pickups: set[str] = set()
        self._acked_order: deque[str] = deque()
        self._scheduled_trips: set[str] = set()
        self._scheduled_trips_order: deque[str] = deque()
        self._emitted_event_ids: set[str] = set()
        self._emitted_order: deque[str] = deque()
        self._scheduled_ids: set[str] = set()
        self._scheduled_ids_order: deque[str] = deque()
        self._heap: list[tuple[float, str, dict]] = []

    def _add_bounded(self, target_set: set[str], order_q: deque[str], value: str) -> None:
        if value in target_set:
            return
        target_set.add(value)
        order_q.append(value)
        while len(order_q) > self._max_history:
            oldest = order_q.popleft()
            target_set.discard(oldest)

    def register_committed(self, pickup_payload: dict) -> int:
        """Cache demo dropoff plan from ``dispatch_committed``; arm if pickup already acked."""
        trip_id = pickup_payload.get("trip_id")
        if not trip_id:
            return 0
        self._plans[trip_id] = pickup_payload
        if trip_id in self._acked_pickups:
            return self._arm_trip(trip_id)
        return 0

    def confirm_pickup(self, pickup_event: dict) -> int:
        """Confirm Kafka publication of ``pickup_completed``; arm wheel if plan cached."""
        trip_id = pickup_event.get("trip_id")
        if not trip_id:
            return 0
        self._add_bounded(self._acked_pickups, self._acked_order, trip_id)
        if trip_id in self._plans:
            return self._arm_trip(trip_id)
        return 0

    def mark_emitted(self, event_id: str) -> None:
        """Record an already-published ``dropoff_completed`` event ID (for restart replay)."""
        if event_id:
            self._add_bounded(self._emitted_event_ids, self._emitted_order, event_id)

    def _arm_trip(self, trip_id: str) -> int:
        if trip_id in self._scheduled_trips:
            self._plans.pop(trip_id, None)
            return 0
        payload = self._plans.pop(trip_id, None)
        if not payload:
            return 0
        self._add_bounded(self._scheduled_trips, self._scheduled_trips_order, trip_id)
        started_at = aware_time(payload["picked_up_at"])
        armed = 0
        for member in payload.get("demo_plan", []):
            raw_event = member.get("event") or {}
            scheduled_id = raw_event.get("scheduled_event_id")
            event_id = raw_event.get("event_id")
            duration = member.get("duration")
            if not scheduled_id or not event_id:
                LOG.warning("Skipping invalid dropoff plan for trip %s: missing IDs", trip_id)
                continue
            if event_id in self._emitted_event_ids or scheduled_id in self._scheduled_ids:
                continue
            if type(duration) not in (int, float) or not math.isfinite(duration) or duration < 0:
                LOG.warning("Quarantining invalid duration %r for %s", duration, scheduled_id)
                continue
            due = aware_time(raw_event["completed_at"])
            if due != started_at + timedelta(seconds=duration):
                LOG.warning("Quarantining mismatched due_at for %s", scheduled_id)
                continue
            event = {
                **raw_event,
                "event_type": "dropoff_completed",
                "source_kind": "simulator",
                "schema_version": 2,
                "event_at": due.isoformat(),
                "completed_at": due.isoformat(),
            }
            try:
                event_key(event)
            except (ValueError, KeyError, OverflowError) as error:
                LOG.warning("Quarantining invalid dropoff event %s: %s", scheduled_id, error)
                continue
            self._add_bounded(self._scheduled_ids, self._scheduled_ids_order, scheduled_id)
            heapq.heappush(self._heap, (due.timestamp(), scheduled_id, event))
            armed += 1
        return armed

    def emit_due(self, now: datetime, publisher, *, limit: int = 500) -> int:
        """Pop all due entries (``due_at <= now``) from RAM heap and publish to Kafka."""
        now_ts = aware_time(now).timestamp()
        emitted = 0
        while self._heap and emitted < limit and self._heap[0][0] <= now_ts:
            _, _, event = self._heap[0]
            event_id = event["event_id"]
            if event_id in self._emitted_event_ids:
                heapq.heappop(self._heap)
                continue
            publisher.publish(event)
            heapq.heappop(self._heap)
            self._add_bounded(self._emitted_event_ids, self._emitted_order, event_id)
            emitted += 1
        return emitted

    def due_count(self, now: datetime) -> int:
        now_ts = aware_time(now).timestamp()
        return sum(
            1 for due_ts, _, ev in self._heap
            if due_ts <= now_ts and ev["event_id"] not in self._emitted_event_ids
        )

    @property
    def pending_count(self) -> int:
        return sum(1 for _, _, ev in self._heap if ev["event_id"] not in self._emitted_event_ids)
