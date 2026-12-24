"""Facade re-exporting OLTP 3A matching & dispatch operations (0 PostGIS, pure B-Tree)."""

from .matching import (
    EARTH_RADIUS_M,
    _create_trip_outbox_and_schedules,
    _dispatch_retry,
    _j,
    _record_dispatch,
    _write_journal,
    commit_dispatch,
    expire_requests,
    extend_request,
    find_candidates,
    haversine_meters,
    lock_dispatch_key,
    register_ride_request,
    reject_pair,
    reserve_pair,
    start_solo,
)

__all__ = [
    "EARTH_RADIUS_M",
    "commit_dispatch",
    "expire_requests",
    "extend_request",
    "find_candidates",
    "haversine_meters",
    "lock_dispatch_key",
    "register_ride_request",
    "reject_pair",
    "reserve_pair",
    "start_solo",
]
