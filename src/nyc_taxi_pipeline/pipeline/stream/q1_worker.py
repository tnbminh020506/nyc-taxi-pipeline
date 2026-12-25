"""Facade re-exporting Stream 1 (Baseline + Spike) and Stream 2 (Traffic + Serving 60m)."""

from .stream_s1_alerts import process_s1_events, run_s1_partition
from .stream_s2_traffic import (
    SERVING_WINDOW,
    WAIT_INTERVAL,
    WAIT_POLICY,
    evict_serving_60m,
    expire_pending,
    process_s2_events,
    run_s2_partition,
)

__all__ = [
    "SERVING_WINDOW",
    "WAIT_INTERVAL",
    "WAIT_POLICY",
    "evict_serving_60m",
    "expire_pending",
    "process_s1_events",
    "process_s2_events",
    "run_s1_partition",
    "run_s2_partition",
]
