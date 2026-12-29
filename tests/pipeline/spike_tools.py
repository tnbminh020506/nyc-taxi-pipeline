"""Công cụ cho các ca spike theo bộ chốt đồng hồ (``finalize_spikes``) của Stream 1.

* ``bucket_events``: sinh event ``ride_requested`` để mỗi bucket 15 s của một vùng có đúng số request mong muốn.
* ``model_openings``: mô hình độc lập của quy tắc mới (trung vị 4 bucket trước, đợt đóng sau 4 bucket thấp liên tiếp),
  dùng làm oracle thay vì gọi lại chính code sản phẩm.
* ``seal_worker``: chạy ``finalize_spikes`` ở một tiến trình riêng (spawn), cho ca hai tiến trình chốt cùng lúc.

Chạy thử: ``python tests/pipeline/spike_tools.py`` (in các bucket mà mô hình cho là mở đợt).
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from typing import Dict, Iterable, List

T0 = datetime(2025, 3, 31, 12, 0, tzinfo=timezone.utc)  # 08:00 New York, trùng biên bucket 15 s
STEP = timedelta(seconds=15)
REFERENCE = 4
RECOVERY = 4


def spike_config(tag: str, *, k: float = 2.0, m: int = 5, alpha: float = 0.5) -> dict:
    return {"baseline_scope_id": f"hist{tag}",
            "hyperparameters": {"spike_k": k, "spike_m": m, "spike_ewma_alpha": alpha}}


def bucket_events(feed, zone: int, counts: Iterable[int], *, start: datetime = T0, first_index: int = 0,
                  prefix: str = "r") -> List[dict]:
    """``counts[i]`` request nằm trong bucket thứ ``first_index + i`` kể từ ``start``, cách nhau 50 ms."""
    events = []
    for i, count in enumerate(counts):
        base = start + (first_index + i) * STEP
        events += [feed.ride(f"{prefix}{zone}-{first_index + i}-{n}", base + timedelta(milliseconds=50 * n), zone)
                   for n in range(count)]
    return events


def median_of(values: List[int]) -> Fraction:
    ordered = sorted(values)
    mid = len(ordered) // 2
    return Fraction(ordered[mid]) if len(ordered) % 2 else Fraction(ordered[mid - 1] + ordered[mid], 2)


def model_openings(counts: Dict[int, int], steps: int, k: float, m: int) -> List[dict]:
    """Mô hình quy tắc: ``counts`` là chỉ số bucket → số request (bucket vắng = 0), xét các bucket ``[0, steps)``.

    Trả về danh sách đợt: ``{"opened": i, "closed_at": j hoặc None, "ended": bucket thấp đầu tiên hoặc None}``.
    """
    episodes, active = [], None
    for i in range(steps):
        count = counts.get(i, 0)
        if active is not None:
            threshold = max(m, active["reference"])
            active["recovery"] = active["recovery"] + 1 if count <= threshold else 0
            if active["recovery"] == RECOVERY:
                active["episode"]["closed_at"] = i
                active["episode"]["ended"] = i - (RECOVERY - 1)
                active = None
            continue
        if i >= REFERENCE and count > m:
            reference = median_of([counts.get(i - j, 0) for j in range(REFERENCE, 0, -1)])
            if count > m and count > Fraction(str(k)) * reference:
                episode = {"opened": i, "closed_at": None, "ended": None}
                episodes.append(episode)
                active = {"reference": reference, "recovery": 0, "episode": episode}
    return episodes


# ---------------------------------------------------------------------------
# Đọc kết quả từ kho
# ---------------------------------------------------------------------------
def episodes_in_store(store) -> List[dict]:
    """Mọi đợt spike (cả đang mở lẫn đã đóng) của replay, sắp theo (vùng, bucket mở)."""
    found = store.select("alert", " AND payload->>'alert_type' = 'demand_spike' AND payload->>'replay_id' = %s",
                         (store.replay_id,))
    payloads = [row["payload"] for row in found]
    return sorted(payloads, key=lambda p: (p["zone_id"], p["current_interval_start"]))


def pending_in_store(store) -> List[dict]:
    return [row["payload"] for row in store.select(
        "spike_pending", " AND payload->>'replay_id' = %s ORDER BY event_at, item_key", (store.replay_id,))]


def bucket_index(at_iso: str, start: datetime = T0) -> int:
    return int((datetime.fromisoformat(at_iso) - start) / STEP)


def bucket_table(store) -> Dict[int, Dict[int, int]]:
    """``q1_spike_bucket`` của replay dưới dạng ``{vùng: {chỉ số bucket: requests}}``."""
    from conftest import OLAP_DSN
    from helpers import sql_rows

    table: Dict[int, Dict[int, int]] = {}
    for row in sql_rows(OLAP_DSN, "SELECT zone_id, start_at, requests FROM q1_spike_bucket "
                                  "WHERE scope_id=%s AND replay_id=%s", (store.scope_id, store.replay_id)):
        table.setdefault(row["zone_id"], {})[int((row["start_at"] - T0) / STEP)] = row["requests"]
    return table


# ---------------------------------------------------------------------------
# Tiến trình con
# ---------------------------------------------------------------------------
def ping(_=None) -> int:
    """Gọi trước để tiến trình con nạp xong module (và sản phẩm) rồi mới đo."""
    return 1


def seal_worker(dsn: str, scope: str, replay: str, config: dict, nows_iso: List[str]) -> dict:
    """Chạy ``finalize_spikes`` lần lượt qua các mốc ``nows_iso`` trên một tiến trình riêng."""
    from nyc_taxi_pipeline.pipeline.stream.spike_finalizer import finalize_spikes
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

    store = ReplayStateStore(dsn, scope, replay)
    store.role = "olap"
    began = time.monotonic()
    for now in nows_iso:
        finalize_spikes(store, config, T0, datetime.fromisoformat(now))
    return {"seconds": time.monotonic() - began, "calls": len(nows_iso)}


if __name__ == "__main__":
    demo = {0: 3, 1: 3, 2: 3, 3: 3, 4: 10, 5: 12, 6: 11, 7: 2, 8: 2, 9: 2, 10: 2, 11: 10}
    print(model_openings(demo, 14, 2.0, 5))
