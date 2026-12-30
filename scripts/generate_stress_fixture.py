"""Generate deterministic sustained high-volume multi-window benchmark fixtures.

Usage:
    # Level 1 default (checked into data/fixtures/case-09, ~24k events across 4 windows):
    python scripts/generate_stress_fixture.py

    # Level 2 example (~180k events across 6 windows for 1x local stress testing):
    python scripts/generate_stress_fixture.py --out data/fixtures/case-09-l2 --windows 6 --trips-per-window 8800 --recommended-speed 1
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT, ROOT / "src"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from nyc_taxi_pipeline.pipeline.batch.window_summary import (
    COUNT_COLUMNS,
    WindowCountConfig,
    compute_window_counts_local,
)
from nyc_taxi_pipeline.shared import events as E

WINDOW_SECONDS = 900
FIRST_ZONE = 161
EVENT_ORDER = {
    E.RIDE_REQUESTED: 0,
    E.PICKUP_COMPLETED: 1,
    E.DROPOFF_COMPLETED: 2,
}
DEFAULT_LAT_LON = {
    "pickup_lat": 40.758,
    "pickup_lon": -73.9855,
    "dropoff_lat": 40.7614,
    "dropoff_lon": -73.9776,
}


def _iso(dt: datetime) -> str:
    return dt.isoformat(timespec="seconds")


def _case_prefix(case: str) -> str:
    digits = "".join(ch for ch in case if ch.isdigit())
    if digits:
        return f"c{digits.zfill(2)}"
    return case.replace("-", "")[:6]


def _pick_zone(rng: random.Random, zones: list[int], hot_share: float) -> int:
    hot_zone = zones[0]
    cold_zones = zones[1:]
    if not cold_zones or rng.random() < hot_share:
        return hot_zone
    return rng.choice(cold_zones)


def _pick_other_zone(rng: random.Random, zones: list[int], exclude: int, hot_share: float) -> int:
    if len(zones) <= 1:
        return exclude
    for _ in range(16):
        candidate = _pick_zone(rng, zones, hot_share)
        if candidate != exclude:
            return candidate
    return next(z for z in zones if z != exclude)


def _weighted_offsets(rng: random.Random, count: int, max_offset: int) -> list[int]:
    """Assign dense sustained offsets covering every second in [0, max_offset) plus 3x bursts."""
    burst_windows = ((240, 250), (600, 610))
    offsets: list[int] = []
    if count >= max_offset:
        offsets.extend(range(max_offset))
        remaining = count - max_offset
    else:
        remaining = count
    if remaining > 0:
        population = list(range(max_offset))
        weights = [
            3.0 if any(lo <= s < hi for lo, hi in burst_windows) else 1.0
            for s in population
        ]
        offsets.extend(rng.choices(population, weights=weights, k=remaining))
    rng.shuffle(offsets)
    return offsets


def _independent_tally(
    events: list[dict[str, Any]],
    start: datetime,
    windows: int,
    hot_zone: int,
) -> tuple[dict[str, dict[str, int]], dict[str, dict[str, int]]]:
    """Independent ground-truth accumulator matching batch_window_counts semantics."""
    start_epoch = int(start.timestamp())
    end_epoch = start_epoch + windows * WINDOW_SECONDS

    def win_idx(iso_ts: str) -> int | None:
        epoch = int(datetime.fromisoformat(iso_ts).timestamp())
        if start_epoch <= epoch < end_epoch:
            return (epoch - start_epoch) // WINDOW_SECONDS
        return None

    global_counts = [dict.fromkeys(COUNT_COLUMNS, 0) for _ in range(windows)]
    zone_counts = [defaultdict(lambda: dict.fromkeys(COUNT_COLUMNS, 0)) for _ in range(windows)]

    pickups: dict[str, dict[str, Any]] = {}
    dropoffs_by_trip: dict[str, list[dict[str, Any]]] = defaultdict(list)

    for ev in events:
        etype = ev["event_type"]
        if etype == E.RIDE_REQUESTED:
            idx = win_idx(ev["requested_at"])
            if idx is not None:
                global_counts[idx]["request_count"] += 1
                zone_counts[idx][int(ev["pickup_zone_id"])]["request_count"] += 1
        elif etype == E.PICKUP_COMPLETED:
            pickups[ev["trip_id"]] = ev
            idx = win_idx(ev["picked_up_at"])
            if idx is not None:
                z = int(ev["pickup_zone_id"])
                global_counts[idx]["pickup_trip_count"] += 1
                zone_counts[idx][z]["pickup_trip_count"] += 1
                if len(set(ev["request_ids"])) == 2:
                    global_counts[idx]["shared_trip_count"] += 1
                    zone_counts[idx][z]["shared_trip_count"] += 1
        elif etype == E.DROPOFF_COMPLETED:
            dropoffs_by_trip[ev["trip_id"]].append(ev)

    for trip_id, pickup in pickups.items():
        members = set(pickup["request_ids"])
        drops = [d for d in dropoffs_by_trip.get(trip_id, ()) if d["request_id"] in members]
        for d in drops:
            idx = win_idx(d["completed_at"])
            if idx is not None:
                global_counts[idx]["dropoff_request_count"] += 1
                zone_counts[idx][int(d["dropoff_zone_id"])]["dropoff_request_count"] += 1
        if len(drops) != len(members):
            continue
        last_at = max(datetime.fromisoformat(d["completed_at"]) for d in drops)
        idx = win_idx(_iso(last_at))
        if idx is None:
            continue
        global_counts[idx]["completed_trip_count"] += 1
        final_zones = {
            int(d["dropoff_zone_id"])
            for d in drops
            if datetime.fromisoformat(d["completed_at"]) == last_at
        }
        for z in final_zones:
            zone_counts[idx][z]["completed_trip_count"] += 1

    global_by_window = {f"w{i}": global_counts[i] for i in range(windows)}
    hot_zone_by_window = {f"w{i}": dict(zone_counts[i][hot_zone]) for i in range(windows)}
    return global_by_window, hot_zone_by_window


def _compute_local_window_truth(
    events: list[dict[str, Any]],
    start: datetime,
    windows: int,
    zones: list[int],
    case: str,
    hot_zone: int,
) -> tuple[dict[str, dict[str, int]], dict[str, dict[str, int]]]:
    """Compute per-window counts via compute_window_counts_local for exact parity verification."""
    events_by_kind: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for ev in events:
        events_by_kind[ev["event_type"]].append(ev)

    start_utc = start.astimezone(timezone.utc)
    global_by_window: dict[str, dict[str, int]] = {}
    hot_zone_by_window: dict[str, dict[str, int]] = {}

    for i in range(windows):
        cutoff_utc = start_utc + timedelta(seconds=(i + 1) * WINDOW_SECONDS)
        covered = [int((start_utc + timedelta(seconds=j * WINDOW_SECONDS)).timestamp()) for j in range(i + 1)]
        result = compute_window_counts_local(
            events_by_kind,
            covered,
            scope_id=case,
            replay_id=case,
            config=WindowCountConfig(
                scope_id=case,
                batch_version=f"gen-w{i}",
                cutoff=cutoff_utc,
                range_start=start_utc,
                only_latest=True,
            ),
            zones=zones,
        )
        assert result.global_counts is not None, f"Missing global_counts for window w{i}"
        global_by_window[f"w{i}"] = {k: int(result.global_counts[k]) for k in COUNT_COLUMNS}
        hot_row = next(r for r in result.staged_rows if r["zone_id"] == hot_zone)
        hot_zone_by_window[f"w{i}"] = {k: int(hot_row[k]) for k in COUNT_COLUMNS}

    return global_by_window, hot_zone_by_window


def generate_events(
    *,
    case: str,
    start: datetime,
    windows: int,
    trips_per_window: int,
    zones: list[int],
    hot_zone_share: float,
    seed: int,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rng = random.Random(seed)
    prefix = _case_prefix(case)
    all_events: list[dict[str, Any]] = []
    req_seq = 0
    trip_seq = 0
    ev_seq = 0
    tie_shared_trips = 0
    cross_window_trips = 0
    total_shared_trips = 0

    def next_ev_id() -> str:
        nonlocal ev_seq
        ev_seq += 1
        return f"{prefix}-e{ev_seq:06d}"

    def make_request(rid: str, at: datetime, pz: int, dz: int, dur_s: int) -> dict[str, Any]:
        ts = _iso(at)
        return {
            "schema_version": 2,
            "event_id": next_ev_id(),
            "event_type": E.RIDE_REQUESTED,
            "scope_id": case,
            "replay_id": case,
            "request_id": rid,
            "event_at": ts,
            "requested_at": ts,
            "pickup_zone_id": pz,
            "dropoff_zone_id": dz,
            **DEFAULT_LAT_LON,
            "source_duration_seconds": dur_s,
            "match_eligible": False,
        }

    def make_pickup(
        tid: str, rids: list[str], at: datetime, pz: int, mode: str
    ) -> dict[str, Any]:
        ts = _iso(at)
        return {
            "schema_version": 2,
            "event_id": next_ev_id(),
            "event_type": E.PICKUP_COMPLETED,
            "scope_id": case,
            "replay_id": case,
            "trip_id": tid,
            "request_ids": rids,
            "dropoff_ordered": False,
            "event_at": ts,
            "picked_up_at": ts,
            "pickup_zone_id": pz,
            "source_kind": "dispatch",
            "trip_mode": mode,
        }

    def make_dropoff(tid: str, rid: str, at: datetime, dz: int) -> dict[str, Any]:
        ts = _iso(at)
        return {
            "schema_version": 2,
            "event_id": next_ev_id(),
            "event_type": E.DROPOFF_COMPLETED,
            "scope_id": case,
            "replay_id": case,
            "trip_id": tid,
            "request_id": rid,
            "event_at": ts,
            "completed_at": ts,
            "dropoff_zone_id": dz,
            "source_kind": "simulator",
        }

    for w_idx in range(windows):
        w_start = start + timedelta(seconds=w_idx * WINDOW_SECONDS)
        shared_n = round(trips_per_window * 0.20)
        cross_n = round(trips_per_window * 0.10) if w_idx < windows - 1 else 0
        solo_n = trips_per_window - shared_n - cross_n
        in_window_n = solo_n + shared_n

        offsets = _weighted_offsets(rng, in_window_n, 840)
        # Ensure shared trips stay strictly inside [0, 825) so both dropoffs settle in w_idx.
        safe_offsets = [s for s in offsets if s < 825]
        late_offsets = [s for s in offsets if s >= 825]
        if len(safe_offsets) < shared_n:
            raise ValueError(
                f"Not enough safe offsets ({len(safe_offsets)}) for {shared_n} shared trips; "
                "increase --trips-per-window."
            )
        shared_offsets = safe_offsets[:shared_n]
        solo_offsets = safe_offsets[shared_n:] + late_offsets
        assert len(solo_offsets) == solo_n

        for offset_s in solo_offsets:
            req_seq += 1
            trip_seq += 1
            rid = f"r-{req_seq:06d}"
            tid = f"t-{trip_seq:06d}"
            pz = _pick_zone(rng, zones, hot_zone_share)
            dz = _pick_zone(rng, zones, hot_zone_share)
            req_at = w_start + timedelta(seconds=offset_s)
            pickup_at = req_at + timedelta(seconds=rng.randint(5, 15))
            dur_s = rng.randint(15, 45)
            dropoff_at = pickup_at + timedelta(seconds=dur_s)
            all_events.append(make_request(rid, req_at, pz, dz, dur_s))
            all_events.append(make_pickup(tid, [rid], pickup_at, pz, E.TRIP_SOLO))
            all_events.append(make_dropoff(tid, rid, dropoff_at, dz))

        for s_idx, offset_s in enumerate(shared_offsets):
            req_seq += 1
            rid1 = f"r-{req_seq:06d}"
            req_seq += 1
            rid2 = f"r-{req_seq:06d}"
            trip_seq += 1
            tid = f"t-{trip_seq:06d}"
            total_shared_trips += 1

            pz = _pick_zone(rng, zones, hot_zone_share)
            dz1 = _pick_zone(rng, zones, hot_zone_share)
            req1_at = w_start + timedelta(seconds=offset_s)
            req2_at = req1_at + timedelta(seconds=rng.randint(1, 5))
            pickup_at = req2_at + timedelta(seconds=rng.randint(5, 12))

            if s_idx % 4 == 0:
                tie_shared_trips += 1
                dz2 = _pick_other_zone(rng, zones, dz1, hot_zone_share)
                dur = rng.randint(20, 45)
                drop1_at = pickup_at + timedelta(seconds=dur)
                drop2_at = drop1_at
            else:
                dz2 = _pick_zone(rng, zones, hot_zone_share)
                drop1_at = pickup_at + timedelta(seconds=rng.randint(15, 35))
                drop2_at = drop1_at + timedelta(seconds=rng.randint(5, 20))

            all_events.append(
                make_request(rid1, req1_at, pz, dz1, int((drop1_at - pickup_at).total_seconds()))
            )
            all_events.append(
                make_request(rid2, req2_at, pz, dz2, int((drop2_at - pickup_at).total_seconds()))
            )
            all_events.append(make_pickup(tid, [rid1, rid2], pickup_at, pz, E.TRIP_SHARED))
            all_events.append(make_dropoff(tid, rid1, drop1_at, dz1))
            all_events.append(make_dropoff(tid, rid2, drop2_at, dz2))

        for _ in range(cross_n):
            req_seq += 1
            trip_seq += 1
            cross_window_trips += 1
            rid = f"r-{req_seq:06d}"
            tid = f"t-{trip_seq:06d}"
            pz = _pick_zone(rng, zones, hot_zone_share)
            dz = _pick_zone(rng, zones, hot_zone_share)
            req_at = w_start + timedelta(seconds=rng.randint(780, 875))
            pickup_at = req_at + timedelta(seconds=rng.randint(5, 15))
            dropoff_at = w_start + timedelta(seconds=WINDOW_SECONDS + rng.randint(10, 120))
            dur_s = int((dropoff_at - pickup_at).total_seconds())
            all_events.append(make_request(rid, req_at, pz, dz, dur_s))
            all_events.append(make_pickup(tid, [rid], pickup_at, pz, E.TRIP_SOLO))
            all_events.append(make_dropoff(tid, rid, dropoff_at, dz))

    all_events.sort(
        key=lambda e: (datetime.fromisoformat(e["event_at"]), EVENT_ORDER[e["event_type"]], e["event_id"])
    )

    # Trailing sentinel 1s past range.end (matches case-04 / case-05 convention).
    range_end = start + timedelta(seconds=windows * WINDOW_SECONDS)
    sentinel_at = _iso(range_end + timedelta(seconds=1))
    sentinel = {
        "schema_version": 2,
        "event_id": f"{prefix}-next",
        "event_type": E.RIDE_REQUESTED,
        "scope_id": case,
        "replay_id": case,
        "request_id": "r-next",
        "event_at": sentinel_at,
        "requested_at": sentinel_at,
        "pickup_zone_id": zones[0],
        "dropoff_zone_id": zones[1] if len(zones) > 1 else zones[0],
        **DEFAULT_LAT_LON,
        "source_duration_seconds": 120,
        "match_eligible": False,
    }
    all_events.append(sentinel)

    stats = {
        "shared_trips": total_shared_trips,
        "tie_shared_trips": tie_shared_trips,
        "cross_window_trips": cross_window_trips,
        "counted_events": len(all_events) - 1,
        "total_events": len(all_events),
    }
    return all_events, stats


def _build_history(start: datetime, windows: int, zones: list[int]) -> list[dict[str, Any]]:
    history_start = start - timedelta(days=7)
    rows: list[dict[str, Any]] = []
    for i in range(windows):
        slot_dt = history_start + timedelta(seconds=i * WINDOW_SECONDS)
        day_str = slot_dt.date().isoformat()
        slot_15m = slot_dt.hour * 4 + slot_dt.minute // 15
        for z in zones:
            rows.append(
                {
                    "day": day_str,
                    "zone_id": z,
                    "slot_15m": slot_15m,
                    "requests": 400 if z == zones[0] else 60,
                }
            )
    return rows


def _build_readme(
    *,
    case: str,
    start: datetime,
    end: datetime,
    windows: int,
    trips_per_window: int,
    zones: list[int],
    hot_zone_share: float,
    seed: int,
    recommended_speed: int,
    stats: dict[str, Any],
) -> str:
    return (
        f"# {case} — W7 Sustained High-Volume Multi-Window Stress\n\n"
        f"Fixture sinh tự động bằng `scripts/generate_stress_fixture.py` (seed `{seed}`).\n\n"
        f"- **Khung thời gian**: `{_iso(start)}` → `{_iso(end)}` ({windows} cửa sổ 15 phút: `w0..w{windows - 1}`)\n"
        f"- **Tốc độ khuyến nghị**: `{recommended_speed}x`\n"
        f"- **Quy mô**: `{stats['counted_events']}` sự kiện trong khung + 1 sentinel = **`{stats['total_events']}`** sự kiện "
        f"(`{trips_per_window}` trip/cửa sổ)\n"
        f"- **Vùng**: {len(zones)} zone (`{zones[0]}..{zones[-1]}`), hot zone `{zones[0]}` chiếm ~{int(round(hot_zone_share * 100))}%\n"
        f"- **Cơ cấu trip**: ~70% solo trong cửa sổ, ~20% shared 2 khách (`{stats['shared_trips']}` trip, "
        f"trong đó `{stats['tie_shared_trips']}` trip trả đồng thời 2 zone khác nhau), "
        f"~10% xuyên cửa sổ (`{stats['cross_window_trips']}` trip)\n"
        f"- **Phân bố thời gian**: rải liên tục trên từng giây `[0, 840)` mỗi cửa sổ + 2 burst 3× tại `+04:00..+04:10` và `+10:00..+10:10`\n\n"
        f"## Sinh lại Mức 2 (tải nặng hơn cho stress 1× cục bộ)\n\n"
        f"```powershell\n"
        f".\\.venv\\Scripts\\python.exe scripts/generate_stress_fixture.py `\n"
        f"  --out data/fixtures/case-09-l2 --windows 6 --trips-per-window 8800 --recommended-speed 1\n"
        f"```\n"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path("data/fixtures/case-09"))
    parser.add_argument("--case", default="case-09")
    parser.add_argument("--start", default="2025-01-20T08:00:00-05:00")
    parser.add_argument("--windows", type=int, default=4)
    parser.add_argument("--trips-per-window", type=int, default=1760)
    parser.add_argument("--zones", type=int, default=20)
    parser.add_argument("--hot-zone-share", type=float, default=0.30)
    parser.add_argument("--seed", type=int, default=20250120)
    parser.add_argument("--recommended-speed", type=int, default=10)
    args = parser.parse_args(argv)

    start = datetime.fromisoformat(args.start)
    if start.utcoffset() is None:
        parser.error("--start must include timezone offset")
    if args.windows < 1 or args.trips_per_window < 1 or args.zones < 2:
        parser.error("--windows, --trips-per-window must be >= 1 and --zones >= 2")
    if not (0.0 <= args.hot_zone_share <= 1.0):
        parser.error("--hot-zone-share must be between 0.0 and 1.0")

    zones = list(range(FIRST_ZONE, FIRST_ZONE + args.zones))
    end = start + timedelta(seconds=args.windows * WINDOW_SECONDS)
    out_dir = args.out if args.out.is_absolute() else ROOT / args.out
    out_dir.mkdir(parents=True, exist_ok=True)

    events, stats = generate_events(
        case=args.case,
        start=start,
        windows=args.windows,
        trips_per_window=args.trips_per_window,
        zones=zones,
        hot_zone_share=args.hot_zone_share,
        seed=args.seed,
    )

    ind_global, ind_hot = _independent_tally(events, start, args.windows, zones[0])
    loc_global, loc_hot = _compute_local_window_truth(
        events, start, args.windows, zones, args.case, zones[0]
    )
    if ind_global != loc_global:
        raise AssertionError(
            f"Global count mismatch between independent tally and compute_window_counts_local:\n"
            f"  independent={ind_global}\n  local={loc_global}"
        )
    if ind_hot != loc_hot:
        raise AssertionError(
            f"Hot zone {zones[0]} mismatch between independent tally and compute_window_counts_local:\n"
            f"  independent={ind_hot}\n  local={loc_hot}"
        )

    expected = {
        "case": args.case,
        "workload": "W7-Sustained-High-Volume-Multi-Window",
        "recommended_speed": args.recommended_speed,
        "range": {"start": _iso(start), "end": _iso(end)},
        "windows_count": args.windows,
        "total_events": stats["total_events"],
        "reconciliation_status_all_windows": "equal",
        "global_by_window": loc_global,
        "hot_zone_161_by_window": loc_hot,
    }

    with (out_dir / "events.jsonl").open("w", encoding="utf-8", newline="\n") as f:
        for ev in events:
            f.write(json.dumps(ev, separators=(",", ":")) + "\n")

    with (out_dir / "expected.json").open("w", encoding="utf-8", newline="\n") as f:
        json.dump(expected, f, indent=2)
        f.write("\n")

    with (out_dir / "history.json").open("w", encoding="utf-8", newline="\n") as f:
        json.dump(_build_history(start, args.windows, zones), f, indent=2)
        f.write("\n")

    with (out_dir / "taxi_zone_lookup.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["LocationID", "Borough", "Zone", "service_zone"])
        for z in zones:
            writer.writerow([z, "Manhattan", f"Zone {z}", "Yellow Zone"])

    readme = _build_readme(
        case=args.case,
        start=start,
        end=end,
        windows=args.windows,
        trips_per_window=args.trips_per_window,
        zones=zones,
        hot_zone_share=args.hot_zone_share,
        seed=args.seed,
        recommended_speed=args.recommended_speed,
        stats=stats,
    )
    (out_dir / "README.md").write_text(readme, encoding="utf-8")

    size_mb = (out_dir / "events.jsonl").stat().st_size / (1024 * 1024)
    print(
        f"Generated {args.case} at {out_dir}: "
        f"{stats['total_events']} events ({size_mb:.2f} MiB), "
        f"{args.windows} windows, {stats['shared_trips']} shared ({stats['tie_shared_trips']} tied), "
        f"{stats['cross_window_trips']} cross-window"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
