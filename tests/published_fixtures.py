# Dựng bản công bố nhỏ của batch cho test: dòng đúng cột của từng bảng, công bố qua kho staging giả.
#
# Giờ New York ngày thứ Hai 31/03/2025 (EDT); slot 32 là cửa sổ 08:00.
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from nyc_taxi_pipeline.pipeline.batch import published as PB
from nyc_taxi_pipeline.pipeline.batch import staging as S

SCOPE = "replay-demo"
DAY = date(2025, 3, 31)


def at(clock):
    return datetime.fromisoformat(f"2025-03-31T{clock}:00-04:00")


def utc(clock):
    return at(clock).astimezone(timezone.utc)


def baseline(version, zone, slot, all_days, same_weekday, scope=SCOPE):
    return [
        {
            "scope_id": scope, "batch_version": version, "baseline_type": kind, "zone_id": zone, "slot_15m": slot,
            "weekday_key": key, "applies_on": DAY, "request_sum": int(value * 4), "reference_windows": 4,
            "baseline_value": float(value), "history_start": None, "history_end": None, "cutoff": utc("09:00"),
        }
        for kind, key, value in (("all_days", 0, all_days), ("same_weekday", 1, same_weekday))
    ]


def gradients(version, zone, series_end, counts, scope=SCOPE):
    """Chuỗi ``len(counts)`` cửa sổ kết thúc tại ``series_end`` (giờ địa phương)."""
    end = utc(series_end)
    starts = [end - timedelta(minutes=15 * (len(counts) - i)) for i in range(len(counts))]
    rows = [
        {
            "scope_id": scope, "batch_version": version, "zone_id": zone, "business_date": DAY, "series_end": end,
            "pair_index": i, "previous_window_start": starts[i - 1], "previous_count": counts[i - 1],
            "current_window_start": starts[i], "current_count": counts[i],
            "gradient": (counts[i] - counts[i - 1]) / 15, "K": len(counts), "cutoff": end,
        }
        for i in range(1, len(counts))
    ]
    return rows, status(version, zone, series_end, len(counts), scope=scope)


def status(version, zone, series_end, k, reason=None, scope=SCOPE):
    end = utc(series_end)
    return {
        "scope_id": scope, "batch_version": version, "zone_id": zone, "business_date": DAY, "series_end": end,
        "K": k, "status": "ok" if reason is None else "insufficient_data", "reason": reason, "cutoff": end,
    }


def daily(version, zone, trips, active, day=DAY, scope=SCOPE):
    return {
        "scope_id": scope, "batch_version": version, "zone_id": zone, "business_date": day, "cutoff": utc("09:00"),
        "pickup_trip_sum": trips, "active_window_count": active,
        "average_pickup_trips": trips / active if active else None, "is_day_final": False,
        "covered_window_count": 36, "expected_window_count": 36, "coverage_status": "complete",
    }


def publish(repository, version, baselines=(), gradient_rows=(), series=(), daily_rows=(), scope=SCOPE,
            b_status="succeeded"):
    repository.begin_batch_run(scope, version, {
        "input_snapshot_id": version, "cutoff": at("09:00"), "snapshot_cutoff": at("09:00"),
        "archive_offset_ranges": [{"topic": "taxi-events", "partition": 0, "offset_start": 0, "offset_end": 5}],
        "admission_policy_version": "watermark-1", "coverage": {"status": "pending", "reason": 'có "nháy", phẩy'},
    })
    repository.stage_baselines(scope, version, list(baselines))
    repository.stage_gradients(scope, version, list(gradient_rows), list(series))
    repository.stage_daily_pickups(scope, version, list(daily_rows))
    repository.publish_batch_run(scope, version, {"B1": b_status, "B2": b_status, "B3": b_status}, [])


def write_output(spark, directory, version, fmt="csv", **tables):
    """Công bố rồi ghi ra ``directory`` đúng như ``run_batch.py cycle``."""
    repository = S.InMemoryStagingRepository()
    publish(repository, version, **tables)
    scope = tables.get("scope", SCOPE)
    PB.write_published(spark, PB.published_tables(repository, scope, version), str(directory), fmt)


def published_run(seq, version, **tables):
    """``PublishedRun`` dựng thẳng, không qua file."""
    repository = S.InMemoryStagingRepository()
    publish(repository, version, **tables)
    scope = tables.get("scope", SCOPE)
    gradient_rows, series = repository.published_gradients(scope, version)
    return PB.PublishedRun(
        seq, repository.batch_run(scope, version), repository.published_baselines(scope, version), gradient_rows,
        series, repository.published_daily_pickups(scope, version),
    )
