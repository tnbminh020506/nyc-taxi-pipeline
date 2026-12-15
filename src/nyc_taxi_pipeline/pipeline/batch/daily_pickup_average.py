# 2.2 · Batch 3: trung bình lượt đón trong ngày.
# Guide: docs/guide/pipeline/07-daily-pickups.md; docs/guide/contracts.md (daily_pickup_averages)
#
# Đã có: hàm tính lõi và stage qua pipeline/batch/staging.py. pipeline/batch/orchestrator.py nối với
# archive và công bố.
# TODO (task sau):
# - Chờ chốt B8 (cột độ phủ) và G5 (is_day_final); hiện làm theo cột Đề xuất.
"""Spark Batch: trung bình số trip đón trên các cửa sổ có hoạt động của ngày hiện tại.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.daily_pickup_average``

Đầu vào là nhánh ``pickups`` của ``router.route_events`` chạy trên DataFrame tĩnh (một trip một
``pickup_completed``, trip ghép cũng đếm một lần). Chỉ phục vụ dashboard, không kích hoạt cảnh báo.

Cách tính, cho mỗi vùng trong ngày hiện tại ``d`` (:func:`common.current_day`)
-----------------------------------------------------------------------------
* Cửa sổ dùng được: đã chốt (``window_end <= cutoff``), đủ độ phủ và thuộc ngày ``d``.
* ``P(w)``: số trip đón trong ``w``; ``A`` gồm các cửa sổ dùng được có ``P > 0``.
* ``pickup_trip_sum = sum(P)`` trên ``A``; ``active_window_count = |A|``;
  ``average_pickup_trips = pickup_trip_sum / active_window_count``, ``|A| = 0`` thì NULL.
* Pickup trong cửa sổ đã chốt nhưng **không đủ độ phủ** bị bỏ (đếm ``pickups_dropped_uncovered``).

Cột độ phủ (đề xuất B8, **chưa có trong contracts.md**)
-------------------------------------------------------
* ``covered_window_count``: số cửa sổ dùng được.
* ``expected_window_count``: số cửa sổ đã chốt của ngày ``d``, từ 00:00 đến hết ``W_last``, theo thời
  gian tuyệt đối (ngày đủ có 96, ngày tiến giờ 92, ngày lùi giờ 100).
* ``coverage_status``: ``complete`` khi hai số bằng nhau, ``none`` khi không có cửa sổ dùng được,
  còn lại ``partial``.

``is_day_final`` (G5): ``cutoff`` đã tới 00:00 ngày sau ``d`` và ``coverage_status = complete``. Vì
``d`` là ngày của cửa sổ đã chốt cuối, chỉ lần chạy có ``cutoff`` trong [00:00, 00:15) mới tạo được
dòng final của ngày vừa kết thúc.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import common as C
from nyc_taxi_pipeline.pipeline.batch.staging import BatchStagingRepository
from nyc_taxi_pipeline.shared import events as E

PICKED_UP_AT = E.EVENT_TIME_COLUMN[E.PICKUP_COMPLETED]
TRIP_KEY = E.BUSINESS_KEY[E.PICKUP_COMPLETED]  # (replay_id, trip_id)

COVERAGE_COMPLETE = "complete"
COVERAGE_PARTIAL = "partial"
COVERAGE_NONE = "none"

DAILY_SCHEMA = T.StructType(
    [
        T.StructField("scope_id", T.StringType()),
        T.StructField("batch_version", T.StringType()),
        T.StructField("zone_id", T.IntegerType()),
        T.StructField("business_date", T.DateType()),
        T.StructField("cutoff", T.TimestampType()),
        T.StructField("pickup_trip_sum", T.LongType()),
        T.StructField("active_window_count", T.LongType()),
        T.StructField("average_pickup_trips", T.DoubleType()),
        T.StructField("is_day_final", T.BooleanType()),
        T.StructField("covered_window_count", T.IntegerType()),
        T.StructField("expected_window_count", T.IntegerType()),
        T.StructField("coverage_status", T.StringType()),
    ]
)
DAILY_COLUMNS = tuple(DAILY_SCHEMA.fieldNames())


@dataclass(frozen=True)
class DailyPickupConfig:
    """Tham số của một lần chạy Batch 3."""

    scope_id: str
    batch_version: str
    cutoff: datetime

    def __post_init__(self) -> None:
        C.validate_run(self.scope_id, self.batch_version, self.cutoff)


@dataclass
class DailyPickupResult:
    """``status`` là trạng thái B3: ``succeeded`` khi ngày ``d`` có ít nhất một cửa sổ dùng được.

    ``rows`` trả về **đã được cache**. Nơi gọi (orchestrator) gọi :meth:`release` sau khi stage xong;
    :func:`stage_daily_pickups` không tự giải phóng.
    """

    rows: DataFrame
    status: str
    quality: Dict[str, Any]
    scope_id: str
    batch_version: str

    def release(self) -> None:
        """Bỏ cache của ``rows``. Dùng ``rows`` sau đó sẽ phải tính lại từ nguồn."""
        self.rows.unpersist()


def compute_daily_pickups(
    pickups: DataFrame,
    covered_windows: DataFrame,
    config: DailyPickupConfig,
    zones: Optional[Sequence[int]] = None,
    zone_source: str = C.ZONES_FROM_ARGUMENT,
) -> DailyPickupResult:
    """Tính một dòng cho mỗi vùng. Không tự đọc nguồn.

    ``pickups`` có các cột của nhánh ``pickups`` (``replay_id``, ``trip_id``, ``picked_up_at``,
    ``pickup_zone_id``, ``scope_id``). Khử trùng lại theo ``(replay_id, trip_id)``. ``zones`` bỏ trống
    thì lấy vùng có trong ``pickups``; muốn mọi vùng phải truyền vào.
    """
    spark = pickups.sparkSession
    P.ensure_business_timezone(spark)
    reason = C.reason_column(pickups, PICKED_UP_AT, P.PICKUP_ZONE_ID, TRIP_KEY, table="pickup")
    C.check_scope(pickups, config.scope_id, reason)
    events = C.unique_events(pickups, PICKED_UP_AT, P.PICKUP_ZONE_ID, TRIP_KEY, reason)
    zone_df, zone_count, zone_source = C.zone_grid(events.rows, zones, zone_source)
    # B3 reads the coverage grid once. B2 owns the cache when they run together.
    windows = C.window_table(covered_windows)

    day = C.current_day(spark, config.cutoff)
    expected = day.closed_window_starts()
    usable = C.covered_epochs(windows, day.day_start, day.last_end)
    if len(usable) == len(expected):
        coverage_status = COVERAGE_COMPLETE
    elif not usable:
        coverage_status = COVERAGE_NONE
    else:
        coverage_status = COVERAGE_PARTIAL
    is_final = config.cutoff.timestamp() >= day.next_day_start and coverage_status == COVERAGE_COMPLETE

    usable_table = C.timestamps_table(spark, usable).withColumn("usable", F.lit(True))
    marked = events.rows.join(usable_table, P.WINDOW_START, "left").join(
        zone_df.withColumn("listed", F.lit(True)), C.ZONE_ID, "left"
    )
    start_epoch = F.unix_timestamp(F.col(P.WINDOW_START))
    in_day = (start_epoch >= day.day_start) & (start_epoch < day.last_end)  # đã chốt, thuộc ngày d
    is_usable = F.col("usable").isNotNull()
    listed = F.col("listed").isNotNull()
    counted = in_day & is_usable & listed
    stats = marked.agg(
        C.count_if(~in_day).alias("outside_day"),
        C.count_if(in_day & ~is_usable).alias("uncovered"),
        C.count_if(in_day & is_usable & ~listed).alias("unlisted"),
        C.count_if(counted).alias("counted"),
    ).first()

    per_window = marked.filter(counted).groupBy(C.ZONE_ID, P.WINDOW_START).count()  # chỉ cửa sổ P > 0
    per_zone = per_window.groupBy(C.ZONE_ID).agg(
        F.sum("count").alias("trip_sum"), F.count(F.lit(1)).alias("active")
    )
    trip_sum = F.coalesce(F.col("trip_sum"), F.lit(0)).cast("long")
    active = F.coalesce(F.col("active"), F.lit(0)).cast("long")
    values = {
        "scope_id": F.lit(config.scope_id),
        "batch_version": F.lit(config.batch_version),
        "business_date": F.lit(day.business_date),
        "cutoff": F.lit(config.cutoff).cast("timestamp"),
        "pickup_trip_sum": trip_sum,
        "active_window_count": active,
        "average_pickup_trips": F.when(active > 0, trip_sum / active).cast("double"),
        "is_day_final": F.lit(is_final),
        "covered_window_count": F.lit(len(usable)),
        "expected_window_count": F.lit(len(expected)),
        "coverage_status": F.lit(coverage_status),
    }
    rows = zone_df.join(per_zone, C.ZONE_ID, "left").select(
        *[values[c].alias(c) if c in values else F.col(c) for c in DAILY_COLUMNS]
    ).cache()
    zones_active = rows.agg(C.count_if(F.col("active_window_count") > 0)).first()[0]

    quality: Dict[str, Any] = {
        **events.quality,
        "pickups_outside_closed_day": int(stats["outside_day"]),
        "pickups_dropped_uncovered": int(stats["uncovered"]),
        "rows_zone_not_listed": int(stats["unlisted"]),
        "pickups_counted": int(stats["counted"]),
        "zones": zone_count,
        "zone_source": zone_source,
        "zones_with_activity": int(zones_active),
        "business_date": day.business_date.isoformat(),
        "expected_window_count": len(expected),
        "covered_window_count": len(usable),
        "coverage_status": coverage_status,
        "is_day_final": is_final,
    }
    for df in (events.rows, zone_df):
        df.unpersist()
    status = C.STATUS_SUCCEEDED if usable else C.STATUS_INSUFFICIENT_DATA
    return DailyPickupResult(rows, status, quality, config.scope_id, config.batch_version)


def staging_rows(result: DailyPickupResult) -> List[Dict[str, Any]]:
    """Dòng thuần Python của B3, theo quy ước kiểu của :func:`common.python_rows`."""
    return C.python_rows(result.rows, DAILY_COLUMNS, ("cutoff",), (C.ZONE_ID,))


def stage_daily_pickups(result: DailyPickupResult, repository: BatchStagingRepository) -> int:
    """Stage kết quả B3 của một phiên bản. Không công bố. Trả về số dòng đã stage."""
    rows = staging_rows(result)
    repository.stage_daily_pickups(result.scope_id, result.batch_version, rows)
    return len(rows)


def _demo() -> None:
    from datetime import datetime

    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-daily", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        # Bốn cửa sổ 00:00–01:00 của vùng 161 có 2, 0, 6, 4 trip; vùng 230 không có trip.
        rows = [
            ("demo-01", f"{clock}-{n}", f"2025-03-31T{clock}:00-04:00", 161, "demo")
            for clock, count in (("00:01", 2), ("00:31", 6), ("00:46", 4)) for n in range(count)
        ]
        rows += [("demo-01", f"yesterday-{n}", "2025-03-30T00:01:00-04:00", 161, "demo") for n in range(5)]
        pickups = spark.createDataFrame(
            rows, "replay_id string, trip_id string, t string, pickup_zone_id int, scope_id string"
        ).withColumn(PICKED_UP_AT, F.to_timestamp("t"))
        midnight = int(datetime.fromisoformat("2025-03-31T00:00:00-04:00").timestamp())
        covered = spark.createDataFrame([(midnight + 900 * i,) for i in range(96)], "e long").select(
            F.timestamp_seconds("e").alias("window_start")
        )
        config = DailyPickupConfig("demo", "v1", datetime.fromisoformat("2025-03-31T01:00:00-04:00"))
        result = compute_daily_pickups(pickups, covered, config, zones=[161, 230])
        out = {r["zone_id"]: r for r in staging_rows(result)}
        assert str(out[161]["business_date"]) == "2025-03-31" and out[161]["pickup_trip_sum"] == 12  # reset theo ngày
        for zone, row in sorted(out.items()):
            print(f"vùng {zone}: {row['pickup_trip_sum']} trip / {row['active_window_count']} cửa sổ có trip "
                  f"= {row['average_pickup_trips']}")
        assert out[161]["average_pickup_trips"] == 4.0 and out[161]["active_window_count"] == 3
        assert out[230]["average_pickup_trips"] is None
        result.release()
        print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
