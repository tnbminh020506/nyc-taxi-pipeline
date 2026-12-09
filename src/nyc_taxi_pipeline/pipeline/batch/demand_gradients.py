# 2.2 · Batch 2: gradient trong ngày.
# Guide: docs/guide/pipeline/03-demand-gradients.md; docs/guide/contracts.md (demand_gradients)
#
# Đã có: hàm tính lõi và stage qua pipeline/batch/staging.py. pipeline/batch/orchestrator.py nối với
# archive và công bố.
# TODO (task sau):
# - Chờ chốt G1–G3, G6 (docs/guide/pipeline/decisions.md); hiện làm theo cột Đề xuất.
"""Spark Batch: biến động nhu cầu giữa K cửa sổ 15 phút liên tiếp của ngày hiện tại.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.demand_gradients``

Chuỗi
-----
Mỗi lần chạy chỉ tính **một chuỗi mới nhất** (G1): ``K`` cửa sổ liền nhau theo thời gian tuyệt đối,
kết thúc ở ``W_last`` (cửa sổ đã chốt cuối cùng), thuộc ngày hiện tại ``d``
(:func:`common.current_day`). ``series_end = W_last.window_end``.

``C_i`` là số request hợp lệ đã khử trùng của vùng ở cửa sổ thứ i; cửa sổ đủ độ phủ không có request
cho ``C_i = 0``. ``g_i = (C_i − C_{i−1}) / 15`` request/phút, i = 1…K−1.

Thiếu dữ liệu (G2, G6), xét theo thứ tự:

1. chuỗi có cửa sổ trước 00:00 ngày ``d`` → ``not_enough_windows`` (không nối sang ngày trước);
2. chuỗi có cửa sổ không đủ độ phủ → ``coverage_gap``.

Độ phủ chung cho mọi vùng nên lý do giống nhau ở mọi vùng của một lần chạy.

Đầu ra
------
* ``gradients``: đúng hợp đồng ``demand_gradients``, chỉ cho chuỗi tính được, ``K−1`` dòng mỗi vùng.
* ``series_status``: một dòng cho **mọi** vùng. Bảng này **chưa có trong contracts.md**; đây là đề
  xuất G2, chờ chốt với Bảo.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import common as C
from nyc_taxi_pipeline.pipeline.batch.staging import BatchStagingRepository

DEFAULT_K = 4
WINDOW_MINUTES = P.WINDOW_SECONDS // 60  # 15

SERIES_OK = "ok"
SERIES_INSUFFICIENT = "insufficient_data"
REASON_NOT_ENOUGH_WINDOWS = "not_enough_windows"
REASON_COVERAGE_GAP = "coverage_gap"

GRADIENT_SCHEMA = T.StructType(
    [
        T.StructField("scope_id", T.StringType()),
        T.StructField("batch_version", T.StringType()),
        T.StructField("zone_id", T.IntegerType()),
        T.StructField("business_date", T.DateType()),
        T.StructField("series_end", T.TimestampType()),
        T.StructField("pair_index", T.IntegerType()),
        T.StructField("previous_window_start", T.TimestampType()),
        T.StructField("previous_count", T.LongType()),
        T.StructField("current_window_start", T.TimestampType()),
        T.StructField("current_count", T.LongType()),
        T.StructField("gradient", T.DoubleType()),
        T.StructField("K", T.IntegerType()),
        T.StructField("cutoff", T.TimestampType()),
    ]
)
STATUS_SCHEMA = T.StructType(
    [
        T.StructField("scope_id", T.StringType()),
        T.StructField("batch_version", T.StringType()),
        T.StructField("zone_id", T.IntegerType()),
        T.StructField("business_date", T.DateType()),
        T.StructField("series_end", T.TimestampType()),
        T.StructField("K", T.IntegerType()),
        T.StructField("status", T.StringType()),
        T.StructField("reason", T.StringType()),
        T.StructField("cutoff", T.TimestampType()),
    ]
)
GRADIENT_COLUMNS = tuple(GRADIENT_SCHEMA.fieldNames())
STATUS_COLUMNS = tuple(STATUS_SCHEMA.fieldNames())
_GRADIENT_TIMESTAMPS = ("series_end", "previous_window_start", "current_window_start", "cutoff")
_STATUS_TIMESTAMPS = ("series_end", "cutoff")


@dataclass(frozen=True)
class GradientConfig:
    """Tham số của một lần chạy Batch 2. ``K`` là số cửa sổ của chuỗi, tối thiểu 2."""

    scope_id: str
    batch_version: str
    cutoff: datetime
    K: int = DEFAULT_K

    def __post_init__(self) -> None:
        C.validate_run(self.scope_id, self.batch_version, self.cutoff)
        if isinstance(self.K, bool) or not isinstance(self.K, int) or self.K < 2:
            raise ValueError(f"K phải là số nguyên >= 2, nhận {self.K!r}")


@dataclass
class GradientResult:
    """``status`` là trạng thái B2: ``succeeded`` khi có ít nhất một vùng tính được chuỗi.

    ``gradients`` và ``series_status`` trả về **đã được cache**. Nơi gọi (orchestrator) gọi
    :meth:`release` sau khi stage xong; :func:`stage_gradients` không tự giải phóng.
    """

    gradients: DataFrame
    series_status: DataFrame
    status: str
    quality: Dict[str, Any]
    scope_id: str
    batch_version: str

    def release(self) -> None:
        """Bỏ cache của hai bảng kết quả. Dùng chúng sau đó sẽ phải tính lại từ nguồn."""
        self.gradients.unpersist()
        self.series_status.unpersist()


def compute_gradients(
    requests: DataFrame,
    covered_windows: DataFrame,
    config: GradientConfig,
    zones: Optional[Sequence[int]] = None,
    zone_source: str = C.ZONES_FROM_ARGUMENT,
    row_id_cols: Sequence[str] = (C.ROW_ID,),
) -> GradientResult:
    """Tính chuỗi gradient mới nhất. Không phụ thuộc nguồn dữ liệu.

    Đầu vào giống :func:`historical_baseline.compute_baselines`: bảng request đã chuẩn hóa
    (``requested_at``, ``pickup_zone_id``, ``demand_valid``/``reject_reason``, ``row_id_cols``,
    ``scope_id`` nếu có), cửa sổ đủ độ phủ (``window_start``) và danh sách vùng. ``zones`` bỏ trống
    thì lấy vùng có trong ``requests``; muốn mọi vùng (kể cả vùng không có request) phải truyền vào.
    """
    spark = requests.sparkSession
    P.ensure_business_timezone(spark)
    reason_col = C.request_reason_column(requests, row_id_cols)
    C.check_scope(requests, config.scope_id, reason_col)
    events = C.unique_events(requests, P.REQUESTED_AT, P.PICKUP_ZONE_ID, row_id_cols, reason_col)
    zone_df, zone_count, zone_source = C.zone_grid(events.rows, zones, zone_source)
    windows = C.window_table(covered_windows).cache()
    covered_count = windows.count()

    day = C.current_day(spark, config.cutoff)
    chain = [day.last_start - offset * P.WINDOW_SECONDS for offset in range(config.K - 1, -1, -1)]
    if chain[0] < day.day_start:
        reason: Optional[str] = REASON_NOT_ENOUGH_WINDOWS
    elif len(C.covered_epochs(windows, chain[0], day.last_end)) < config.K:
        reason = REASON_COVERAGE_GAP
    else:
        reason = None

    marked = events.rows.join(
        windows.select(P.WINDOW_START).withColumn("covered", F.lit(True)), P.WINDOW_START, "left"
    ).join(zone_df.withColumn("listed", F.lit(True)), C.ZONE_ID, "left")
    covered = F.col("covered").isNotNull()
    listed = F.col("listed").isNotNull()
    start_epoch = F.unix_timestamp(F.col(P.WINDOW_START))
    # Chỉ đếm vào chuỗi khi chuỗi tính được.
    in_series = covered & listed & (start_epoch >= chain[0]) & (start_epoch < day.last_end) & F.lit(reason is None)
    stats = marked.agg(
        C.count_if(~covered).alias("outside"),
        C.count_if(covered & ~listed).alias("unlisted"),
        C.count_if(in_series).alias("in_series"),
    ).first()

    constants = {
        "scope_id": F.lit(config.scope_id),
        "batch_version": F.lit(config.batch_version),
        "business_date": F.lit(day.business_date),
        "series_end": F.timestamp_seconds(F.lit(day.last_end)),
        "K": F.lit(config.K),
        "cutoff": F.lit(config.cutoff).cast("timestamp"),
    }

    def select(frame: DataFrame, columns: Sequence[str]) -> DataFrame:
        return frame.select(*[constants[c].alias(c) if c in constants else F.col(c) for c in columns])

    if reason is None:
        pairs = spark.createDataFrame(
            [(i, chain[i - 1], chain[i]) for i in range(1, config.K)], "pair_index int, p long, c long"
        ).select(
            "pair_index",
            F.timestamp_seconds("p").alias("previous_window_start"),
            F.timestamp_seconds("c").alias("current_window_start"),
        ).coalesce(1)
        counts = marked.filter(in_series).groupBy(C.ZONE_ID, P.WINDOW_START).count()

        def side(prefix: str) -> DataFrame:
            return counts.select(
                C.ZONE_ID,
                F.col(P.WINDOW_START).alias(f"{prefix}_window_start"),
                F.col("count").alias(f"{prefix}_count"),
            )

        previous = F.coalesce(F.col("previous_count"), F.lit(0)).cast("long")
        current = F.coalesce(F.col("current_count"), F.lit(0)).cast("long")
        joined = (
            zone_df.crossJoin(pairs)
            .join(side("previous"), [C.ZONE_ID, "previous_window_start"], "left")
            .join(side("current"), [C.ZONE_ID, "current_window_start"], "left")
            .withColumn("previous_count", previous)
            .withColumn("current_count", current)
            .withColumn("gradient", (F.col("current_count") - F.col("previous_count")) / F.lit(float(WINDOW_MINUTES)))
        )
        gradients = select(joined, GRADIENT_COLUMNS)
    else:
        gradients = spark.createDataFrame([], GRADIENT_SCHEMA)

    series_state = SERIES_OK if reason is None else SERIES_INSUFFICIENT
    series_status = select(
        zone_df.withColumn("status", F.lit(series_state)).withColumn("reason", F.lit(reason).cast("string")),
        STATUS_COLUMNS,
    )
    gradients = gradients.cache()
    series_status = series_status.cache()
    gradient_count = gradients.count()
    series_status.count()

    zones_ok = zone_count if reason is None else 0
    quality: Dict[str, Any] = {
        **events.quality,
        "rows_outside_coverage": int(stats["outside"]),
        "rows_zone_not_listed": int(stats["unlisted"]),
        "rows_in_series": int(stats["in_series"]),
        "covered_windows": covered_count,
        "zones": zone_count,
        "zone_source": zone_source,
        "business_date": day.business_date.isoformat(),
        "series_end_epoch": day.last_end,
        "K": config.K,
        "reason": reason,
        "zones_ok": zones_ok,
        "zones_insufficient": zone_count - zones_ok,
        "gradient_rows": gradient_count,
    }
    for df in (events.rows, zone_df, windows):
        df.unpersist()
    status = C.STATUS_SUCCEEDED if zones_ok else C.STATUS_INSUFFICIENT_DATA
    return GradientResult(gradients, series_status, status, quality, config.scope_id, config.batch_version)


def staging_rows(result: GradientResult) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """(dòng gradient, dòng trạng thái) thuần Python, theo quy ước kiểu của :func:`common.python_rows`."""
    return (
        C.python_rows(result.gradients, GRADIENT_COLUMNS, _GRADIENT_TIMESTAMPS, (C.ZONE_ID, "pair_index")),
        C.python_rows(result.series_status, STATUS_COLUMNS, _STATUS_TIMESTAMPS, (C.ZONE_ID,)),
    )


def stage_gradients(result: GradientResult, repository: BatchStagingRepository) -> Tuple[int, int]:
    """Stage kết quả B2 của một phiên bản. Không công bố. Trả (số dòng gradient, số dòng trạng thái)."""
    gradients, statuses = staging_rows(result)
    repository.stage_gradients(result.scope_id, result.batch_version, gradients, statuses)
    return len(gradients), len(statuses)


def _demo() -> None:
    from datetime import datetime, timedelta

    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-gradients", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        start = datetime.fromisoformat("2025-03-31T08:00:00-04:00")
        rows = [
            (f"{i}-{n}", (start + timedelta(minutes=15 * i, seconds=30)).isoformat(), 161, None)
            for i, count in enumerate((20, 35, 65, 50)) for n in range(count)
        ]
        requests = spark.createDataFrame(
            rows, "source_record_id string, t string, pickup_zone_id int, reject_reason string"
        ).withColumn("requested_at", F.to_timestamp("t"))
        midnight = int(datetime.fromisoformat("2025-03-31T00:00:00-04:00").timestamp())
        covered = spark.createDataFrame([(midnight + 900 * i,) for i in range(48)], "e long").select(
            F.timestamp_seconds("e").alias("window_start")
        )

        def run(cutoff, **over):
            config = GradientConfig("demo", "v1", datetime.fromisoformat(cutoff), **over)
            result = compute_gradients(requests, covered, config, zones=[161])
            gradients, statuses = staging_rows(result)
            result.release()
            return [g["gradient"] for g in gradients], statuses[0]

        values, status = run("2025-03-31T09:00:00-04:00")
        print(f"20, 35, 65, 50 → {values} request/phút, {status['status']}")
        assert values == [1.0, 2.0, -1.0] and status["status"] == SERIES_OK
        shorter, _ = run("2025-03-31T09:00:00-04:00", K=3)
        print(f"K=3 (35, 65, 50) → {shorter}")
        assert shorter == [2.0, -1.0]
        full = covered
        covered = full.filter(F.hour("window_start") * 60 + F.minute("window_start") != 8 * 60 + 30)
        values, status = run("2025-03-31T09:00:00-04:00")
        print(f"thiếu độ phủ 08:30: {values}, {status['status']} ({status['reason']})")
        assert values == [] and status["reason"] == REASON_COVERAGE_GAP
        covered = full
        values, status = run("2025-03-31T00:30:00-04:00")
        print(f"đầu ngày (cutoff 00:30): {values}, {status['status']} ({status['reason']})")
        assert values == [] and status["status"] == SERIES_INSUFFICIENT
        print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
