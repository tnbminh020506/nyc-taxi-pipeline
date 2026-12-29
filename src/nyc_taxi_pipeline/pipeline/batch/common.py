# 2.2 · Phần dùng chung của ba batch.
# Guide: docs/guide/contracts.md, mục "Grain và bảng phân tích"
"""Quy tắc đầu vào chung của Batch 1, 2, 3.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.common``

Mỗi batch đếm sự kiện (request hoặc lượt đón) theo ``(zone_id, cửa sổ 15 phút)``:

1. gắn lý do loại cho từng dòng (:func:`reason_column`);
2. không trộn ``scope_id`` (:func:`check_scope`);
3. khử trùng theo cột định danh, chạy lại ra cùng kết quả (:func:`unique_events`);
4. chuẩn hóa tập cửa sổ đủ độ phủ (:func:`window_table`) và lưới vùng (:func:`zone_grid`).

Batch 2 và 3 tính theo "ngày hiện tại" suy từ ``cutoff`` (:func:`current_day`).

Module này không đọc nguồn dữ liệu.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.pipeline import normalization as P

Row = Dict[str, Any]

STATUS_SUCCEEDED = "succeeded"
STATUS_INSUFFICIENT_DATA = "insufficient_data"

ZONES_FROM_ARGUMENT = "argument"
ZONES_FROM_DATA = "data"

ZONE_ID = "zone_id"
ROW_ID = "source_record_id"

REJECT_NOT_DEMAND_VALID = "not_demand_valid"
REJECT_MISSING_ROW_ID = "missing_row_id"

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Cấu hình
# ---------------------------------------------------------------------------
def validate_run(scope_id: Any, batch_version: Any, cutoff: Any) -> None:
    """Kiểm tra ba tham số chung của một lần chạy batch."""
    for name, value in (("scope_id", scope_id), ("batch_version", batch_version)):
        if not isinstance(value, str) or not value.strip() or value != value.strip():
            raise ValueError(f"{name} phải là chuỗi không rỗng, không có khoảng trắng đầu/cuối: {value!r}")
    if not isinstance(cutoff, datetime) or cutoff.utcoffset() is None:
        raise ValueError(f"cutoff phải là datetime có múi giờ, nhận {cutoff!r}")


# ---------------------------------------------------------------------------
# Đầu vào sự kiện
# ---------------------------------------------------------------------------
def reason_column(
    df: DataFrame,
    time_col: str,
    zone_col: str,
    row_id_cols: Sequence[str],
    prior_reasons: Sequence[Column] = (),
    table: str = "sự kiện",
) -> Column:
    """Lý do một dòng không được đếm, NULL khi được đếm. Kiểm tra luôn các cột bắt buộc.

    ``prior_reasons`` (ví dụ ``reject_reason`` có sẵn) được ưu tiên hơn lỗi thời điểm, vùng và ID.
    """
    columns = set(df.columns)
    required = [time_col, zone_col, *row_id_cols]
    missing = [c for c in required if c not in columns]
    if missing:
        raise ValueError(f"Bảng {table} thiếu cột {missing}. Các cột hiện có: {df.columns}")
    if not isinstance(df.schema[time_col].dataType, T.TimestampType):
        raise ValueError(f"{time_col} phải có kiểu timestamp")

    reasons = list(prior_reasons)
    reasons.append(F.when(F.col(time_col).isNull(), F.lit(f"missing_{time_col}")))
    reasons.append(F.when(F.col(zone_col).isNull(), F.lit(f"missing_{zone_col}")))
    for name in row_id_cols:
        blank = F.col(name).isNull() | (F.trim(F.col(name).cast("string")) == "")
        reasons.append(F.when(blank, F.lit(REJECT_MISSING_ROW_ID)))
    return F.coalesce(*reasons)


def request_reason_column(requests: DataFrame, row_id_cols: Sequence[str]) -> Column:
    """:func:`reason_column` cho bảng request: cần ``demand_valid`` và/hoặc ``reject_reason``."""
    columns = set(requests.columns)
    if not ({P.DEMAND_VALID, P.REJECT_REASON} & columns):
        raise ValueError(f"Bảng request cần cột {P.DEMAND_VALID!r} hoặc {P.REJECT_REASON!r}")
    prior = []
    if P.REJECT_REASON in columns:
        prior.append(F.col(P.REJECT_REASON))
    if P.DEMAND_VALID in columns:
        prior.append(F.when(~F.coalesce(F.col(P.DEMAND_VALID), F.lit(False)), F.lit(REJECT_NOT_DEMAND_VALID)))
    return reason_column(requests, P.REQUESTED_AT, P.PICKUP_ZONE_ID, row_id_cols, prior, table="request")


def check_scope(df: DataFrame, scope_id: str, reason: Column) -> None:
    """Không trộn scope. Dòng không được đếm (``reason`` khác NULL) được phép thiếu ``scope_id``."""
    if "scope_id" not in df.columns:
        return
    scope = F.col("scope_id")
    foreign = (scope.isNotNull() & (scope != scope_id)) | (scope.isNull() & reason.isNull())
    found = [r[0] for r in df.filter(foreign).select("scope_id").distinct().limit(5).collect()]
    if found:
        raise ValueError(f"Dữ liệu có scope_id {found} khác scope cấu hình {scope_id!r}. Batch không trộn scope.")


@dataclass
class UniqueEvents:
    """Sự kiện hợp lệ đã khử trùng: ``zone_id``, ``window_start``, ``conflict``. ``rows`` được cache."""

    rows: DataFrame
    quality: Dict[str, Any]  # rows_read, rows_valid, rows_rejected, rejected_by_reason, duplicates_*


def unique_events(
    df: DataFrame, time_col: str, zone_col: str, row_id_cols: Sequence[str], reason: Column
) -> UniqueEvents:
    """Bỏ dòng bị loại rồi khử trùng theo ``row_id_cols``.

    Nếu các bản trùng khác nội dung, lấy bản có ``(thời điểm, vùng)`` nhỏ nhất để chạy lại luôn ra
    cùng kết quả, và đếm vào ``duplicate_id_conflicts``.
    """
    flagged = df.select(
        *[F.col(c) for c in row_id_cols],
        F.col(time_col).alias("event_time"),
        F.col(zone_col).cast("int").alias(ZONE_ID),
        reason.alias("__reason"),
    ).cache()
    reason_counts = {r["__reason"]: int(r["count"]) for r in flagged.groupBy("__reason").count().collect()}
    rows_valid = reason_counts.pop(None, 0)
    rows_rejected = sum(reason_counts.values())

    pick = F.struct("event_time", ZONE_ID)
    unique = (
        flagged.filter(F.col("__reason").isNull())
        .groupBy(*row_id_cols)
        .agg(F.min(pick).alias("pick"), F.max(pick).alias("last"))
        .select(
            F.col(f"pick.{ZONE_ID}").alias(ZONE_ID),
            P.window_struct(F.col("pick.event_time")).start.alias(P.WINDOW_START),
            (F.col("pick") != F.col("last")).alias("conflict"),
        )
        .cache()
    )
    stats = unique.agg(F.count(F.lit(1)).alias("rows"), count_if(F.col("conflict")).alias("conflicts")).first()
    flagged.unpersist()  # unique đã materialize.
    quality = {
        "rows_read": rows_valid + rows_rejected,
        "rows_valid": rows_valid,
        "rows_rejected": rows_rejected,
        "rejected_by_reason": dict(sorted(reason_counts.items())),
        "duplicates_dropped": rows_valid - int(stats["rows"]),
        "duplicate_id_conflicts": int(stats["conflicts"]),
    }
    return UniqueEvents(unique, quality)


def count_if(cond: Column) -> Column:
    """Số dòng thỏa ``cond``; bảng rỗng cho 0."""
    return F.coalesce(F.sum(F.when(cond, 1).otherwise(0)), F.lit(0))


# ---------------------------------------------------------------------------
# Cửa sổ và vùng
# ---------------------------------------------------------------------------
def window_table(covered_windows: DataFrame) -> DataFrame:
    """Chuẩn hóa tập cửa sổ đủ độ phủ: một dòng mỗi ``window_start``, kèm ngày, thứ và slot."""
    if P.WINDOW_START not in covered_windows.columns:
        raise ValueError(f"Tập cửa sổ độ phủ cần cột {P.WINDOW_START!r}")
    start = F.col(P.WINDOW_START)
    windows = covered_windows.select(start).distinct()
    step = P.WINDOW_SECONDS * 1_000_000
    bad = windows.filter(start.isNull() | (F.unix_micros(start) % step != 0)).limit(1).count()
    if bad:
        raise ValueError("Cửa sổ độ phủ phải có window_start khác NULL, đúng mốc 15 phút")
    end = F.timestamp_seconds(F.unix_timestamp(start) + P.WINDOW_SECONDS)
    return P.add_calendar_columns(
        windows.withColumn(P.WINDOW_END, end).withColumn(P.BUSINESS_DATE, F.to_date(start)),
        P.WINDOW_START,
    )


def covered_epochs(windows: DataFrame, first: int, end: int) -> List[int]:
    """Epoch giây của các cửa sổ đủ độ phủ có ``window_start`` trong ``[first, end)``."""
    epoch = F.unix_timestamp(F.col(P.WINDOW_START))
    rows = windows.filter((epoch >= first) & (epoch < end)).select(epoch.alias("epoch")).collect()
    return sorted(r["epoch"] for r in rows)


def timestamps_table(spark: SparkSession, epochs: Sequence[int], name: str = P.WINDOW_START) -> DataFrame:
    """Bảng một cột timestamp từ danh sách epoch giây."""
    frame = (spark.range(1).select(F.explode(F.array(*[F.lit(e).cast("long") for e in epochs])).alias("epoch"))
             if epochs else spark.range(0).select(F.col("id").alias("epoch")))
    return frame.select(F.timestamp_seconds("epoch").alias(name)).coalesce(1)


def zone_table(spark: SparkSession, zones: Sequence[int]) -> DataFrame:
    ids = sorted(set(zones))
    if not ids:
        raise ValueError("Danh sách vùng rỗng")
    if any(isinstance(z, bool) or not isinstance(z, int) or not 0 < z <= P.MAX_ZONE_ID for z in ids):
        raise ValueError(f"Mã vùng phải là số nguyên dương: {ids[:10]}")
    return spark.range(1).select(F.explode(F.array(*[F.lit(z) for z in ids])).alias("zone_id")).coalesce(1)


def zone_grid(
    events: DataFrame, zones: Optional[Sequence[int]], zone_source: str = ZONES_FROM_ARGUMENT
) -> Tuple[DataFrame, int, str]:
    """(bảng vùng đã cache, số vùng, nguồn). ``zones`` bỏ trống thì lấy vùng có trong ``events``."""
    if zones is None:
        zone_source = ZONES_FROM_DATA
        frame = events.select(ZONE_ID).distinct().coalesce(1)
    else:
        frame = zone_table(events.sparkSession, zones)
    frame = frame.cache()
    return frame, frame.count(), zone_source


# ---------------------------------------------------------------------------
# Ngày hiện tại của Batch 2 và 3
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class BusinessDay:
    """Ngày hiện tại suy từ ``cutoff``. Các mốc là epoch giây.

    ``last_end`` là ``window_end`` của ``W_last``, cửa sổ đã chốt cuối cùng (``window_end <= cutoff``,
    không xét độ phủ). ``business_date`` là ngày New York của ``W_last.window_start``; ``cutoff`` đúng
    00:00 cho ngày hôm trước.
    """

    business_date: date
    day_start: int  # 00:00 New York của business_date
    next_day_start: int  # 00:00 New York của ngày kế tiếp
    last_end: int

    @property
    def last_start(self) -> int:
        return self.last_end - P.WINDOW_SECONDS

    def closed_window_starts(self) -> List[int]:
        """Mọi cửa sổ đã chốt của ngày, từ 00:00 đến hết ``W_last``, theo thời gian tuyệt đối."""
        return list(range(self.day_start, self.last_end, P.WINDOW_SECONDS))


def current_day(spark: SparkSession, cutoff: datetime) -> BusinessDay:
    """Tính :class:`BusinessDay`. Ngày và nửa đêm New York lấy theo múi giờ phiên Spark."""
    P.ensure_business_timezone(spark)
    last_end = int(cutoff.timestamp() // P.WINDOW_SECONDS) * P.WINDOW_SECONDS
    one = spark.range(1)
    day = one.select(F.to_date(F.timestamp_seconds(F.lit(last_end - P.WINDOW_SECONDS)))).first()[0]
    midnight = one.select(
        F.unix_timestamp(F.lit(day).cast("timestamp")),
        F.unix_timestamp(F.lit(day + timedelta(days=1)).cast("timestamp")),
    ).first()
    return BusinessDay(day, midnight[0], midnight[1], last_end)


# ---------------------------------------------------------------------------
# Bàn giao
# ---------------------------------------------------------------------------
def python_rows(
    df: DataFrame, columns: Sequence[str], timestamp_columns: Sequence[str], order_columns: Sequence[str]
) -> List[Row]:
    """Dòng thuần Python: timestamp là ``datetime`` aware UTC, ngày là ``date``.

    Timestamp đi qua số micro giây epoch vì ``collect`` của PySpark trả giờ naive theo múi giờ của
    máy chạy driver.
    """
    selected = [F.unix_micros(F.col(c)).alias(c) if c in timestamp_columns else F.col(c) for c in columns]
    out = []
    for row in df.orderBy(*order_columns).select(*selected).collect():
        item = row.asDict()
        for name in timestamp_columns:
            if item[name] is not None:
                item[name] = _EPOCH + timedelta(microseconds=item[name])
        out.append(item)
    return out


def _demo() -> None:
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-common", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        cutoff = datetime.fromisoformat("2025-03-09T09:07:00-04:00")  # ngày đổi giờ mùa hè: ngày dài 23 giờ
        validate_run("demo", "v1", cutoff)
        day = current_day(spark, cutoff)
        closed = day.closed_window_starts()
        print(f"ngày {day}: {len(closed)} cửa sổ đã đóng đến 09:07")
        assert len(closed) == 32  # 00:00–09:00 thiếu một giờ → 8 giờ
        frame = spark.createDataFrame([("demo",), ("other",)], "scope_id string")
        try:
            check_scope(frame, "demo", F.lit(None).cast("string"))
        except ValueError as error:
            print(f"scope lạ bị từ chối: {error}")
        else:
            raise AssertionError("phải từ chối scope lạ")
        try:
            validate_run("demo", " v1", cutoff)
        except ValueError:
            print("OK")
        else:
            raise AssertionError("phải từ chối batch_version có khoảng trắng")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
