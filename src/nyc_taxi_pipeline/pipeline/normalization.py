# 2.1 · Chuẩn hóa và router ba loại sự kiện — phần kiểm tra và chuẩn hóa bản ghi.
# Guide: docs/guide/pipeline/01-normalization-routing.md
#
# TODO (thiết kế 17/11): hiện chuẩn hóa theo hợp đồng cũ (pickup_at, pickup_zone_id).
# Cần chuyển sang requested_at/request_id của sự kiện ride_requested và Parquet có
# dropoff_at/dropoff_zone_id (docs/guide/contracts.md).
"""Chuẩn hóa thời điểm đón và mã vùng, gắn lý do loại. Batch và stream dùng chung.

Quy ước thời gian
-----------------
* Chuỗi thời gian **không có offset** (ví dụ ``2025-03-17T08:01:00.000`` của SODA, kiểu
  floating timestamp) được hiểu là giờ New York. Chuỗi **có offset** hoặc ``Z`` được đổi đúng
  theo offset đó. Cột Parquet kiểu ``timestamp`` được giữ nguyên thời điểm. Cột
  ``timestamp_ntz`` được hiểu là giờ New York.
* Cửa sổ, thứ và slot: xem :mod:`nyc_taxi_pipeline.shared.windows`.

Quy ước mã vùng
---------------
Mã vùng hợp lệ là số nguyên dương vừa kiểu ``int``. Chuỗi phải chỉ gồm chữ số, ví dụ
``"161"``. Số thực chỉ hợp lệ khi không có phần lẻ, ví dụ ``161.0``. Việc kiểm tra không
phụ thuộc vào Zone Lookup.

Module này nhắc lại các tên của ``shared.windows`` để nơi gọi chỉ cần một import.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.shared import windows as W
from nyc_taxi_pipeline.shared.windows import (  # noqa: F401  (nhắc lại cho nơi gọi)
    BUSINESS_TZ,
    ISO_TIMESTAMP_FORMAT,
    ISO_WEEKDAY,
    SLOT_15M,
    SLOTS_PER_DAY,
    WINDOW_DURATION,
    WINDOW_END,
    WINDOW_SECONDS,
    WINDOW_START,
    add_calendar_columns,
    configure_session,
    ensure_business_timezone,
    format_iso,
    iso_weekday,
    slot_15m,
    window_struct,
)

MAX_ZONE_ID = 2**31 - 1

# Tên cột chuẩn sau khi chuẩn hóa.
PICKUP_AT = "pickup_at"
PICKUP_ZONE_ID = "pickup_zone_id"
REJECT_REASON = "reject_reason"

# Tên cột nguồn được nhận diện tự động, theo thứ tự ưu tiên.
PICKUP_AT_CANDIDATES = (PICKUP_AT, "tpep_pickup_datetime")
ZONE_ID_CANDIDATES = (PICKUP_ZONE_ID, "pulocationid")

# Cột lỗi do ingestion (Chính) đánh dấu. Dòng lỗi vẫn nằm trong Parquet để đối chiếu số lượng.
SOURCE_VALIDATION_COL = "validation_error"

# Lý do loại bản ghi.
REJECT_SOURCE_VALIDATION = "source_validation_error"
REJECT_MISSING_PICKUP_AT = "missing_pickup_at"
REJECT_UNPARSEABLE_PICKUP_AT = "unparseable_pickup_at"
REJECT_MISSING_ZONE_ID = "missing_pickup_zone_id"
REJECT_INVALID_ZONE_ID = "invalid_pickup_zone_id"
PICKUP_REJECT_REASONS = (
    REJECT_SOURCE_VALIDATION,
    REJECT_MISSING_PICKUP_AT,
    REJECT_UNPARSEABLE_PICKUP_AT,
    REJECT_MISSING_ZONE_ID,
    REJECT_INVALID_ZONE_ID,
)

_INTEGRAL_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
_FRACTIONAL_TYPES = (T.FloatType, T.DoubleType, T.DecimalType)
_TIMESTAMP_NTZ_TYPE = getattr(T, "TimestampNTZType", None)


# ---------------------------------------------------------------------------
# Chuẩn hóa và kiểm tra hợp lệ
# ---------------------------------------------------------------------------
def resolve_column(df: DataFrame, preferred: Optional[str], candidates: Sequence[str], label: str) -> str:
    """Tìm tên cột nguồn: dùng ``preferred`` nếu có, nếu không thì thử ``candidates``."""
    if preferred:
        if preferred not in df.columns:
            raise ValueError(f"Không có cột {label} {preferred!r}. Các cột hiện có: {df.columns}")
        return preferred
    by_lower = {c.lower(): c for c in df.columns}
    for candidate in candidates:
        if candidate.lower() in by_lower:
            return by_lower[candidate.lower()]
    raise ValueError(f"Không tìm thấy cột {label}. Đã thử {list(candidates)}, các cột hiện có: {df.columns}")


def _pickup_at_expr(df: DataFrame, name: str) -> Tuple[Column, Column]:
    """Trả về (thời điểm đón kiểu timestamp, lý do loại hoặc NULL)."""
    src = df[name]
    dtype = df.schema[name].dataType
    if isinstance(dtype, T.TimestampType):
        missing = src.isNull()
        parsed = src
    elif _TIMESTAMP_NTZ_TYPE is not None and isinstance(dtype, _TIMESTAMP_NTZ_TYPE):
        missing = src.isNull()
        parsed = src.cast("timestamp")  # Giờ địa phương không offset → hiểu theo múi giờ phiên.
    elif isinstance(dtype, T.DateType):
        missing = src.isNull()
        parsed = src.cast("timestamp")
    else:
        text = F.trim(src.cast("string"))
        missing = src.isNull() | (text == "")
        parsed = F.to_timestamp(text)  # Không có offset → múi giờ phiên (New York).
    reason = (
        F.when(missing, F.lit(REJECT_MISSING_PICKUP_AT))
        .when(parsed.isNull(), F.lit(REJECT_UNPARSEABLE_PICKUP_AT))
    )
    return parsed, reason


def _zone_id_expr(df: DataFrame, name: str) -> Tuple[Column, Column]:
    """Trả về (mã vùng kiểu int hoặc NULL, lý do loại hoặc NULL)."""
    src = df[name]
    dtype = df.schema[name].dataType
    if isinstance(dtype, _INTEGRAL_TYPES):
        missing = src.isNull()
        well_formed = F.lit(True)
        as_long = src.cast("long")
    elif isinstance(dtype, _FRACTIONAL_TYPES):
        missing = src.isNull()
        if isinstance(dtype, (T.FloatType, T.DoubleType)):
            missing = missing | F.isnan(src)
        well_formed = src == F.floor(src)
        as_long = src.cast("long")
    else:
        text = F.trim(src.cast("string"))
        missing = src.isNull() | (text == "")
        well_formed = text.rlike(r"^[0-9]{1,10}$")
        as_long = F.when(well_formed, text.cast("long"))
    valid = F.coalesce(well_formed & (as_long > 0) & (as_long <= MAX_ZONE_ID), F.lit(False))
    reason = (
        F.when(missing, F.lit(REJECT_MISSING_ZONE_ID))
        .when(~valid, F.lit(REJECT_INVALID_ZONE_ID))
    )
    return F.when(valid, as_long.cast("int")), reason


def prepare_pickups(
    df: DataFrame,
    pickup_col: Optional[str] = None,
    zone_col: Optional[str] = None,
) -> DataFrame:
    """Chuẩn hóa thời điểm đón và mã vùng, gắn lý do loại cho từng dòng.

    Kết quả giữ các cột khác của ``df`` và có thêm:

    * ``pickup_at`` (timestamp, NULL nếu không đọc được),
    * ``pickup_zone_id`` (int, NULL nếu không hợp lệ),
    * ``reject_reason`` (NULL khi dòng hợp lệ, ngược lại là một giá trị trong
      :data:`PICKUP_REJECT_REASONS`). Lỗi thời điểm được báo trước lỗi mã vùng.

    Thứ tự ưu tiên lý do: ``reject_reason`` có sẵn (ví dụ lỗi JSON của stream), rồi cột
    ``validation_error`` của ingestion nếu có, rồi lỗi thời điểm, cuối cùng là lỗi mã vùng.
    """
    ensure_business_timezone(df.sparkSession)
    pickup_name = resolve_column(df, pickup_col, PICKUP_AT_CANDIDATES, "thời điểm đón")
    zone_name = resolve_column(df, zone_col, ZONE_ID_CANDIDATES, "mã vùng đón")

    pickup_at, pickup_reason = _pickup_at_expr(df, pickup_name)
    zone_id, zone_reason = _zone_id_expr(df, zone_name)
    reasons = [pickup_reason, zone_reason]
    if SOURCE_VALIDATION_COL in df.columns:
        flagged = F.coalesce(F.trim(df[SOURCE_VALIDATION_COL].cast("string")) != "", F.lit(False))
        reasons.insert(0, F.when(flagged, F.lit(REJECT_SOURCE_VALIDATION)))
    if REJECT_REASON in df.columns:
        reasons.insert(0, df[REJECT_REASON])

    replaced = {PICKUP_AT, PICKUP_ZONE_ID, REJECT_REASON}
    kept = [df[c] for c in df.columns if c not in replaced]
    return df.select(
        *kept,
        pickup_at.alias(PICKUP_AT),
        zone_id.alias(PICKUP_ZONE_ID),
        F.coalesce(*reasons).alias(REJECT_REASON),
    )


def is_valid() -> Column:
    return F.col(REJECT_REASON).isNull()


def add_window_columns(df: DataFrame, ts_col: str = PICKUP_AT) -> DataFrame:
    """Như :func:`shared.windows.add_window_columns`, mặc định theo ``pickup_at``."""
    return W.add_window_columns(df, ts_col)


def valid_pickups(prepared: DataFrame) -> DataFrame:
    """Các dòng hợp lệ của :func:`prepare_pickups`, kèm cửa sổ, thứ và khung giờ."""
    return add_window_columns(prepared.filter(is_valid()).drop(REJECT_REASON))


def rejected_pickups(prepared: DataFrame) -> DataFrame:
    return prepared.filter(~is_valid())


# ---------------------------------------------------------------------------
# Số liệu chất lượng
# ---------------------------------------------------------------------------
def reject_metric_name(reason: str) -> str:
    return f"rejected_{reason}"


def quality_metric_columns(reasons: Sequence[str] = PICKUP_REJECT_REASONS) -> List[Column]:
    """Biểu thức đếm: tổng dòng, dòng hợp lệ và số dòng bị loại theo từng lý do."""
    reason = F.col(REJECT_REASON)
    cols = [
        F.count(F.lit(1)).alias("rows_total"),
        F.sum(F.when(reason.isNull(), 1).otherwise(0)).cast("long").alias("rows_valid"),
    ]
    for r in reasons:
        cols.append(F.sum(F.when(reason == r, 1).otherwise(0)).cast("long").alias(reject_metric_name(r)))
    return cols


def collect_quality(prepared: DataFrame, reasons: Sequence[str] = PICKUP_REJECT_REASONS) -> Dict[str, int]:
    """Đếm chất lượng trên DataFrame batch đã qua :func:`prepare_pickups`."""
    row = prepared.agg(*quality_metric_columns(reasons)).first()
    return {k: int(v or 0) for k, v in row.asDict().items()}
