# 2.1 · Chuẩn hóa và router ba loại sự kiện — phần quy tắc thời gian dùng chung.
# Guide: docs/guide/pipeline/01-normalization-routing.md
# Mạnh chủ trì; đổi hợp đồng phải trao đổi cả ba người (docs/guide/README.md).
#
# TODO (thiết kế 17/11): hiện đã có cửa sổ/thứ/slot theo America/New_York. Còn chốt với Chính
# cách xử lý giờ nguồn mơ hồ/không tồn tại khi đổi giờ (DST).
"""Quy tắc thời gian dùng chung cho batch và stream.

* Phiên Spark luôn đặt ``spark.sql.session.timeZone = America/New_York``. Mọi phép tính
  giờ, phút, thứ trong tuần đều dựa trên múi giờ phiên, nên ``iso_weekday`` và ``slot_15m``
  là giờ New York. :func:`ensure_business_timezone` chặn mọi phiên đặt sai múi giờ.
* Cửa sổ 15 phút là ``[window_start, window_end)``, căn theo epoch như ``F.window``. Offset
  của New York luôn là số giờ nguyên nên mốc cửa sổ trùng mốc 00/15/30/45 giờ địa phương.
  Mốc 08:15 thuộc khung 08:15–08:30.
* ``iso_weekday``: 1 = thứ Hai … 7 = Chủ nhật. ``slot_15m``: 0 = 00:00 … 95 = 23:45.

Module này không import ``ingestion``, ``pipeline`` hay ``warehouse``.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

BUSINESS_TZ = "America/New_York"
WINDOW_DURATION = "15 minutes"
WINDOW_SECONDS = 15 * 60
SLOTS_PER_DAY = 24 * 60 * 60 // WINDOW_SECONDS  # 96
ISO_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"

WINDOW_START = "window_start"
WINDOW_END = "window_end"
ISO_WEEKDAY = "iso_weekday"
SLOT_15M = "slot_15m"


# ---------------------------------------------------------------------------
# Múi giờ của phiên Spark
# ---------------------------------------------------------------------------
def configure_session(spark: SparkSession) -> None:
    """Đặt múi giờ nghiệp vụ cho phiên Spark."""
    spark.conf.set("spark.sql.session.timeZone", BUSINESS_TZ)


def ensure_business_timezone(spark: SparkSession) -> None:
    """Báo lỗi nếu phiên Spark không dùng giờ New York. Khi đó thứ/khung giờ sẽ bị lệch."""
    current = spark.conf.get("spark.sql.session.timeZone")
    if current != BUSINESS_TZ:
        raise RuntimeError(
            f"spark.sql.session.timeZone đang là {current!r}, cần {BUSINESS_TZ!r}. "
            "Gọi configure_session(spark) hoặc tạo phiên bằng build_spark()."
        )


# ---------------------------------------------------------------------------
# Cửa sổ 15 phút, thứ và khung giờ
# ---------------------------------------------------------------------------
def window_struct(ts: Column) -> Column:
    """Cửa sổ 15 phút ``[start, end)`` của một thời điểm. Batch và stream đều dùng hàm này."""
    return F.window(ts, WINDOW_DURATION)


def iso_weekday(ts: Column) -> Column:
    """1 = thứ Hai … 7 = Chủ nhật, theo giờ của phiên (New York).

    ``F.dayofweek`` trả 1 = Chủ nhật … 7 = thứ Bảy nên cần đổi sang chuẩn ISO.
    """
    return (((F.dayofweek(ts) + 5) % 7) + 1).cast("int")


def slot_15m(ts: Column) -> Column:
    """Số thứ tự khung 15 phút trong ngày địa phương: 0 = 00:00, 32 = 08:00, 95 = 23:45."""
    return (F.hour(ts) * 4 + F.floor(F.minute(ts) / 15)).cast("int")


def add_calendar_columns(df: DataFrame, start_col: str = WINDOW_START) -> DataFrame:
    """Thêm ``iso_weekday`` và ``slot_15m`` tính từ mốc đầu cửa sổ."""
    ensure_business_timezone(df.sparkSession)
    start = F.col(start_col)
    return df.withColumn(ISO_WEEKDAY, iso_weekday(start)).withColumn(SLOT_15M, slot_15m(start))


def add_window_columns(df: DataFrame, ts_col: str) -> DataFrame:
    """Thêm ``window_start``, ``window_end``, ``iso_weekday`` và ``slot_15m`` theo cột ``ts_col``."""
    tmp = "__window"
    with_window = (
        df.withColumn(tmp, window_struct(F.col(ts_col)))
        .withColumn(WINDOW_START, F.col(f"{tmp}.start"))
        .withColumn(WINDOW_END, F.col(f"{tmp}.end"))
        .drop(tmp)
    )
    return add_calendar_columns(with_window, WINDOW_START)


def format_iso(col: Column) -> Column:
    """Chuỗi ISO 8601 có offset New York, ví dụ ``2025-03-31T08:00:00-04:00``.

    Dùng khi bàn giao timestamp ra ngoài Spark (CSV, PostgreSQL) để không phụ thuộc
    múi giờ của máy chạy Python.
    """
    return F.date_format(col, ISO_TIMESTAMP_FORMAT)
