# 2.1 · Chuẩn hóa và router ba loại sự kiện — phần quy tắc thời gian dùng chung.
# Guide: docs/guide/pipeline/01-normalization-routing.md
# Mạnh chủ trì; đổi hợp đồng phải trao đổi cả ba người (docs/guide/README.md).
#
# TODO (thiết kế 17/11): đã có cửa sổ 15 phút, bucket 15 giây, bucket phút, business_date, thứ và
# slot theo America/New_York. Còn chốt với Chính cách xử lý giờ nguồn mơ hồ/không tồn tại khi
# đổi giờ (DST).
"""Quy tắc thời gian dùng chung cho batch và stream.

Chạy thử: ``python -m nyc_taxi_pipeline.shared.windows``

* Phiên Spark luôn đặt ``spark.sql.session.timeZone = America/New_York``. Mọi phép tính
  giờ, phút, thứ trong tuần đều dựa trên múi giờ phiên, nên ``iso_weekday`` và ``slot_15m``
  là giờ New York. :func:`ensure_business_timezone` chặn mọi phiên đặt sai múi giờ.
* Cửa sổ 15 phút là ``[window_start, window_end)``, căn theo epoch như ``F.window``. Offset
  của New York luôn là số giờ nguyên nên mốc cửa sổ trùng mốc 00/15/30/45 giờ địa phương.
  Mốc 08:15 thuộc khung 08:15–08:30.
* Bucket 15 giây (Stream 2, spike) và bucket 1 phút (``stream_minute_counts``) cũng là
  ``[start, end)`` theo event time: sự kiện đúng 09:01:00 thuộc phút 09:01. Mọi bucket sinh từ
  :func:`interval_struct`; độ dài là tham số, mặc định lấy theo ``configs/demo.example.yaml``
  (``business_window_minutes``, ``spike_interval_seconds``, ``minute_bucket_seconds``).
* ``business_date``: ngày theo giờ New York (Batch 2 và Batch 3 gom theo ngày này).
* ``iso_weekday``: 1 = thứ Hai … 7 = Chủ nhật. ``slot_15m``: 0 = 00:00 … 95 = 23:45.

Module này không import ``ingestion``, ``pipeline`` hay ``warehouse``.
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

BUSINESS_TZ = "America/New_York"
WINDOW_DURATION = "15 minutes"
WINDOW_SECONDS = 15 * 60  # business_window_minutes = 15
SPIKE_INTERVAL_SECONDS = 15  # spike_interval_seconds
MINUTE_BUCKET_SECONDS = 60  # minute_bucket_seconds
SLOTS_PER_DAY = 24 * 60 * 60 // WINDOW_SECONDS  # 96
ISO_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"

WINDOW_START = "window_start"
WINDOW_END = "window_end"
BUSINESS_DATE = "business_date"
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
def interval_struct(ts: Column, seconds: int) -> Column:
    """Bucket ``[start, end)`` dài ``seconds`` giây, căn theo epoch như ``F.window``.

    Mọi độ dài bucket (15 giây, 1 phút, 15 phút) đi qua hàm này. Trả về struct ``start``/``end``.
    Mốc đúng biên thuộc bucket sau: 09:01:00 thuộc bucket bắt đầu lúc 09:01:00.
    """
    if isinstance(seconds, bool) or not isinstance(seconds, int) or seconds <= 0:
        raise ValueError(f"Độ dài bucket phải là số giây nguyên dương, nhận {seconds!r}")
    return F.window(ts, f"{seconds} seconds")


def window_struct(ts: Column, seconds: int = WINDOW_SECONDS) -> Column:
    """Cửa sổ 15 phút ``[start, end)`` của một thời điểm. Batch và stream đều dùng hàm này."""
    return interval_struct(ts, seconds)


def spike_bucket_struct(ts: Column, seconds: int = SPIKE_INTERVAL_SECONDS) -> Column:
    """Bucket 15 giây của Stream 2 (spike)."""
    return interval_struct(ts, seconds)


def minute_bucket_struct(ts: Column, seconds: int = MINUTE_BUCKET_SECONDS) -> Column:
    """Bucket 1 phút của ``stream_minute_counts``."""
    return interval_struct(ts, seconds)


def business_date(ts: Column) -> Column:
    """Ngày theo giờ của phiên (New York). Cần phiên đã qua :func:`ensure_business_timezone`."""
    return F.to_date(ts)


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


def add_business_date(df: DataFrame, ts_col: str, out_col: str = BUSINESS_DATE) -> DataFrame:
    """Thêm cột ngày nghiệp vụ (giờ New York) tính từ ``ts_col``."""
    ensure_business_timezone(df.sparkSession)
    return df.withColumn(out_col, business_date(F.col(ts_col)))


def add_interval_columns(
    df: DataFrame, ts_col: str, seconds: int, start_col: str, end_col: str
) -> DataFrame:
    """Thêm mốc đầu/cuối của bucket ``seconds`` giây theo ``ts_col`` (15 giây, 1 phút, ...)."""
    tmp = "__interval"
    return (
        df.withColumn(tmp, interval_struct(F.col(ts_col), seconds))
        .withColumn(start_col, F.col(f"{tmp}.start"))
        .withColumn(end_col, F.col(f"{tmp}.end"))
        .drop(tmp)
    )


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


def _demo() -> None:
    from datetime import datetime

    from nyc_taxi_pipeline.pipeline.spark_session import build_spark  # chỉ cho chạy thử

    spark = build_spark("demo-windows", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        # Mốc cuối là sau khi lùi giờ ngày 02/11/2025: 01:20 lần thứ hai (EST).
        instants = ["2025-03-31T08:15:00-04:00", "2025-03-31T08:29:59-04:00", "2025-11-02T01:20:07-05:00"]
        df = spark.createDataFrame([(t,) for t in instants], "text string").withColumn("ts", F.to_timestamp("text"))
        df = add_window_columns(df, "ts")
        df = add_interval_columns(df, "ts", SPIKE_INTERVAL_SECONDS, "bucket15s", "bucket15s_end")
        df = add_interval_columns(df, "ts", MINUTE_BUCKET_SECONDS, "minute", "minute_end")
        columns = [WINDOW_START, "bucket15s", "minute"]
        rows = df.select("text", SLOT_15M, ISO_WEEKDAY, *[format_iso(F.col(c)).alias(c) for c in columns]).collect()
        for row in rows:
            print(row.asDict())
        got = [(r[WINDOW_START], r[SLOT_15M], r["bucket15s"], r["minute"]) for r in rows]
        assert got == [
            ("2025-03-31T08:15:00-04:00", 33, "2025-03-31T08:15:00-04:00", "2025-03-31T08:15:00-04:00"),
            ("2025-03-31T08:15:00-04:00", 33, "2025-03-31T08:29:45-04:00", "2025-03-31T08:29:00-04:00"),
            ("2025-11-02T01:15:00-05:00", 5, "2025-11-02T01:20:00-05:00", "2025-11-02T01:20:00-05:00"),
        ], got
        print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
