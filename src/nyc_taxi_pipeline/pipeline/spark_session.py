# 2.1–2.3 · Phiên Spark dùng chung cho batch và stream (Mạnh).
#
# Đầu vào
# - Tên ứng dụng, master (mặc định local[*] hoặc giá trị của spark-submit) và cấu hình bổ sung.
#
# Đầu ra
# - SparkSession có spark.sql.session.timeZone = America/New_York.
"""Tạo SparkSession với múi giờ nghiệp vụ đã đặt sẵn.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.spark_session``
"""
from __future__ import annotations

from typing import Dict, Iterable, Mapping, Optional

from pyspark.sql import SparkSession

from nyc_taxi_pipeline.shared.windows import BUSINESS_TZ, configure_session

DEFAULT_CONF = {
    # Dữ liệu demo nhỏ. 200 partition mặc định làm stream có state chạy chậm.
    # Lưu ý: số partition của một truy vấn stream được chốt trong checkpoint lần đầu chạy.
    "spark.sql.shuffle.partitions": "8",
    # Spark 4 bật ANSI mặc định: cast chuỗi hỏng sẽ ném lỗi thay vì trả NULL. Normalization và batch dựa
    # vào NULL để gán reject_reason, nên giữ hành vi cũ.
    "spark.sql.ansi.enabled": "false",
}


def parse_conf(items: Iterable[str]) -> Dict[str, str]:
    """Đọc các cặp ``KEY=VALUE`` từ dòng lệnh."""
    conf: Dict[str, str] = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or not key.strip():
            raise ValueError(f"--conf cần dạng KEY=VALUE, nhận {item!r}")
        conf[key.strip()] = value.strip()
    return conf


def build_spark(
    app_name: str,
    master: Optional[str] = None,
    conf: Optional[Mapping[str, str]] = None,
    log_level: str = "WARN",
) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    if master:
        builder = builder.master(master)
    merged = dict(DEFAULT_CONF)
    merged.update(conf or {})
    merged["spark.sql.session.timeZone"] = BUSINESS_TZ
    for key, value in merged.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    configure_session(spark)
    spark.sparkContext.setLogLevel(log_level)
    return spark


def warm_warehouse(records, dsn):
    """Exercise Python deserialization and the executor's reusable pool without emitting events."""
    from ..warehouse.connection import transaction
    next(iter(records))
    with transaction(dsn) as conn, conn.cursor() as cursor:
        cursor.execute("SELECT 1")


def _demo() -> None:
    spark = build_spark("demo-session", master="local[2]", log_level="ERROR", conf={"spark.ui.enabled": "false"})
    try:
        zone = spark.conf.get("spark.sql.session.timeZone")
        ansi = spark.conf.get("spark.sql.ansi.enabled")
        bad = spark.sql("SELECT CAST('abc' AS INT) AS x").first()["x"]
        print(f"Spark {spark.version}, múi giờ {zone}, ANSI {ansi}, CAST('abc' AS INT) = {bad}")
        assert (zone, ansi, bad) == (BUSINESS_TZ, "false", None)
        assert parse_conf(["a=1", "b = x"]) == {"a": "1", "b": "x"}
        print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
