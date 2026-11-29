# 2.3 · Stream 1: cảnh báo baseline.
# Guide: docs/guide/pipeline/04-demand-alerts.md
#
# Đã có: đếm request theo (replay_id, scope_id, vùng đón, cửa sổ 15 phút) theo requested_at từ
# nhánh requests của router; console sink.
# TODO (thiết kế 17/11):
# - Ghi stream_window_counts (scope_id, coverage, is_final, update_version) qua repository mới.
# - Giữ snapshot hai baseline (all_days, same_weekday) khi mở cửa sổ; xét "đếm trước ≤ baseline < đếm sau".
# - Phát taxi-alerts với alert_id ổn định, chờ Kafka ack rồi mới upsert tổng; kèm chuỗi gradient.
# - Chốt cửa sổ sau watermark và đủ độ phủ.
"""Spark Structured Streaming: số request lũy kế theo phiên, vùng đón và cửa sổ 15 phút.

::

    router.route_events(...).requests ─► groupBy(replay_id, scope_id, pickup_zone_id, window 15 phút).count()
        ─► outputMode("update") + foreachBatch ─► sink (console; PostgreSQL tạm)

* Cửa sổ tính theo **event time** ``requested_at``, không theo lúc Spark nhận sự kiện.
* Chỉ đếm nhánh ``requests`` (``ride_requested`` có ``demand_valid``, đã khử trùng). Pickup và
  dropoff không vào đây nên không làm tăng ``request_count``.
* ``outputMode("update")``: mỗi micro-batch chỉ xuất các ô vừa thay đổi, kèm **tổng mới**.
  Sink ghi đè theo khóa ``(replay_id, scope_id, zone_id, window_start)``, nên ghi lại một lô
  (khi Spark chạy lại lô sau sự cố) vẫn cho cùng kết quả.
"""
from __future__ import annotations

import logging
from typing import Any, Callable, Dict, List, Optional

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.stream import router as R

log = logging.getLogger(__name__)

ZONE_ID = "zone_id"
REQUEST_COUNT = "request_count"
OUTPUT_COLUMNS = ("replay_id", "scope_id", ZONE_ID, P.WINDOW_START, P.WINDOW_END, REQUEST_COUNT)

Sink = Callable[[List[Dict[str, Any]], int], None]


# ---------------------------------------------------------------------------
# Đếm lũy kế
# ---------------------------------------------------------------------------
def build_replay_counts(
    raw: DataFrame,
    replay_id: str,
    watermark: Optional[str] = R.DEFAULT_WATERMARK,
    value_col: str = "value",
) -> DataFrame:
    """Tạo DataFrame stream (hoặc batch) có các cột :data:`OUTPUT_COLUMNS`."""
    requests = R.route_events(raw, replay_id, watermark=watermark, value_col=value_col).requests
    return count_requests(requests)


def count_requests(requests: DataFrame) -> DataFrame:
    """Đếm nhánh ``requests`` theo ``requested_at``: một dòng cho mỗi (phiên, scope, vùng đón, cửa sổ)."""
    counts = requests.groupBy(
        "replay_id",
        "scope_id",
        F.col(P.PICKUP_ZONE_ID).alias(ZONE_ID),
        P.window_struct(F.col(P.REQUESTED_AT)).alias("window"),
    ).agg(F.count(F.lit(1)).alias(REQUEST_COUNT))
    return counts.select(
        "replay_id",
        "scope_id",
        ZONE_ID,
        F.col("window.start").alias(P.WINDOW_START),
        F.col("window.end").alias(P.WINDOW_END),
        REQUEST_COUNT,
    )


def to_output_rows(batch_df: DataFrame) -> List[Dict[str, Any]]:
    """Gom một micro-batch về driver. Mốc thời gian là chuỗi ISO có offset New York.

    Mỗi lô chỉ chứa các ô vừa đổi (tối đa vài trăm vùng × vài cửa sổ) nên collect an toàn.
    """
    rows = (
        batch_df.select(
            "replay_id",
            "scope_id",
            ZONE_ID,
            P.format_iso(F.col(P.WINDOW_START)).alias(P.WINDOW_START),
            P.format_iso(F.col(P.WINDOW_END)).alias(P.WINDOW_END),
            F.col(REQUEST_COUNT).cast("long").alias(REQUEST_COUNT),
        )
        .orderBy(P.WINDOW_START, ZONE_ID)
        .collect()
    )
    return [r.asDict() for r in rows]


# ---------------------------------------------------------------------------
# Sink
# ---------------------------------------------------------------------------
def console_sink(rows: List[Dict[str, Any]], batch_id: int) -> None:
    if not rows:
        return
    print(f"--- micro-batch {batch_id}: {len(rows)} ô cập nhật")
    for r in rows:
        print(
            f"  {r['replay_id']} scope={r['scope_id']} zone={r[ZONE_ID]} "
            f"[{r[P.WINDOW_START]}, {r[P.WINDOW_END]}) request_count={r[REQUEST_COUNT]}"
        )


class PostgresUpsertSink:
    """Ghi tổng lũy kế theo khóa ``(replay_id, pickup_zone_id, window_start)``.

    TODO (task sau): chưa sửa sink. Hiện ánh xạ tạm ``zone_id`` → ``pickup_zone_id`` và
    ``request_count`` → ``trip_count`` để vẫn ghi vào bảng cũ; ``scope_id`` bị bỏ.

    Mỗi micro-batch chạy trong một giao dịch. Dòng mới được thêm, dòng đã có được gán
    ``trip_count`` bằng tổng mới. ``foreachBatch`` chạy tuần tự nên mỗi ``replay_id`` chỉ có
    một luồng ghi.

    Đây là cơ chế ghi tạm vào bảng ``replay_pickup_counts`` cũ của Bảo. Theo thiết kế mới cần
    chuyển sang repository ``upsert_window`` của warehouse/demand_repository.py.
    """

    def __init__(self, dsn: str, table: str = "replay_pickup_counts") -> None:
        self.dsn = dsn
        self.table = table

    def sql(self) -> str:
        return (
            f"INSERT INTO {self.table} (replay_id, pickup_zone_id, window_start, window_end, trip_count) "
            "VALUES %s "
            "ON CONFLICT (replay_id, pickup_zone_id, window_start) "
            "DO UPDATE SET window_end = EXCLUDED.window_end, trip_count = EXCLUDED.trip_count"
        )

    def __call__(self, rows: List[Dict[str, Any]], batch_id: int) -> None:
        if not rows:
            return
        import psycopg2
        from psycopg2.extras import execute_values

        values = [
            (r["replay_id"], r[ZONE_ID], r[P.WINDOW_START], r[P.WINDOW_END], r[REQUEST_COUNT]) for r in rows
        ]
        conn = psycopg2.connect(self.dsn)
        try:
            with conn:  # commit khi thành công, rollback khi lỗi
                with conn.cursor() as cur:
                    execute_values(cur, self.sql(), values)
        finally:
            conn.close()
        log.info("micro-batch %s: upsert %d dòng vào %s", batch_id, len(values), self.table)


# ---------------------------------------------------------------------------
# Chạy truy vấn
# ---------------------------------------------------------------------------
def start_replay_counts(
    counts: DataFrame,
    sink: Sink,
    checkpoint_location: str,
    trigger_interval: Optional[str] = "10 seconds",
    available_now: bool = False,
    query_name: Optional[str] = None,
) -> StreamingQuery:
    """Khởi động truy vấn. ``trigger_interval`` là nhịp đọc Kafka, không phải cửa sổ 15 phút."""

    def _process(batch_df: DataFrame, batch_id: int) -> None:
        sink(to_output_rows(batch_df), batch_id)

    writer = (
        counts.writeStream.outputMode("update")
        .foreachBatch(_process)
        .option("checkpointLocation", checkpoint_location)
    )
    if available_now:
        writer = writer.trigger(availableNow=True)
    elif trigger_interval:
        writer = writer.trigger(processingTime=trigger_interval)
    if query_name:
        writer = writer.queryName(query_name)
    return writer.start()
