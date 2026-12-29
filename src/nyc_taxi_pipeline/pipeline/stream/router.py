# 2.1 · Chuẩn hóa và router ba loại sự kiện — phần stream.
# Guide: docs/guide/pipeline/01-normalization-routing.md
#
# TODO (task sau): admission ledger. Router đã giữ metadata Kafka (kafka_topic/partition/offset/
# timestamp) trên mọi nhánh để ghi ledger; việc ghi ledger và dedupe vĩnh viễn thuộc warehouse.
"""Đọc sự kiện từ Kafka hoặc JSON Lines, kiểm tra, lọc phiên, khử trùng và chia nhánh.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.router``

Luồng xử lý
-----------
::

    Kafka value (JSON) ─► parse_events ─► normalize_events (2.1) ─► observe (số liệu chất lượng)
        ├─ phiên khác ─────────────────────────────────► chỉ đếm (rows_other_replay)
        ├─ lỗi/cách ly ────────────────────────────────► rejected
        └─ hợp lệ, đúng phiên, theo từng loại:
             ride_requested   ─► requests  (chỉ demand_valid; kèm match_eligible)
             pickup_completed ─► pickups
             dropoff_completed─► dropoffs
           mỗi nhánh: withWatermark(event time của loại đó)
             ─► dropDuplicatesWithinWatermark(replay_id, event_id)       # tầng sự kiện
             ─► dropDuplicatesWithinWatermark(khóa nghiệp vụ của loại)   # tầng nghiệp vụ

Quy tắc ngữ nghĩa
-----------------
* ``pickup_completed`` và ``dropoff_completed`` **không bao giờ** vào ``requests`` nên không làm
  tăng request count.
* ``dropoff_completed`` đến trước ``pickup_completed`` vẫn được giữ ở ``dropoffs``. Router không
  tự tạo trip; ghép quan hệ trip cần state xuyên cửa sổ ở task sau.
* Sự kiện của ``replay_id`` khác không phải lỗi: chỉ vào ``rows_other_replay``.

Khử trùng
---------
Hai tầng bằng ``dropDuplicatesWithinWatermark`` (Spark ≥ 3.5): tầng sự kiện theo
``(replay_id, event_id)`` rồi tầng nghiệp vụ theo khóa của loại (contracts.md; xem
``shared.events.BUSINESS_KEY``). Hai ``event_id`` khác nhau cùng ``request_id`` chỉ tính một request.

**Dedupe chỉ bền trong phạm vi watermark và checkpoint.** Sự kiện cũ hơn watermark bị bỏ (đếm vào
``late_rows_dropped``), và nếu mất checkpoint thì state dedupe mất theo. Dedupe vĩnh viễn cần ledger
ở warehouse (task sau). Không đặt watermark (``None``) thì dùng ``dropDuplicates`` thường, state
không bị giới hạn.

Watermark theo event time của **từng loại** (``requested_at``, ``picked_up_at``, ``completed_at``),
độ trễ là tham số ``watermark``.

Giới hạn hiện tại
-----------------
* Nếu chạy nhiều truy vấn từ cùng một :class:`RoutedStreams` (ví dụ Stream 1 dùng ``requests``,
  Stream 2 dùng ``pickups``/``dropoffs``) thì mỗi truy vấn tự đọc lại nguồn và tự tính ``observe``:
  số liệu chất lượng lặp theo số truy vấn, không được cộng gộp giữa các truy vấn.
* Nhánh ``rejected`` không khử trùng nên một sự kiện lỗi gửi lại sẽ xuất hiện nhiều lần.
* Hai ``dropDuplicatesWithinWatermark`` nối tiếp rồi aggregation chế độ ``update`` đã chạy được trên
  Spark 3.5.3. Khi thêm state cho cảnh báo (Stream 1) phải kiểm tra lại.
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional, Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.shared import events as E

EVENT_SCHEMA = E.EVENT_SCHEMA

QUALITY_METRICS_NAME = "replay_quality"
DEFAULT_WATERMARK = "1 hour"

# Metadata Kafka giữ lại để ghi admission ledger. Nguồn JSON Lines không có nên là NULL.
KAFKA_METADATA = (
    ("topic", "kafka_topic", T.StringType()),
    ("partition", "kafka_partition", T.IntegerType()),
    ("offset", "kafka_offset", T.LongType()),
    ("timestamp", "kafka_timestamp", T.TimestampType()),
)
KAFKA_COLUMNS = tuple(out for _, out, _ in KAFKA_METADATA)

_COMMON_OUT = ("replay_id", "scope_id", "event_id", "event_type", "source_kind", "source_file", "source_record_id")

REQUEST_COLUMNS = _COMMON_OUT + (
    "request_id", "requested_at", "pickup_zone_id", "dropoff_zone_id",
    "pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon",
    "source_duration_seconds", "coordinates_simulated",
    P.MATCH_ELIGIBLE, P.MATCH_INELIGIBLE_REASON,
) + KAFKA_COLUMNS

PICKUP_COLUMNS = _COMMON_OUT + (
    "trip_id", "request_ids", "dropoff_ordered", "picked_up_at", "pickup_zone_id", "pickup_lat", "pickup_lon",
    "trip_mode", "outbox_id",
) + KAFKA_COLUMNS

DROPOFF_COLUMNS = _COMMON_OUT + (
    "trip_id", "request_id", "completed_at", "dropoff_zone_id", "dropoff_lat", "dropoff_lon",
    "scheduled_event_id",
) + KAFKA_COLUMNS

REJECTED_COLUMNS = (
    "raw_value", "schema_version", "replay_id", "scope_id", "event_id", "event_type",
    P.REJECT_REASON,
) + KAFKA_COLUMNS


@dataclass(frozen=True)
class RoutedStreams:
    """Bốn nhánh của router. Cột của từng nhánh là các hằng ``*_COLUMNS`` của module.

    * ``requests``: chỉ ``demand_valid``, đã khử trùng; giữ ``match_eligible`` và lý do.
    * ``pickups``, ``dropoffs``: đã khử trùng, nguyên dạng.
    * ``rejected``: mọi bản ghi của phiên (hoặc không rõ phiên) bị loại hoặc cách ly, kèm
      ``reject_reason`` và metadata Kafka. Không gồm sự kiện phiên khác, dòng trùng hay dòng trễ
      bị watermark bỏ (những loại này chỉ có trong số liệu chất lượng).
    """

    requests: DataFrame
    pickups: DataFrame
    dropoffs: DataFrame
    rejected: DataFrame


# ---------------------------------------------------------------------------
# Đọc và kiểm tra sự kiện
# ---------------------------------------------------------------------------
def parse_events(raw: DataFrame, value_col: str = "value", *, passthrough: Sequence[str] = ()) -> DataFrame:
    """Tách JSON theo ``EVENT_SCHEMA``. Giữ ``raw_value`` và metadata Kafka (NULL nếu nguồn không có)."""
    text = F.col(value_col).cast("string")
    meta = []
    for source, out, dtype in KAFKA_METADATA:
        col = F.col(source).cast(dtype) if source in raw.columns else F.lit(None).cast(dtype)
        if out in raw.columns:
            col = F.col(out)
        meta.append(col.alias(out))
    parsed = raw.select(text.alias("raw_value"), F.from_json(text, EVENT_SCHEMA).alias("event"),
                        *meta, *passthrough)
    return parsed.select(
        "raw_value",
        *[F.col(f"event.{f.name}").alias(f.name) for f in EVENT_SCHEMA],
        *KAFKA_COLUMNS,
        *passthrough,
    )


def prepare_events(raw: DataFrame, replay_id: str, value_col: str = "value", *,
                   passthrough: Sequence[str] = ()) -> DataFrame:
    """Sự kiện đã chuẩn hóa (:func:`normalization.normalize_events`), kèm cờ ``is_other_replay``.

    ``is_other_replay`` đúng khi ``replay_id`` của sự kiện có giá trị và khác ``replay_id`` của phiên.
    """
    normalized = P.normalize_events(parse_events(raw, value_col, passthrough=passthrough))
    other = F.coalesce((F.col("replay_id") != "") & (F.col("replay_id") != replay_id), F.lit(False))
    return normalized.withColumn("is_other_replay", other)


def stream_quality_columns() -> List[Column]:
    return P.event_quality_columns(F.col("is_other_replay"))


def _dedupe(
    df: DataFrame, time_col: str, business_key: Sequence[str], watermark: Optional[str], streaming: bool
) -> DataFrame:
    """Hai tầng khử trùng: ``(replay_id, event_id)`` rồi khóa nghiệp vụ. Xem docstring module."""
    event_key = list(E.EVENT_KEY)
    key = list(business_key)
    if streaming and watermark:
        df = df.withWatermark(time_col, watermark)
        return df.dropDuplicatesWithinWatermark(event_key).dropDuplicatesWithinWatermark(key)
    return df.dropDuplicates(event_key).dropDuplicates(key)


def route_events(
    raw: DataFrame,
    replay_id: str,
    watermark: Optional[str] = DEFAULT_WATERMARK,
    value_col: str = "value",
) -> RoutedStreams:
    """Đọc, kiểm tra, lọc phiên, khử trùng và chia ba nhánh cộng nhánh lỗi.

    ``raw`` cần một cột chuỗi JSON (``value``), có thể kèm ``topic, partition, offset, timestamp``
    của Kafka. Đó có thể là Kafka, JSON Lines hoặc DataFrame tĩnh khi test. Với stream, số liệu chất
    lượng được gắn qua ``observe`` (tên :data:`QUALITY_METRICS_NAME`).
    """
    streaming = raw.isStreaming
    prepared = prepare_events(raw, replay_id, value_col)
    if streaming:
        prepared = prepared.observe(QUALITY_METRICS_NAME, *stream_quality_columns())

    in_session = ~F.col("is_other_replay")
    valid = in_session & F.col(P.REJECT_REASON).isNull()

    def branch(event_type: str, columns: Sequence[str]) -> DataFrame:
        df = prepared.filter(valid & (F.col("event_type") == event_type))
        if event_type == E.RIDE_REQUESTED:
            df = df.filter(F.col(P.DEMAND_VALID))
        time_col = E.EVENT_TIME_COLUMN[event_type]
        return _dedupe(df.select(*columns), time_col, E.BUSINESS_KEY[event_type], watermark, streaming)

    return RoutedStreams(
        requests=branch(E.RIDE_REQUESTED, REQUEST_COLUMNS),
        pickups=branch(E.PICKUP_COMPLETED, PICKUP_COLUMNS),
        dropoffs=branch(E.DROPOFF_COMPLETED, DROPOFF_COLUMNS),
        rejected=prepared.filter(in_session & F.col(P.REJECT_REASON).isNotNull()).select(*REJECTED_COLUMNS),
    )


# ---------------------------------------------------------------------------
# Nguồn
# ---------------------------------------------------------------------------
def read_kafka_events(
    spark: SparkSession,
    bootstrap_servers: str,
    topic: str,
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: Optional[int] = None,
    *,
    raw_records: bool = False,
) -> DataFrame:
    """Đọc Kafka. Giữ ``value`` và ``topic, partition, offset, timestamp`` làm metadata."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", str(raw_records).lower())
    )
    if max_offsets_per_trigger:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    if raw_records:
        return reader.option("includeHeaders", "true").load()
    return reader.load().select(
        F.col("value").cast("string").alias("value"), "topic", "partition", "offset", "timestamp"
    )


def read_jsonl_events(spark: SparkSession, input_dir: str, max_files_per_trigger: int = 1) -> DataFrame:
    """Đọc thư mục JSON Lines như một stream (mỗi file là một lô). Dùng để thử khi chưa có Kafka."""
    return spark.readStream.option("maxFilesPerTrigger", str(max_files_per_trigger)).text(input_dir)


# ---------------------------------------------------------------------------
# Theo dõi chất lượng của truy vấn stream
# ---------------------------------------------------------------------------
def _is_dedupe_operator(op: Dict[str, Any]) -> bool:
    # Tên operator của dropDuplicates là "dedupe"; dropDuplicatesWithinWatermark có thể khác
    # (tùy loại state), nên so khớp theo tiền tố.
    return str(op.get("operatorName") or "").startswith("dedupe")


def summarize_progress(progress: Dict[str, Any]) -> Dict[str, Any]:
    """Rút số liệu chất lượng từ một ``StreamingQueryProgress``.

    ``duplicates_dropped`` cộng số dòng trùng của **mọi** operator dedupe (hai tầng, mọi nhánh).
    """
    summary: Dict[str, Any] = {
        "batch_id": progress.get("batchId"),
        "input_rows": progress.get("numInputRows", 0),
        "watermark": (progress.get("eventTime") or {}).get("watermark"),
    }
    observed = (progress.get("observedMetrics") or {}).get(QUALITY_METRICS_NAME) or {}
    if hasattr(observed, "asDict"):  # PySpark 4 trả Row; bản 3.5 trả dict
        observed = observed.asDict()
    for key, value in observed.items():
        summary[key] = int(value or 0)
    duplicates = 0
    late = 0
    # Lô không có dữ liệu (chỉ để đẩy watermark) báo lại số liệu cũ của operator, nên bỏ qua.
    operators = (progress.get("stateOperators") or []) if summary["input_rows"] else []
    for op in operators:
        late += int(op.get("numRowsDroppedByWatermark") or 0)
        if _is_dedupe_operator(op):
            duplicates += int((op.get("customMetrics") or {}).get("numDroppedDuplicateRows") or 0)
    summary["duplicates_dropped"] = duplicates
    summary["late_rows_dropped"] = late
    return summary


def total_quality(summaries: List[Dict[str, Any]]) -> Dict[str, int]:
    totals: Dict[str, int] = {}
    for s in summaries:
        for key, value in s.items():
            if key in ("batch_id", "watermark"):
                continue
            totals[key] = totals.get(key, 0) + int(value or 0)
    return totals


def monitor_stream(query: StreamingQuery, name: str, *, on_poll=None) -> None:
    """Persist throughput, trigger duration and Kafka lag without retaining an unbounded history."""
    directory = os.getenv("TAXI_LOG_DIR")
    if not directory:
        if on_poll is None:
            query.awaitTermination()
        else:
            while not query.awaitTermination(1):
                on_poll()
        return
    last = -1
    with (Path(directory) / f"{name}.jsonl").open("a", encoding="utf-8") as sink:
        while True:
            ended = query.awaitTermination(1)
            progress = query.lastProgress
            if progress and progress["batchId"] > last:
                # Catch up if several triggers ran between polls.
                recent = query.recentProgress if progress["batchId"] > last + 1 else [progress]
                for item in recent:
                    p = json.loads(item.json) if hasattr(item, "json") else item
                    if p["batchId"] <= last or not p.get("durationMs", {}).get("addBatch"):
                        continue
                    row = {key: p.get(key) for key in ("timestamp", "runId", "batchId", "numInputRows",
                           "inputRowsPerSecond", "processedRowsPerSecond", "durationMs")}
                    row["kafka"] = [s.get("metrics", {}) for s in p.get("sources", [])]
                    print(json.dumps(row), file=sink, flush=True)
                    last = p["batchId"]
            if ended:
                return
            if on_poll is not None:
                on_poll()


def wait_and_log(
    query: StreamingQuery,
    poll_seconds: float = 5.0,
    on_progress: Optional[Callable[[Dict[str, Any]], None]] = None,
    timeout_seconds: Optional[float] = None,
) -> List[Dict[str, Any]]:
    """Chờ truy vấn và gọi ``on_progress`` cho mỗi micro-batch mới. Trả về toàn bộ tóm tắt."""
    seen = set()
    summaries: List[Dict[str, Any]] = []
    deadline = time.monotonic() + timeout_seconds if timeout_seconds else None

    def drain() -> None:
        for progress in query.recentProgress:
            key = (progress.get("runId"), progress.get("batchId"))
            if key in seen:
                continue
            seen.add(key)
            summary = summarize_progress(progress)
            summaries.append(summary)
            if on_progress:
                on_progress(summary)

    try:
        while query.isActive:
            query.awaitTermination(poll_seconds)
            drain()
            if deadline is not None and time.monotonic() >= deadline:
                query.stop()
    finally:
        drain()
    if query.exception() is not None:
        raise RuntimeError(f"Truy vấn stream dừng vì lỗi: {query.exception()}")
    return summaries


def _demo() -> None:
    import json

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-router", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        events = [
            D.ride("a", D.local("08:01")), D.ride("a", D.local("08:01")),  # gửi lại
            D.ride("a", D.local("08:01"), event_id="other-id"),  # trùng khóa nghiệp vụ
            D.ride("b", D.local("08:02")),
            D.pickup("t", ["a", "b"], D.local("08:05")), D.dropoff("t", "a", D.local("08:15")),
            D.ride("bad", D.local("08:03"), pickup_zone_id=None),
        ]
        raw = spark.createDataFrame([(json.dumps(e),) for e in events], "value string")
        routed = route_events(raw, D.REPLAY)
        counts = {name: getattr(routed, name).count() for name in ("requests", "pickups", "dropoffs", "rejected")}
        print(f"{len(events)} dòng vào → {counts}")
        assert counts == {"requests": 2, "pickups": 1, "dropoffs": 1, "rejected": 1}, counts
        print("OK")  # pickup không làm tăng số request
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
