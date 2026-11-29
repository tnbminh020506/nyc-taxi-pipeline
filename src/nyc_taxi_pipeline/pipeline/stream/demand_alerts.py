# 2.3 · Stream 1: cảnh báo baseline.
# Guide: docs/guide/pipeline/04-demand-alerts.md
#
# Đã có: đếm request theo (replay_id, scope_id, vùng đón, cửa sổ 15 phút) theo requested_at từ
# nhánh requests của router; giữ snapshot hai baseline; phát taxi-alerts, chờ ack rồi ghi tổng tuyệt
# đối qua repository (request_repository.py, alert_publisher.py).
# TODO (task sau):
# - Chốt cửa sổ (is_final, coverage) sau watermark, đủ độ phủ và khi cả hai writer hoàn tất. Chưa làm
#   vì Stream 2 chưa có; hiện ghi coverage NULL.
# - Gradient thật từ Batch 2 qua read_latest_trend.
# - Thay repository giả bằng repository của warehouse/ (decisions.md B4, B5, B9).
"""Spark Structured Streaming: đếm request 15 phút và cảnh báo vượt baseline.

::

    router.route_events(...).requests ─► groupBy(replay_id, scope_id, vùng đón, window 15 phút).count()
        ─► outputMode("update") + foreachBatch ─► process_request_batch

* Cửa sổ tính theo **event time** ``requested_at``, không theo lúc Spark nhận sự kiện.
* Chỉ đếm nhánh ``requests`` (``ride_requested`` có ``demand_valid``, đã khử trùng). Pickup và
  dropoff không vào đây nên không làm tăng ``request_count``.
* ``outputMode("update")``: mỗi micro-batch chỉ xuất các ô vừa thay đổi, kèm **tổng mới**.

Một micro-batch (:func:`process_request_batch`)
-----------------------------------------------
1. Đọc trạng thái đã ghi của các ô. ``prev_count`` là tổng đã ghi trong kho, 0 nếu ô chưa có.
2. Ô chưa có là cửa sổ mới: đọc cặp baseline một lần theo lô. Ô đã có dùng **snapshot đã lưu**.
3. Mỗi loại baseline khác NULL vượt khi ``prev_count <= baseline < current_count``; hai loại cùng
   vượt gộp một thông điệp.
4. Lô có cảnh báo và có cửa sổ mới: ghi trước các cửa sổ mới với ``request_count = prev_count``
   (tức 0) và snapshot, để snapshot không đổi nếu tiến trình sập sau khi Kafka ack.
5. Phát mọi cảnh báo của lô và **chờ ack**. Lỗi thì exception, không tổng nào vượt ngưỡng được ghi.
6. Ghi tổng tuyệt đối của **mọi** ô.

Mọi lần ghi của một lô dùng cùng ``update_version`` ghép từ thế hệ writer của checkpoint và
``batch_id`` (:mod:`writer_version`). Spark chạy lại lô thì ``prev_count`` và snapshot vẫn như cũ nên
ra cùng cảnh báo, cùng ID. Sau bước 6, ``prev_count`` đã vượt baseline nên không báo lại.

Giới hạn hiện tại
-----------------
* Kho giả mất dữ liệu khi dừng tiến trình, nên khi demo dùng ``replay_id`` mới.
* ``evaluated_at`` là giờ thực, chưa dùng đồng hồ mô phỏng (decisions.md C10).
* Kho giả coi baseline đã stage là đã công bố (B3, B4).
* Chưa chốt cửa sổ (``is_final``, ``coverage``), chờ Stream 2.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB
from nyc_taxi_pipeline.pipeline.stream import router as R
from nyc_taxi_pipeline.pipeline.stream.alert_publisher import Alert, AlertPublisher
from nyc_taxi_pipeline.pipeline.stream.request_repository import (
    SNAPSHOT_COLUMNS,
    StreamRequestRepository,
    empty_snapshot,
    snapshot_column,
)
from nyc_taxi_pipeline.pipeline.stream.writer_version import update_version

log = logging.getLogger(__name__)

ZONE_ID = "zone_id"
REQUEST_COUNT = "request_count"
OUTPUT_COLUMNS = ("replay_id", "scope_id", ZONE_ID, P.WINDOW_START, P.WINDOW_END, REQUEST_COUNT)

ALERT_SCHEMA_VERSION = 1
ALERT_TYPE = "baseline_crossing"
_ALERT_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "nyc-taxi-pipeline/alerts")
TREND_UNAVAILABLE = {"status": "unavailable", "reason": "no_published_trend"}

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
# Cảnh báo
# ---------------------------------------------------------------------------
def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class AlertConfig:
    """Cấu hình của writer request.

    ``writer_generation`` bắt buộc: lấy từ checkpoint của truy vấn bằng
    ``writer_version.load_writer_generation``. ``baseline_scope_id`` bỏ trống thì dùng ``scope_id``
    của sự kiện (decisions.md G11).
    """

    writer_generation: int
    baseline_scope_id: Optional[str] = None
    clock: Callable[[], datetime] = _utc_now  # Thời điểm xử lý, ghi vào evaluated_at.


@dataclass
class BatchResult:
    batch_id: int
    cells: int = 0
    new_windows: int = 0
    new_windows_without_baseline: int = 0
    prewritten: int = 0  # Cửa sổ mới ghi trước khi phát cảnh báo.
    upserted: int = 0
    alerts: List[Alert] = field(default_factory=list)


def alert_id(replay_id: str, zone_id: int, window_start: datetime, baseline_type: str) -> str:
    """ID ổn định theo phiên–vùng–cửa sổ–loại baseline, không phụ thuộc lô hay thời gian xử lý."""
    if window_start.utcoffset() is None:
        raise ValueError("window_start phải có múi giờ")
    name = f"{replay_id}|{zone_id}|{int(window_start.timestamp())}|{baseline_type}"
    return str(uuid.uuid5(_ALERT_NAMESPACE, name))


def message_id(alert_ids: Sequence[str]) -> str:
    """ID của thông điệp: hash của danh sách ``alert_id`` đã sắp xếp."""
    return str(uuid.uuid5(_ALERT_NAMESPACE, "|".join(sorted(alert_ids))))


def crossed_conditions(
    replay_id: str,
    zone_id: int,
    window_start: datetime,
    previous_count: int,
    current_count: int,
    snapshot: Dict[str, Any],
) -> List[Dict[str, Any]]:
    """Các điều kiện ``previous_count <= baseline < current_count``. Baseline NULL thì bỏ qua loại đó."""
    conditions = []
    for baseline_type in HB.BASELINE_TYPES:
        value = snapshot.get(snapshot_column(baseline_type, "baseline_value"))
        if value is None or not previous_count <= value < current_count:
            continue
        conditions.append(
            {
                "alert_id": alert_id(replay_id, zone_id, window_start, baseline_type),
                "baseline_type": baseline_type,
                "baseline_value": value,
                "reference_windows": snapshot.get(snapshot_column(baseline_type, "reference_windows")),
                "publication_version": snapshot.get(snapshot_column(baseline_type, "batch_version")),
            }
        )
    return conditions


def _trend_payload(trend: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if trend is None:
        return dict(TREND_UNAVAILABLE)
    return {"status": "available", **trend}  # Kho tự báo status khác (thiếu dữ liệu) thì giữ nguyên.


def process_request_batch(
    rows: List[Dict[str, Any]],
    batch_id: int,
    repository: StreamRequestRepository,
    publisher: AlertPublisher,
    config: AlertConfig,
) -> BatchResult:
    """Xử lý một micro-batch các ô đã đổi (định dạng của :func:`to_output_rows`).

    Thứ tự bắt buộc: đọc kho → xét điều kiện → (ghi trước cửa sổ mới) → phát cảnh báo và chờ ack →
    ghi tổng. Mọi lỗi đều để exception bay ra.

    **Ghi trước cửa sổ mới** chỉ khi lô có cảnh báo và có cửa sổ chưa lưu: mỗi cửa sổ mới được ghi
    với ``request_count = prev_count`` (0) và snapshot vừa đọc. Lý do: nếu sập sau khi Kafka ack mà
    snapshot chưa lưu, lô chạy lại sẽ đọc baseline lần nữa và có thể gặp bản mới công bố, phát cảnh
    báo khác cảnh báo đã gửi. ``request_count`` ghi trước là tổng đã xác nhận, không phải số vượt
    ngưỡng, nên vẫn đúng quy tắc "Kafka ack trước ghi request_count vượt ngưỡng". Lỗi ở bước phát
    thì kho chỉ có thêm các dòng ghi trước này.

    ``update_version`` tính từ ``config.writer_generation`` và ``batch_id`` gốc của Spark; hai lần ghi
    của lô dùng cùng version nên lần sau ghi đè lần trước. Chuỗi gradient (``trend``) không nằm trong
    snapshot nên lô chạy lại đọc bản đang công bố.
    """
    version = update_version(config.writer_generation, batch_id)
    result = BatchResult(batch_id=batch_id, cells=len(rows))
    scopes: Dict[str, Dict[Any, Dict[str, Any]]] = {}
    for row in rows:
        start = datetime.fromisoformat(row[P.WINDOW_START])
        cells = scopes.setdefault(row["scope_id"], {})
        key = (row[ZONE_ID], start)
        if key in cells:
            raise ValueError(f"Lô có hai dòng cho cùng ô scope={row['scope_id']!r} {key}")
        cells[key] = row

    writes: Dict[str, List[Dict[str, Any]]] = {}
    new_writes: Dict[str, List[Dict[str, Any]]] = {}
    for scope_id, cells in sorted(scopes.items()):
        keys = sorted(cells, key=lambda k: (k[1], k[0]))
        stored = repository.read_request_windows(scope_id, keys)
        new_keys = [k for k in keys if k not in stored]
        pairs = (
            repository.read_baseline_pair(config.baseline_scope_id or scope_id, new_keys) if new_keys else {}
        )
        result.new_windows += len(new_keys)
        for key in keys:
            zone_id, start = key
            row = cells[key]
            current = row[REQUEST_COUNT]
            if key in stored:
                previous = stored[key]["request_count"]
                snapshot = {c: stored[key].get(c) for c in SNAPSHOT_COLUMNS}
            else:
                previous = 0
                snapshot = {**empty_snapshot(), **pairs.get(key, {})}
                if all(snapshot[snapshot_column(t, "baseline_value")] is None for t in HB.BASELINE_TYPES):
                    result.new_windows_without_baseline += 1
            end = datetime.fromisoformat(row[P.WINDOW_END])
            conditions = crossed_conditions(row["replay_id"], zone_id, start, previous, current, snapshot)
            if conditions:
                result.alerts.append(
                    {
                        "schema_version": ALERT_SCHEMA_VERSION,
                        "alert_type": ALERT_TYPE,
                        "message_id": message_id([c["alert_id"] for c in conditions]),
                        "replay_id": row["replay_id"],
                        "scope_id": scope_id,
                        ZONE_ID: zone_id,
                        P.WINDOW_START: row[P.WINDOW_START],
                        P.WINDOW_END: row[P.WINDOW_END],
                        "previous_count": previous,
                        REQUEST_COUNT: current,
                        "conditions": conditions,
                        "trend": _trend_payload(repository.read_latest_trend(scope_id, zone_id, as_of=end)),
                        "evaluated_at": config.clock().astimezone(timezone.utc).isoformat(),
                    }
                )
            write = {
                ZONE_ID: zone_id,
                P.WINDOW_START: start,
                P.WINDOW_END: end,
                REQUEST_COUNT: current,
                "coverage": None,
                **snapshot,
            }
            writes.setdefault(scope_id, []).append(write)
            if key not in stored:
                new_writes.setdefault(scope_id, []).append({**write, REQUEST_COUNT: previous})

    if result.alerts:
        # Lưu snapshot của cửa sổ mới trước khi phát (xem docstring).
        for scope_id, scope_rows in new_writes.items():
            repository.upsert_stream_request_total(scope_id, scope_rows, update_version=version)
            result.prewritten += len(scope_rows)
        # Chờ ack của toàn bộ cảnh báo trước khi ghi bất kỳ tổng mới nào.
        publisher.publish(result.alerts)
    for scope_id, scope_rows in writes.items():
        repository.upsert_stream_request_total(scope_id, scope_rows, update_version=version)
        result.upserted += len(scope_rows)
    log.info(
        "micro-batch %s (update_version %s): %d ô cập nhật, %d cảnh báo, %d dòng ghi trước, %d dòng upsert "
        "(%d cửa sổ mới, %d không có baseline)",
        batch_id, version, result.cells, len(result.alerts), result.prewritten, result.upserted,
        result.new_windows, result.new_windows_without_baseline,
    )
    return result


# ---------------------------------------------------------------------------
# Chạy truy vấn
# ---------------------------------------------------------------------------
def alert_sink(repository: StreamRequestRepository, publisher: AlertPublisher, config: AlertConfig) -> Sink:
    """Sink cho :func:`start_replay_counts`: mỗi micro-batch qua :func:`process_request_batch`."""

    def sink(rows: List[Dict[str, Any]], batch_id: int) -> None:
        process_request_batch(rows, batch_id, repository, publisher, config)

    return sink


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
