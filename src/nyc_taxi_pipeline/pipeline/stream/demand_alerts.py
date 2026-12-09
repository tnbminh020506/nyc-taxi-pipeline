# 2.3 · Stream 1: cảnh báo baseline.
# Guide: docs/guide/pipeline/04-demand-alerts.md
#
# Đã có: đếm request theo (replay_id, scope_id, vùng đón, cửa sổ 15 phút) theo requested_at từ
# nhánh requests của router; giữ snapshot hai baseline; phát taxi-alerts, chờ ack rồi ghi tổng tuyệt
# đối qua repository (request_repository.py, alert_publisher.py).
# Chốt cửa sổ của writer request theo G28; gradient lấy từ bản công bố của Batch 2 (read_latest_trend).
# TODO (task sau):
# - Thay repository giả bằng repository của warehouse/ (decisions.md B4, B5, B9).
"""Spark Structured Streaming: đếm request 15 phút và cảnh báo vượt baseline.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.demand_alerts``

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

Chốt cửa sổ (G28), khi ``AlertConfig.watermark_delay`` khác ``None``
--------------------------------------------------------------------
* Mốc chốt của phiên = ``window_end`` lớn nhất đã nhận trừ ``watermark_delay``, lưu trong kho, ghi **sau
  cùng** mỗi lô, không lùi.
* Cửa sổ có ``window_end <= mốc`` được ghi ``request_is_final = true``; vùng trong ``zones`` chưa có dòng
  được ghi dòng 0 kèm snapshot đọc theo lô. Dòng chỉ ``is_final`` và ``coverage = confirmed`` khi writer
  vòng đời cũng đã chốt (kho tính).
* Ô thuộc cửa sổ đã chốt **từ lô trước** bị bỏ (``late_windows_dropped``): số đã final không đổi và không
  phát cảnh báo cho nó. Mốc tính theo ``window_end`` nên có thể sớm hơn tới 15 phút so với watermark của
  Spark.
* Thứ tự ack giữ nguyên: mọi lần ghi tổng, kể cả cờ final, đứng sau khi Kafka ack.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB
from nyc_taxi_pipeline.pipeline.stream import router as R
from nyc_taxi_pipeline.pipeline.stream.alert_publisher import Alert, AlertPublisher
from nyc_taxi_pipeline.pipeline.stream.request_repository import (
    REQUEST_FINAL,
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
    watermark_delay: Optional[timedelta] = None  # None: không chốt cửa sổ
    zones: Tuple[int, ...] = ()  # vùng nhận dòng 0 khi cửa sổ chốt

    def __post_init__(self) -> None:
        delay = self.watermark_delay
        if delay is not None and (not isinstance(delay, timedelta) or delay < timedelta(0)):
            raise ValueError(f"watermark_delay phải là timedelta không âm hoặc None, nhận {delay!r}")


@dataclass
class BatchResult:
    batch_id: int
    cells: int = 0
    new_windows: int = 0
    new_windows_without_baseline: int = 0
    prewritten: int = 0  # Cửa sổ mới ghi trước khi phát cảnh báo.
    upserted: int = 0
    late_windows_dropped: int = 0  # ô thuộc cửa sổ đã chốt từ lô trước
    windows_finalized: int = 0  # dòng được ghi request_is_final = true
    zero_windows: int = 0  # dòng 0 ghi thêm khi chốt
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


def new_york_time(instant: datetime) -> datetime:
    """Cùng thời điểm, viết theo offset New York (quy tắc đổi giờ của Mỹ từ 2007).

    Dùng cho mốc cửa sổ sinh trong Python (dòng 0, API): kho baseline chọn slot theo giờ địa phương, và
    Python 3.8 của image không có thư viện múi giờ. Test đối chiếu kết quả với Spark.
    """
    utc = instant.astimezone(timezone.utc)

    def sunday(month: int, nth: int, hour: int) -> datetime:
        first = datetime(utc.year, month, 1, hour, tzinfo=timezone.utc)
        return first + timedelta(days=(6 - first.weekday()) % 7 + 7 * (nth - 1))

    summer = sunday(3, 2, 7) <= utc < sunday(11, 1, 6)  # 02:00 địa phương
    return utc.astimezone(timezone(timedelta(hours=-4 if summer else -5)))


_WINDOW = timedelta(seconds=P.WINDOW_SECONDS)


def _window_floor(instant: datetime) -> datetime:
    epoch = int(instant.timestamp() // P.WINDOW_SECONDS) * P.WINDOW_SECONDS
    return datetime.fromtimestamp(epoch, tz=timezone.utc)


@dataclass
class _Session:
    """Tiến độ chốt của một phiên trong lô đang xử lý."""

    before: Optional[datetime]  # mốc đã chốt trước lô
    mark: Optional[datetime]  # mốc sau lô
    earliest: datetime
    latest: datetime
    scopes: List[str]


def _sessions(rows: List[Dict[str, Any]], repository: StreamRequestRepository, config: AlertConfig) -> Dict[str, _Session]:
    sessions = {}
    for replay_id in sorted({r["replay_id"] for r in rows}):
        mine = [r for r in rows if r["replay_id"] == replay_id]
        state = repository.read_request_progress(replay_id)
        starts = [datetime.fromisoformat(r[P.WINDOW_START]) for r in mine]
        ends = [datetime.fromisoformat(r[P.WINDOW_END]) for r in mine]
        earliest = min(starts + ([state["earliest_window_start"]] if state["earliest_window_start"] else []))
        latest = max(ends + ([state["latest_window_end"]] if state["latest_window_end"] else []))
        before = state["closed_through"]
        candidate = latest.astimezone(timezone.utc) - config.watermark_delay
        mark = candidate if before is None else max(before, candidate)
        scopes = sorted(set(state["scope_ids"]) | {r["scope_id"] for r in mine})
        sessions[replay_id] = _Session(before, mark, earliest, latest, scopes)
    return sessions


def _closing_writes(
    session: _Session,
    repository: StreamRequestRepository,
    config: AlertConfig,
    writes: Dict[str, List[Dict[str, Any]]],
    result: BatchResult,
) -> None:
    """Thêm vào ``writes`` dòng final của cửa sổ vừa chốt (đã lưu, hoặc dòng 0 của ``zones``)."""
    start = _window_floor(session.earliest)
    if session.before is not None:
        start = max(start, _window_floor(session.before))
    newly = []
    while start + _WINDOW <= session.mark:
        if session.before is None or start + _WINDOW > session.before:
            newly.append(start)
        start += _WINDOW
    for scope_id in session.scopes:
        written = {(w[ZONE_ID], w[P.WINDOW_START]) for w in writes.get(scope_id, [])}
        stored = repository.read_request_windows_between(scope_id, session.before, session.mark)
        extra = []
        for (zone_id, window_start), row in sorted(stored.items(), key=lambda item: (item[0][1], item[0][0])):
            if (zone_id, window_start) in written:
                continue
            extra.append({
                ZONE_ID: zone_id, P.WINDOW_START: window_start, P.WINDOW_END: row[P.WINDOW_END],
                REQUEST_COUNT: row[REQUEST_COUNT], "coverage": "provisional", REQUEST_FINAL: True,
                **{c: row.get(c) for c in SNAPSHOT_COLUMNS},
            })
        zero_keys = [
            (zone_id, new_york_time(window_start))
            for window_start in newly
            for zone_id in config.zones
            if (zone_id, window_start) not in written and (zone_id, window_start) not in stored
        ]
        pairs = (
            repository.read_baseline_pair(config.baseline_scope_id or scope_id, zero_keys) if zero_keys else {}
        )
        for zone_id, window_start in zero_keys:
            extra.append({
                ZONE_ID: zone_id, P.WINDOW_START: window_start,
                P.WINDOW_END: new_york_time(window_start + _WINDOW), REQUEST_COUNT: 0, "coverage": "provisional",
                REQUEST_FINAL: True, **empty_snapshot(), **pairs.get((zone_id, window_start), {}),
            })
        if extra:
            writes.setdefault(scope_id, []).extend(extra)
            result.windows_finalized += len(extra)
            result.zero_windows += len(zero_keys)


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
    sessions = {} if config.watermark_delay is None else _sessions(rows, repository, config)
    if sessions:
        open_rows = []
        for row in rows:
            before = sessions[row["replay_id"]].before
            if before is not None and datetime.fromisoformat(row[P.WINDOW_END]) <= before:
                result.late_windows_dropped += 1
            else:
                open_rows.append(row)
        rows = open_rows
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
            if sessions:
                final = end <= sessions[row["replay_id"]].mark
                write.update({"coverage": "provisional", REQUEST_FINAL: final})  # kho đặt coverage cuối
                result.windows_finalized += final
            writes.setdefault(scope_id, []).append(write)
            if key not in stored:
                prewrite = {**write, REQUEST_COUNT: previous}
                if sessions:  # số ghi trước chưa phải số cuối
                    prewrite[REQUEST_FINAL] = False
                new_writes.setdefault(scope_id, []).append(prewrite)

    for session in sessions.values():
        _closing_writes(session, repository, config, writes, result)  # chỉ đọc; ghi sau khi ack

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
    for replay_id, session in sessions.items():  # mốc chốt ghi sau cùng
        repository.commit_request_progress(replay_id, session.earliest, session.latest, session.mark, session.scopes)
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


def _demo() -> None:
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.stream.alert_publisher import InMemoryAlertPublisher
    from nyc_taxi_pipeline.pipeline.stream.request_repository import InMemoryStreamRepository

    repository = InMemoryStreamRepository()
    repository.load_baselines([
        {"scope_id": D.SCOPE, "batch_version": "v1", "baseline_type": kind, "zone_id": 161, "slot_15m": 32,
         "weekday_key": key, "applies_on": D.D, "reference_windows": 4, "baseline_value": value}
        for kind, key, value in (("all_days", 0, 20.0), ("same_weekday", 1, 25.0))
    ])

    def run(count, batch_id, publisher):
        row = {"replay_id": D.REPLAY, "scope_id": D.SCOPE, "zone_id": 161, "window_start": D.local("08:00"),
               "window_end": D.local("08:15"), "request_count": count}
        return process_request_batch([row], batch_id, repository, publisher, AlertConfig(writer_generation=1))

    publisher = InMemoryAlertPublisher()
    fired = {}
    for batch_id, count in enumerate((20, 21, 25, 26)):
        alerts = run(count, batch_id, publisher).alerts
        fired[count] = [c["baseline_type"] for a in alerts for c in a["conditions"]]
        print(f"count {count} (baseline 20/25) → cảnh báo {fired[count]}")
    assert fired == {20: [], 21: ["all_days"], 25: [], 26: ["same_weekday"]}

    assert run(26, 3, publisher).alerts == [] and len(publisher.published) == 2  # retry cùng lô: không báo lặp
    repository.load_baselines([
        {"scope_id": D.SCOPE, "batch_version": "v2", "baseline_type": "all_days", "zone_id": 161, "slot_15m": 32,
         "weekday_key": 0, "applies_on": D.D, "reference_windows": 4, "baseline_value": 100.0}
    ])
    run(27, 4, publisher)
    [window] = repository.written_windows()
    print(f"publish v2 giữa khung: ô vẫn giữ baseline {window['all_days_baseline_value']} "
          f"({window['all_days_batch_version']})")
    assert (window["all_days_baseline_value"], window["all_days_batch_version"]) == (20.0, "v1")

    merged = InMemoryStreamRepository()
    merged.load_baselines([
        {"scope_id": D.SCOPE, "batch_version": "v1", "baseline_type": kind, "zone_id": 161, "slot_15m": 32,
         "weekday_key": key, "applies_on": D.D, "reference_windows": 4, "baseline_value": value}
        for kind, key, value in (("all_days", 0, 20.0), ("same_weekday", 1, 25.0))
    ])
    both = process_request_batch(
        [{"replay_id": D.REPLAY, "scope_id": D.SCOPE, "zone_id": 161, "window_start": D.local("08:00"),
          "window_end": D.local("08:15"), "request_count": 26}], 0, merged, InMemoryAlertPublisher(),
        AlertConfig(writer_generation=1),
    ).alerts
    print(f"một lần vượt cả hai ngưỡng → {len(both)} thông điệp, {len(both[0]['conditions'])} điều kiện")
    assert len(both) == 1 and len(both[0]["conditions"]) == 2

    # Lỗi Kafka khi vượt ngưỡng: ô đã có giữ nguyên tổng; ô mới chỉ có dòng ghi trước với tổng 0.
    broken = InMemoryStreamRepository()
    broken.load_baselines([
        {"scope_id": D.SCOPE, "batch_version": "v1", "baseline_type": "all_days", "zone_id": zone, "slot_15m": 32,
         "weekday_key": 0, "applies_on": D.D, "reference_windows": 4, "baseline_value": 20.0}
        for zone in (161, 230)
    ])

    def batch(batch_id, counts, publisher):
        rows = [{"replay_id": D.REPLAY, "scope_id": D.SCOPE, "zone_id": zone, "window_start": D.local("08:00"),
                 "window_end": D.local("08:15"), "request_count": count} for zone, count in counts]
        process_request_batch(rows, batch_id, broken, publisher, AlertConfig(writer_generation=1))

    def totals():
        return {r["zone_id"]: r["request_count"] for r in broken.written_windows()}

    batch(0, [(161, 19)], InMemoryAlertPublisher())
    try:
        batch(1, [(161, 26), (230, 3)], InMemoryAlertPublisher(failures=1))
    except ConnectionError as error:
        print(f"{error}; tổng trong kho sau lỗi: {totals()}")
    else:
        raise AssertionError("phải lỗi khi Kafka không ack")
    assert totals() == {161: 19, 230: 0}
    print("OK")


if __name__ == "__main__":
    _demo()
