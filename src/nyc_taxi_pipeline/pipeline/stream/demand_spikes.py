# 2.3 · Stream 2: cảnh báo tăng đột ngột (spike) theo bucket 15 giây.
# Guide: docs/guide/pipeline/08-traffic-spikes.md; docs/guide/contracts.md ("Hai loại cảnh báo")
#
# TODO (task sau):
# - Thay InMemorySpikeRepository bằng kho của warehouse/ (Bảo), gồm cả việc dọn bucket cũ. Chữ ký là đề
#   xuất; chờ chốt G22, G23 (docs/guide/pipeline/decisions.md).
# - evaluated_at dùng đồng hồ mô phỏng khi chốt C10.
"""Spark Structured Streaming: cảnh báo khi số request của một vùng tăng đột ngột.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.demand_spikes``

::

    router.route_events(...).requests ─► groupBy(replay_id, scope_id, vùng đón, window 15 giây).count()
        ─► outputMode("update") + foreachBatch ─► process_spike_batch

``R(b)`` là số request đã khử trùng có ``requested_at`` trong bucket ``b = [start, start + 15s)`` (mốc là
bội 15 giây theo epoch), theo ``(replay_id, vùng đón)``; không dùng tổng phút.

Điều kiện (hai bucket liền nhau ``prev``, ``cur``)
--------------------------------------------------
``R(cur) > k × R(prev)`` **và** ``R(cur) > M`` (``k > 1``, ``M >= 0``). ``R(prev) = 0`` thì chỉ còn điều
kiện ``R(cur) > M``, với ``ratio = NULL`` và ``reason = increase_from_zero``.

Khi nào một cặp được đánh giá (G22)
-----------------------------------
* **Tiến độ** của phiên là ``end`` lớn nhất của các bucket đã nhận ở **mọi vùng**, lưu trong kho và không
  lùi.
* Cặp chỉ được đánh giá khi ``tiến độ >= cur.end + grace`` (``grace`` mặc định 15 giây, tức stream đã
  nhận ít nhất một bucket sau ``cur``) và ``prev`` không nằm trước bucket đầu tiên của phiên.
* Khi đó ``prev`` không có bản ghi thì ``R(prev) = 0``.
* Cặp chưa đủ điều kiện được đánh giá ở lô làm tiến độ vượt qua ``cur.end + grace``, kể cả khi lô đó không
  có request nào của vùng đó. Hệ quả: không còn dữ liệu mới thì các bucket cuối phiên không được đánh giá.

Một micro-batch (:func:`process_spike_batch`)
---------------------------------------------
1. Đọc số đếm đã lưu, cờ đã cảnh báo và tiến độ.
2. Xét mọi cặp có ``cur`` hoặc ``prev`` nằm trong lô (G23) và mọi cặp vừa đủ grace nhờ tiến độ tăng.
3. Phát mọi cảnh báo của lô và **chờ ack**. Lỗi thì exception, không ghi gì.
4. Ghi tổng tuyệt đối của các bucket cùng ``alert_id`` đã phát.
5. Ghi tiến độ của phiên.

Mỗi bucket ``cur`` có tối đa một cảnh báo; cảnh báo không bị thu hồi và payload giữ số đếm lúc phát.
Mọi lần ghi của một lô dùng cùng ``update_version``. Sập sau khi Kafka ack mà chưa ghi cờ thì lô chạy lại
phát lại **cùng** ``alert_id``; consumer khử trùng theo ID đó.

Rủi ro khi đổi checkpoint
-------------------------
Checkpoint mới trên **cùng kho** đọc lại nguồn từ đầu nên số đếm được ghi lại từng phần, tạm thấp hơn
số đã lưu. ``prev`` tạm thấp có thể sinh **cảnh báo sai** cho bucket trước đó chưa cảnh báo. Khi demo,
dùng ``replay_id`` mới mỗi lần đổi checkpoint, như Stream 1.
"""
from __future__ import annotations

import logging
import math
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from fractions import Fraction
from typing import Any, Callable, Dict, List, Optional, Protocol, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline.stream.alert_publisher import Alert, AlertPublisher
from nyc_taxi_pipeline.pipeline.stream.traffic_view import InMemoryTrafficRepository
from nyc_taxi_pipeline.pipeline.stream.writer_version import update_version
from nyc_taxi_pipeline.shared import windows as W

log = logging.getLogger(__name__)

Row = Dict[str, Any]
BucketKey = Tuple[int, datetime]  # (zone_id, bucket_start)
Sink = Callable[[List[Row], int], None]

OUTPUT_COLUMNS = ("replay_id", "scope_id", "zone_id", "bucket_start", "bucket_end", "request_count")
# Một dòng bucket trong kho. scope_counts: {scope_id: số đếm}; request_count là tổng của chúng.
SPIKE_ROW_COLUMNS = ("zone_id", "bucket_start", "bucket_end", "scope_counts", "request_count", "alert_id")
SPIKE_VERSION = "update_version"

ALERT_SCHEMA_VERSION = 1
ALERT_TYPE = "demand_spike"
REASON_FROM_ZERO = "increase_from_zero"
REASON_RATIO = "ratio_and_minimum"
DEFAULT_GRACE_SECONDS = W.SPIKE_INTERVAL_SECONDS  # k và M không có mặc định: phải cấu hình trước khi chạy
# Cùng namespace với cảnh báo baseline; tên khác dạng nên ID không trùng.
_ALERT_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "nyc-taxi-pipeline/alerts")
_STEP = timedelta(seconds=W.SPIKE_INTERVAL_SECONDS)


# ---------------------------------------------------------------------------
# Giao diện kho
# ---------------------------------------------------------------------------
class SpikeRepository(Protocol):
    """Phần kho mà truy vấn spike cần. **Đề xuất cho Bảo**, chờ chốt.

    * Bucket lưu **tổng tuyệt đối**; bỏ qua số đếm có ``update_version`` cũ hơn bản đã lưu.
    * Cờ ``alert_id`` một khi đã ghi thì **không bị xóa** hay thay bằng giá trị khác.
    * Kho giữ bucket ít nhất trong giới hạn watermark, cộng một bucket trước đó (``prev`` của bucket cũ
      nhất còn cập nhật được), và không dọn bucket chưa đủ grace. Dọn bucket cũ hơn là việc của kho thật.
    * Mỗi phiên có một writer logic.
    """

    def read_spike_buckets(self, replay_id: str, keys: Sequence[BucketKey]) -> Dict[BucketKey, Row]:
        """Các bucket đã lưu (:data:`SPIKE_ROW_COLUMNS`); khóa chưa có thì vắng mặt."""
        ...

    def read_spike_buckets_between(self, replay_id: str, after: datetime, until: datetime) -> Dict[BucketKey, Row]:
        """Mọi bucket đã lưu (mọi vùng) có ``bucket_start`` trong ``(after, until]``."""
        ...

    def upsert_spike_buckets(self, replay_id: str, rows: Sequence[Row], update_version: int) -> None:
        """Ghi theo ``(replay_id, zone_id, bucket_start)``, theo hai quy tắc trên. Một giao dịch."""
        ...

    def read_spike_progress(self, replay_id: str) -> Row:
        """``first_bucket_start`` và ``progress`` (``end`` lớn nhất đã nhận); ``None`` nếu chưa có."""
        ...

    def commit_spike_progress(self, replay_id: str, first_bucket_start: datetime, progress: datetime) -> None:
        """``progress`` không bao giờ lùi; ``first_bucket_start`` chỉ có thể sớm hơn."""
        ...


class InMemorySpikeRepository(InMemoryTrafficRepository):
    """Kho giả dùng chung cho cả ba truy vấn stream. Mất dữ liệu khi tiến trình dừng, không dọn bucket.

    Kế thừa kho của hai truy vấn kia nên một đối tượng phục vụ được ``alerts``, ``lifecycle`` và
    ``spikes`` mà không phải sửa các file đó.
    """

    def __init__(self) -> None:
        super().__init__()
        self._spikes: Dict[Tuple[str, int, datetime], Row] = {}
        self._spike_progress: Dict[str, Row] = {}

    def read_spike_buckets(self, replay_id: str, keys: Sequence[BucketKey]) -> Dict[BucketKey, Row]:
        with self._lock:
            found = {}
            for zone_id, start in keys:
                row = self._spikes.get((replay_id, zone_id, start))
                if row is not None:
                    found[(zone_id, start)] = {**row, "scope_counts": dict(row["scope_counts"])}
            return found

    def read_spike_buckets_between(self, replay_id: str, after: datetime, until: datetime) -> Dict[BucketKey, Row]:
        with self._lock:
            keys = [(k[1], k[2]) for k in self._spikes if k[0] == replay_id and after < k[2] <= until]
            return self.read_spike_buckets(replay_id, keys)

    def upsert_spike_buckets(self, replay_id: str, rows: Sequence[Row], update_version: int) -> None:
        self._check_columns(rows, SPIKE_ROW_COLUMNS, "Writer spike")
        with self._lock:
            for row in rows:
                key = (replay_id, row["zone_id"], row["bucket_start"])
                stored = self._spikes.get(key)
                new = {**row, "scope_counts": dict(row["scope_counts"]), "replay_id": replay_id,
                       SPIKE_VERSION: update_version}
                if stored is not None:
                    flag = stored["alert_id"] or row["alert_id"]
                    if update_version < stored[SPIKE_VERSION]:
                        new = stored  # số đếm cũ bị bỏ, nhưng cờ đã phát vẫn được ghi nhận
                    new = {**new, "alert_id": flag}
                self._spikes[key] = new

    def read_spike_progress(self, replay_id: str) -> Row:
        with self._lock:
            return dict(self._spike_progress.get(replay_id, {"first_bucket_start": None, "progress": None}))

    def commit_spike_progress(self, replay_id: str, first_bucket_start: datetime, progress: datetime) -> None:
        with self._lock:
            stored = self.read_spike_progress(replay_id)
            if stored["first_bucket_start"] is not None:
                first_bucket_start = min(first_bucket_start, stored["first_bucket_start"])
                progress = max(progress, stored["progress"])
            self._spike_progress[replay_id] = {"first_bucket_start": first_bucket_start, "progress": progress}

    def written_spike_buckets(self, replay_id: str) -> List[Row]:
        """Bản sao mọi bucket đã ghi của phiên, theo bucket rồi vùng."""
        with self._lock:
            keys = sorted((k for k in self._spikes if k[0] == replay_id), key=lambda k: (k[2], k[1]))
            return [{**self._spikes[k], "scope_counts": dict(self._spikes[k]["scope_counts"])} for k in keys]


# ---------------------------------------------------------------------------
# Đếm theo bucket
# ---------------------------------------------------------------------------
def count_request_buckets(requests: DataFrame) -> DataFrame:
    """Đếm nhánh ``requests`` của router theo bucket 15 giây của ``requested_at``.

    Nhánh stream của router đã đặt watermark trên ``requested_at`` nên state của phép đếm được dọn theo
    watermark đó. Kết quả có các cột :data:`OUTPUT_COLUMNS`.
    """
    counts = requests.groupBy(
        "replay_id",
        "scope_id",
        F.col("pickup_zone_id").alias("zone_id"),
        W.spike_bucket_struct(F.col("requested_at")).alias("bucket"),
    ).agg(F.count(F.lit(1)).alias("request_count"))
    return counts.select(
        "replay_id",
        "scope_id",
        "zone_id",
        F.col("bucket.start").alias("bucket_start"),
        F.col("bucket.end").alias("bucket_end"),
        "request_count",
    )


def to_spike_rows(batch_df: DataFrame) -> List[Row]:
    """Gom một micro-batch (chỉ các bucket vừa đổi) về driver; mốc là chuỗi ISO có offset New York."""
    rows = (
        batch_df.select(
            "replay_id",
            "scope_id",
            "zone_id",
            W.format_iso(F.col("bucket_start")).alias("bucket_start"),
            W.format_iso(F.col("bucket_end")).alias("bucket_end"),
            F.col("request_count").cast("long").alias("request_count"),
        )
        .orderBy("bucket_start", "zone_id")
        .collect()
    )
    return [r.asDict() for r in rows]


# ---------------------------------------------------------------------------
# Đánh giá
# ---------------------------------------------------------------------------
def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class SpikeConfig:
    """Cấu hình của writer spike. ``writer_generation`` lấy từ checkpoint của **truy vấn này**.

    ``k``, ``M`` bắt buộc. ``grace_seconds`` là bội của 15, ``0`` thì đánh giá ngay khi tiến độ đạt
    ``cur.end``.
    """

    writer_generation: int
    k: float
    M: int
    grace_seconds: int = DEFAULT_GRACE_SECONDS
    clock: Callable[[], datetime] = _utc_now  # Thời điểm xử lý, ghi vào evaluated_at.

    def __post_init__(self) -> None:
        if type(self.k) not in (int, float) or not math.isfinite(self.k) or self.k <= 1:
            raise ValueError(f"k phải là số lớn hơn 1, nhận {self.k!r}")
        if type(self.M) is not int or self.M < 0:
            raise ValueError(f"M phải là số nguyên không âm, nhận {self.M!r}")
        grace = self.grace_seconds
        if type(grace) is not int or grace < 0 or grace % W.SPIKE_INTERVAL_SECONDS:
            raise ValueError(f"grace_seconds phải là số nguyên không âm, bội của 15, nhận {grace!r}")


@dataclass
class SpikeBatchResult:
    batch_id: int
    update_version: int
    rows: int = 0
    pairs_evaluated: int = 0
    pairs_waiting: int = 0  # tiến độ chưa đạt cur.end + grace
    pairs_before_session: int = 0  # prev nằm trước bucket đầu tiên của phiên
    pairs_already_alerted: int = 0
    buckets_written: int = 0
    alerts: List[Alert] = field(default_factory=list)


def alert_id(replay_id: str, zone_id: int, current_start: datetime) -> str:
    """ID ổn định theo phiên–vùng–bucket hiện tại, không phụ thuộc lô, số đếm hay thời gian xử lý."""
    if current_start.utcoffset() is None:
        raise ValueError("current_start phải có múi giờ")
    return str(uuid.uuid5(_ALERT_NAMESPACE, f"{replay_id}|{zone_id}|{int(current_start.timestamp())}"))


def exceeds(previous_count: int, current_count: int, k: float, M: int) -> bool:
    """``current > k × previous`` và ``current > M``. So sánh theo giá trị thập phân của ``k``.

    Nhân số thực có thể làm ``1.15 × 20`` thành 22.999…, khiến 23 bị coi là vượt ngưỡng.
    """
    return current_count > M and current_count > Fraction(str(k)) * previous_count


def _bucket_row(row: Row) -> Tuple[str, str, BucketKey, int]:
    start = datetime.fromisoformat(row["bucket_start"])
    end = datetime.fromisoformat(row["bucket_end"])
    if start.utcoffset() is None or start.timestamp() % W.SPIKE_INTERVAL_SECONDS or end - start != _STEP:
        raise ValueError(f"Bucket phải có offset, dài 15 giây và bắt đầu ở bội 15 giây: {row!r}")
    return row["replay_id"], row["scope_id"], (row["zone_id"], start), row["request_count"]


def _evaluate_session(
    replay_id: str,
    batch: Dict[BucketKey, Dict[str, int]],
    repository: SpikeRepository,
    config: SpikeConfig,
    result: SpikeBatchResult,
) -> Tuple[List[Row], datetime, datetime]:
    """Bước 1 và 2 cho một phiên: trả (dòng bucket cần ghi, bucket đầu tiên, tiến độ). Không ghi gì."""
    state = repository.read_spike_progress(replay_id)
    first = min(start for _, start in batch)
    progress = max(start for _, start in batch) + _STEP
    if state["first_bucket_start"] is not None:
        first = min(first, state["first_bucket_start"])
        progress = max(progress, state["progress"])

    wait = _STEP + timedelta(seconds=config.grace_seconds)  # cur.start + wait = cur.end + grace
    # Cặp vừa đủ grace nhờ tiến độ tăng, kể cả vùng không có dòng nào trong lô.
    crossed: Dict[BucketKey, Row] = {}
    if state["progress"] is not None and progress > state["progress"]:
        crossed = repository.read_spike_buckets_between(replay_id, state["progress"] - wait, progress - wait)
    # Cặp cần xét: bucket trong lô là cur, hoặc là prev của bucket kế tiếp; cộng các cặp vừa đủ grace.
    candidates = set(batch) | {(zone, start + _STEP) for zone, start in batch} | set(crossed)

    keys = set(batch) | candidates | {(zone, start - _STEP) for zone, start in candidates}
    stored = repository.read_spike_buckets(replay_id, sorted(keys, key=lambda k: (k[1], k[0])))
    buckets: Dict[BucketKey, Dict[str, int]] = {}
    for key in keys:
        if key in stored or key in batch:
            buckets[key] = {**(stored[key]["scope_counts"] if key in stored else {}), **batch.get(key, {})}

    alerted: Dict[BucketKey, str] = {}
    # cur không có bản ghi thì R(cur) = 0, không thể cảnh báo.
    for key in sorted((k for k in candidates if k in buckets), key=lambda k: (k[1], k[0])):
        zone_id, start = key
        if key in stored and stored[key]["alert_id"]:
            result.pairs_already_alerted += 1
            continue
        previous_start = start - _STEP
        if previous_start < first:
            result.pairs_before_session += 1
            continue
        if progress < start + wait:
            result.pairs_waiting += 1
            continue
        result.pairs_evaluated += 1
        previous = sum(buckets.get((zone_id, previous_start), {}).values())
        current = sum(buckets[key].values())
        if not exceeds(previous, current, config.k, config.M):
            continue
        alerted[key] = alert_id(replay_id, zone_id, start)
        result.alerts.append(
            {
                "schema_version": ALERT_SCHEMA_VERSION,
                "alert_type": ALERT_TYPE,
                "alert_id": alerted[key],
                "replay_id": replay_id,
                "zone_id": zone_id,
                "current_interval_start": start.isoformat(),
                "current_interval_end": (start + _STEP).isoformat(),
                "previous_interval_start": previous_start.isoformat(),
                "previous_interval_end": start.isoformat(),
                "current_count": current,
                "previous_count": previous,
                "k": config.k,
                "M": config.M,
                "ratio": current / previous if previous else None,
                "reason": REASON_RATIO if previous else REASON_FROM_ZERO,
                "evaluated_at": config.clock().astimezone(timezone.utc).isoformat(),
                "input_cutoff": progress.isoformat(),
            }
        )

    writes = [
        {
            "zone_id": zone_id,
            "bucket_start": start,
            "bucket_end": start + _STEP,
            "scope_counts": buckets[(zone_id, start)],
            "request_count": sum(buckets[(zone_id, start)].values()),
            "alert_id": alerted.get((zone_id, start)),
        }
        for zone_id, start in sorted(set(batch) | set(alerted), key=lambda k: (k[1], k[0]))
    ]
    return writes, first, progress


def process_spike_batch(
    rows: Sequence[Row], batch_id: int, repository: SpikeRepository, publisher: AlertPublisher, config: SpikeConfig
) -> SpikeBatchResult:
    """Xử lý một micro-batch các bucket vừa đổi (định dạng của :func:`to_spike_rows`).

    Thứ tự bắt buộc: đọc kho → đánh giá → phát và chờ ack → ghi bucket và cờ → ghi tiến độ. Mọi lỗi để
    exception bay ra. Chạy lại cùng ``batch_id`` khi chưa ghi gì thì ra cùng cảnh báo, cùng ID.
    """
    result = SpikeBatchResult(batch_id, update_version(config.writer_generation, batch_id), rows=len(rows))
    sessions: Dict[str, Dict[BucketKey, Dict[str, int]]] = {}
    for row in rows:
        replay_id, scope_id, key, count = _bucket_row(row)
        scopes = sessions.setdefault(replay_id, {}).setdefault(key, {})
        if scope_id in scopes:
            raise ValueError(f"Lô có hai dòng cho cùng bucket replay={replay_id!r} scope={scope_id!r} {key}")
        scopes[scope_id] = count

    plans = {
        replay_id: _evaluate_session(replay_id, batch, repository, config, result)
        for replay_id, batch in sorted(sessions.items())
    }
    if result.alerts:
        publisher.publish(result.alerts)  # Chờ ack của toàn bộ trước khi ghi bất kỳ thứ gì.
    for replay_id, (writes, _, _) in plans.items():
        repository.upsert_spike_buckets(replay_id, writes, update_version=result.update_version)
        result.buckets_written += len(writes)
    for replay_id, (_, first, progress) in plans.items():
        repository.commit_spike_progress(replay_id, first, progress)
    log.info(
        "spike micro-batch %s (update_version %s): %d dòng, %d cặp đánh giá, %d cặp chờ grace, "
        "%d cảnh báo, %d bucket ghi",
        batch_id, result.update_version, result.rows, result.pairs_evaluated, result.pairs_waiting,
        len(result.alerts), result.buckets_written,
    )
    return result


# ---------------------------------------------------------------------------
# Truy vấn stream
# ---------------------------------------------------------------------------
def spike_sink(repository: SpikeRepository, publisher: AlertPublisher, config: SpikeConfig) -> Sink:
    """Sink cho :func:`start_spike_alerts`: mỗi micro-batch qua :func:`process_spike_batch`."""

    def sink(rows: List[Row], batch_id: int) -> None:
        process_spike_batch(rows, batch_id, repository, publisher, config)

    return sink


def start_spike_alerts(
    counts: DataFrame,
    sink: Sink,
    checkpoint_location: str,
    trigger_interval: Optional[str] = "10 seconds",
    available_now: bool = False,
    query_name: Optional[str] = None,
) -> StreamingQuery:
    """Khởi động truy vấn trên kết quả của :func:`count_request_buckets`.

    ``trigger_interval`` là nhịp đọc nguồn; cảnh báo trễ ít nhất một nhịp so với dữ liệu.
    """

    def _process(batch_df: DataFrame, batch_id: int) -> None:
        sink(to_spike_rows(batch_df), batch_id)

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

    def bucket(clock, count, zone=161):
        start = D.at(clock)
        return {"replay_id": D.REPLAY, "scope_id": D.SCOPE, "zone_id": zone, "bucket_start": start.isoformat(),
                "bucket_end": (start + timedelta(seconds=15)).isoformat(), "request_count": count}

    def run(previous, current):
        # Vùng 99 chỉ để đẩy tiến độ qua bucket kế tiếp.
        rows = [bucket("08:00:00", 1, 99), bucket("08:00:30", current), bucket("08:00:45", 1, 99)]
        if previous:
            rows.append(bucket("08:00:15", previous))
        result = process_spike_batch(rows, 0, InMemorySpikeRepository(), InMemoryAlertPublisher(),
                                     SpikeConfig(1, k=2, M=5))
        return [(a["previous_count"], a["current_count"], a["reason"]) for a in result.alerts if a["zone_id"] == 161]

    first = process_spike_batch(
        [bucket("08:00:00", 10), bucket("08:00:45", 1, 99)], 0, InMemorySpikeRepository(), InMemoryAlertPublisher(),
        SpikeConfig(1, k=2, M=5))
    print(f"bucket đầu phiên 10 request: {len(first.alerts)} cảnh báo")
    assert first.alerts == []

    repository, publisher = InMemorySpikeRepository(), InMemoryAlertPublisher()
    batches = [
        [bucket("08:00:00", 1, 99), bucket("08:00:15", 1), bucket("08:00:30", 2), bucket("08:00:45", 1, 99)],
        [bucket("08:00:30", 7)],  # dữ liệu muộn đẩy tổng lên 7
        [bucket("08:00:30", 9)],
    ]
    fired = [len(process_spike_batch(rows, i, repository, publisher, SpikeConfig(1, k=2, M=5)).alerts)
             for i, rows in enumerate(batches)]
    print(f"dữ liệu muộn: số cảnh báo mỗi lô {fired}")
    assert fired == [0, 1, 0]

    outcomes = {pair: run(*pair) for pair in ((3, 7), (3, 6), (0, 6))}
    for (previous, current), alerts in outcomes.items():
        print(f"k=2, M=5: {previous} → {current}: {alerts or 'không cảnh báo'}")
    assert outcomes[3, 7] == [(3, 7, "ratio_and_minimum")]
    assert outcomes[3, 6] == [] and outcomes[0, 6] == [(0, 6, "increase_from_zero")]
    print("OK")


if __name__ == "__main__":
    _demo()
