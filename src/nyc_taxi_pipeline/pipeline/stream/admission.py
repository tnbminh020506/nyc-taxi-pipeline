# 2.3 · Admission ledger: quyết định nhận hay loại từng offset Kafka, cho batch tái lập đúng đầu vào.
# Guide: docs/guide/contracts.md ("Archive, độ phủ và đối soát"); decisions.md G29, G12, G13.
# Định dạng journal theo ingestion/event_archive.py (nhánh demo/ingestion): _validate_admission,
# ArchiveRepository.claim_journal / acknowledge_journal.
#
# TODO: kho thật của warehouse/ (Bảo) thay InMemoryAdmissionRepository.
"""Ghi admission ledger từ sự kiện **trước** khử trùng.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.admission``

::

    router.prepare_events (giữ metadata Kafka) ─► foreachBatch ─► process_admission_batch ─► journal

Mỗi offset của phiên có đúng một quyết định, xét theo thứ tự (lô được sắp theo
``(topic, partition, offset)``):

=====  =========================================================  ===============  ==========================
Bước   Điều kiện                                                  ``decision``     ``reason``
=====  =========================================================  ===============  ==========================
1      sự kiện của ``replay_id`` khác                             không ghi
2      có ``reject_reason`` khi chuẩn hóa                         quarantined      chính ``reject_reason``
3      ``scope_id`` khác scope của phiên                          quarantined      foreign_scope
4      trùng ``event_id`` với sự kiện đã ``accepted``             duplicate        duplicate_event_id
5      trùng khóa nghiệp vụ với sự kiện đã ``accepted``           duplicate        duplicate_business_key
6      thuộc cửa sổ đã chốt                                      quarantined      late_after_final
7      ``event_time`` trước watermark của ledger                  quarantined      late
8      còn lại                                                    accepted         on_time
=====  =========================================================  ===============  ==========================

Watermark của ledger = ``event_time`` lớn nhất đã chấp nhận trừ độ trễ, không lùi, ghi **sau cùng** mỗi
lô. "Trước watermark" xét theo watermark của lô trước, nên chạy lại lô cho cùng quyết định.

``event_id`` và ``event_at`` của dòng ledger lấy **nguyên chuỗi gốc** như tệp archive của ingestion ghi (chỉ
khi ``schema_version`` là số 2), vì ``publish_snapshot`` so hai trường này. ``event_at`` không đọc được thành
thời điểm có offset thì ghi ``None`` (``_validate_admission`` không nhận chuỗi đó).

Số của stream có thể lệch ledger
--------------------------------
Stream và ledger lọc độc lập. Các trường hợp có thể lệch:

* Khử trùng và bỏ muộn của router dùng watermark của Spark (mốc nhỏ nhất giữa ba nhánh, cập nhật theo
  micro-batch của từng truy vấn); ledger dùng watermark riêng. Sự kiện muộn có thể bị bên này bỏ mà bên kia
  nhận.
* State khử trùng của Spark hết hạn theo watermark nên bản gửi lại rất muộn có thể được stream nhận lại;
  ledger nhớ mãi.
* Giữa các bản trùng, router giữ bản tới trước; ledger và batch giữ bản có offset nhỏ nhất trong lô đầu tiên
  thấy nó.
* Writer của stream có quy tắc muộn riêng (phút đã chốt, cửa sổ đã chốt).
* Stream đếm theo từng ``scope_id``; ledger loại scope khác của phiên.
"""
from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Protocol, Sequence, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from nyc_taxi_pipeline.pipeline.stream import router as R
from nyc_taxi_pipeline.shared import events as E
from nyc_taxi_pipeline.shared import windows as W

log = logging.getLogger(__name__)

Row = Dict[str, Any]
Offset = Tuple[str, int, int]  # (topic, partition, offset)
Sink = Callable[[List[Row], int], None]

KIND_ADMISSION = "admission"
ACCEPTED = "accepted"
QUARANTINED = "quarantined"
DUPLICATE = "duplicate"

REASON_ON_TIME = "on_time"
REASON_AFTER_FINAL = "late_after_final"
REASON_LATE = "late"
REASON_FUTURE = "future_timestamp"
REASON_FOREIGN_SCOPE = "foreign_scope"
REASON_DUPLICATE_EVENT = "duplicate_event_id"
REASON_DUPLICATE_KEY = "duplicate_business_key"

COVERAGE_CONFIRMED = "confirmed"
COVERAGE_PENDING = "pending"

ADMISSION_COLUMNS = (
    "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "raw_value", "replay_id", "scope_id",
    "event_id", "event_type", "event_time", "reject_reason", "is_other_replay", "request_id", "trip_id",
)
_TIME_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"
_ENTRY_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "nyc-taxi-pipeline/admission")


@dataclass(frozen=True)
class JournalLease:
    """Cùng thuộc tính với ``JournalLease`` của ``ingestion/event_archive.py``."""

    lease_token: str
    entry: Row


class AdmissionRepository(Protocol):
    """Phần kho của ledger. **Đề xuất cho Bảo.** Mỗi phiên và ``policy_version`` có một writer."""

    def read_admission_watermark(self, replay_id: str) -> Tuple[Optional[datetime], Optional[datetime]]:
        """(watermark đã ghi, ``event_time`` lớn nhất đã chấp nhận)."""
        ...

    def find_decided(self, replay_id: str, offsets: Sequence[Offset]) -> Dict[Offset, Row]:
        """Offset đã có quyết định."""
        ...

    def find_accepted(self, replay_id: str, keys: Sequence[Tuple[str, ...]]) -> List[Tuple[str, ...]]:
        """Các khóa (:func:`event_keys`) đã thuộc một sự kiện ``accepted``."""
        ...

    def record_admissions(
        self, replay_id: str, entries: Sequence[Row], accepted_keys: Sequence[Tuple[str, ...]],
        latest_accepted: Optional[datetime],
    ) -> None:
        """Một giao dịch: dòng ledger theo offset (**đã có thì giữ nguyên**), khóa đã nhận và mốc lớn nhất."""
        ...

    def commit_admission_watermark(self, replay_id: str, watermark: datetime) -> None:
        """Không lùi."""
        ...

    def claim_journal(self, *, limit: int, lease_seconds: int) -> List[JournalLease]:
        """Dòng chưa archive, không ai đang giữ; lease theo giờ thực."""
        ...

    def acknowledge_journal(self, entries: List[Tuple[str, str]], receipt: Row) -> None:
        """``entries``: (``entry_id``, ``lease_token``) đã nằm trong ``receipt`` committed."""
        ...


class InMemoryAdmissionRepository:
    """Kho giả. Mất khi tiến trình dừng, nên archive phải đọc journal trong cùng tiến trình."""

    def __init__(self, wall: Callable[[], float] = time.monotonic) -> None:
        self._lock = threading.RLock()
        self._wall = wall
        self._entries: Dict[Tuple[str, Offset], Row] = {}
        self._accepted: Dict[str, set] = {}
        self._marks: Dict[str, List[Optional[datetime]]] = {}  # [watermark, latest_accepted]
        self._leases: Dict[str, Tuple[str, float]] = {}  # entry_id → (token, hết hạn)
        self._archived: Dict[str, Row] = {}  # entry_id → receipt

    def read_admission_watermark(self, replay_id: str) -> Tuple[Optional[datetime], Optional[datetime]]:
        with self._lock:
            watermark, latest = self._marks.get(replay_id, [None, None])
            return watermark, latest

    def find_decided(self, replay_id: str, offsets: Sequence[Offset]) -> Dict[Offset, Row]:
        with self._lock:
            return {o: dict(self._entries[(replay_id, o)]) for o in offsets if (replay_id, o) in self._entries}

    def find_accepted(self, replay_id: str, keys: Sequence[Tuple[str, ...]]) -> List[Tuple[str, ...]]:
        with self._lock:
            accepted = self._accepted.get(replay_id, set())
            return [k for k in keys if k in accepted]

    def record_admissions(
        self, replay_id: str, entries: Sequence[Row], accepted_keys: Sequence[Tuple[str, ...]],
        latest_accepted: Optional[datetime],
    ) -> None:
        with self._lock:
            for entry in entries:
                key = (replay_id, (entry["topic"], entry["partition"], entry["offset"]))
                self._entries.setdefault(key, dict(entry))
            self._accepted.setdefault(replay_id, set()).update(accepted_keys)
            if latest_accepted is not None:
                mark = self._marks.setdefault(replay_id, [None, None])
                mark[1] = latest_accepted if mark[1] is None else max(mark[1], latest_accepted)

    def commit_admission_watermark(self, replay_id: str, watermark: datetime) -> None:
        with self._lock:
            mark = self._marks.setdefault(replay_id, [None, None])
            mark[0] = watermark if mark[0] is None else max(mark[0], watermark)

    def claim_journal(self, *, limit: int, lease_seconds: int) -> List[JournalLease]:
        if type(limit) is not int or limit <= 0 or type(lease_seconds) is not int or lease_seconds <= 0:
            raise ValueError("limit và lease_seconds phải là số nguyên dương")
        with self._lock:
            now, claimed = self._wall(), []
            for _, entry in sorted(self._entries.items()):
                entry_id = entry["entry_id"]
                if entry_id in self._archived or self._leases.get(entry_id, ("", 0.0))[1] > now:
                    continue
                token = uuid.uuid4().hex
                self._leases[entry_id] = (token, now + lease_seconds)
                claimed.append(JournalLease(token, dict(entry)))
                if len(claimed) == limit:
                    break
            return claimed

    def acknowledge_journal(self, entries: List[Tuple[str, str]], receipt: Row) -> None:
        if receipt.get("status") != "committed":
            raise ValueError("Chỉ ack journal đã nằm trong receipt committed")
        with self._lock:
            for entry_id, token in entries:  # kiểm hết rồi mới ghi
                if entry_id not in self._archived and self._leases.get(entry_id, ("", 0.0))[0] != token:
                    raise ValueError(f"Lease của {entry_id} không còn thuộc lượt claim này")
            for entry_id, _ in entries:
                self._archived.setdefault(entry_id, dict(receipt))

    def list_admissions(self, replay_id: str) -> List[Row]:
        """Bản sao các dòng ledger, theo offset."""
        with self._lock:
            return [dict(e) for (replay, _), e in sorted(self._entries.items()) if replay == replay_id]

    def replay_ids(self) -> List[str]:
        with self._lock:
            return sorted({replay for replay, _ in self._entries})


# ---------------------------------------------------------------------------
# Một micro-batch
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class AdmissionConfig:
    """``scope_id`` là scope của phiên: mọi dòng journal mang scope này để vào cùng snapshot."""

    policy_version: str
    scope_id: str
    watermark_delay: Optional[timedelta] = timedelta(hours=1)
    final_window_ends: frozenset[int] = frozenset()
    max_future_time: Optional[datetime] = None

    def __post_init__(self) -> None:
        for name in ("policy_version", "scope_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} phải là chuỗi không rỗng, nhận {value!r}")
        delay = self.watermark_delay
        if delay is not None and (not isinstance(delay, timedelta) or delay < timedelta(0)):
            raise ValueError(f"watermark_delay phải là timedelta không âm hoặc None, nhận {delay!r}")


@dataclass
class AdmissionBatchResult:
    batch_id: int
    received: int = 0
    other_replay: int = 0
    already_decided: int = 0
    decisions: Dict[str, int] = field(default_factory=dict)  # "<decision>/<reason>" → số dòng
    watermarks: Dict[str, datetime] = field(default_factory=dict)


def _aware(text: Any) -> Optional[datetime]:
    try:
        parsed = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.utcoffset() is not None else None


def raw_identity(raw_value: Optional[str]) -> Tuple[Optional[str], Optional[str]]:
    """(``event_id``, ``event_at``) như ``_raw_record`` của ingestion đọc từ value gốc."""
    try:
        value = json.loads(raw_value)
    except (ValueError, TypeError, RecursionError):
        return None, None
    if not isinstance(value, dict) or value.get("schema_version") != 2:
        return None, None
    event_id, event_at = (value.get(k) if isinstance(value.get(k), str) and value.get(k) else None
                          for k in ("event_id", "event_at"))
    return event_id, event_at if event_at is not None and _aware(event_at) else None


def event_keys(row: Row) -> Tuple[Tuple[str, ...], Tuple[str, ...]]:
    """(khóa ``event_id``, khóa nghiệp vụ theo contracts) của một sự kiện hợp lệ."""
    kind = row["event_type"]
    business = tuple(row[name] for name in E.BUSINESS_KEY[kind] if name != "replay_id")
    return ("event", row["event_id"]), ("business", kind) + business


def window_end_epoch(at: datetime) -> int:
    """Exclusive end of the event's 15-minute window, including across a DST fold."""
    return (int(at.timestamp() // W.WINDOW_SECONDS) + 1) * W.WINDOW_SECONDS


def _process_replay(
    replay_id: str, rows: Sequence[Row], repository: AdmissionRepository, config: AdmissionConfig,
    result: AdmissionBatchResult,
) -> None:
    ordered = sorted(rows, key=lambda r: (r["kafka_topic"], r["kafka_partition"], r["kafka_offset"]))
    decided = repository.find_decided(
        replay_id, [(r["kafka_topic"], r["kafka_partition"], r["kafka_offset"]) for r in ordered]
    )
    watermark, latest = repository.read_admission_watermark(replay_id)
    candidates = [
        key for r in ordered if r["reject_reason"] is None and r["scope_id"] == config.scope_id for key in event_keys(r)
    ]
    accepted = set(repository.find_accepted(replay_id, candidates))
    entries, new_keys, newest = [], [], None
    seen: set = set()
    for row in ordered:
        offset = (row["kafka_topic"], row["kafka_partition"], row["kafka_offset"])
        if offset in decided or offset in seen:
            result.already_decided += 1
            continue
        seen.add(offset)
        at = None
        if row["reject_reason"] is not None:
            decision, reason = QUARANTINED, row["reject_reason"]
        elif row["scope_id"] != config.scope_id:
            decision, reason = QUARANTINED, REASON_FOREIGN_SCOPE
        else:
            by_id, by_key = event_keys(row)
            at = datetime.fromisoformat(row["event_time"])
            if by_id in accepted:
                decision, reason = DUPLICATE, REASON_DUPLICATE_EVENT
            elif by_key in accepted:
                decision, reason = DUPLICATE, REASON_DUPLICATE_KEY
            elif config.final_window_ends and window_end_epoch(at) in config.final_window_ends:
                decision, reason = QUARANTINED, REASON_AFTER_FINAL
            elif config.max_future_time is not None and at > config.max_future_time:
                decision, reason = QUARANTINED, REASON_FUTURE
            elif watermark is not None and at < watermark:
                decision, reason = QUARANTINED, REASON_LATE
            else:
                decision, reason = ACCEPTED, REASON_ON_TIME
                accepted.update((by_id, by_key))
                new_keys.extend((by_id, by_key))
                newest = at if newest is None else max(newest, at)
        event_id, event_at = raw_identity(row["raw_value"])
        entries.append({
            "kind": KIND_ADMISSION,
            "entry_id": str(uuid.uuid5(_ENTRY_NAMESPACE, json.dumps([replay_id, config.policy_version, *offset]))),
            "scope_id": config.scope_id, "replay_id": replay_id, "policy_version": config.policy_version,
            "topic": offset[0], "partition": offset[1], "offset": offset[2], "decision": decision,
            "event_id": event_id, "event_at": event_at, "ingested_at": row["kafka_timestamp"],
            "watermark_at": watermark and watermark.isoformat(), "reason": reason,
        })
        if decision == ACCEPTED and "normalized_payload" in row:
            entries[-1]["accepted_payload"] = {
                **json.loads(row["normalized_payload"]), "policy_version": config.policy_version,
                "raw_topic": offset[0], "raw_partition": offset[1], "raw_offset": offset[2],
                "entry_id": entries[-1]["entry_id"],
            }
        label = f"{decision}/{reason}"
        result.decisions[label] = result.decisions.get(label, 0) + 1
    repository.record_admissions(replay_id, entries, new_keys, newest)
    if config.watermark_delay is None:
        return
    _, latest = repository.read_admission_watermark(replay_id)
    if latest is not None:
        candidate = latest.astimezone(timezone.utc) - config.watermark_delay
        mark = candidate if watermark is None else max(watermark, candidate)
        repository.commit_admission_watermark(replay_id, mark)  # ghi sau cùng
        result.watermarks[replay_id] = mark


def process_admission_batch(
    rows: Sequence[Row], batch_id: int, repository: AdmissionRepository, config: AdmissionConfig
) -> AdmissionBatchResult:
    """Ghi quyết định cho mọi offset của lô (định dạng :func:`to_admission_rows`).

    Phiên của một dòng là cột ``session`` mà truy vấn gắn, nên sự kiện không đọc được ``replay_id`` cũng vào
    ledger của phiên. Chạy lại cùng lô không đổi dòng đã ghi.
    """
    result = AdmissionBatchResult(batch_id, received=len(rows))
    sessions: Dict[str, List[Row]] = {}
    for row in rows:
        if row["is_other_replay"]:
            result.other_replay += 1
            continue
        if any(row.get(c) is None for c in ("kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp")):
            raise ValueError("Admission cần metadata Kafka (topic, partition, offset, timestamp) trên mọi sự kiện")
        sessions.setdefault(row["session"], []).append(row)
    for replay_id, mine in sorted(sessions.items()):
        _process_replay(replay_id, mine, repository, config, result)
    log.info(
        "admission micro-batch %s: %d sự kiện, %d của phiên khác, %d đã quyết định, %s", batch_id, result.received,
        result.other_replay, result.already_decided, result.decisions,
    )
    return result


# ---------------------------------------------------------------------------
# Coverage cho snapshot
# ---------------------------------------------------------------------------
def coverage_statement(repository: AdmissionRepository, replay_id: str, range_start: datetime) -> Row:
    """``coverage`` cho spec ``publish_snapshot`` (decisions.md G12, G29).

    ``confirmed``: ``[range_start, range_end)`` với ``range_end`` là mốc 15 phút gần nhất **không sau**
    watermark của ledger. Chưa có watermark, hoặc watermark chưa qua cửa sổ đầu tiên, thì ``pending`` kèm lý
    do. Sự kiện cũ hơn watermark đến sau đó bị ledger loại, nên khoảng đã xác nhận không đổi đầu vào. Cuối
    phiên, các cửa sổ trong khoảng độ trễ cuối cùng chỉ được xác nhận khi có sự kiện mới hơn.

    Phạm vi offset đưa vào snapshot phải nằm trong phần ledger đã xử lý. Chốt offset đó là việc của bên gọi.
    """
    if range_start.utcoffset() is None or range_start.timestamp() % W.WINDOW_SECONDS:
        raise ValueError(f"range_start phải có offset và đúng mốc 15 phút, nhận {range_start!r}")
    watermark, _ = repository.read_admission_watermark(replay_id)
    if watermark is None:
        return {"status": COVERAGE_PENDING, "reason": "no_admission_watermark"}
    end = int(watermark.timestamp() // W.WINDOW_SECONDS) * W.WINDOW_SECONDS
    if end <= range_start.timestamp():
        return {"status": COVERAGE_PENDING, "reason": "watermark_before_first_window"}
    return {
        "status": COVERAGE_CONFIRMED,
        "range_start": range_start.astimezone(timezone.utc).isoformat(),
        "range_end": datetime.fromtimestamp(end, tz=timezone.utc).isoformat(),
    }


# ---------------------------------------------------------------------------
# Truy vấn stream
# ---------------------------------------------------------------------------
def build_admission_events(raw: DataFrame, replay_id: str, value_col: str = "value") -> DataFrame:
    """Sự kiện chuẩn hóa **trước** khử trùng, kèm metadata Kafka và cột ``session``. Không đặt watermark."""
    prepared = R.prepare_events(raw, replay_id, value_col)
    return prepared.select(*ADMISSION_COLUMNS).withColumn("session", F.lit(replay_id))


def to_admission_rows(batch_df: DataFrame) -> List[Row]:
    """Gom một micro-batch về driver; ``event_time`` và ``kafka_timestamp`` là chuỗi ISO có offset."""
    times = ("event_time", "kafka_timestamp")
    columns = [
        F.date_format(F.col(c), _TIME_FORMAT).alias(c) if c in times else F.col(c)
        for c in ADMISSION_COLUMNS + ("session",)
    ]
    return [r.asDict() for r in batch_df.select(*columns).collect()]


def admission_sink(repository: AdmissionRepository, config: AdmissionConfig) -> Sink:
    def sink(rows: List[Row], batch_id: int) -> None:
        process_admission_batch(rows, batch_id, repository, config)

    return sink


def start_admission(
    events: DataFrame,
    sink: Sink,
    checkpoint_location: str,
    trigger_interval: Optional[str] = "10 seconds",
    available_now: bool = False,
    query_name: Optional[str] = None,
) -> StreamingQuery:
    """Khởi động truy vấn trên kết quả của :func:`build_admission_events`."""

    def _process(batch_df: DataFrame, batch_id: int) -> None:
        sink(to_admission_rows(batch_df), batch_id)

    writer = (
        events.writeStream.outputMode("append")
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
    import json

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    def row(offset, event_id, clock, reason=None):
        raw = D.ride(event_id, D.local(clock), event_id=event_id)
        return {
            "kafka_topic": D.TOPIC, "kafka_partition": 0, "kafka_offset": offset,
            "kafka_timestamp": "2025-03-31T16:00:00.000000+00:00", "raw_value": json.dumps(raw),
            "replay_id": D.REPLAY, "scope_id": D.SCOPE, "event_id": event_id, "event_type": "ride_requested",
            "event_time": D.local(clock), "reject_reason": reason, "is_other_replay": False,
            "request_id": event_id, "trip_id": None, "session": D.REPLAY,
        }

    repository = InMemoryAdmissionRepository()
    config = AdmissionConfig(D.POLICY, D.SCOPE)
    process_admission_batch([row(0, "a", "08:01"), row(1, "b", "09:30")], 0, repository, config)
    process_admission_batch(
        [row(2, "a", "08:01"), row(3, "late", "08:10"), row(4, "bad", "09:00", "missing_pickup_zone_id")],
        1, repository, config,
    )
    decisions = {e["offset"]: (e["decision"], e["reason"]) for e in repository.list_admissions(D.REPLAY)}
    for offset, decision in sorted(decisions.items()):
        print(f"offset {offset}: {decision}")
    assert [d[0] for _, d in sorted(decisions.items())] == [
        "accepted", "accepted", "duplicate", "quarantined", "quarantined"]
    statement = coverage_statement(repository, D.REPLAY, D.at("08:00"))
    print(f"coverage: {statement}")  # mốc = 09:30 − 1 giờ
    assert statement["status"] == "confirmed" and statement["range_end"] == "2025-03-31T12:30:00+00:00"
    print("OK")


if __name__ == "__main__":
    _demo()
