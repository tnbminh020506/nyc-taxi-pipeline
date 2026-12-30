# 2.2 · Đầu vào của một lượt batch định kỳ: archive snapshot do ingestion công bố.
# Guide: docs/guide/pipeline/09-batch-summary.md; docs/guide/contracts.md, mục "Archive, độ phủ và đối soát"
"""Đọc archive snapshot (định dạng của ``ingestion/event_archive.py``) thành đầu vào chung của batch.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.archive_input``

Hai bước
--------
1. :func:`load_snapshot`: đọc và kiểm tra tệp ``<root>/archive/snapshots/<id>.json``.
2. :func:`read_archive`: đọc raw của các receipt ``events``, áp admission ledger, chia nhánh bằng
   router, trả :class:`ArchiveInput` dùng chung cho Batch 1, 2, 3 và bước tổng hợp.

Mỗi offset trong ``archive_offset_ranges`` rơi vào đúng một nhóm, theo thứ tự ưu tiên::

    phiên khác → ledger loại (quarantined / duplicate / không có quyết định) → router loại
    → trùng event_id → trùng khóa nghiệp vụ → được đưa vào nhánh

Admission ledger (``decisions.md`` G13) chỉ áp dụng khi ``coverage.status = confirmed``.

Module này **không kiểm** ``sha256`` của các tệp: Spark đọc thẳng theo ``hdfs_path``. Thay vào đó nó
kiểm mọi offset trong ``archive_offset_ranges`` đều đọc được và các bản sao cùng offset giống nhau.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from typing import Any, Dict, List, Sequence, Tuple

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import common as C
from nyc_taxi_pipeline.pipeline.batch.historical_baseline import parse_timestamp
from nyc_taxi_pipeline.pipeline.stream import router as R
from nyc_taxi_pipeline.shared import events as E

SNAPSHOT_VERSION = 1
COMMITTED = "committed"
KIND_EVENTS = "events"
KIND_JOURNAL = "journal"
KIND_ADMISSION = "admission"
RECEIPT_KINDS = (KIND_EVENTS, KIND_JOURNAL, KIND_ADMISSION)

COVERAGE_CONFIRMED = "confirmed"
COVERAGE_PENDING = "pending"

ACCEPTED = "accepted"
QUARANTINED = "quarantined"
DUPLICATE = "duplicate"
DECISIONS = (ACCEPTED, QUARANTINED, DUPLICATE)

# Cột định danh khi đưa ``ArchiveInput.requests`` vào Batch 1 và 2 (contracts.md: nhu cầu khử trùng
# theo request). Mặc định ``source_record_id`` của các hàm đó không dùng được cho sự kiện archive.
REQUEST_ROW_ID_COLS: Tuple[str, ...] = E.BUSINESS_KEY[E.RIDE_REQUESTED]

_SNAPSHOT_KEYS = (
    "version", "scope_id", "replay_id", "cutoff", "admission_policy_version", "coverage",
    "archive_offset_ranges", "receipts", "input_snapshot_id",
)
_RANGE_KEYS = ("topic", "partition", "offset_start", "offset_end")
_OFFSET_KEY = ("topic", "partition", "offset")
_KAFKA_KEY = ("kafka_topic", "kafka_partition", "kafka_offset")

# Chỉ khai báo các trường được dùng; trường khác trong tệp (key, headers, định danh) bị bỏ qua.
RAW_SCHEMA = T.StructType(
    [
        T.StructField("topic", T.StringType()),
        T.StructField("partition", T.IntegerType()),
        T.StructField("offset", T.LongType()),
        T.StructField("kafka_timestamp_ms", T.LongType()),
        T.StructField("value_base64", T.StringType()),
    ]
)
ADMISSION_SCHEMA = T.StructType(
    [
        T.StructField(name, kind)
        for name, kind in (
            ("topic", T.StringType()), ("partition", T.IntegerType()), ("offset", T.LongType()),
            ("policy_version", T.StringType()), ("decision", T.StringType()), ("event_id", T.StringType()),
            ("event_at", T.StringType()), ("ingested_at", T.StringType()), ("watermark_at", T.StringType()),
            ("reason", T.StringType()), ("entry_id", T.StringType()),
        )
    ]
)

# Nhóm của một offset.
_ROUTED = "routed"
_OTHER_REPLAY = "other_replay"
_QUARANTINED = "admission_quarantined"
_DUPLICATE = "admission_duplicate"
_UNDECIDED = "admission_undecided_other"
_MISSING = "admission_missing"
_FOREIGN = "foreign_scope"
_REJECTED = "router_rejected"
_DUP_EVENT = "duplicate_event_id"
_DUP_KEY = "duplicate_business_key"


@dataclass(frozen=True)
class Snapshot:
    """Nội dung đã kiểm tra của một tệp snapshot."""

    scope_id: str
    replay_id: str
    cutoff: datetime
    admission_policy_version: str
    coverage: Dict[str, Any]
    archive_offset_ranges: Tuple[Dict[str, Any], ...]
    receipts: Tuple[Dict[str, Any], ...]
    input_snapshot_id: str

    def paths(self, kind: str) -> List[str]:
        return sorted({r["hdfs_path"] for r in self.receipts if r["kind"] == kind})


@dataclass
class ArchiveInput:
    """Đầu vào chung của một lượt batch.

    * ``requests``: cột của router (``REQUEST_COLUMNS``) cộng ``demand_valid = true``. Đây là phần
      adapter: router đã lọc ``demand_valid`` rồi bỏ cột, còn Batch 1 và 2 cần cột đó. Khi gọi các
      hàm này phải truyền ``row_id_cols=REQUEST_ROW_ID_COLS``.
    * ``pickups``, ``dropoffs``: nguyên cột của router.
    * ``covered_windows``: một cột ``window_start``, các cửa sổ 15 phút đủ độ phủ.

    Ba nhánh đã được **materialize bằng** ``localCheckpoint``: kế hoạch truy vấn phía sau bắt đầu từ
    dữ liệu, không mang theo toàn bộ biểu thức chuẩn hóa (nếu để lười, mỗi truy vấn của batch phải tối
    ưu lại chúng và chậm hơn hàng chục giây). Hệ quả: nơi gọi gọi :meth:`release` khi đã dùng xong cho
    cả các batch lẫn bước tổng hợp, và **không dùng lại các nhánh sau đó**; mất executor giữa chừng thì
    chạy lại cả lượt.
    """

    requests: DataFrame
    pickups: DataFrame
    dropoffs: DataFrame
    covered_windows: DataFrame
    input_snapshot_id: str
    scope_id: str
    replay_id: str
    cutoff: datetime
    admission_policy_version: str
    coverage: Dict[str, Any]
    archive_offset_ranges: Tuple[Dict[str, Any], ...]
    quality: Dict[str, Any] = field(default_factory=dict)
    checkpoints: Tuple[DataFrame, ...] = ()

    def checkpoint_rdd_ids(self) -> List[int]:
        return [_checkpoint_rdd(df).id() for df in self.checkpoints]

    def release(self) -> None:
        """Giải phóng ba nhánh. Sau đó các nhánh không dùng được nữa."""
        for df in self.checkpoints:
            _checkpoint_rdd(df).unpersist(False)


def _checkpoint_rdd(df: DataFrame) -> Any:
    """RDD (phía JVM) giữ dữ liệu của một DataFrame vừa ``localCheckpoint``.

    ``DataFrame.unpersist`` không giải phóng loại này, và PySpark 3.5 không có hàm công khai.
    """
    return df._jdf.queryExecution().analyzed().rdd()


# ---------------------------------------------------------------------------
# 1. Snapshot
# ---------------------------------------------------------------------------
def _text(raw: Dict[str, Any], name: str, where: str) -> str:
    value = raw.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{where}: {name} phải là chuỗi không rỗng, nhận {value!r}")
    return value


def _check_range(item: Any, where: str) -> Dict[str, Any]:
    if not isinstance(item, dict) or any(k not in item for k in _RANGE_KEYS):
        raise ValueError(f"{where} thiếu {list(_RANGE_KEYS)}: {item!r}")
    _text(item, "topic", where)
    partition, start, end = (item[k] for k in _RANGE_KEYS[1:])
    if any(type(v) is not int for v in (partition, start, end)) or partition < 0 or not 0 <= start < end:
        raise ValueError(f"{where}: khoảng offset không hợp lệ (offset_end không tính): {item!r}")
    return {k: item[k] for k in _RANGE_KEYS}


def parse_snapshot(text: str) -> Snapshot:
    """Kiểm tra version, khóa bắt buộc, khoảng offset và mọi receipt đã ``committed``."""
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("Snapshot phải là một đối tượng JSON")
    missing = [k for k in _SNAPSHOT_KEYS if k not in data]
    if missing:
        raise ValueError(f"Snapshot thiếu khóa {missing}")
    if data["version"] != SNAPSHOT_VERSION:
        raise ValueError(f"Cần snapshot version {SNAPSHOT_VERSION}, nhận {data['version']!r}")
    for name in ("scope_id", "replay_id", "admission_policy_version", "input_snapshot_id"):
        _text(data, name, "Snapshot")
    if not isinstance(data["coverage"], dict):
        raise ValueError("coverage của snapshot phải là một đối tượng")
    if not isinstance(data["archive_offset_ranges"], list) or not isinstance(data["receipts"], list):
        raise ValueError("archive_offset_ranges và receipts phải là danh sách")
    ranges = tuple(_check_range(r, "archive_offset_ranges") for r in data["archive_offset_ranges"])

    for receipt in data["receipts"]:
        if not isinstance(receipt, dict) or receipt.get("kind") not in RECEIPT_KINDS:
            raise ValueError(f"Receipt không hợp lệ: {receipt!r}")
        if receipt.get("status") != COMMITTED:
            raise ValueError(f"Receipt {receipt.get('archive_id')!r} có status={receipt.get('status')!r}, cần committed")
        _text(receipt, "hdfs_path", "Receipt")
        if receipt["kind"] == KIND_EVENTS:
            _check_range(receipt, "Receipt events")
        else:
            owner = (receipt.get("scope_id"), receipt.get("replay_id"))
            if owner != (data["scope_id"], data["replay_id"]):
                raise ValueError(f"Receipt {receipt['kind']} thuộc scope/replay {owner}, khác snapshot")
    return Snapshot(
        scope_id=data["scope_id"],
        replay_id=data["replay_id"],
        cutoff=parse_timestamp(data["cutoff"], "cutoff"),
        admission_policy_version=data["admission_policy_version"],
        coverage=dict(data["coverage"]),
        archive_offset_ranges=ranges,
        receipts=tuple(data["receipts"]),
        input_snapshot_id=data["input_snapshot_id"],
    )


def load_snapshot(spark: SparkSession, uri: str) -> Snapshot:
    """Đọc một tệp snapshot từ HDFS hoặc ổ cục bộ (bất kỳ URI nào Hadoop đọc được)."""
    files = spark.sparkContext.wholeTextFiles(uri).collect()
    if len(files) != 1:
        raise ValueError(f"Cần đúng một snapshot tại {uri}, tìm thấy {len(files)}")
    return parse_snapshot(files[0][1])


def covered_window_epochs(coverage: Dict[str, Any], cutoff: datetime) -> List[int]:
    """Epoch giây của các cửa sổ đủ độ phủ theo ``coverage`` của snapshot (``decisions.md`` G12).

    ``confirmed``: mọi cửa sổ nằm trọn trong ``[range_start, min(range_end, cutoff))``; hai mốc phải có
    offset và đúng mốc 15 phút. ``pending``: không cửa sổ nào, không cần hai mốc (snapshot ``pending``
    của ingestion hiện chỉ ghi ``status`` và ``reason``).
    """
    status = coverage.get("status")
    if status == COVERAGE_PENDING:
        return []
    if status != COVERAGE_CONFIRMED:
        raise ValueError(f"coverage.status phải là confirmed hoặc pending, nhận {status!r}")
    bounds = []
    for name in ("range_start", "range_end"):
        if name not in coverage:
            raise ValueError(f"coverage confirmed thiếu khóa {name!r}")
        epoch = parse_timestamp(coverage[name], f"coverage.{name}").timestamp()
        if epoch % P.WINDOW_SECONDS:
            raise ValueError(f"coverage.{name}={coverage[name]!r} không đúng mốc 15 phút")
        bounds.append(int(epoch))
    start, end = bounds
    if start >= end:
        raise ValueError(f"coverage có khoảng rỗng: {coverage['range_start']} / {coverage['range_end']}")
    limit = min(end, cutoff.timestamp())
    return [s for s in range(start, end, P.WINDOW_SECONDS) if s + P.WINDOW_SECONDS <= limit]


# ---------------------------------------------------------------------------
# 2. Đọc archive
# ---------------------------------------------------------------------------
def _read_lines(spark: SparkSession, paths: Sequence[str], schema: T.StructType) -> DataFrame:
    if not paths:
        return spark.createDataFrame([], schema)
    # FAILFAST: một dòng hỏng làm lượt chạy lỗi thay vì mất dòng một cách âm thầm.
    return spark.read.schema(schema).option("mode", "FAILFAST").json(list(paths))


class ArchiveFileCache:
    """Keep immutable archive files locally for the lifetime of a local Spark worker."""

    def __init__(self, *, incremental: bool = False) -> None:
        self._directory = TemporaryDirectory(prefix="taxi-batch-archive-")
        self.incremental = incremental
        self._segments: Dict[Tuple[str, ...], int] = {}
        self._bundles: List[DataFrame] = []
        self._event_spans: Dict[Tuple[str, ...], Tuple[str, int, int, int] | None] = {}
        self._verified_files: set[Path] = set()
        self._segment_lock = Lock()

    def close(self) -> None:
        try:
            for bundle in self._bundles:
                bundle.unpersist()
        finally:
            self._directory.cleanup()

    def localize(self, spark: SparkSession, snapshot: Snapshot, *, verify: bool = False) -> Snapshot:
        context = spark.sparkContext
        hadoop_path = context._jvm.org.apache.hadoop.fs.Path
        conf = context._jsc.hadoopConfiguration()
        directory = Path(self._directory.name).resolve()
        receipts = []
        for receipt in snapshot.receipts:
            if receipt["kind"] not in (KIND_EVENTS, KIND_ADMISSION):
                receipts.append(receipt)
                continue
            uri = receipt["hdfs_path"]
            identity = json.dumps([uri, receipt.get("sha256")])
            suffix = ".json.gz" if uri.endswith(".gz") else ".json"
            destination = directory / (sha256(identity.encode()).hexdigest() + suffix)
            if not destination.is_file():
                source = hadoop_path(uri)
                with TemporaryDirectory(dir=directory) as staging:
                    downloaded = Path(staging) / "archive.json"
                    fs = source.getFileSystem(conf)
                    stream = fs.open(source)
                    try:
                        output = context._jvm.java.io.FileOutputStream(str(downloaded))
                        try:
                            context._jvm.org.apache.hadoop.io.IOUtils.copyBytes(stream, output, conf, False)
                        finally:
                            output.close()
                    finally:
                        stream.close()
                    if verify:
                        self._verify_file(downloaded, receipt)
                    downloaded.replace(destination)
                    if verify:
                        self._verified_files.add(destination)
            if verify and destination not in self._verified_files:
                self._verify_file(destination, receipt)
                self._verified_files.add(destination)
            receipts.append({**receipt, "hdfs_path": destination.as_uri()})
        return replace(snapshot, receipts=tuple(receipts))

    @staticmethod
    def _verify_file(path: Path, receipt: Dict[str, Any]) -> None:
        from nyc_taxi_pipeline.ingestion.common import file_sha256

        if file_sha256(path) != receipt.get("sha256"):
            raise ValueError(f"Archive checksum mismatch: {receipt['hdfs_path']}")

    def read_segments(self, spark: SparkSession, snapshot: Snapshot, kind: str) -> Tuple[DataFrame, int]:
        """Materialize newly seen files once and reuse their normalized rows on disk."""
        schema = RAW_SCHEMA if kind == KIND_EVENTS else ADMISSION_SCHEMA
        keys = [(kind, snapshot.replay_id if kind == KIND_EVENTS else "", path) for path in snapshot.paths(kind)]
        prepared = kind == KIND_EVENTS

        def convert(lines: DataFrame) -> DataFrame:
            if not prepared:
                return lines
            return R.prepare_events(
                lines.withColumn("value", F.unbase64("value_base64").cast("string"))
                .withColumn("timestamp", F.expr("timestamp_millis(kafka_timestamp_ms)")),
                snapshot.replay_id, passthrough=("_segment", "_payload_digest"),
            ).drop("raw_value")

        with self._segment_lock:
            missing = [key for key in keys if key not in self._segments]
            if missing:
                paths = [key[-1] for key in missing]
                # The localized filename is the hash of receipt URI and checksum.
                lines = _read_lines(spark, paths, schema).withColumn(
                    "_segment", F.regexp_extract(F.input_file_name(), r"/([a-f0-9]{64})\.json(?:\.gz)?$", 1)
                )
                if prepared:
                    lines = _with_payload_digest(lines)
                bundle = convert(lines).persist(StorageLevel.DISK_ONLY)
                try:
                    spans = _event_segment_spans(bundle) if prepared else {}
                    if not prepared:
                        bundle.count()
                except Exception:
                    bundle.unpersist()
                    raise
                index = len(self._bundles)
                self._bundles.append(bundle)
                for key in missing:
                    self._segments[key] = index
                    if prepared:
                        self._event_spans[key] = spans.get(_segment_name(key[-1]))
            selected: Dict[int, List[str]] = {}
            for key in keys:
                name = _segment_name(key[-1])
                selected.setdefault(self._segments[key], []).append(name)
            tables = [self._bundles[index].filter(F.col("_segment").isin(names)).drop("_segment")
                      for index, names in selected.items()]
        if not tables:
            empty = spark.createDataFrame([], schema).withColumn("_segment", F.lit("").cast("string"))
            tables = [convert(_with_payload_digest(empty) if prepared else empty).drop("_segment")]
        result = tables[0]
        for table in tables[1:]:
            result = result.unionByName(table)
        return result, len(missing)

    def event_quality(self, snapshot: Snapshot) -> Dict[str, int] | None:
        with self._segment_lock:
            spans = [self._event_spans.get((KIND_EVENTS, snapshot.replay_id, path))
                     for path in snapshot.paths(KIND_EVENTS)]
        if any(span is None for span in spans):
            return None
        return _contiguous_offset_quality(spans, snapshot.archive_offset_ranges)


def _segment_name(path: str) -> str:
    return path.rsplit("/", 1)[-1].split(".", 1)[0]


def _event_segment_spans(bundle: DataFrame) -> Dict[str, Tuple[str, int, int, int]]:
    """Prove each segment has exactly one row per offset in its observed span."""
    rows = bundle.groupBy("_segment").agg(
        F.count(F.lit(1)).alias("size"),
        F.countDistinct(F.struct(*_KAFKA_KEY)).alias("distinct_offsets"),
        F.min("kafka_topic").alias("topic"), F.max("kafka_topic").alias("last_topic"),
        F.min("kafka_partition").alias("partition"), F.max("kafka_partition").alias("last_partition"),
        F.min("kafka_offset").alias("first"), F.max("kafka_offset").alias("last"),
        C.count_if(F.col("kafka_topic").isNull() | F.col("kafka_partition").isNull()
                   | F.col("kafka_offset").isNull()).alias("missing_key"),
    ).collect()
    return {
        row["_segment"]: (row["topic"], row["partition"], row["first"], row["last"] + 1)
        for row in rows
        if not row["missing_key"] and row["topic"] == row["last_topic"]
        and row["partition"] == row["last_partition"]
        and row["distinct_offsets"] == row["size"] == row["last"] - row["first"] + 1
    }


def _contiguous_offset_quality(
    spans: Sequence[Tuple[str, int, int, int]], ranges: Sequence[Dict[str, Any]],
) -> Dict[str, int] | None:
    """Infer the same quality from disjoint validated intervals, without scanning prior rows."""
    intersections = []
    total = 0
    previous: Dict[Tuple[str, int], int] = {}
    for topic, partition, start, end in sorted(spans):
        key = (topic, partition)
        if key in previous and start < previous[key]:
            return None  # Use the exact row comparison for overlapping archive receipts.
        previous[key] = end
        total += end - start
        for requested in ranges:
            if key != (requested["topic"], requested["partition"]):
                continue
            begin, limit = max(start, requested["offset_start"]), min(end, requested["offset_end"])
            if begin < limit:
                intersections.append(dict(topic=topic, partition=partition, offset_start=begin, offset_end=limit))
    found = _expected_offsets(intersections)
    missing = {key: count - found.get(key, 0) for key, count in _expected_offsets(ranges).items()
               if count != found.get(key, 0)}
    if missing:
        raise ValueError(f"Archive thiếu offset so với archive_offset_ranges: {missing}")
    inside = sum(found.values())
    return {"raw_rows": total, "rows_outside_ranges": total - inside, "duplicate_offset_rows": 0,
            "offsets": inside}


def _with_payload_digest(lines: DataFrame) -> DataFrame:
    payload = F.struct("kafka_timestamp_ms", "value_base64")
    return lines.withColumn("_payload_digest", F.sha2(F.to_json(payload), 256))


def _merged_ranges(ranges: Sequence[Dict[str, Any]]) -> List[Tuple[str, int, int, int]]:
    grouped: Dict[Tuple[str, int], List[Tuple[int, int]]] = {}
    for r in ranges:
        grouped.setdefault((r["topic"], r["partition"]), []).append(
            (r["offset_start"], r["offset_end"])
        )
    result = []
    for (topic, partition), intervals in grouped.items():
        merged = []
        for start, end in sorted(intervals):
            if merged and start <= merged[-1][1]:
                merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
            else:
                merged.append((start, end))
        result.extend((topic, partition, start, end) for start, end in merged)
    return result


def _in_ranges(ranges: Sequence[Dict[str, Any]]) -> Column:
    grouped: Dict[Tuple[str, int], List[Tuple[int, int]]] = {}
    for topic, partition, start, end in _merged_ranges(ranges):
        grouped.setdefault((topic, partition), []).append((start, end))

    def combine(conditions: List[Column]) -> Column:
        if not conditions:
            return F.lit(False)
        while len(conditions) > 1:
            conditions = [conditions[i] | conditions[i + 1] if i + 1 < len(conditions)
                          else conditions[i] for i in range(0, len(conditions), 2)]
        return conditions[0]

    partitions = []
    for (topic, partition), intervals in grouped.items():
        offsets = combine([(F.col("offset") >= start) & (F.col("offset") < end)
                           for start, end in intervals])
        partitions.append((F.col("topic") == topic) & (F.col("partition") == partition) & offsets)
    return F.coalesce(combine(partitions), F.lit(False))


def _filter_ranges(frame: DataFrame, ranges: Sequence[Dict[str, Any]]) -> DataFrame:
    """Use a small range table instead of a Spark expression per archive segment."""
    merged = _merged_ranges(ranges)
    if not merged:
        return frame.filter(F.lit(False))
    bounds = frame.sparkSession.createDataFrame(
        merged,
        "range_topic string, range_partition int, range_start long, range_end long",
    )
    return frame.join(F.broadcast(bounds),
                      (frame["topic"] == bounds["range_topic"])
                      & (frame["partition"] == bounds["range_partition"])
                      & (frame["offset"] >= bounds["range_start"])
                      & (frame["offset"] < bounds["range_end"]), "left_semi")


def _expected_offsets(ranges: Sequence[Dict[str, Any]]) -> Dict[Tuple[str, int], int]:
    """Số offset được yêu cầu của mỗi ``(topic, partition)``; khoảng chồng nhau chỉ tính một lần."""
    spans: Dict[Tuple[str, int], List[Tuple[int, int]]] = {}
    for r in ranges:
        spans.setdefault((r["topic"], r["partition"]), []).append((r["offset_start"], r["offset_end"]))
    totals = {}
    for key, items in spans.items():
        total, cursor = 0, 0
        for start, end in sorted(items):
            total += max(0, end - max(start, cursor))
            cursor = max(cursor, end)
        totals[key] = total
    return totals


def _unique_offsets(
    raw: DataFrame, snapshot: Snapshot, temporary: List[DataFrame], *, prefiltered: bool = False
) -> Tuple[DataFrame, Dict[str, int]]:
    """Một dòng mỗi offset trong khoảng yêu cầu, kèm số liệu raw. Bảng cache được ghi vào ``temporary``.

    Báo lỗi nếu hai bản sao cùng offset khác nội dung, hoặc thiếu offset đã yêu cầu.
    """
    copy = F.struct("kafka_timestamp_ms", "value_base64")
    offsets = (
        raw.groupBy(*_OFFSET_KEY)
        .agg(F.count(F.lit(1)).alias("copies"), F.min(copy).alias("copy"), F.max(copy).alias("last"))
        .withColumn("in_range", F.lit(True) if prefiltered else _in_ranges(snapshot.archive_offset_ranges))
        .persist(StorageLevel.DISK_ONLY)
    )
    temporary.append(offsets)
    quality = _offset_quality(offsets, snapshot)
    records = offsets.filter("in_range").select(
        F.unbase64(F.col("copy.value_base64")).cast("string").alias("value"),
        *_OFFSET_KEY,
        F.expr("timestamp_millis(copy.kafka_timestamp_ms)").alias("timestamp"),
    )
    return records, quality


def _offset_quality(offsets: DataFrame, snapshot: Snapshot) -> Dict[str, int]:
    stats = (
        offsets.groupBy("topic", "partition", "in_range")
        .agg(
            F.count(F.lit(1)).alias("offsets"),
            F.sum("copies").alias("rows"),
            C.count_if(~F.col("copy").eqNullSafe(F.col("last"))).alias("conflicts"),
        )
        .collect()
    )
    inside = [s for s in stats if s["in_range"]]
    if any(s["conflicts"] for s in inside):
        raise ValueError("Archive có hai bản cùng (topic, partition, offset) nhưng nội dung khác nhau")
    found = {(s["topic"], s["partition"]): s["offsets"] for s in inside}
    missing = {
        key: count - found.get(key, 0)
        for key, count in _expected_offsets(snapshot.archive_offset_ranges).items()
        if found.get(key, 0) != count
    }
    if missing:
        raise ValueError(f"Archive thiếu offset so với archive_offset_ranges: {missing}")
    return {
        "raw_rows": sum(s["rows"] for s in stats),
        "rows_outside_ranges": sum(s["rows"] for s in stats if not s["in_range"]),
        "duplicate_offset_rows": sum(s["rows"] - s["offsets"] for s in inside),
        "offsets": sum(s["offsets"] for s in inside),
    }


def _cached_records(prepared: DataFrame, snapshot: Snapshot) -> Tuple[DataFrame, Dict[str, int]]:
    keyed = prepared.withColumns({old: F.col(new) for old, new in zip(_OFFSET_KEY, _KAFKA_KEY)})
    digest = F.col("_payload_digest")
    offsets = keyed.groupBy(*_OFFSET_KEY).agg(
        F.count(F.lit(1)).alias("copies"), F.min(digest).alias("copy"), F.max(digest).alias("last"),
    ).withColumn("in_range", _in_ranges(snapshot.archive_offset_ranges))
    quality = _offset_quality(offsets, snapshot)
    # Matching digests prove duplicate envelopes have identical contents and normalize identically.
    return (keyed.filter(_in_ranges(snapshot.archive_offset_ranges))
            .dropDuplicates(list(_KAFKA_KEY)).drop(*_OFFSET_KEY, "_payload_digest")), quality


def _read_ledger(spark: SparkSession, snapshot: Snapshot, temporary: List[DataFrame],
                 lines: DataFrame | None = None) -> DataFrame:
    """Một quyết định mỗi offset trong khoảng yêu cầu: các cột Kafka và ``decision``.

    Báo lỗi nếu ledger lẫn policy khác, có quyết định lạ, hoặc hai quyết định khác nhau cho một offset
    (cùng cách xử lý với ``publish_snapshot`` của ingestion).
    """
    if lines is None:
        lines = _read_lines(spark, snapshot.paths(KIND_ADMISSION), ADMISSION_SCHEMA)
    detail = F.struct(*[F.col(n) for n in ADMISSION_SCHEMA.fieldNames() if n not in _OFFSET_KEY])
    ledger = (
        lines.filter(_in_ranges(snapshot.archive_offset_ranges))
        .groupBy(*_OFFSET_KEY)
        .agg(F.min(detail).alias("entry"), F.max(detail).alias("last"))
        .persist(StorageLevel.DISK_ONLY)
    )
    temporary.append(ledger)
    policy = F.col("entry.policy_version")
    checks = ledger.agg(
        C.count_if(~F.col("entry").eqNullSafe(F.col("last"))).alias("conflicts"),
        C.count_if(~policy.eqNullSafe(F.lit(snapshot.admission_policy_version))).alias("policy"),
        C.count_if(~F.coalesce(F.col("entry.decision").isin(*DECISIONS), F.lit(False))).alias("decision"),
    ).first()
    problems = (
        ("conflicts", "có hai quyết định khác nhau cho cùng offset"),
        ("policy", f"có policy_version khác {snapshot.admission_policy_version!r}"),
        ("decision", f"có decision ngoài {list(DECISIONS)}"),
    )
    for name, message in problems:
        if checks[name]:
            raise ValueError(f"Admission ledger {message} ({checks[name]} offset)")
    return ledger.select(
        *[F.col(source).alias(out) for source, out in zip(_OFFSET_KEY, _KAFKA_KEY)],
        F.col("entry.decision").alias("decision"),
    )


def _classify(parsed: DataFrame, snapshot: Snapshot, confirmed: bool) -> DataFrame:
    """Gắn cột ``bucket`` (nhóm của offset) và ``conflict`` (bản trùng khóa nghiệp vụ khác nội dung)."""
    other = F.col("is_other_replay")
    valid = F.col(P.REJECT_REASON).isNull()
    in_session = F.coalesce(
        (F.col("replay_id") == snapshot.replay_id) & (F.col("scope_id") == snapshot.scope_id), F.lit(False)
    )
    decision = F.col("decision")
    excluded = F.coalesce(decision.isin(QUARANTINED, DUPLICATE), F.lit(False))
    # Sự kiện hợp lệ của phiên nhưng khác scope, chưa bị ledger loại: batch không được trộn scope.
    foreign = valid & ~excluded & (F.col("scope_id") != snapshot.scope_id) & (F.col("replay_id") == snapshot.replay_id)

    bucket = F.when(other, F.lit(_OTHER_REPLAY)).when(F.coalesce(foreign, F.lit(False)), F.lit(_FOREIGN))
    if confirmed:
        bucket = (
            bucket.when(decision == QUARANTINED, F.lit(_QUARANTINED))
            .when(decision == DUPLICATE, F.lit(_DUPLICATE))
            .when(decision.isNull() & in_session, F.lit(_MISSING))
            .when(decision.isNull(), F.lit(_UNDECIDED))
        )
    bucket = bucket.when(~valid, F.lit(_REJECTED)).otherwise(F.lit(_ROUTED))

    # Khử trùng cố định trước router: giữ bản có (topic, partition, offset) nhỏ nhất, nên chạy lại
    # luôn chọn cùng một bản (dropDuplicates của router trên dữ liệu tĩnh không bảo đảm điều đó).
    kind = F.col("event_type")
    key_trip = F.when(kind != E.RIDE_REQUESTED, F.col("trip_id"))
    key_request = F.when(kind != E.PICKUP_COMPLETED, F.col("request_id"))
    content = F.struct("event_time", "pickup_zone_id", "dropoff_zone_id", "request_ids")
    order = [F.col(c) for c in _KAFKA_KEY]
    by_key = Window.partitionBy("initial", "event_type", "key_trip", "key_request")
    flagged = (
        parsed.withColumn("initial", bucket)
        .withColumn("key_trip", key_trip)
        .withColumn("key_request", key_request)
        .withColumn("conflict", ~F.min(content).over(by_key).eqNullSafe(F.max(content).over(by_key)))
    )
    by_event = Window.partitionBy("initial", "event_type", "event_id").orderBy(*order)
    flagged = flagged.withColumn(
        "bucket",
        F.when((F.col("initial") == _ROUTED) & (F.row_number().over(by_event) > 1), F.lit(_DUP_EVENT))
        .otherwise(F.col("initial")),
    )
    by_survivor = Window.partitionBy("bucket", "event_type", "key_trip", "key_request").orderBy(*order)
    return flagged.withColumn(
        "bucket",
        F.when((F.col("bucket") == _ROUTED) & (F.row_number().over(by_survivor) > 1), F.lit(_DUP_KEY))
        .otherwise(F.col("bucket")),
    )


def read_archive(spark: SparkSession, snapshot: Snapshot, *, cache: ArchiveFileCache | None = None) -> ArchiveInput:
    """Đọc raw của snapshot, áp admission ledger và chia nhánh. Xem docstring module.

    Khi ``coverage.status = confirmed``: chỉ giữ offset có quyết định ``accepted``; offset thuộc phiên
    (đúng ``replay_id`` và ``scope_id``) mà không có quyết định thì báo lỗi. Khi ``pending``: không đọc
    ledger, ``quality["admission_applied"] = False``.
    """
    P.ensure_business_timezone(spark)
    covered = covered_window_epochs(snapshot.coverage, snapshot.cutoff)  # Kiểm coverage trước khi đọc.
    confirmed = snapshot.coverage["status"] == COVERAGE_CONFIRMED
    temporary: List[DataFrame] = []  # Bảng trung gian đã cache, bỏ cache khi xong hoặc khi lỗi.
    checkpoints: List[DataFrame] = []
    try:
        ledger_lines = None
        if cache is not None and cache.incremental:
            prepared, decoded = cache.read_segments(spark, snapshot, KIND_EVENTS)
            quality = cache.event_quality(snapshot)
            if quality is None:
                parsed, quality = _cached_records(prepared, snapshot)
            else:
                keyed = prepared.withColumns({old: F.col(new) for old, new in zip(_OFFSET_KEY, _KAFKA_KEY)})
                parsed = keyed.filter(_in_ranges(snapshot.archive_offset_ranges)).drop(*_OFFSET_KEY, "_payload_digest")
            quality["event_files_decoded"] = decoded
            quality["event_files_reused"] = len(snapshot.paths(KIND_EVENTS)) - decoded
            if confirmed:
                ledger_lines, decoded = cache.read_segments(spark, snapshot, KIND_ADMISSION)
                quality["admission_files_decoded"] = decoded
                quality["admission_files_reused"] = len(snapshot.paths(KIND_ADMISSION)) - decoded
        else:
            raw = _read_lines(spark, snapshot.paths(KIND_EVENTS), RAW_SCHEMA)
            records, quality = _unique_offsets(raw, snapshot, temporary)
            parsed = R.prepare_events(records, snapshot.replay_id)
        if confirmed:
            parsed = parsed.join(_read_ledger(spark, snapshot, temporary, ledger_lines), list(_KAFKA_KEY), "left")
        else:
            parsed = parsed.withColumn("decision", F.lit(None).cast("string"))
        classified = _classify(parsed, snapshot, confirmed).persist(StorageLevel.DISK_ONLY)
        temporary.append(classified)

        stats = (
            classified.groupBy("bucket", P.REJECT_REASON, "event_type", "scope_id")
            .agg(F.count(F.lit(1)).alias("rows"), C.count_if(F.col("conflict")).alias("conflicts"))
            .collect()
        )
        # Thống kê đã đọc hết classified. Bỏ các bảng nguồn đã materialize.
        for df in temporary[:-1]:
            df.unpersist(blocking=True)
        temporary[:] = [classified]
        counts: Dict[str, int] = {}
        for s in stats:
            counts[s["bucket"]] = counts.get(s["bucket"], 0) + s["rows"]
        if counts.get(_FOREIGN):
            found = sorted({s["scope_id"] for s in stats if s["bucket"] == _FOREIGN})
            raise ValueError(
                f"Archive có sự kiện của phiên mang scope_id {found[:5]} khác snapshot "
                f"{snapshot.scope_id!r}. Batch không trộn scope."
            )
        if counts.get(_MISSING):
            raise ValueError(
                f"coverage confirmed nhưng {counts[_MISSING]} offset của phiên không có quyết định admission "
                f"(policy {snapshot.admission_policy_version!r})"
            )
        rejected: Dict[str, int] = {}
        routed: Dict[str, int] = {}
        conflicts = 0
        for s in stats:
            if s["bucket"] == _REJECTED:
                rejected[s[P.REJECT_REASON]] = rejected.get(s[P.REJECT_REASON], 0) + s["rows"]
            elif s["bucket"] == _ROUTED:
                routed[s["event_type"]] = routed.get(s["event_type"], 0) + s["rows"]
                conflicts += s["conflicts"]

        accepted = classified.filter(F.col("bucket") == _ROUTED)
        if cache is not None and cache.incremental:
            # Classification already normalized these rows and chose a single survivor per key.
            branches = (
                accepted.filter((F.col("event_type") == E.RIDE_REQUESTED) & F.col(P.DEMAND_VALID))
                .select(*R.REQUEST_COLUMNS),
                accepted.filter(F.col("event_type") == E.PICKUP_COMPLETED).select(*R.PICKUP_COLUMNS),
                accepted.filter(F.col("event_type") == E.DROPOFF_COMPLETED).select(*R.DROPOFF_COLUMNS),
            )
        else:
            accepted = accepted.select(
                F.col("raw_value").alias("value"),
                *[F.col(out).alias(source) for source, out in zip(_OFFSET_KEY, _KAFKA_KEY)],
                F.col("kafka_timestamp").alias("timestamp"),
            ).persist(StorageLevel.DISK_ONLY)
            temporary.append(accepted)
            routed_streams = R.route_events(accepted, snapshot.replay_id)
            branches = routed_streams.requests, routed_streams.pickups, routed_streams.dropoffs
        for df in branches:
            checkpoints.append(df.localCheckpoint(eager=True))
        requests, pickups, dropoffs = checkpoints
    except Exception:
        for df in checkpoints:
            _checkpoint_rdd(df).unpersist(False)
        raise
    finally:
        for df in temporary:
            df.unpersist()

    quality.update(
        {
            "admission_applied": confirmed,
            "admission_quarantined": counts.get(_QUARANTINED, 0),
            "admission_duplicate": counts.get(_DUPLICATE, 0),
            "admission_undecided_other": counts.get(_UNDECIDED, 0),
            "rows_other_replay": counts.get(_OTHER_REPLAY, 0),
            "router_rejected": counts.get(_REJECTED, 0),
            "router_rejected_by_reason": dict(sorted(rejected.items())),
            "duplicate_event_id": counts.get(_DUP_EVENT, 0),
            "duplicate_business_key": counts.get(_DUP_KEY, 0),
            "conflicting_duplicates": conflicts,
            "requests": routed.get(E.RIDE_REQUESTED, 0),
            "pickups": routed.get(E.PICKUP_COMPLETED, 0),
            "dropoffs": routed.get(E.DROPOFF_COMPLETED, 0),
            "coverage_status": snapshot.coverage["status"],
            "covered_windows": len(covered),
        }
    )
    return ArchiveInput(
        requests=requests.withColumn(P.DEMAND_VALID, F.lit(True)),
        pickups=pickups,
        dropoffs=dropoffs,
        covered_windows=C.timestamps_table(spark, covered),
        input_snapshot_id=snapshot.input_snapshot_id,
        scope_id=snapshot.scope_id,
        replay_id=snapshot.replay_id,
        cutoff=snapshot.cutoff,
        admission_policy_version=snapshot.admission_policy_version,
        coverage=dict(snapshot.coverage),
        archive_offset_ranges=snapshot.archive_offset_ranges,
        quality=quality,
        checkpoints=(requests, pickups, dropoffs),
    )


def _demo() -> None:
    import tempfile

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-archive", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        with tempfile.TemporaryDirectory() as root:
            archive = D.sample_archive(root)
            # Chỉ lấy offset [0, 9): hai dropoff ở offset 9 và 10 nằm ngoài snapshot.
            ranges = [{"topic": D.TOPIC, "partition": 0, "offset_start": 0, "offset_end": 9}]
            inputs = read_archive(spark, load_snapshot(spark, archive.snapshot(ranges=ranges)))
            counts = (inputs.requests.count(), inputs.pickups.count(), inputs.dropoffs.count())
            windows = inputs.covered_windows.count()
            print(f"request, pickup, dropoff = {counts}; cửa sổ đủ độ phủ 08:00–09:00: {windows}")
            assert counts == (6, 3, 0) and windows == 4, (counts, windows)
            held = set(spark.sparkContext._jsc.getPersistentRDDs().keySet())
            inputs.release()
            left = set(spark.sparkContext._jsc.getPersistentRDDs().keySet())
            print(f"release giải phóng {len(held - left)} RDD")
            assert len(held - left) == 3
            print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
