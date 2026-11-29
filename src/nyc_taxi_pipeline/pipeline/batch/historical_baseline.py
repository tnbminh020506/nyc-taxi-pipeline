# 2.2 · Batch 1: hai baseline lịch sử.
# Guide: docs/guide/pipeline/02-historical-baselines.md; docs/guide/contracts.md (historical_baseline)
#
# Đã có: tính all_days và same_weekday từ nguồn history (manifest v2 của ingestion) và stage qua
# pipeline/batch/staging.py. Không công bố.
# TODO (task sau):
# - Nguồn định kỳ từ archive sự kiện (dùng lại compute_baselines; xem decisions.md G7).
# - Công bố nguyên bộ ở bước tổng hợp cuối sau cả ba batch (publish_batch_run của warehouse).
# - TODO (DST, decisions.md C11): đã xử lý tạm theo T5, adapter history bỏ khỏi độ phủ các cửa sổ giờ
#   mơ hồ mà ingestion loại. Bỏ phần này nếu coverage của Chính tự loại các khoảng đó.
"""Spark Batch: hai baseline nhu cầu theo vùng và khung 15 phút.

Ba phần
-------
1. **Hàm lõi** :func:`compute_baselines`: nhận bảng request đã chuẩn hóa, tập cửa sổ đủ độ phủ,
   danh sách vùng và :class:`BaselineConfig`. Không đọc manifest hay HDFS.
2. **Adapter history** :func:`compute_history_baselines`: đọc manifest v2, chọn mục history, dựng
   cửa sổ độ phủ và danh sách vùng rồi gọi hàm lõi.
3. **Stage** :func:`stage_baselines`: chuyển kết quả thành ``list[dict]`` cho repository.

Cửa sổ tham chiếu
-----------------
Cửa sổ ``w`` là mẫu của ngày áp dụng ``D`` khi: ``w`` đủ độ phủ; ``w.window_end <= cutoff``;
``business_date(w) < D``; và

* ``all_days``: ``business_date(w) >= D - history_days`` (nếu đặt);
* ``same_weekday``: cùng thứ ISO với ``D`` và ``business_date(w) >= D - 7·history_weeks`` (nếu đặt).

``baseline_value = request_sum / reference_windows``. Mẫu số gồm cả cửa sổ đủ độ phủ có 0 request.
Không có mẫu thì ``baseline_value``, ``history_start``, ``history_end`` là NULL.

DST: cửa sổ xác định bằng mốc tuyệt đối. Ngày lùi giờ có hai cửa sổ cùng ``slot_15m`` (cả hai là
mẫu); ngày tiến giờ không có cửa sổ cho các slot bị bỏ qua. Riêng adapter history: nếu nguồn đã loại
giờ địa phương mơ hồ (``coverage.dst_policy``) thì các cửa sổ đó không đủ dữ liệu, bị bỏ khỏi độ phủ.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch.staging import BatchStagingRepository

HISTORY_ROLE = "history"
ZONE_LOOKUP_ROLE = "zone_lookup"
READY_STATUS = "ready"
CONFIRMED = "confirmed"
MANIFEST_VERSION = 2
# Chính sách của ingestion: dòng có giờ địa phương mơ hồ hoặc không tồn tại bị loại ở nguồn.
DST_POLICY_REJECT_LOCAL = "reject_ambiguous_or_nonexistent_local_timestamps"
_DST_SHIFT_SECONDS = 3600  # America/New_York đổi giờ đúng 1 giờ.

ALL_DAYS = "all_days"
SAME_WEEKDAY = "same_weekday"
BASELINE_TYPES = (ALL_DAYS, SAME_WEEKDAY)
ALL_DAYS_WEEKDAY_KEY = 0

STATUS_SUCCEEDED = "succeeded"
STATUS_INSUFFICIENT_DATA = "insufficient_data"

ZONES_FROM_ARGUMENT = "argument"
ZONES_FROM_LOOKUP = "zone_lookup_manifest"
ZONES_FROM_DATA = "data"

ROW_ID = "source_record_id"
SOURCE_KEY = "source_key"  # (source_id, source_version): phạm vi mà source_record_id là duy nhất.

REJECT_NOT_DEMAND_VALID = "not_demand_valid"
REJECT_MISSING_ROW_ID = "missing_row_id"

BASELINE_SCHEMA = T.StructType(
    [
        T.StructField("scope_id", T.StringType()),
        T.StructField("batch_version", T.StringType()),
        T.StructField("baseline_type", T.StringType()),
        T.StructField("zone_id", T.IntegerType()),
        T.StructField("slot_15m", T.IntegerType()),
        T.StructField("weekday_key", T.IntegerType()),
        T.StructField("applies_on", T.DateType()),
        T.StructField("request_sum", T.LongType()),
        T.StructField("reference_windows", T.LongType()),
        T.StructField("baseline_value", T.DoubleType()),
        T.StructField("history_start", T.TimestampType()),
        T.StructField("history_end", T.TimestampType()),
        T.StructField("cutoff", T.TimestampType()),
    ]
)
BASELINE_COLUMNS = tuple(BASELINE_SCHEMA.fieldNames())
_TIMESTAMP_COLUMNS = ("history_start", "history_end", "cutoff")
_ORDER_COLUMNS = ("applies_on", "baseline_type", "zone_id", "slot_15m")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Cấu hình và kết quả
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class BaselineConfig:
    """Tham số của một lần chạy Batch 1.

    ``applies_on`` là các ngày theo giờ New York; bỏ trống thì dùng ngày của ``cutoff``.
    ``history_days``/``history_weeks`` bằng ``None`` nghĩa là dùng mọi ngày/tuần có độ phủ.
    """

    scope_id: str
    batch_version: str
    cutoff: datetime
    applies_on: Tuple[date, ...] = ()
    history_days: Optional[int] = None
    history_weeks: Optional[int] = None

    def __post_init__(self) -> None:
        for name in ("scope_id", "batch_version"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value.strip() or value != value.strip():
                raise ValueError(f"{name} phải là chuỗi không rỗng, không có khoảng trắng đầu/cuối: {value!r}")
        if not isinstance(self.cutoff, datetime) or self.cutoff.utcoffset() is None:
            raise ValueError(f"cutoff phải là datetime có múi giờ, nhận {self.cutoff!r}")
        days = tuple(self.applies_on or ())
        if any(not isinstance(d, date) or isinstance(d, datetime) for d in days):
            raise ValueError(f"applies_on phải là danh sách date, nhận {self.applies_on!r}")
        object.__setattr__(self, "applies_on", tuple(sorted(set(days))))
        for name in ("history_days", "history_weeks"):
            value = getattr(self, name)
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 1):
                raise ValueError(f"{name} phải là số nguyên >= 1 hoặc None, nhận {value!r}")


@dataclass
class BaselineResult:
    """``rows`` có các cột :data:`BASELINE_COLUMNS`; ``status`` là trạng thái B1."""

    rows: DataFrame
    status: str
    quality: Dict[str, Any]
    scope_id: str
    batch_version: str


# ---------------------------------------------------------------------------
# 1. Hàm tính lõi
# ---------------------------------------------------------------------------
def _check_scope(requests: DataFrame, scope_id: str, reason: Column) -> None:
    """Không trộn scope. Dòng không được đếm (``reason`` khác NULL) được phép thiếu ``scope_id``."""
    if "scope_id" not in requests.columns:
        return
    scope = F.col("scope_id")
    foreign = (scope.isNotNull() & (scope != scope_id)) | (scope.isNull() & reason.isNull())
    found = [r[0] for r in requests.filter(foreign).select("scope_id").distinct().limit(5).collect()]
    if found:
        raise ValueError(f"Dữ liệu có scope_id {found} khác scope cấu hình {scope_id!r}. Batch không trộn scope.")


def _reason_column(requests: DataFrame, row_id_cols: Sequence[str]) -> Column:
    """Lý do một dòng không được đếm, NULL khi được đếm. Kiểm tra luôn các cột bắt buộc."""
    columns = set(requests.columns)
    if not ({P.DEMAND_VALID, P.REJECT_REASON} & columns):
        raise ValueError(f"Bảng request cần cột {P.DEMAND_VALID!r} hoặc {P.REJECT_REASON!r}")
    required = [P.REQUESTED_AT, P.PICKUP_ZONE_ID, *row_id_cols]
    missing = [c for c in required if c not in columns]
    if missing:
        raise ValueError(f"Bảng request thiếu cột {missing}. Các cột hiện có: {requests.columns}")
    if not isinstance(requests.schema[P.REQUESTED_AT].dataType, T.TimestampType):
        raise ValueError(f"{P.REQUESTED_AT} phải có kiểu timestamp")

    reasons = []
    if P.REJECT_REASON in columns:
        reasons.append(F.col(P.REJECT_REASON))
    if P.DEMAND_VALID in columns:
        reasons.append(F.when(~F.coalesce(F.col(P.DEMAND_VALID), F.lit(False)), F.lit(REJECT_NOT_DEMAND_VALID)))
    reasons.append(F.when(F.col(P.REQUESTED_AT).isNull(), F.lit(P.REJECT_MISSING_REQUESTED_AT)))
    reasons.append(F.when(F.col(P.PICKUP_ZONE_ID).isNull(), F.lit(P.REJECT_MISSING_ZONE_ID)))
    for name in row_id_cols:
        blank = F.col(name).isNull() | (F.trim(F.col(name).cast("string")) == "")
        reasons.append(F.when(blank, F.lit(REJECT_MISSING_ROW_ID)))
    return F.coalesce(*reasons)


def _flag_requests(requests: DataFrame, row_id_cols: Sequence[str], reason: Column) -> DataFrame:
    """Giữ các cột cần để đếm, thêm cột ``__reason``."""
    return requests.select(
        *[F.col(c) for c in row_id_cols],
        F.col(P.REQUESTED_AT).alias(P.REQUESTED_AT),
        F.col(P.PICKUP_ZONE_ID).cast("int").alias(P.PICKUP_ZONE_ID),
        reason.alias("__reason"),
    )


def _window_table(covered_windows: DataFrame) -> DataFrame:
    """Chuẩn hóa tập cửa sổ đủ độ phủ: một dòng mỗi ``window_start``, kèm ngày, thứ và slot."""
    if P.WINDOW_START not in covered_windows.columns:
        raise ValueError(f"Tập cửa sổ độ phủ cần cột {P.WINDOW_START!r}")
    start = F.col(P.WINDOW_START)
    windows = covered_windows.select(start).distinct()
    step = P.WINDOW_SECONDS * 1_000_000
    bad = windows.filter(start.isNull() | (F.unix_micros(start) % step != 0)).limit(1).count()
    if bad:
        raise ValueError("Cửa sổ độ phủ phải có window_start khác NULL, đúng mốc 15 phút")
    end = F.timestamp_seconds(F.unix_timestamp(start) + P.WINDOW_SECONDS)
    return P.add_calendar_columns(
        windows.withColumn(P.WINDOW_END, end).withColumn(P.BUSINESS_DATE, F.to_date(start)),
        P.WINDOW_START,
    )


def _applies_on(spark: SparkSession, config: BaselineConfig) -> Tuple[date, ...]:
    if config.applies_on:
        return config.applies_on
    # Ngày New York của cutoff, tính trong Spark để dùng cùng múi giờ phiên với cửa sổ.
    return (spark.range(1).select(F.to_date(F.lit(config.cutoff))).first()[0],)


def _periods(spark: SparkSession, days: Sequence[date], config: BaselineConfig) -> DataFrame:
    """Một dòng cho mỗi (ngày áp dụng, loại baseline): khóa thứ và ngày sớm nhất được lấy."""
    rows = []
    for day in days:
        all_min = day - timedelta(days=config.history_days) if config.history_days else None
        week_min = day - timedelta(weeks=config.history_weeks) if config.history_weeks else None
        rows.append((day, ALL_DAYS, ALL_DAYS_WEEKDAY_KEY, all_min))
        rows.append((day, SAME_WEEKDAY, day.isoweekday(), week_min))
    schema = "applies_on date, baseline_type string, weekday_key int, min_date date"
    return spark.createDataFrame(rows, schema).coalesce(1)  # Bảng nhỏ: tránh nhân partition khi cross join.


def _zone_table(spark: SparkSession, zones: Sequence[int]) -> DataFrame:
    ids = sorted(set(zones))
    if not ids:
        raise ValueError("Danh sách vùng rỗng")
    if any(isinstance(z, bool) or not isinstance(z, int) or not 0 < z <= P.MAX_ZONE_ID for z in ids):
        raise ValueError(f"Mã vùng phải là số nguyên dương: {ids[:10]}")
    return spark.createDataFrame([(z,) for z in ids], "zone_id int").coalesce(1)


def compute_baselines(
    requests: DataFrame,
    covered_windows: DataFrame,
    config: BaselineConfig,
    zones: Optional[Sequence[int]] = None,
    zone_source: str = ZONES_FROM_ARGUMENT,
    row_id_cols: Sequence[str] = (ROW_ID,),
) -> BaselineResult:
    """Tính hai baseline từ bảng request đã chuẩn hóa. Không phụ thuộc nguồn dữ liệu.

    * ``requests``: ``requested_at`` (timestamp), ``pickup_zone_id``, ``demand_valid`` và/hoặc
      ``reject_reason``, các cột ``row_id_cols`` để khử trùng, và ``scope_id`` nếu có.
    * ``covered_windows``: cột ``window_start`` của mọi cửa sổ 15 phút đủ độ phủ (mọi vùng).
    * ``zones``: vùng của lưới đầu ra. ``None`` thì lấy các vùng hợp lệ trong ``requests``.

    Khử trùng theo ``row_id_cols``. Nếu các bản trùng khác nội dung, lấy bản có
    ``(requested_at, pickup_zone_id)`` nhỏ nhất để chạy lại luôn ra cùng kết quả.

    Đầu ra đủ lưới ``applies_on × vùng × slot 0–95 × 2 loại``. Trạng thái ``succeeded`` khi có ít
    nhất một ô có mẫu, ngược lại ``insufficient_data``.
    """
    spark = requests.sparkSession
    P.ensure_business_timezone(spark)
    reason = _reason_column(requests, row_id_cols)
    _check_scope(requests, config.scope_id, reason)
    days = _applies_on(spark, config)

    # Request: gắn lý do loại, khử trùng.
    flagged = _flag_requests(requests, row_id_cols, reason).cache()
    reason_counts = {r["__reason"]: int(r["count"]) for r in flagged.groupBy("__reason").count().collect()}
    rows_valid = reason_counts.pop(None, 0)
    rows_rejected = sum(reason_counts.values())

    pick = F.struct(P.REQUESTED_AT, P.PICKUP_ZONE_ID)
    unique = (
        flagged.filter(F.col("__reason").isNull())
        .groupBy(*row_id_cols)
        .agg(F.min(pick).alias("pick"), F.max(pick).alias("last"))
        .select(
            F.col(f"pick.{P.REQUESTED_AT}").alias(P.REQUESTED_AT),
            F.col(f"pick.{P.PICKUP_ZONE_ID}").alias("zone_id"),
            (F.col("pick") != F.col("last")).alias("conflict"),
        )
        .withColumn(P.WINDOW_START, P.window_struct(F.col(P.REQUESTED_AT)).start)
        .cache()
    )

    # Vùng và cửa sổ.
    if zones is None:
        zone_source = ZONES_FROM_DATA
        zone_df = unique.select("zone_id").distinct().coalesce(1).cache()
    else:
        zone_df = _zone_table(spark, zones)
    zone_count = zone_df.count()
    windows = _window_table(covered_windows).cache()
    covered_count = windows.count()

    marked = unique.join(
        windows.select(P.WINDOW_START).withColumn("covered", F.lit(True)), P.WINDOW_START, "left"
    ).join(zone_df.withColumn("listed", F.lit(True)), "zone_id", "left")
    covered = F.col("covered").isNotNull()
    listed = F.col("listed").isNotNull()

    def total(cond):
        return F.coalesce(F.sum(F.when(cond, 1).otherwise(0)), F.lit(0))

    stats = marked.agg(
        F.count(F.lit(1)).alias("unique_rows"),
        total(F.col("conflict")).alias("conflicts"),
        total(~covered).alias("outside"),
        total(covered & ~listed).alias("unlisted"),
        total(covered & listed).alias("in_coverage"),
    ).first()

    counts = marked.filter(covered & listed).groupBy("zone_id", P.WINDOW_START).count()

    # Mẫu: cửa sổ thuộc kỳ tham chiếu của từng (ngày áp dụng, loại).
    periods = _periods(spark, days, config)
    window_date = F.col(P.BUSINESS_DATE)
    references = (
        windows.filter(F.col(P.WINDOW_END) <= F.lit(config.cutoff))
        .crossJoin(periods)
        .filter(
            (window_date < F.col("applies_on"))
            & (F.col("min_date").isNull() | (window_date >= F.col("min_date")))
            & ((F.col("weekday_key") == ALL_DAYS_WEEKDAY_KEY) | (F.col("weekday_key") == F.col(P.ISO_WEEKDAY)))
        )
        .select("applies_on", "baseline_type", P.SLOT_15M, P.WINDOW_START, P.WINDOW_END)
    )
    cell = ["applies_on", "baseline_type", P.SLOT_15M]
    # Số mẫu và phạm vi giống nhau cho mọi vùng vì độ phủ áp dụng cho mọi vùng.
    samples = references.groupBy(*cell).agg(
        F.count(F.lit(1)).alias("reference_windows"),
        F.min(P.WINDOW_START).alias("history_start"),
        F.max(P.WINDOW_END).alias("history_end"),
    )
    sums = (
        references.join(counts, P.WINDOW_START)
        .groupBy(*cell, "zone_id")
        .agg(F.sum("count").alias("request_sum"))
    )

    slots = spark.range(0, P.SLOTS_PER_DAY, 1, 1).select(F.col("id").cast("int").alias(P.SLOT_15M))
    grid = periods.drop("min_date").crossJoin(slots).crossJoin(zone_df)
    joined = grid.join(samples, cell, "left").join(sums, cell + ["zone_id"], "left")
    reference_windows = F.coalesce(F.col("reference_windows"), F.lit(0)).cast("long")
    request_sum = F.coalesce(F.col("request_sum"), F.lit(0)).cast("long")
    values = {
        "scope_id": F.lit(config.scope_id),
        "batch_version": F.lit(config.batch_version),
        "request_sum": request_sum,
        "reference_windows": reference_windows,
        "baseline_value": F.when(reference_windows > 0, request_sum / reference_windows).cast("double"),
        "cutoff": F.lit(config.cutoff).cast("timestamp"),
    }
    rows = joined.select(*[values[c].alias(c) if c in values else F.col(c) for c in BASELINE_COLUMNS]).cache()

    cells = rows.agg(
        F.count(F.lit(1)).alias("total"), total(F.col("reference_windows") > 0).alias("sampled")
    ).first()
    status = STATUS_SUCCEEDED if cells["sampled"] else STATUS_INSUFFICIENT_DATA
    quality: Dict[str, Any] = {
        "rows_read": rows_valid + rows_rejected,
        "rows_valid": rows_valid,
        "rows_rejected": rows_rejected,
        "rejected_by_reason": dict(sorted(reason_counts.items())),
        "duplicates_dropped": rows_valid - int(stats["unique_rows"]),
        "duplicate_id_conflicts": int(stats["conflicts"]),
        "rows_outside_coverage": int(stats["outside"]),
        "rows_zone_not_listed": int(stats["unlisted"]),
        "rows_in_coverage": int(stats["in_coverage"]),
        "covered_windows": covered_count,
        "zones": zone_count,
        "zone_source": zone_source,
        "applies_on": [d.isoformat() for d in days],
        "cells_total": int(cells["total"]),
        "cells_with_samples": int(cells["sampled"]),
        "cells_null": int(cells["total"]) - int(cells["sampled"]),
    }
    # rows đã materialize ở trên nên các bảng trung gian không còn cần giữ.
    for df in (flagged, unique, zone_df, windows):
        df.unpersist()
    return BaselineResult(rows, status, quality, config.scope_id, config.batch_version)


# ---------------------------------------------------------------------------
# 2. Adapter history: manifest v2
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class TimeRange:
    """Khoảng thời gian ``[start, end)`` có múi giờ."""

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.start.tzinfo is None or self.end.tzinfo is None:
            raise ValueError("Mốc thời gian phải có múi giờ")
        if self.start >= self.end:
            raise ValueError(f"Khoảng thời gian rỗng: {self.start.isoformat()} / {self.end.isoformat()}")

    @property
    def start_epoch(self) -> int:
        return int(self.start.timestamp())

    @property
    def end_epoch(self) -> int:
        return int(self.end.timestamp())

    def contains_window(self, window_start_epoch: int) -> bool:
        return self.start_epoch <= window_start_epoch and window_start_epoch + P.WINDOW_SECONDS <= self.end_epoch

    def label(self) -> str:
        return f"{self.start.isoformat()}/{self.end.isoformat()}"


@dataclass(frozen=True)
class ManifestEntry:
    dataset_role: str
    status: str
    source_id: Optional[str] = None
    source_version: Optional[str] = None
    parquet_path: Optional[str] = None
    time_range: Optional[TimeRange] = None
    coverage: Dict[str, Any] = field(default_factory=dict, compare=False)

    @property
    def is_ready(self) -> bool:
        return self.status == READY_STATUS

    @property
    def coverage_confirmed(self) -> bool:
        return self.coverage.get("status") == CONFIRMED

    def coverage_range(self) -> TimeRange:
        return _range_of(self.coverage, "coverage.range")


@dataclass(frozen=True)
class Manifest:
    publication_id: Optional[str]
    entries: Tuple[ManifestEntry, ...]


def parse_timestamp(value: Any, field_name: str) -> datetime:
    """Đọc mốc ISO 8601 có offset. Mốc không có múi giờ bị từ chối vì dễ lệch giờ."""
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} phải là chuỗi ISO 8601, nhận {value!r}")
    text = value.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"{field_name}={value!r} thiếu múi giờ. Hợp đồng manifest yêu cầu mốc có offset.")
    return parsed


def parse_time_range(text: str) -> TimeRange:
    """Đọc ``START/END`` dạng ISO 8601, ví dụ ``2025-03-17T08:00:00-04:00/2025-03-17T08:15:00-04:00``."""
    parts = text.split("/")
    if len(parts) != 2:
        raise ValueError(f"Khoảng thời gian cần dạng START/END, nhận {text!r}")
    return TimeRange(parse_timestamp(parts[0], "start"), parse_timestamp(parts[1], "end"))


def _range_of(raw: Dict[str, Any], prefix: str) -> TimeRange:
    return TimeRange(
        parse_timestamp(raw.get("range_start"), f"{prefix}_start"),
        parse_timestamp(raw.get("range_end"), f"{prefix}_end"),
    )


def to_entry(raw: Dict[str, Any]) -> ManifestEntry:
    time_range = None
    if raw.get("range_start") not in (None, "") or raw.get("range_end") not in (None, ""):
        time_range = _range_of(raw, "range")
    coverage = raw.get("coverage")
    return ManifestEntry(
        dataset_role=str(raw.get("dataset_role", "")),
        status=str(raw.get("status", "")),
        source_id=raw.get("source_id"),
        source_version=raw.get("source_version"),
        parquet_path=raw.get("parquet_path"),
        time_range=time_range,
        coverage=dict(coverage) if isinstance(coverage, dict) else {},
    )


def parse_manifest(text: str) -> Manifest:
    """Manifest v2 của ingestion: ``{"version": 2, "publication_id", "datasets": [...]}``."""
    data = json.loads(text)
    if not isinstance(data, dict) or data.get("version") != MANIFEST_VERSION:
        raise ValueError(f"Cần manifest version {MANIFEST_VERSION}")
    if not isinstance(data.get("datasets"), list):
        raise ValueError("Manifest thiếu danh sách datasets")
    return Manifest(data.get("publication_id"), tuple(to_entry(raw) for raw in data["datasets"]))


def load_manifest(spark: SparkSession, manifest_uri: str) -> Manifest:
    """Đọc một file manifest từ HDFS hoặc ổ cục bộ (bất kỳ URI nào Hadoop đọc được)."""
    files = spark.sparkContext.wholeTextFiles(manifest_uri).collect()
    if len(files) != 1:
        raise ValueError(f"Cần đúng một file manifest tại {manifest_uri}, tìm thấy {len(files)}")
    return parse_manifest(files[0][1])


def select_history_entries(entries: Iterable[ManifestEntry]) -> List[ManifestEntry]:
    """Mục history ready và đã xác nhận độ phủ. Báo lỗi nếu thiếu thông tin hoặc các khoảng chồng nhau."""
    chosen = [e for e in entries if e.dataset_role == HISTORY_ROLE and e.is_ready]
    if not chosen:
        raise ValueError("Manifest không có mục history nào ở trạng thái ready")
    for e in chosen:
        if not e.parquet_path or e.time_range is None:
            raise ValueError(f"Mục history {e.source_id!r} thiếu parquet_path hoặc range_start/range_end")
        if not e.coverage_confirmed:
            raise ValueError(
                f"Mục history {e.time_range.label()} ở trạng thái ready nhưng coverage.status="
                f"{e.coverage.get('status')!r}, cần {CONFIRMED!r}"
            )
    ordered = sorted(chosen, key=lambda e: e.time_range.start_epoch)
    for prev, cur in zip(ordered, ordered[1:]):
        if cur.time_range.start_epoch < prev.time_range.end_epoch:
            raise ValueError(
                f"Hai mục history chồng thời gian: {prev.time_range.label()} và {cur.time_range.label()}"
            )
    return ordered


def covered_window_starts(coverage: Sequence[TimeRange], data_ranges: Sequence[TimeRange]) -> List[int]:
    """Epoch giây của mọi cửa sổ 15 phút đã xác nhận, nằm trọn trong dữ liệu history."""
    starts = set()
    for r in coverage:
        for epoch in (r.start.timestamp(), r.end.timestamp()):
            if epoch % P.WINDOW_SECONDS:
                raise ValueError(f"Khoảng độ phủ {r.label()} không bắt đầu/kết thúc đúng mốc 15 phút")
        starts.update(range(r.start_epoch, r.end_epoch, P.WINDOW_SECONDS))
    outside = [s for s in starts if not any(d.contains_window(s) for d in data_ranges)]
    if outside:
        first = datetime.fromtimestamp(min(outside), tz=timezone.utc).isoformat()
        raise ValueError(
            f"{len(outside)} cửa sổ độ phủ nằm ngoài khoảng dữ liệu history (sớm nhất {first}). "
            "Chỉ xác nhận độ phủ cho khoảng đã tải đủ."
        )
    return sorted(starts)


def ambiguous_window_starts(spark: SparkSession, starts: Sequence[int]) -> List[int]:
    """Các cửa sổ trong ``starts`` (epoch giây) có giờ địa phương bị lặp lại, gồm cả hai lần.

    Giờ địa phương là mơ hồ khi mốc cách đó đúng một giờ tuyệt đối đọc ra cùng giờ địa phương.
    Quy tắc DST lấy từ múi giờ New York của phiên Spark, không ghi cứng ngày. Ngày tiến giờ không
    có cửa sổ nào thỏa điều kiện này.
    """
    P.ensure_business_timezone(spark)
    if not starts:
        return []
    epochs = spark.createDataFrame([(s,) for s in starts], "epoch long")

    def local(shift: int) -> Column:
        return F.date_format(F.timestamp_seconds(F.col("epoch") + shift), "yyyy-MM-dd HH:mm")

    repeated = (local(0) == local(-_DST_SHIFT_SECONDS)) | (local(0) == local(_DST_SHIFT_SECONDS))
    return sorted(r["epoch"] for r in epochs.filter(repeated).collect())


def _merged_ranges(starts: Sequence[int]) -> List[TimeRange]:
    """Gộp các cửa sổ liền nhau thành khoảng UTC."""
    spans: List[List[int]] = []
    for start in sorted(starts):
        if spans and spans[-1][1] == start:
            spans[-1][1] = start + P.WINDOW_SECONDS
        else:
            spans.append([start, start + P.WINDOW_SECONDS])
    return [
        TimeRange(datetime.fromtimestamp(a, tz=timezone.utc), datetime.fromtimestamp(b, tz=timezone.utc))
        for a, b in spans
    ]


def select_zones(manifest: Manifest, zones: Optional[Sequence[int]] = None) -> Tuple[Optional[List[int]], str]:
    """(danh sách vùng, nguồn): tham số, rồi ``zone_lookup`` của manifest, cuối cùng dữ liệu (``None``)."""
    if zones is not None:
        return list(zones), ZONES_FROM_ARGUMENT
    lookups = [e for e in manifest.entries if e.dataset_role == ZONE_LOOKUP_ROLE and e.is_ready]
    if len(lookups) > 1:
        raise ValueError("Manifest có nhiều mục zone_lookup ready, không biết dùng mục nào")
    if lookups:
        if not lookups[0].coverage_confirmed:
            raise ValueError("Mục zone_lookup ở trạng thái ready nhưng coverage chưa confirmed")
        ids = lookups[0].coverage.get("zone_ids")
        if ids:
            return list(ids), ZONES_FROM_LOOKUP
    return None, ZONES_FROM_DATA


def compute_history_baselines(
    spark: SparkSession,
    manifest: Manifest,
    config: BaselineConfig,
    coverage: Optional[Sequence[TimeRange]] = None,
    zones: Optional[Sequence[int]] = None,
) -> BaselineResult:
    """Đọc nguồn history theo manifest v2 rồi gọi :func:`compute_baselines`.

    Mỗi dòng Parquet qua ``prepare_history_requests``; dòng có thời gian ngoài
    ``[range_start, range_end)`` của mục chứa nó bị bỏ trước khi đếm (``rows_out_of_range``).
    Dòng không đọc được thời gian được giữ lại để đếm theo lý do loại.

    ``coverage`` truyền vào thay cho ``coverage.range_start/range_end`` của manifest.

    Mục history có ``coverage.dst_policy`` = :data:`DST_POLICY_REJECT_LOCAL` thì các cửa sổ giờ mơ hồ
    nằm trong khoảng của mục đó bị bỏ khỏi độ phủ, kể cả khi độ phủ đến từ ``coverage``
    (``windows_excluded_dst``, ``dst_excluded_ranges``). ``quality["coverage"]`` là khoảng trước khi bỏ.
    """
    P.ensure_business_timezone(spark)
    history = select_history_entries(manifest.entries)
    data_ranges = [e.time_range for e in history]
    if coverage:
        coverage, coverage_source = list(coverage), "argument"
        starts = covered_window_starts(coverage, data_ranges)
    else:
        coverage, coverage_source = [e.coverage_range() for e in history], "manifest_coverage"
        starts = sorted(
            s for e, r in zip(history, coverage) for s in covered_window_starts([r], [e.time_range])
        )
    rejecting = [e.time_range for e in history if e.coverage.get("dst_policy") == DST_POLICY_REJECT_LOCAL]
    excluded = ambiguous_window_starts(
        spark, [s for s in starts if any(r.contains_window(s) for r in rejecting)]
    )
    dropped = set(excluded)
    starts = [s for s in starts if s not in dropped]
    zone_ids, zone_source = select_zones(manifest, zones)

    frames = []
    for e in history:
        source = spark.read.parquet(e.parquet_path)
        if ROW_ID not in source.columns:
            raise ValueError(f"Parquet {e.parquet_path} thiếu cột {ROW_ID}")
        at = F.col(P.REQUESTED_AT)
        in_range = (at >= F.lit(e.time_range.start)) & (at < F.lit(e.time_range.end))
        frames.append(
            P.prepare_history_requests(source).select(
                F.lit(config.scope_id).alias("scope_id"),
                F.lit(json.dumps([e.source_id, e.source_version])).alias(SOURCE_KEY),
                F.col(ROW_ID),
                at,
                P.PICKUP_ZONE_ID,
                P.REJECT_REASON,
                (at.isNull() | F.coalesce(in_range, F.lit(False))).alias("keep"),
            )
        )
    source_rows = frames[0]
    for frame in frames[1:]:
        source_rows = source_rows.unionByName(frame)
    source_rows = source_rows.cache()
    kept_counts = {r["keep"]: int(r["count"]) for r in source_rows.groupBy("keep").count().collect()}

    windows = spark.createDataFrame([(s,) for s in starts], "epoch long").select(
        F.timestamp_seconds("epoch").alias(P.WINDOW_START)
    )
    result = compute_baselines(
        source_rows.filter("keep").drop("keep"),
        windows,
        config,
        zones=zone_ids,
        zone_source=zone_source,
        row_id_cols=(SOURCE_KEY, ROW_ID),
    )
    source_rows.unpersist()
    result.quality.update(
        {
            "rows_read": sum(kept_counts.values()),
            "rows_out_of_range": kept_counts.get(False, 0),
            "coverage": [r.label() for r in coverage],
            "coverage_source": coverage_source,
            "windows_excluded_dst": len(excluded),
            "dst_excluded_ranges": [r.label() for r in _merged_ranges(excluded)],
            "manifest_publication_id": manifest.publication_id,
            "history_entries": [
                {
                    "source_id": e.source_id,
                    "source_version": e.source_version,
                    "parquet_path": e.parquet_path,
                    "range": e.time_range.label(),
                    "invalid_pickup_rows": e.coverage.get("invalid_pickup_rows"),
                    "dst_policy": e.coverage.get("dst_policy"),
                }
                for e in history
            ],
        }
    )
    return result


# ---------------------------------------------------------------------------
# 3. Stage và xuất file
# ---------------------------------------------------------------------------
def staging_rows(result: BaselineResult) -> List[Dict[str, Any]]:
    """Dòng thuần Python: timestamp là ``datetime`` aware UTC, ``applies_on`` là ``date``.

    Timestamp đi qua số micro giây epoch vì ``collect`` của PySpark trả giờ naive theo múi giờ của
    máy chạy driver.
    """
    columns = [F.unix_micros(F.col(c)).alias(c) if c in _TIMESTAMP_COLUMNS else F.col(c) for c in BASELINE_COLUMNS]
    out = []
    for row in result.rows.orderBy(*_ORDER_COLUMNS).select(*columns).collect():
        item = row.asDict()
        for name in _TIMESTAMP_COLUMNS:
            if item[name] is not None:
                item[name] = _EPOCH + timedelta(microseconds=item[name])
        out.append(item)
    return out


def stage_baselines(result: BaselineResult, repository: BatchStagingRepository) -> int:
    """Stage toàn bộ kết quả B1 của một phiên bản. Không công bố. Trả về số dòng đã stage."""
    rows = staging_rows(result)
    repository.stage_baselines(result.scope_id, result.batch_version, rows)
    return len(rows)


def rows_to_dataframe(spark: SparkSession, rows: Sequence[Dict[str, Any]]) -> DataFrame:
    """Dựng lại DataFrame từ các dòng đã stage để xuất file."""
    return spark.createDataFrame([tuple(r[c] for c in BASELINE_COLUMNS) for r in rows], BASELINE_SCHEMA)


def baseline_for_export(baseline: DataFrame) -> DataFrame:
    """Đổi các mốc thời gian sang chuỗi ISO có offset, phù hợp CSV và ``timestamptz``."""
    for name in _TIMESTAMP_COLUMNS:
        baseline = baseline.withColumn(name, P.format_iso(F.col(name)))
    return baseline


def write_baseline(baseline: DataFrame, output_uri: str, fmt: str = "csv") -> None:
    """Ghi đè kết quả tại ``output_uri``.

    * ``csv``: một file ``part-*.csv`` có header trong thư mục ``output_uri``.
    * ``parquet``: giữ kiểu timestamp gốc.
    """
    if fmt == "csv":
        ordered = baseline.coalesce(1).sortWithinPartitions(*_ORDER_COLUMNS)
        baseline_for_export(ordered).write.mode("overwrite").option("header", True).csv(output_uri)
    elif fmt == "parquet":
        baseline.write.mode("overwrite").parquet(output_uri)
    else:
        raise ValueError(f"Định dạng đầu ra không hỗ trợ: {fmt}")
