# 2.2 · Tổng hợp cuối sau ba batch — phần số đếm 15 phút (batch_window_counts).
# Guide: docs/guide/pipeline/09-batch-summary.md; docs/guide/contracts.md (batch_window_counts)
#
# pipeline/batch/orchestrator.py gọi sau ba batch và truyền kết quả vào publish_batch_run.
"""Spark Batch: năm số đếm theo vùng và cửa sổ 15 phút, tính từ sự kiện của archive snapshot.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.window_summary``

Lưới đầu ra
-----------
Một dòng cho mỗi ``(zone_id, window_start)`` với mọi cửa sổ **đã chốt** trong
``[range_start, W_last.window_end)``. Vùng là danh sách truyền vào hợp với vùng đếm được quan sát trong
dữ liệu (vùng đón của request và pickup, vùng trả của dropoff).

Năm số đếm
----------
* ``request_count``: request theo ``(replay_id, request_id)``, tại ``requested_at`` và vùng đón;
* ``pickup_trip_count``: pickup theo ``(replay_id, trip_id)``, tại ``picked_up_at`` và vùng đón;
* ``shared_trip_count``: pickup có hai ``request_id`` khác nhau, cùng thời điểm và vùng với pickup;
* ``dropoff_request_count``: dropoff theo ``(replay_id, trip_id, request_id)``, tại ``completed_at`` và
  vùng trả;
* ``completed_trip_count``: trip đã có dropoff cho **mọi** ``request_ids`` của pickup, tại
  lượt trả cuối, mỗi vùng cùng thời điểm được tính một lần, toàn hệ thống một lần. Dùng mọi
  pickup và dropoff của snapshot, kể cả pickup trước ``range_start``.

Độ phủ (G15)
------------
Cửa sổ thuộc ``covered_windows``: ``coverage = confirmed``, không có sự kiện thì 0, ``is_final``. Cửa sổ
đã chốt còn lại: ``coverage = pending``, năm số đếm NULL. Số đếm tính độc lập từ sự kiện, không suy từ
Batch 1–3 hay số đếm của stream.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import reduce
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import common as C
from nyc_taxi_pipeline.pipeline.batch.archive_input import ArchiveInput
from nyc_taxi_pipeline.shared import events as E

REQUEST_COUNT = "request_count"
PICKUP_TRIP_COUNT = "pickup_trip_count"
DROPOFF_REQUEST_COUNT = "dropoff_request_count"
COMPLETED_TRIP_COUNT = "completed_trip_count"
SHARED_TRIP_COUNT = "shared_trip_count"
COUNT_COLUMNS = (
    REQUEST_COUNT, PICKUP_TRIP_COUNT, DROPOFF_REQUEST_COUNT, COMPLETED_TRIP_COUNT, SHARED_TRIP_COUNT,
)

COVERAGE_CONFIRMED = "confirmed"
COVERAGE_PENDING = "pending"

# Nhóm của một lượt đếm, theo cửa sổ nó rơi vào.
COUNTED = "counted"
BEFORE_RANGE = "before_range"
NOT_CLOSED = "not_closed"
IN_PENDING_WINDOW = "pending"
PLACEMENTS = (COUNTED, BEFORE_RANGE, NOT_CLOSED, IN_PENDING_WINDOW)

WINDOW_COUNT_SCHEMA = T.StructType(
    [
        T.StructField("scope_id", T.StringType()),
        T.StructField("batch_version", T.StringType()),
        T.StructField("zone_id", T.IntegerType()),
        T.StructField("window_start", T.TimestampType()),
        T.StructField("replay_id", T.StringType()),
        T.StructField("window_end", T.TimestampType()),
        *[T.StructField(name, T.LongType()) for name in COUNT_COLUMNS],
        T.StructField("coverage", T.StringType()),
        T.StructField("is_final", T.BooleanType()),
        T.StructField("cutoff", T.TimestampType()),
    ]
)
WINDOW_COUNT_COLUMNS = tuple(WINDOW_COUNT_SCHEMA.fieldNames())
_TIMESTAMP_COLUMNS = ("window_start", "window_end", "cutoff")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_WINDOW_MICROS = P.WINDOW_SECONDS * 1_000_000


@dataclass(frozen=True)
class WindowCountConfig:
    """Tham số của một lần tổng hợp. ``range_start`` là mốc cửa sổ đầu tiên của đầu ra."""

    scope_id: str
    batch_version: str
    cutoff: datetime
    range_start: datetime
    only_latest: bool = False

    def __post_init__(self) -> None:
        C.validate_run(self.scope_id, self.batch_version, self.cutoff)
        start = self.range_start
        if not isinstance(start, datetime) or start.utcoffset() is None:
            raise ValueError(f"range_start phải là datetime có múi giờ, nhận {start!r}")
        if start.timestamp() % P.WINDOW_SECONDS:
            raise ValueError(f"range_start phải đúng mốc 15 phút, nhận {start.isoformat()}")


@dataclass
class WindowCountResult:
    """``rows`` có các cột :data:`WINDOW_COUNT_COLUMNS`; ``status`` là ``succeeded`` khi có ít nhất một
    cửa sổ ``confirmed``.

    ``rows`` trả về **đã được cache**. Nơi gọi (orchestrator) gọi :meth:`release` sau khi công bố xong.
    """

    rows: DataFrame
    status: str
    quality: Dict[str, Any]
    scope_id: str
    batch_version: str
    global_counts: Optional[Dict[str, int]] = None

    def release(self) -> None:
        """Bỏ cache của ``rows``. Dùng ``rows`` sau đó sẽ phải tính lại từ nguồn."""
        self.rows.unpersist()


@dataclass
class LocalWindowCountResult:
    """Kết quả tính năm số đếm trực tiếp trong Python cho đường Batch V3."""

    staged_rows: List[Dict[str, Any]]
    status: str
    quality: Dict[str, Any]
    scope_id: str
    batch_version: str
    global_counts: Optional[Dict[str, int]] = None

    def release(self) -> None:
        pass


def _parse_utc(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.utcoffset() is None:
            raise ValueError(f"Timestamp phải có múi giờ, nhận {value!r}")
        return value.astimezone(timezone.utc)
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
        if parsed.utcoffset() is None:
            raise ValueError(f"Timestamp phải có múi giờ, nhận {value!r}")
        return parsed.astimezone(timezone.utc)
    raise ValueError(f"Timestamp không hợp lệ: {value!r}")


def _window_start_epoch(instant: datetime) -> int:
    micros = (instant - _EPOCH) // timedelta(microseconds=1)
    return (micros // _WINDOW_MICROS) * P.WINDOW_SECONDS


def _nulls_first(value: Any) -> Tuple[int, Any]:
    if value is None:
        return (0, None)
    if isinstance(value, (list, tuple)):
        return (1, tuple(_nulls_first(item) for item in value))
    return (1, value)


def _int_or_none(value: Any) -> Optional[int]:
    return None if value is None else int(value)


def _dedupe_local(
    items: Sequence[Mapping[str, Any]],
    key_fn,
    content_fn,
) -> List[Tuple[Tuple[Any, ...], Tuple[Any, ...]]]:
    chosen: Dict[Tuple[Any, ...], Tuple[Tuple[Any, ...], Tuple[Any, ...]]] = {}
    for item in items:
        key = key_fn(item)
        content = content_fn(item)
        cmp_key = tuple(_nulls_first(v) for v in content)
        existing = chosen.get(key)
        if existing is None or cmp_key < existing[0]:
            chosen[key] = (cmp_key, content)
    return [(key, val[1]) for key, val in chosen.items()]


def compute_window_counts_local(
    events_by_kind: Mapping[str, Sequence[Mapping[str, Any]]],
    covered_window_epochs: Sequence[int],
    *,
    scope_id: str,
    replay_id: str,
    config: WindowCountConfig,
    zones: Optional[Sequence[int]] = None,
) -> LocalWindowCountResult:
    """Tính ``batch_window_counts`` trực tiếp từ dữ kiện đã lọc của ``OffsetIndex`` (không dùng Spark)."""
    if config.scope_id != scope_id:
        raise ValueError(
            f"Đầu vào thuộc scope {scope_id!r}, khác scope cấu hình {config.scope_id!r}. "
            "Batch không trộn scope."
        )
    if zones is not None:
        zone_ids = sorted(set(zones))
        if not zone_ids:
            raise ValueError("Danh sách vùng rỗng")
        if any(isinstance(z, bool) or not isinstance(z, int) or not 0 < z <= P.MAX_ZONE_ID for z in zone_ids):
            raise ValueError(f"Mã vùng phải là số nguyên dương: {zone_ids[:10]}")
        listed = set(zone_ids)
    else:
        listed = set()

    requests = _dedupe_local(
        events_by_kind.get(E.RIDE_REQUESTED, ()),
        lambda r: (r.get("replay_id"), r.get("request_id")),
        lambda r: (_parse_utc(r.get("requested_at")), _int_or_none(r.get("pickup_zone_id"))),
    )
    pickups = _dedupe_local(
        events_by_kind.get(E.PICKUP_COMPLETED, ()),
        lambda r: (r.get("replay_id"), r.get("trip_id")),
        lambda r: (
            _parse_utc(r.get("picked_up_at")),
            _int_or_none(r.get("pickup_zone_id")),
            tuple(r["request_ids"]) if r.get("request_ids") is not None else None,
            r.get("trip_mode"),
            bool(r.get("dropoff_ordered", False)),
        ),
    )
    dropoffs = _dedupe_local(
        events_by_kind.get(E.DROPOFF_COMPLETED, ()),
        lambda r: (r.get("replay_id"), r.get("trip_id"), r.get("request_id")),
        lambda r: (_parse_utc(r.get("completed_at")), _int_or_none(r.get("dropoff_zone_id"))),
    )

    pickup_by_trip: Dict[Tuple[Any, Any], Tuple[Optional[datetime], Optional[int], Optional[Tuple[Any, ...]], Optional[str], bool, Optional[set[Any]], Optional[Any]]] = {}
    mismatches = 0
    for key, (picked_up_at, pickup_zone_id, request_ids, trip_mode, dropoff_ordered) in pickups:
        if request_ids is None:
            members: Optional[set[Any]] = None
            member_count = -1
            last_member = None
        else:
            distinct_members = set(request_ids)
            members = distinct_members
            member_count = len(distinct_members)
            last_member = request_ids[-1] if (dropoff_ordered and request_ids) else None
        expected_size = 1 if trip_mode == E.TRIP_SOLO else (2 if trip_mode == E.TRIP_SHARED else None)
        if expected_size != member_count:
            mismatches += 1
        pickup_by_trip[key] = (picked_up_at, pickup_zone_id, request_ids, trip_mode, dropoff_ordered, members, last_member)

    without_pickup = 0
    not_in_trip = 0
    valid_drops: List[Tuple[Optional[datetime], Optional[int]]] = []
    valid_drops_by_trip: Dict[Tuple[Any, Any], List[Tuple[Any, Optional[datetime], Optional[int], bool]]] = defaultdict(list)
    for (d_replay, d_trip, d_request), (completed_at, dropoff_zone_id) in dropoffs:
        trip_entry = pickup_by_trip.get((d_replay, d_trip))
        if trip_entry is None or trip_entry[5] is None:
            without_pickup += 1
            continue
        picked_up_at, _, _, _, _, members, last_member = trip_entry
        if d_request not in members:
            not_in_trip += 1
            continue
        if picked_up_at is not None and completed_at is not None and picked_up_at < completed_at + timedelta(hours=24):
            valid_drops.append((completed_at, dropoff_zone_id))
            scheduled_last = bool(last_member is not None and d_request == last_member)
            valid_drops_by_trip[(d_replay, d_trip)].append((d_request, completed_at, dropoff_zone_id, scheduled_last))

    completed: List[Tuple[Optional[datetime], List[int]]] = []
    for trip_key, trip_drops in valid_drops_by_trip.items():
        members = pickup_by_trip[trip_key][5]
        if members is None or len(trip_drops) != len(members):
            continue
        last_drop = max(
            trip_drops,
            key=lambda d: (d[3], _nulls_first(d[1]), _nulls_first(d[0]), _nulls_first(d[2])),
        )
        last_at = last_drop[1]
        final_zones = sorted({int(d[2]) for d in trip_drops if d[1] == last_at and d[2] is not None})
        completed.append((last_at, final_zones))

    last_end = int(config.cutoff.timestamp() // P.WINDOW_SECONDS) * P.WINDOW_SECONDS
    first = int(config.range_start.timestamp())
    if config.only_latest and last_end - P.WINDOW_SECONDS >= first:
        first = last_end - P.WINDOW_SECONDS
    starts = list(range(first, last_end, P.WINDOW_SECONDS))
    starts_set = set(starts)
    covered = {int(e) for e in covered_window_epochs if first <= int(e) < last_end}
    current = last_end - P.WINDOW_SECONDS

    tally: Dict[Tuple[str, str], int] = defaultdict(int)
    current_totals: Dict[str, int] = defaultdict(int)
    zonal_counts: Dict[Tuple[int, int], Dict[str, int]] = defaultdict(lambda: defaultdict(int))

    def record(measure: str, instant: Optional[datetime], fact_zones: Sequence[Optional[int]]) -> None:
        if instant is None:
            placement = IN_PENDING_WINDOW
            ws = None
        else:
            ws = _window_start_epoch(instant)
            if ws < first:
                placement = BEFORE_RANGE
            elif ws >= last_end:
                placement = NOT_CLOSED
            elif ws in covered:
                placement = COUNTED
            else:
                placement = IN_PENDING_WINDOW
        tally[(measure, placement)] += 1
        if placement == COUNTED and ws is not None:
            if ws == current:
                current_totals[measure] += 1
            for zone in fact_zones:
                if zone is not None:
                    zonal_counts[(int(zone), ws)][measure] += 1

    observed: set[int] = set()
    for _, (requested_at, pickup_zone_id) in requests:
        if pickup_zone_id is not None:
            observed.add(int(pickup_zone_id))
        record(REQUEST_COUNT, requested_at, (pickup_zone_id,))
    for _, (picked_up_at, pickup_zone_id, request_ids, _, _) in pickups:
        if pickup_zone_id is not None:
            observed.add(int(pickup_zone_id))
        record(PICKUP_TRIP_COUNT, picked_up_at, (pickup_zone_id,))
        if request_ids is not None and len(set(request_ids)) == 2:
            record(SHARED_TRIP_COUNT, picked_up_at, (pickup_zone_id,))
    for completed_at, dropoff_zone_id in valid_drops:
        record(DROPOFF_REQUEST_COUNT, completed_at, (dropoff_zone_id,))
    for _, (_, dropoff_zone_id) in dropoffs:
        if dropoff_zone_id is not None:
            observed.add(int(dropoff_zone_id))
    for completed_at, final_zones in completed:
        record(COMPLETED_TRIP_COUNT, completed_at, final_zones)

    global_counts = {m: current_totals.get(m, 0) for m in COUNT_COLUMNS} if current in covered else None
    all_zones = sorted(listed | observed)
    if zones is not None:
        base_grid = {(z, ws) for z in listed for ws in starts}
        extra_grid = {(z, ws) for (z, ws) in zonal_counts if ws in starts_set}
        grid = sorted(base_grid | extra_grid)
    else:
        grid = sorted((z, ws) for z in all_zones for ws in starts)

    cutoff_utc = config.cutoff.astimezone(timezone.utc)
    out_rows: List[Dict[str, Any]] = []
    for zone_id, ws in grid:
        is_cov = ws in covered
        bucket = zonal_counts.get((zone_id, ws), {})
        out_rows.append(
            {
                "scope_id": config.scope_id,
                "batch_version": config.batch_version,
                "zone_id": zone_id,
                "window_start": _EPOCH + timedelta(seconds=ws),
                "replay_id": replay_id,
                "window_end": _EPOCH + timedelta(seconds=ws + P.WINDOW_SECONDS),
                **{name: (int(bucket.get(name, 0)) if is_cov else None) for name in COUNT_COLUMNS},
                "coverage": COVERAGE_CONFIRMED if is_cov else COVERAGE_PENDING,
                "is_final": is_cov,
                "cutoff": cutoff_utc,
            }
        )

    quality: Dict[str, Any] = {
        "events": {m: {p: tally.get((m, p), 0) for p in PLACEMENTS} for m in COUNT_COLUMNS},
        "dropoffs_without_pickup": without_pickup,
        "dropoffs_not_in_trip": not_in_trip,
        "trip_mode_mismatches": mismatches,
        "windows_confirmed": len(covered),
        "windows_pending": len(starts) - len(covered),
        "zones": len(all_zones),
        "zones_not_listed": len(observed - listed) if zones is not None else 0,
        "zone_source": C.ZONES_FROM_ARGUMENT if zones is not None else C.ZONES_FROM_DATA,
        "rows": len(out_rows),
    }
    status = C.STATUS_SUCCEEDED if covered else C.STATUS_INSUFFICIENT_DATA
    return LocalWindowCountResult(out_rows, status, quality, config.scope_id, config.batch_version, global_counts)


def _unique(df: DataFrame, key: Sequence[str], content: Sequence[str]) -> DataFrame:
    """Một dòng mỗi khóa nghiệp vụ; bản trùng khác nội dung lấy bộ ``content`` nhỏ nhất."""
    return df.groupBy(*key).agg(F.min(F.struct(*content)).alias("pick")).select(*key, "pick.*")


def _facts(df: DataFrame, measure: str, time_col: str, zone_col: str) -> DataFrame:
    """One row per global fact. Expand its zone set only for per-zone output."""
    return df.select(
        F.lit(measure).alias("measure"),
        (F.col(zone_col) if measure == COMPLETED_TRIP_COUNT else
         F.array(F.col(zone_col).cast("int"))).alias("zones"),
        P.window_struct(F.col(time_col)).start.alias(P.WINDOW_START),
    )


def compute_window_counts(
    inputs: ArchiveInput, config: WindowCountConfig, zones: Optional[Sequence[int]] = None
) -> WindowCountResult:
    """Tính ``batch_window_counts`` từ :class:`ArchiveInput`. Không tự đọc nguồn.

    ``zones`` bỏ trống thì lưới chỉ gồm vùng quan sát được. Vùng quan sát được mà không có trong
    ``zones`` vẫn có dòng và được đếm ở ``quality["zones_not_listed"]``.
    """
    if config.scope_id != inputs.scope_id:
        raise ValueError(
            f"Đầu vào thuộc scope {inputs.scope_id!r}, khác scope cấu hình {config.scope_id!r}. "
            "Batch không trộn scope."
        )
    spark = inputs.requests.sparkSession
    P.ensure_business_timezone(spark)
    if zones is not None:
        C.zone_table(spark, zones)  # Chỉ để kiểm tra danh sách.

    trip_key = E.BUSINESS_KEY[E.PICKUP_COMPLETED]
    requests = _unique(
        inputs.requests, E.BUSINESS_KEY[E.RIDE_REQUESTED], ("requested_at", "pickup_zone_id")
    ).cache()
    pickup_input = inputs.pickups
    if "dropoff_ordered" not in pickup_input.columns:
        pickup_input = pickup_input.withColumn("dropoff_ordered", F.lit(False))
    pickups = _unique(
        pickup_input, trip_key, ("picked_up_at", "pickup_zone_id", "request_ids", "trip_mode", "dropoff_ordered")
    ).cache()
    dropoffs = _unique(
        inputs.dropoffs, E.BUSINESS_KEY[E.DROPOFF_COMPLETED], ("completed_at", "dropoff_zone_id")
    ).cache()
    cached = [requests, pickups, dropoffs]

    # Trip hoàn tất: số request_id của pickup là chuẩn, không dựa vào trip_mode.
    members = pickups.select(
        *trip_key, "picked_up_at", F.array_distinct("request_ids").alias("members"),
        F.when(F.col("dropoff_ordered"), F.element_at("request_ids", -1)).alias("last_member"),
    )
    drops = dropoffs.join(members, list(trip_key), "left")
    has_pickup = F.col("members").isNotNull()
    is_member = F.coalesce(F.expr("array_contains(members, request_id)"), F.lit(False))
    valid_drop = is_member & (F.col("picked_up_at") < F.col("completed_at") + F.expr("INTERVAL 24 HOURS"))
    completed = (
        drops.filter(valid_drop)
        .groupBy(*trip_key)
        .agg(
            F.count(F.lit(1)).alias("returned"),
            F.first(F.size("members")).alias("size"),
            F.collect_list(F.struct("completed_at", "dropoff_zone_id")).alias("legs"),
            F.max(F.struct(
                F.coalesce(F.col("request_id") == F.col("last_member"), F.lit(False)).alias("scheduled_last"),
                "completed_at", "request_id", "dropoff_zone_id",
            )).alias("last"),
        )
        .filter(F.col("returned") == F.col("size"))
        .select("last.completed_at", F.expr("""
            array_distinct(transform(filter(legs, leg -> leg.completed_at = last.completed_at),
                                     leg -> cast(leg.dropoff_zone_id as int)))
        """).alias("final_zones"))
    )
    unmatched = drops.agg(
        C.count_if(~has_pickup).alias("without_pickup"),
        C.count_if(has_pickup & ~is_member).alias("not_in_trip"),
    ).first()
    size = F.size(F.array_distinct("request_ids"))
    expected_size = F.when(F.col("trip_mode") == E.TRIP_SOLO, 1).when(F.col("trip_mode") == E.TRIP_SHARED, 2)
    mismatches = pickups.agg(C.count_if(~expected_size.eqNullSafe(size))).first()[0]

    # Cửa sổ của đầu ra.
    last_end = C.current_day(spark, config.cutoff).last_end
    first = int(config.range_start.timestamp())
    if config.only_latest and last_end - P.WINDOW_SECONDS >= first:
        first = last_end - P.WINDOW_SECONDS
    starts = list(range(first, last_end, P.WINDOW_SECONDS))
    covered = set(C.covered_epochs(C.window_table(inputs.covered_windows), first, last_end))
    windows = spark.range(first, last_end, P.WINDOW_SECONDS, numPartitions=1).select(
        F.col("id").alias("epoch"), F.col("id").isin(sorted(covered)).alias("covered")
    ).select(
        F.timestamp_seconds("epoch").alias(P.WINDOW_START),
        F.timestamp_seconds(F.col("epoch") + P.WINDOW_SECONDS).alias(P.WINDOW_END),
        "covered",
    ).coalesce(1)

    # Gom mọi lượt đếm vào một bảng rồi xếp theo cửa sổ.
    parts = [
        _facts(requests, REQUEST_COUNT, "requested_at", "pickup_zone_id"),
        _facts(pickups, PICKUP_TRIP_COUNT, "picked_up_at", "pickup_zone_id"),
        _facts(pickups.filter(size == 2), SHARED_TRIP_COUNT, "picked_up_at", "pickup_zone_id"),
        _facts(drops.filter(valid_drop), DROPOFF_REQUEST_COUNT, "completed_at", "dropoff_zone_id"),
        _facts(completed, COMPLETED_TRIP_COUNT, "completed_at", "final_zones"),
    ]
    epoch = F.unix_timestamp(F.col(P.WINDOW_START))
    placement: Column = (
        F.when(epoch < first, F.lit(BEFORE_RANGE))
        .when(epoch >= last_end, F.lit(NOT_CLOSED))
        .when(F.col("covered"), F.lit(COUNTED))
        .otherwise(F.lit(IN_PENDING_WINDOW))
    )
    facts = (
        reduce(DataFrame.unionByName, parts)
        .join(windows.select(P.WINDOW_START, "covered"), P.WINDOW_START, "left")
        .withColumn("placement", placement)
        .cache()
    )
    cached.append(facts)
    current = last_end - P.WINDOW_SECONDS
    totals = facts.groupBy("measure", "placement").agg(
        F.count("*").alias("count"), C.count_if(epoch == current).alias("current")
    ).collect()
    tally = {(r["measure"], r["placement"]): r["count"] for r in totals}
    global_counts = None
    if current in covered:
        global_counts = dict.fromkeys(COUNT_COLUMNS, 0)
        global_counts.update({r["measure"]: r["current"] for r in totals if r["placement"] == COUNTED})

    # Lưới vùng: với danh sách vùng truyền vào, bù 0 theo danh sách đó và chỉ thêm dòng cho
    # vùng ngoài danh sách ở đúng cửa sổ có lượt đếm (thống nhất với Stream khi chốt cửa sổ).
    observed_zones = reduce(
        DataFrame.unionByName,
        [
            requests.select(F.col("pickup_zone_id").cast("int").alias(C.ZONE_ID)),
            pickups.select(F.col("pickup_zone_id").cast("int").alias(C.ZONE_ID)),
            dropoffs.select(F.col("dropoff_zone_id").cast("int").alias(C.ZONE_ID)),
        ],
    )
    observed = {r[0] for r in observed_zones.distinct().collect() if r[0] is not None}
    listed = set(zones or ())
    all_zones = sorted(listed | observed)

    zonal = facts.filter(F.col("placement") == COUNTED).select(
        "measure", P.WINDOW_START, F.explode("zones").alias(C.ZONE_ID)
    )
    counts = zonal.groupBy(C.ZONE_ID, P.WINDOW_START).agg(
        *[C.count_if(F.col("measure") == name).alias(name) for name in COUNT_COLUMNS]
    )
    if zones is not None:
        base_grid = windows.crossJoin(C.zone_table(spark, sorted(listed))).select(
            C.ZONE_ID, P.WINDOW_START, P.WINDOW_END, "covered"
        )
        extra_grid = (
            counts.select(C.ZONE_ID, P.WINDOW_START)
            .join(windows, P.WINDOW_START, "inner")
            .select(C.ZONE_ID, P.WINDOW_START, P.WINDOW_END, "covered")
        )
        grid = base_grid.unionByName(extra_grid).distinct()
    else:
        zone_df = (C.zone_table(spark, all_zones) if all_zones
                   else spark.range(0).select(F.col("id").cast("int").alias("zone_id")))
        grid = windows.crossJoin(zone_df).select(C.ZONE_ID, P.WINDOW_START, P.WINDOW_END, "covered")
    values = {
        "scope_id": F.lit(config.scope_id),
        "batch_version": F.lit(config.batch_version),
        "replay_id": F.lit(inputs.replay_id),
        "coverage": F.when(F.col("covered"), F.lit(COVERAGE_CONFIRMED)).otherwise(F.lit(COVERAGE_PENDING)),
        "is_final": F.col("covered"),
        "cutoff": F.lit(config.cutoff).cast("timestamp"),
        # Cửa sổ đủ độ phủ không có sự kiện là 0; cửa sổ pending để NULL.
        **{
            name: F.when(F.col("covered"), F.coalesce(F.col(name), F.lit(0))).cast("long")
            for name in COUNT_COLUMNS
        },
    }
    rows = (
        grid
        .join(counts, [C.ZONE_ID, P.WINDOW_START], "left")
        .select(*[values[c].alias(c) if c in values else F.col(c) for c in WINDOW_COUNT_COLUMNS])
        .cache()
    )
    row_count = rows.count()

    quality: Dict[str, Any] = {
        "events": {m: {p: tally.get((m, p), 0) for p in PLACEMENTS} for m in COUNT_COLUMNS},
        "dropoffs_without_pickup": int(unmatched["without_pickup"]),
        "dropoffs_not_in_trip": int(unmatched["not_in_trip"]),
        "trip_mode_mismatches": int(mismatches),
        "windows_confirmed": len(covered),
        "windows_pending": len(starts) - len(covered),
        "zones": len(all_zones),
        "zones_not_listed": len(observed - listed) if zones is not None else 0,
        "zone_source": C.ZONES_FROM_ARGUMENT if zones is not None else C.ZONES_FROM_DATA,
        "rows": row_count,
    }
    for df in cached:
        df.unpersist()
    status = C.STATUS_SUCCEEDED if covered else C.STATUS_INSUFFICIENT_DATA
    return WindowCountResult(rows, status, quality, config.scope_id, config.batch_version, global_counts)


def staging_rows(result: WindowCountResult | LocalWindowCountResult) -> List[Dict[str, Any]]:
    """Dòng thuần Python cho ``publish_batch_run``, theo quy ước kiểu của :func:`common.python_rows`."""
    if isinstance(result, LocalWindowCountResult):
        return list(result.staged_rows)
    return C.python_rows(result.rows, WINDOW_COUNT_COLUMNS, _TIMESTAMP_COLUMNS, (C.ZONE_ID, P.WINDOW_START))


def _demo() -> None:
    import tempfile
    from dataclasses import replace

    from nyc_taxi_pipeline.pipeline.batch import archive_input as AI
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-window-summary", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        with tempfile.TemporaryDirectory() as root:
            # Ví dụ của contracts: 5 request; A–B ghép, C, D, E đi riêng.
            archive = D.SampleArchive(root)
            archive.events(
                [D.ride(r, D.local(f"08:3{i}"), zone=100) for i, r in enumerate("ABCDE")]
                + [D.pickup("t-ab", ["A", "B"], D.local("08:36"), zone=100)]
                + [D.pickup(f"t-{r}", [r], D.local("08:37"), zone=100) for r in "CDE"]
                + [D.dropoff("t-ab", r, D.local("08:40"), zone=100) for r in "AB"]
                + [D.dropoff(f"t-{r}", r, D.local("08:42"), zone=100) for r in "CDE"]
                # Trip ghép vùng 60 mới trả một người: chưa được tính là hoàn tất.
                + [D.pickup("half", ["h1", "h2"], D.local("08:02"), zone=60),
                   D.dropoff("half", "h1", D.local("08:08"), zone=60)]
            )
            archive.accept_all()
            inputs = AI.read_archive(spark, AI.load_snapshot(spark, archive.snapshot()))
            config = WindowCountConfig(D.SCOPE, "v1", D.at("09:00"), D.at("08:00"))
            result = compute_window_counts(inputs, config, zones=[100])
            busy = [r for r in staging_rows(result) if r[REQUEST_COUNT]]
            counts = tuple(busy[0][name] for name in COUNT_COLUMNS)
            print(f"{COUNT_COLUMNS} = {counts}")
            assert len(busy) == 1 and counts == (5, 4, 5, 4, 1), counts
            [half] = [r for r in staging_rows(result) if r["zone_id"] == 60 and r[PICKUP_TRIP_COUNT]]
            print(f"trip ghép thiếu một dropoff: completed_trip_count = {half[COMPLETED_TRIP_COUNT]}")
            assert half[COMPLETED_TRIP_COUNT] == 0
            result.release()

            # Cùng đầu vào nhưng độ phủ chỉ đến 08:30: hai cửa sổ sau phải là pending, không phải số 0.
            half = inputs.covered_windows.filter(F.col("window_start") < F.lit(D.at("08:30")))
            result = compute_window_counts(replace(inputs, covered_windows=half), config, zones=[100])
            late = [r for r in staging_rows(result) if r["window_start"] >= D.utc("08:30")]
            print(f"độ phủ đến 08:30: {[(r['coverage'], r[REQUEST_COUNT]) for r in late]}")
            assert late and all(r["coverage"] == COVERAGE_PENDING and r[REQUEST_COUNT] is None for r in late)
            result.release()
            inputs.release()
            print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
