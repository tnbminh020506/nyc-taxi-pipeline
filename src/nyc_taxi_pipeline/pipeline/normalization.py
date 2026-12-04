# 2.1 · Chuẩn hóa và router ba loại sự kiện — phần kiểm tra và chuẩn hóa bản ghi.
# Guide: docs/guide/pipeline/01-normalization-routing.md
#
# TODO (DST, chờ Chính và Mạnh chốt): chuỗi thời gian không offset trong batch (Parquet history)
# đang hiểu theo giờ New York. Giờ không tồn tại (2025-03-09 02:30) và giờ mơ hồ (2025-11-02 01:30)
# hiện do Spark quyết định; chưa có chính sách chính thức. Hành vi hiện tại: Spark tự quyết định.
"""Chuẩn hóa và kiểm tra bản ghi theo hợp đồng schema_version = 2. Batch và stream dùng chung.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.normalization``

Hai đầu vào
-----------
1. **Sự kiện Kafka** (:func:`normalize_events`): ba loại ``ride_requested``,
   ``pickup_completed``, ``dropoff_completed``. Thời gian là chuỗi ISO 8601 **bắt buộc có
   offset**; chuỗi không offset bị loại với ``missing_timezone_offset``, không đoán múi giờ.
   Schema đọc số và boolean thành chuỗi; module này chuyển sang kiểu đích và phân biệt giá trị
   **thiếu** (NULL, chuỗi rỗng, NaN) với giá trị **không đọc được**. ``scope_id`` bắt buộc ở cả ba loại.
2. **Parquet history** (:func:`prepare_history_requests`): dòng nguồn của Chính, chuẩn hóa thành
   bảng nhu cầu lịch sử với ``requested_at`` (đổi tên từ ``pickup_at``).

Quy ước thời gian của Parquet
-----------------------------
Chuỗi thời gian **không có offset** (ví dụ ``2025-03-17T08:01:00.000`` của SODA) được hiểu là
giờ New York. Chuỗi **có offset** hoặc ``Z`` được đổi đúng theo offset đó. Cột Parquet kiểu
``timestamp`` giữ nguyên thời điểm. Cột ``timestamp_ntz`` hiểu là giờ New York. Cửa sổ, thứ và
slot: xem :mod:`nyc_taxi_pipeline.shared.windows`.

Quy ước mã vùng
---------------
Mã vùng hợp lệ là số nguyên dương vừa kiểu ``int``. Chuỗi phải chỉ gồm chữ số, ví dụ
``"161"``. Số thực chỉ hợp lệ khi không có phần lẻ, ví dụ ``161.0``. Việc kiểm tra không
phụ thuộc vào Zone Lookup.

Nhu cầu và ghép
---------------
``demand_valid`` chỉ cần ``request_id``, ``requested_at`` và ``pickup_zone_id`` hợp lệ.
``match_eligible`` thêm điều kiện tọa độ, thời lượng nguồn và vùng trả. Tọa độ lỗi **không làm
mất nhu cầu**: request vẫn ``demand_valid = true``, chỉ ``match_eligible = false`` kèm
``match_ineligible_reason``.

Module này nhắc lại các tên của ``shared.windows`` để nơi gọi chỉ cần một import.
"""
from __future__ import annotations

from typing import Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from nyc_taxi_pipeline.shared import events as E
from nyc_taxi_pipeline.shared import windows as W
from nyc_taxi_pipeline.shared.windows import (  # noqa: F401  (nhắc lại cho nơi gọi)
    BUSINESS_DATE,
    BUSINESS_TZ,
    ISO_TIMESTAMP_FORMAT,
    ISO_WEEKDAY,
    MINUTE_BUCKET_SECONDS,
    SLOT_15M,
    SLOTS_PER_DAY,
    SPIKE_INTERVAL_SECONDS,
    WINDOW_DURATION,
    WINDOW_END,
    WINDOW_SECONDS,
    WINDOW_START,
    add_business_date,
    add_calendar_columns,
    add_interval_columns,
    configure_session,
    ensure_business_timezone,
    format_iso,
    interval_struct,
    iso_weekday,
    minute_bucket_struct,
    slot_15m,
    spike_bucket_struct,
    window_struct,
)

MAX_ZONE_ID = 2**31 - 1

# Tên cột chuẩn.
REQUESTED_AT = "requested_at"
PICKUP_ZONE_ID = "pickup_zone_id"
DROPOFF_ZONE_ID = "dropoff_zone_id"
REJECT_REASON = "reject_reason"
DEMAND_VALID = "demand_valid"
MATCH_ELIGIBLE = "match_eligible"
MATCH_INELIGIBLE_REASON = "match_ineligible_reason"

# Tên cột nguồn Parquet được nhận diện tự động, theo thứ tự ưu tiên.
SOURCE_PICKUP_AT = "pickup_at"
REQUESTED_AT_CANDIDATES = (SOURCE_PICKUP_AT, REQUESTED_AT, "tpep_pickup_datetime")
ZONE_ID_CANDIDATES = (PICKUP_ZONE_ID, "pulocationid")
DROPOFF_AT_CANDIDATES = ("dropoff_at", "tpep_dropoff_datetime")
DROPOFF_ZONE_CANDIDATES = (DROPOFF_ZONE_ID, "dolocationid")

# Cột lỗi do ingestion (Chính) đánh dấu. Dòng lỗi vẫn nằm trong Parquet để đối chiếu số lượng.
SOURCE_VALIDATION_COL = "validation_error"

# --- Lý do loại: dùng chung ---
REJECT_SOURCE_VALIDATION = "source_validation_error"
REJECT_UNSUPPORTED_SCHEMA = "unsupported_schema_version"
REJECT_UNKNOWN_EVENT_TYPE = "unknown_event_type"
REJECT_MALFORMED_EVENT = "malformed_event"
REJECT_MISSING_REPLAY_ID = "missing_replay_id"
REJECT_MISSING_SCOPE_ID = "missing_scope_id"
REJECT_MISSING_EVENT_ID = "missing_event_id"
REJECT_MISSING_TZ_OFFSET = "missing_timezone_offset"
REJECT_EVENT_AT_MISMATCH = "event_at_mismatch"
REJECT_MISSING_EVENT_AT = "missing_event_at"
REJECT_UNPARSEABLE_EVENT_AT = "unparseable_event_at"

# --- Lý do loại: theo trường (missing_<trường>, unparseable_<trường>, invalid_<trường>) ---
REJECT_MISSING_REQUESTED_AT = "missing_requested_at"
REJECT_UNPARSEABLE_REQUESTED_AT = "unparseable_requested_at"
REJECT_MISSING_ZONE_ID = "missing_pickup_zone_id"
REJECT_INVALID_ZONE_ID = "invalid_pickup_zone_id"
REJECT_MISSING_REQUEST_ID = "missing_request_id"
REJECT_MISSING_TRIP_ID = "missing_trip_id"
REJECT_INVALID_REQUEST_IDS = "invalid_request_ids"
REJECT_INVALID_TRIP_MODE = "invalid_trip_mode"
REJECT_TRIP_MODE_MISMATCH = "trip_mode_request_ids_mismatch"


def _missing(field: str) -> str:
    return f"missing_{field}"


def _unparseable(field: str) -> str:
    return f"unparseable_{field}"


def _invalid(field: str) -> str:
    return f"invalid_{field}"


# Lý do của từng loại (sau các lý do chung). Thứ tự ở đây là thứ tự ưu tiên khi gắn lý do.
_ENVELOPE_REASONS = (
    REJECT_MALFORMED_EVENT,
    REJECT_UNSUPPORTED_SCHEMA,
    REJECT_UNKNOWN_EVENT_TYPE,
    REJECT_MISSING_REPLAY_ID,
    REJECT_MISSING_SCOPE_ID,
    REJECT_MISSING_EVENT_ID,
)
_TIME_REASONS = (
    REJECT_MISSING_TZ_OFFSET,
    REJECT_MISSING_EVENT_AT,
    REJECT_UNPARSEABLE_EVENT_AT,
)
EVENT_TYPE_REASONS: Dict[str, Tuple[str, ...]] = {
    E.RIDE_REQUESTED: (
        REJECT_MISSING_REQUEST_ID,
        REJECT_MISSING_REQUESTED_AT,
        REJECT_UNPARSEABLE_REQUESTED_AT,
        REJECT_EVENT_AT_MISMATCH,
        REJECT_MISSING_ZONE_ID,
        REJECT_INVALID_ZONE_ID,
    ),
    E.PICKUP_COMPLETED: (
        REJECT_MISSING_TRIP_ID,
        REJECT_INVALID_REQUEST_IDS,
        REJECT_INVALID_TRIP_MODE,
        REJECT_TRIP_MODE_MISMATCH,
        _missing("picked_up_at"),
        _unparseable("picked_up_at"),
        REJECT_EVENT_AT_MISMATCH,
        REJECT_MISSING_ZONE_ID,
        REJECT_INVALID_ZONE_ID,
    ),
    E.DROPOFF_COMPLETED: (
        REJECT_MISSING_TRIP_ID,
        REJECT_MISSING_REQUEST_ID,
        _missing("completed_at"),
        _unparseable("completed_at"),
        REJECT_EVENT_AT_MISMATCH,
        _missing(DROPOFF_ZONE_ID),
        _invalid(DROPOFF_ZONE_ID),
    ),
}
UNKNOWN_TYPE_BUCKET = "unknown"

# Lý do không ghép được (request vẫn được đếm nhu cầu).
MATCH_INELIGIBLE_REASONS = (
    "missing_pickup_coordinates",
    "invalid_pickup_coordinates",
    "missing_dropoff_coordinates",
    "invalid_dropoff_coordinates",
    "missing_source_duration",
    "invalid_source_duration",
    "negative_source_duration",
    _missing(DROPOFF_ZONE_ID),
    _invalid(DROPOFF_ZONE_ID),
)

# Lý do loại của Parquet history.
HISTORY_REJECT_REASONS = (
    REJECT_SOURCE_VALIDATION,
    REJECT_MISSING_REQUESTED_AT,
    REJECT_UNPARSEABLE_REQUESTED_AT,
    REJECT_MISSING_ZONE_ID,
    REJECT_INVALID_ZONE_ID,
)

_INTEGRAL_TYPES = (T.ByteType, T.ShortType, T.IntegerType, T.LongType)
_FRACTIONAL_TYPES = (T.FloatType, T.DoubleType, T.DecimalType)
_TIMESTAMP_NTZ_TYPE = getattr(T, "TimestampNTZType", None)

# Chuỗi thời gian có offset: ``...T08:01:00Z``, ``...08:01:00.123+00:00``, ``...08:01-0400``.
_OFFSET_PATTERN = r"[T ][0-9]{2}:[0-9]{2}(:[0-9]{2}(\.[0-9]+)?)?\s*(Z|z|[+-][0-9]{2}(:?[0-9]{2})?)$"


# ---------------------------------------------------------------------------
# Thành phần dùng chung
# ---------------------------------------------------------------------------
def resolve_column(df: DataFrame, preferred: Optional[str], candidates: Sequence[str], label: str) -> str:
    """Tìm tên cột nguồn: dùng ``preferred`` nếu có, nếu không thì thử ``candidates``."""
    if preferred:
        if preferred not in df.columns:
            raise ValueError(f"Không có cột {label} {preferred!r}. Các cột hiện có: {df.columns}")
        return preferred
    by_lower = {c.lower(): c for c in df.columns}
    for candidate in candidates:
        if candidate.lower() in by_lower:
            return by_lower[candidate.lower()]
    raise ValueError(f"Không tìm thấy cột {label}. Đã thử {list(candidates)}, các cột hiện có: {df.columns}")


def _reason(*pairs: Tuple[Column, str]) -> Column:
    """Chuỗi ``when`` theo thứ tự ưu tiên. Điều kiện NULL coi như sai. Không khớp thì NULL."""
    expr: Optional[Column] = None
    for cond, reason in pairs:
        cond = F.coalesce(cond, F.lit(False))
        expr = F.when(cond, F.lit(reason)) if expr is None else expr.when(cond, F.lit(reason))
    return expr if expr is not None else F.lit(None).cast("string")


def _blank(col: Column) -> Column:
    return col.isNull() | (F.trim(col.cast("string")) == "")


def _history_time_expr(df: DataFrame, name: str, field: str) -> Tuple[Column, Column]:
    """Thời điểm của cột Parquet: (timestamp, lý do loại hoặc NULL). Không offset → giờ New York."""
    src = df[name]
    dtype = df.schema[name].dataType
    if isinstance(dtype, T.TimestampType):
        missing = src.isNull()
        parsed = src
    elif _TIMESTAMP_NTZ_TYPE is not None and isinstance(dtype, _TIMESTAMP_NTZ_TYPE):
        missing = src.isNull()
        parsed = src.cast("timestamp")  # Giờ địa phương không offset → hiểu theo múi giờ phiên.
    elif isinstance(dtype, T.DateType):
        missing = src.isNull()
        parsed = src.cast("timestamp")
    else:
        text = F.trim(src.cast("string"))
        missing = src.isNull() | (text == "")
        parsed = F.to_timestamp(text)  # Không có offset → múi giờ phiên (New York).
    reason = F.when(missing, F.lit(_missing(field))).when(parsed.isNull(), F.lit(_unparseable(field)))
    return parsed, reason


def _zone_id_expr(src: Column, dtype: T.DataType, field: str) -> Tuple[Column, Column]:
    """Trả về (mã vùng kiểu int hoặc NULL, lý do loại hoặc NULL) cho một cột ``field``."""
    if isinstance(dtype, _INTEGRAL_TYPES):
        missing = src.isNull()
        well_formed = F.lit(True)
        as_long = src.cast("long")
    elif isinstance(dtype, _FRACTIONAL_TYPES):
        missing = src.isNull()
        if isinstance(dtype, (T.FloatType, T.DoubleType)):
            missing = missing | F.isnan(src)
        well_formed = src == F.floor(src)
        as_long = src.cast("long")
    else:
        text = F.trim(src.cast("string"))
        missing = src.isNull() | (text == "")
        well_formed = text.rlike(r"^[0-9]{1,10}$")
        as_long = F.when(well_formed, text.cast("long"))
    valid = F.coalesce(well_formed & (as_long > 0) & (as_long <= MAX_ZONE_ID), F.lit(False))
    reason = F.when(missing, F.lit(_missing(field))).when(~valid, F.lit(_invalid(field)))
    return F.when(valid, as_long.cast("int")), reason


def _is_valid_coordinate(lat: Column, lon: Column) -> Column:
    """Tọa độ WGS84: lat −90..90, lon −180..180."""
    return (lat >= -90) & (lat <= 90) & (lon >= -180) & (lon <= 180)


def _number_expr(text_col: Column) -> Tuple[Column, Column]:
    """Chuyển chuỗi lấy từ JSON sang double, trả về (thiếu, giá trị).

    "Thiếu" là NULL, chuỗi rỗng hoặc NaN; khi đó giá trị là NULL. Không thiếu mà giá trị vẫn NULL
    nghĩa là không đọc được.
    """
    text = F.trim(text_col)
    parsed = text.cast("double")
    nan = F.coalesce(F.isnan(parsed), F.lit(False))
    missing = text_col.isNull() | (text == "") | nan
    return missing, F.when(~nan, parsed)


def _boolean_expr(text_col: Column) -> Column:
    """``true``/``false`` (boolean hoặc chuỗi JSON, không phân biệt hoa thường). Giá trị khác → NULL."""
    text = F.lower(F.trim(text_col))
    return F.when(text == "true", F.lit(True)).when(text == "false", F.lit(False))


def _coordinate_reason(lat_text: Column, lon_text: Column, prefix: str) -> List[Tuple[Column, str]]:
    lat_missing, lat = _number_expr(lat_text)
    lon_missing, lon = _number_expr(lon_text)
    return [
        (lat_missing | lon_missing, f"missing_{prefix}_coordinates"),
        (lat.isNull() | lon.isNull() | ~_is_valid_coordinate(lat, lon), f"invalid_{prefix}_coordinates"),
    ]


def _duration_reason(duration_text: Column) -> List[Tuple[Column, str]]:
    missing, value = _number_expr(duration_text)
    return [
        (missing, "missing_source_duration"),
        (value.isNull() | (F.abs(value) == F.lit(float("inf"))), "invalid_source_duration"),
        (value < 0, "negative_source_duration"),
    ]


# ---------------------------------------------------------------------------
# 1. Sự kiện Kafka schema_version = 2
# ---------------------------------------------------------------------------
def _event_time(text_col: Column) -> Tuple[Column, Column, Column]:
    """(trống, có offset, timestamp) của một chuỗi thời gian Kafka. Chuỗi thiếu offset không parse."""
    text = F.trim(text_col)
    blank = text_col.isNull() | (text == "")
    has_offset = F.coalesce(text.rlike(_OFFSET_PATTERN), F.lit(False))
    parsed = F.when(has_offset, F.to_timestamp(text))
    return blank, has_offset, parsed


def normalize_events(events: DataFrame) -> DataFrame:
    """Chuẩn hóa sự kiện đã tách JSON theo ``EVENT_SCHEMA``, gắn lý do loại và cờ nhu cầu/ghép.

    ``events`` có các cột của :data:`shared.events.EVENT_SCHEMA` (mọi giá trị đơn ở dạng chuỗi) và có
    thể kèm cột khác (``raw_value``, metadata Kafka) được giữ nguyên. Kết quả thay các cột:

    * ``event_at``, ``requested_at``, ``picked_up_at``, ``completed_at``: timestamp (NULL nếu lỗi);
    * ``pickup_zone_id``, ``dropoff_zone_id``: int (NULL nếu lỗi);
    * ``schema_version``: int (NULL nếu không viết thuần chữ số, ví dụ ``2.0`` hay ``v2``);
    * ``pickup_lat/lon``, ``dropoff_lat/lon``, ``source_duration_seconds``: double (NULL nếu thiếu hoặc
      không đọc được);
    * ``coordinates_simulated``: boolean (NULL nếu không phải ``true``/``false``; không gây loại dòng);
    * ``event_id``, ``replay_id``, ``scope_id``, ``request_id``, ``trip_id``: đã ``trim``.

    Cột thêm: ``event_time`` (thời gian nghiệp vụ của chính loại đó), ``reject_reason``,
    ``demand_valid``, ``match_eligible``, ``match_ineligible_reason``.

    Thứ tự ưu tiên lý do: lý do chung (``malformed_event``, ``unsupported_schema_version``,
    ``unknown_event_type``, ``missing_replay_id``, ``missing_scope_id``, ``missing_event_id``), rồi thời gian
    (``missing_timezone_offset``, ``missing/unparseable_event_at``), rồi lỗi riêng từng loại.
    """
    ensure_business_timezone(events.sparkSession)
    c = F.col
    et = c("event_type")
    is_ride = et == E.RIDE_REQUESTED
    is_pickup = et == E.PICKUP_COMPLETED
    is_dropoff = et == E.DROPOFF_COMPLETED

    # --- Lý do chung ---
    core_null = c("schema_version").isNull() & c("event_id").isNull() & c("replay_id").isNull() & et.isNull()
    version_text = F.trim(c("schema_version"))
    supported = F.coalesce(version_text == str(E.SCHEMA_VERSION), F.lit(False))
    schema_version = F.when(version_text.rlike(r"^(0|[1-9][0-9]*)$"), version_text.cast("int"))
    envelope = _reason(
        (core_null, REJECT_MALFORMED_EVENT),
        (~supported, REJECT_UNSUPPORTED_SCHEMA),
        (et.isNull() | ~et.isin(*E.EVENT_TYPES), REJECT_UNKNOWN_EVENT_TYPE),
        (_blank(c("replay_id")), REJECT_MISSING_REPLAY_ID),
        (_blank(c("scope_id")), REJECT_MISSING_SCOPE_ID),
        (_blank(c("event_id")), REJECT_MISSING_EVENT_ID),
    )

    # --- Thời gian: event_at và thời điểm nghiệp vụ của từng loại ---
    ev_blank, ev_offset, event_at = _event_time(c("event_at"))
    rq_blank, rq_offset, requested_at = _event_time(c("requested_at"))
    pk_blank, pk_offset, picked_up_at = _event_time(c("picked_up_at"))
    dp_blank, dp_offset, completed_at = _event_time(c("completed_at"))
    biz_blank = F.when(is_ride, rq_blank).when(is_pickup, pk_blank).when(is_dropoff, dp_blank)
    biz_offset = F.when(is_ride, rq_offset).when(is_pickup, pk_offset).when(is_dropoff, dp_offset)
    time_reason = _reason(
        (~ev_blank & ~ev_offset, REJECT_MISSING_TZ_OFFSET),
        (~biz_blank & ~biz_offset, REJECT_MISSING_TZ_OFFSET),
        (ev_blank, REJECT_MISSING_EVENT_AT),
        (event_at.isNull(), REJECT_UNPARSEABLE_EVENT_AT),
    )

    # --- Mã vùng ---
    pickup_zone, pickup_zone_reason = _zone_id_expr(c("pickup_zone_id"), T.StringType(), "pickup_zone_id")
    dropoff_zone, dropoff_zone_reason = _zone_id_expr(c("dropoff_zone_id"), T.StringType(), "dropoff_zone_id")

    # --- Riêng từng loại ---
    def mismatch(biz: Column) -> Tuple[Column, str]:
        return (biz.isNotNull() & (event_at != biz), REJECT_EVENT_AT_MISMATCH)

    ride_reason = _reason(
        (_blank(c("request_id")), REJECT_MISSING_REQUEST_ID),
        (rq_blank, REJECT_MISSING_REQUESTED_AT),
        (requested_at.isNull(), REJECT_UNPARSEABLE_REQUESTED_AT),
        mismatch(requested_at),
        (pickup_zone_reason.isNotNull(), "__pickup_zone"),
    )
    ride_reason = F.when(ride_reason == "__pickup_zone", pickup_zone_reason).otherwise(ride_reason)

    ids = c("request_ids")
    ids_ok = F.coalesce(
        F.size(ids).isin(1, 2)
        & F.forall(ids, lambda x: x.isNotNull() & (F.trim(x) != ""))
        & (F.size(ids) == F.size(F.array_distinct(ids))),
        F.lit(False),
    )
    mode = c("trip_mode")
    pickup_reason = _reason(
        (_blank(c("trip_id")), REJECT_MISSING_TRIP_ID),
        (~ids_ok, REJECT_INVALID_REQUEST_IDS),
        (mode.isNull() | ~mode.isin(*E.TRIP_MODES), REJECT_INVALID_TRIP_MODE),
        (
            ((mode == E.TRIP_SOLO) & (F.size(ids) != 1)) | ((mode == E.TRIP_SHARED) & (F.size(ids) != 2)),
            REJECT_TRIP_MODE_MISMATCH,
        ),
        (pk_blank, _missing("picked_up_at")),
        (picked_up_at.isNull(), _unparseable("picked_up_at")),
        mismatch(picked_up_at),
        (pickup_zone_reason.isNotNull(), "__pickup_zone"),
    )
    pickup_reason = F.when(pickup_reason == "__pickup_zone", pickup_zone_reason).otherwise(pickup_reason)

    dropoff_reason = _reason(
        (_blank(c("trip_id")), REJECT_MISSING_TRIP_ID),
        (_blank(c("request_id")), REJECT_MISSING_REQUEST_ID),
        (dp_blank, _missing("completed_at")),
        (completed_at.isNull(), _unparseable("completed_at")),
        mismatch(completed_at),
        (dropoff_zone_reason.isNotNull(), "__dropoff_zone"),
    )
    dropoff_reason = F.when(dropoff_reason == "__dropoff_zone", dropoff_zone_reason).otherwise(dropoff_reason)

    type_reason = F.when(is_ride, ride_reason).when(is_pickup, pickup_reason).when(is_dropoff, dropoff_reason)
    reject = F.coalesce(envelope, time_reason, type_reason)

    event_time = F.when(is_ride, requested_at).when(is_pickup, picked_up_at).when(is_dropoff, completed_at)

    # --- Nhu cầu và ghép ---
    demand_valid = is_ride & reject.isNull()
    match_reason = _reason(
        *_coordinate_reason(c("pickup_lat"), c("pickup_lon"), "pickup"),
        *_coordinate_reason(c("dropoff_lat"), c("dropoff_lon"), "dropoff"),
        *_duration_reason(c("source_duration_seconds")),
        (dropoff_zone_reason.isNotNull(), "__dropoff_zone"),
    )
    match_reason = F.when(match_reason == "__dropoff_zone", dropoff_zone_reason).otherwise(match_reason)

    numbers = ("pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon", "source_duration_seconds")
    replaced = {
        "event_at", "requested_at", "picked_up_at", "completed_at", "pickup_zone_id", "dropoff_zone_id",
        "event_id", "replay_id", "scope_id", "request_id", "trip_id",
        "schema_version", "coordinates_simulated", *numbers,
        "event_time", REJECT_REASON, DEMAND_VALID, MATCH_ELIGIBLE, MATCH_INELIGIBLE_REASON,
    }
    kept = [events[name] for name in events.columns if name not in replaced]
    return events.select(
        *kept,
        F.trim(c("event_id")).alias("event_id"),
        F.trim(c("replay_id")).alias("replay_id"),
        F.trim(c("scope_id")).alias("scope_id"),
        F.trim(c("request_id")).alias("request_id"),
        F.trim(c("trip_id")).alias("trip_id"),
        event_at.alias("event_at"),
        requested_at.alias("requested_at"),
        picked_up_at.alias("picked_up_at"),
        completed_at.alias("completed_at"),
        pickup_zone.alias("pickup_zone_id"),
        dropoff_zone.alias("dropoff_zone_id"),
        schema_version.alias("schema_version"),
        *[_number_expr(c(name))[1].alias(name) for name in numbers],
        _boolean_expr(c("coordinates_simulated")).alias("coordinates_simulated"),
        event_time.alias("event_time"),
        reject.alias(REJECT_REASON),
        demand_valid.alias(DEMAND_VALID),
        (demand_valid & match_reason.isNull()).alias(MATCH_ELIGIBLE),
        F.when(demand_valid, match_reason).alias(MATCH_INELIGIBLE_REASON),
    )


def event_type_bucket() -> Column:
    """Loại sự kiện đã biết, hoặc ``unknown`` cho mọi giá trị khác."""
    et = F.col("event_type")
    return F.when(et.isin(*E.EVENT_TYPES), et).otherwise(F.lit(UNKNOWN_TYPE_BUCKET))


def event_reject_reasons() -> Tuple[str, ...]:
    """Mọi lý do loại có thể gặp ở sự kiện Kafka, không trùng."""
    seen: List[str] = []
    for r in _ENVELOPE_REASONS + _TIME_REASONS + tuple(r for rs in EVENT_TYPE_REASONS.values() for r in rs):
        if r not in seen:
            seen.append(r)
    return tuple(seen)


def event_quality_columns(other_replay: Column) -> List[Column]:
    """Biểu thức đếm chất lượng của luồng sự kiện, cho ``DataFrame.observe``.

    Đếm theo từng lý do (``rejected_<lý do>``) và theo từng loại sự kiện
    (``rejected_<loại>_<lý do>``, ``valid_<loại>``). Sự kiện của phiên khác (``other_replay``) không
    phải lỗi: chỉ vào ``rows_other_replay``.
    """
    reason = F.col(REJECT_REASON)
    bucket = event_type_bucket()
    target = ~other_replay

    def total(cond: Column) -> Column:
        return F.sum(F.when(cond, 1).otherwise(0)).cast("long")

    cols = [
        F.count(F.lit(1)).alias("rows_received"),
        total(other_replay).alias("rows_other_replay"),
        total(target & reason.isNull()).alias("rows_valid"),
        total(target & F.col(DEMAND_VALID) & ~F.col(MATCH_ELIGIBLE)).alias("rows_match_ineligible"),
    ]
    for r in event_reject_reasons():
        cols.append(total(target & (reason == r)).alias(reject_metric_name(r)))
    for t in E.EVENT_TYPES:
        cols.append(total(target & reason.isNull() & (bucket == t)).alias(f"valid_{t}"))
        for r in _ENVELOPE_REASONS[1:] + _TIME_REASONS + EVENT_TYPE_REASONS[t]:
            cols.append(total(target & (bucket == t) & (reason == r)).alias(reject_metric_name(r, t)))
    for r in _ENVELOPE_REASONS:
        cols.append(total(target & (bucket == UNKNOWN_TYPE_BUCKET) & (reason == r)).alias(
            reject_metric_name(r, UNKNOWN_TYPE_BUCKET)
        ))
    return cols


# ---------------------------------------------------------------------------
# 2. Parquet history → bảng nhu cầu lịch sử
# ---------------------------------------------------------------------------
def prepare_history_requests(
    df: DataFrame,
    pickup_col: Optional[str] = None,
    zone_col: Optional[str] = None,
) -> DataFrame:
    """Chuẩn hóa dòng Parquet history thành bảng nhu cầu lịch sử (contracts.md, mục "Nguồn").

    Kết quả giữ các cột khác của ``df`` (kể cả ``source_record_id``) và có thêm:

    * ``requested_at`` (timestamp, NULL nếu không đọc được): đổi tên từ ``pickup_at``;
    * ``pickup_zone_id`` (int, NULL nếu không hợp lệ);
    * ``dropoff_zone_id`` (int) và ``dropoff_at`` (timestamp) nếu nguồn có cột tương ứng. Hai cột này
      chỉ được chuẩn hóa để giữ lại, **không** gây loại dòng (nhu cầu chỉ cần thời gian và vùng đón);
    * ``reject_reason`` (NULL khi hợp lệ, ngược lại thuộc :data:`HISTORY_REJECT_REASONS`).

    Thứ tự ưu tiên lý do: ``reject_reason`` có sẵn, rồi ``validation_error`` của ingestion nếu có,
    rồi lỗi thời điểm, cuối cùng là lỗi mã vùng. Cột nguồn tên ``pickup_at`` không còn trong kết quả.
    """
    ensure_business_timezone(df.sparkSession)
    time_name = resolve_column(df, pickup_col, REQUESTED_AT_CANDIDATES, "thời điểm yêu cầu/đón")
    zone_name = resolve_column(df, zone_col, ZONE_ID_CANDIDATES, "mã vùng đón")

    requested_at, time_reason = _history_time_expr(df, time_name, "requested_at")
    zone_id, zone_reason = _zone_id_expr(df[zone_name], df.schema[zone_name].dataType, "pickup_zone_id")
    reasons = [time_reason, zone_reason]
    if SOURCE_VALIDATION_COL in df.columns:
        flagged = F.coalesce(F.trim(df[SOURCE_VALIDATION_COL].cast("string")) != "", F.lit(False))
        reasons.insert(0, F.when(flagged, F.lit(REJECT_SOURCE_VALIDATION)))
    if REJECT_REASON in df.columns:
        reasons.insert(0, df[REJECT_REASON])

    extra: List[Column] = []
    replaced = {REQUESTED_AT, PICKUP_ZONE_ID, REJECT_REASON}
    if time_name == SOURCE_PICKUP_AT:
        replaced.add(SOURCE_PICKUP_AT)
    lowered = {n.lower(): n for n in df.columns}
    dropoff_at_name = next((lowered[n] for n in DROPOFF_AT_CANDIDATES if n in lowered), None)
    if dropoff_at_name:
        parsed, _ = _history_time_expr(df, dropoff_at_name, "dropoff_at")
        extra.append(parsed.alias("dropoff_at"))
        replaced.add("dropoff_at")
    dropoff_zone_name = next((lowered[n] for n in DROPOFF_ZONE_CANDIDATES if n in lowered), None)
    if dropoff_zone_name:
        dz, _ = _zone_id_expr(df[dropoff_zone_name], df.schema[dropoff_zone_name].dataType, "dropoff_zone_id")
        extra.append(dz.alias(DROPOFF_ZONE_ID))
        replaced.add(DROPOFF_ZONE_ID)

    kept = [df[c] for c in df.columns if c not in replaced]
    return df.select(
        *kept,
        requested_at.alias(REQUESTED_AT),
        zone_id.alias(PICKUP_ZONE_ID),
        *extra,
        F.coalesce(*reasons).alias(REJECT_REASON),
    )


def is_valid() -> Column:
    return F.col(REJECT_REASON).isNull()


def add_window_columns(df: DataFrame, ts_col: str = REQUESTED_AT) -> DataFrame:
    """Như :func:`shared.windows.add_window_columns`, mặc định theo ``requested_at``."""
    return W.add_window_columns(df, ts_col)


def valid_requests(prepared: DataFrame) -> DataFrame:
    """Các dòng hợp lệ của :func:`prepare_history_requests`, kèm cửa sổ, thứ và khung giờ."""
    return add_window_columns(prepared.filter(is_valid()).drop(REJECT_REASON))


def rejected_requests(prepared: DataFrame) -> DataFrame:
    return prepared.filter(~is_valid())


# ---------------------------------------------------------------------------
# Số liệu chất lượng
# ---------------------------------------------------------------------------
def reject_metric_name(reason: str, event_type: Optional[str] = None) -> str:
    return f"rejected_{event_type}_{reason}" if event_type else f"rejected_{reason}"


def quality_metric_columns(reasons: Sequence[str] = HISTORY_REJECT_REASONS) -> List[Column]:
    """Biểu thức đếm cho dữ liệu history: tổng dòng, dòng hợp lệ và số dòng bị loại theo từng lý do."""
    reason = F.col(REJECT_REASON)
    cols = [
        F.count(F.lit(1)).alias("rows_total"),
        F.sum(F.when(reason.isNull(), 1).otherwise(0)).cast("long").alias("rows_valid"),
    ]
    for r in reasons:
        cols.append(F.sum(F.when(reason == r, 1).otherwise(0)).cast("long").alias(reject_metric_name(r)))
    return cols


def collect_quality(prepared: DataFrame, reasons: Sequence[str] = HISTORY_REJECT_REASONS) -> Dict[str, int]:
    """Đếm chất lượng trên DataFrame batch đã qua :func:`prepare_history_requests`."""
    row = prepared.agg(*quality_metric_columns(reasons)).first()
    return {k: int(v or 0) for k, v in row.asDict().items()}


def _demo() -> None:
    import json

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-normalization", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        events = [
            D.ride("ok", D.local("08:01")),
            D.ride("bad", D.local("08:02"), pickup_zone_id="abc"),
            D.ride("no-coords", D.local("08:03"), pickup_lat="x", pickup_lon=None),
        ]
        parsed = spark.createDataFrame([(json.dumps(e),) for e in events], "value string").select(
            F.from_json("value", E.EVENT_SCHEMA).alias("e")
        ).select("e.*")
        columns = ("request_id", REJECT_REASON, DEMAND_VALID, MATCH_ELIGIBLE, MATCH_INELIGIBLE_REASON)
        rows = {r["request_id"]: r.asDict() for r in normalize_events(parsed).select(*columns).collect()}
        for row in rows.values():
            print(row)
        assert (rows["ok"][REJECT_REASON], rows["ok"][DEMAND_VALID], rows["ok"][MATCH_ELIGIBLE]) == (None, True, True)
        assert rows["bad"][REJECT_REASON] == REJECT_INVALID_ZONE_ID and not rows["bad"][DEMAND_VALID]
        broken = rows["no-coords"]
        assert (broken[DEMAND_VALID], broken[MATCH_ELIGIBLE]) == (True, False) and broken[MATCH_INELIGIBLE_REASON]
        print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
