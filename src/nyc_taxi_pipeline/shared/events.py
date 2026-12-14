# 2.1 · Chuẩn hóa và router ba loại sự kiện — hợp đồng sự kiện Kafka schema_version = 2.
# Guide: docs/guide/pipeline/01-normalization-routing.md; docs/guide/contracts.md
# Mạnh chủ trì; đổi hợp đồng phải trao đổi cả ba người (docs/guide/README.md).
"""Hợp đồng sự kiện Kafka ``schema_version = 2`` (ba loại sự kiện).

Chạy thử: ``python -m nyc_taxi_pipeline.shared.events``

Module chỉ khai báo tên hằng, schema JSON và khóa nghiệp vụ. Việc kiểm tra giá trị nằm ở
``pipeline/normalization.py``. Mọi thời gian trao đổi qua Kafka là chuỗi ISO 8601 **có offset**
(hoặc ``Z``), nên schema khai báo chúng là ``StringType`` để chuẩn hóa còn phát hiện được chuỗi
thiếu offset.

Mã vùng, ``schema_version``, tọa độ, ``source_duration_seconds`` và ``coordinates_simulated`` cũng
khai báo ``StringType``. Nếu khai báo kiểu số/boolean, ``from_json`` âm thầm trả NULL khi producer
gửi chuỗi (``"2"``, ``"40.75"``): mất sự kiện hợp lệ và không phân biệt được "thiếu" với "sai". Đọc
thành chuỗi nhận được cả ``2`` lẫn ``"2"``; ``normalization`` chuyển sang kiểu đích một cách tường minh.

Module này không import ``ingestion``, ``pipeline`` hay ``warehouse``.
"""
from __future__ import annotations

from typing import Dict, Tuple

from pyspark.sql import types as T

SCHEMA_VERSION = 2  # Nhận JSON ``2`` hoặc ``"2"``.

# --- event_type ---
RIDE_REQUESTED = "ride_requested"
PICKUP_COMPLETED = "pickup_completed"
DROPOFF_COMPLETED = "dropoff_completed"
EVENT_TYPES: Tuple[str, ...] = (RIDE_REQUESTED, PICKUP_COMPLETED, DROPOFF_COMPLETED)

# --- source_kind ---
SOURCE_NYC_REPLAY = "nyc_replay"
SOURCE_SIMULATOR = "simulator"
SOURCE_DISPATCH = "dispatch"
SOURCE_LIVE = "live"
SOURCE_KINDS: Tuple[str, ...] = (SOURCE_NYC_REPLAY, SOURCE_SIMULATOR, SOURCE_DISPATCH, SOURCE_LIVE)

# --- trip_mode ---
TRIP_SOLO = "solo"
TRIP_SHARED = "shared"
TRIP_MODES: Tuple[str, ...] = (TRIP_SOLO, TRIP_SHARED)

_S = T.StringType()

COMMON_FIELDS = (
    T.StructField("schema_version", _S),
    T.StructField("event_id", _S),
    T.StructField("replay_id", _S),
    T.StructField("scope_id", _S),
    T.StructField("event_type", _S),
    T.StructField("event_at", _S),
    T.StructField("source_kind", _S),
    T.StructField("source_file", _S),
    T.StructField("source_record_id", _S),
)

RIDE_REQUESTED_FIELDS = (
    T.StructField("request_id", _S),
    T.StructField("requested_at", _S),
    T.StructField("consent_reference", _S),
    T.StructField("pickup_zone_id", _S),
    T.StructField("dropoff_zone_id", _S),
    T.StructField("pickup_lat", _S),
    T.StructField("pickup_lon", _S),
    T.StructField("dropoff_lat", _S),
    T.StructField("dropoff_lon", _S),
    T.StructField("source_duration_seconds", _S),
    T.StructField("coordinates_simulated", _S),
)

PICKUP_COMPLETED_FIELDS = (
    T.StructField("trip_id", _S),
    T.StructField("request_ids", T.ArrayType(_S)),
    T.StructField("dropoff_ordered", T.BooleanType()),
    T.StructField("picked_up_at", _S),
    # pickup_zone_id, pickup_lat, pickup_lon: đã khai báo ở nhóm ride_requested (cùng tên, cùng kiểu).
    T.StructField("trip_mode", _S),
    T.StructField("outbox_id", _S),
)

DROPOFF_COMPLETED_FIELDS = (
    # trip_id: đã khai báo ở nhóm pickup_completed.
    T.StructField("request_id", _S),  # Khai báo ở nhóm ride_requested, nhắc lại để dễ đọc.
    T.StructField("completed_at", _S),
    # dropoff_zone_id, dropoff_lat, dropoff_lon: đã khai báo ở nhóm ride_requested.
    T.StructField("scheduled_event_id", _S),
)


def _merge(*groups) -> T.StructType:
    """Gộp các nhóm trường, bỏ trường trùng tên (giữ lần khai báo đầu, kiểu phải giống nhau)."""
    seen: Dict[str, T.StructField] = {}
    for group in groups:
        for field in group:
            if field.name in seen:
                if seen[field.name].dataType != field.dataType:
                    raise ValueError(f"Trường {field.name} khai báo hai kiểu khác nhau")
                continue
            seen[field.name] = field
    return T.StructType(list(seen.values()))


# Schema JSON của value Kafka: trường chung và trường của cả ba loại. Loại nào không dùng
# trường nào thì trường đó là NULL.
EVENT_SCHEMA = _merge(COMMON_FIELDS, RIDE_REQUESTED_FIELDS, PICKUP_COMPLETED_FIELDS, DROPOFF_COMPLETED_FIELDS)

# Tên cột event time (thời gian nghiệp vụ) của từng loại. ``event_at`` phải bằng giá trị này.
EVENT_TIME_COLUMN: Dict[str, str] = {
    RIDE_REQUESTED: "requested_at",
    PICKUP_COMPLETED: "picked_up_at",
    DROPOFF_COMPLETED: "completed_at",
}

# Khóa nghiệp vụ duy nhất để đếm (contracts.md). Mọi khóa đều có replay_id.
BUSINESS_KEY: Dict[str, Tuple[str, ...]] = {
    RIDE_REQUESTED: ("replay_id", "request_id"),
    PICKUP_COMPLETED: ("replay_id", "trip_id"),
    DROPOFF_COMPLETED: ("replay_id", "trip_id", "request_id"),
}

# Khóa khử trùng tầng sự kiện, dùng cho mọi loại.
EVENT_KEY: Tuple[str, ...] = ("replay_id", "event_id")


def _demo() -> None:
    sample = {"replay_id": "demo-01", "event_id": "e-1", "request_id": "r-1", "trip_id": "t-1"}
    keys = {kind: tuple(sample[name] for name in BUSINESS_KEY[kind]) for kind in EVENT_TYPES}
    for kind, key in keys.items():
        print(f"{kind}: khóa nghiệp vụ {BUSINESS_KEY[kind]} = {key}, event time = {EVENT_TIME_COLUMN[kind]}")
    assert keys == {
        RIDE_REQUESTED: ("demo-01", "r-1"), PICKUP_COMPLETED: ("demo-01", "t-1"),
        DROPOFF_COMPLETED: ("demo-01", "t-1", "r-1"),
    }
    assert EVENT_KEY == ("replay_id", "event_id")
    print("OK")


if __name__ == "__main__":
    _demo()
