# 2.3 · Stream 1: giao diện kho của writer request và bản giả trong bộ nhớ.
# Guide: docs/guide/pipeline/04-demand-alerts.md; docs/guide/contracts.md (stream_window_counts)
#
# TODO: repository thật thuộc warehouse/ (Bảo). Chữ ký còn chờ chốt B4, B5, B9
# (docs/guide/pipeline/decisions.md).
"""Phần kho mà Stream 1 cần: đọc trạng thái cửa sổ, đọc baseline, ghi tổng request.

Dữ liệu truyền qua repository
-----------------------------
* Khóa cửa sổ là ``(zone_id, window_start)``; ``window_start``/``window_end`` là ``datetime`` có
  múi giờ. Stream 1 truyền offset New York (``-05:00``/``-04:00``).
* Snapshot baseline là các cột phẳng :data:`SNAPSHOT_COLUMNS` của cả hai loại; thiếu thì NULL.

Writer request chỉ sở hữu :data:`REQUEST_WRITER_COLUMNS`. Cột vòng đời của Stream 2 và ``is_final``
không do writer này ghi.
"""
from __future__ import annotations

import re
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Protocol, Sequence, Tuple

from pyspark.sql import SparkSession

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB

Row = Dict[str, Any]
WindowKey = Tuple[int, datetime]  # (zone_id, window_start)

SNAPSHOT_FIELDS = ("baseline_value", "reference_windows", "batch_version")


def snapshot_column(baseline_type: str, field: str) -> str:
    """Tên cột snapshot, ví dụ ``all_days_baseline_value``."""
    return f"{baseline_type}_{field}"


SNAPSHOT_COLUMNS = tuple(snapshot_column(t, f) for t in HB.BASELINE_TYPES for f in SNAPSHOT_FIELDS)
# coverage: writer request ghi NULL cho tới khi có bước chốt cửa sổ (cần cả hai writer).
REQUEST_WRITER_COLUMNS = ("window_end", "request_count", "coverage") + SNAPSHOT_COLUMNS
REQUEST_VERSION = "request_update_version"

_NEW_YORK_OFFSETS = (timedelta(hours=-5), timedelta(hours=-4))


def empty_snapshot() -> Row:
    return {c: None for c in SNAPSHOT_COLUMNS}


class StreamRequestRepository(Protocol):
    """Chữ ký còn chờ chốt B4, B5, B9; repository thật thuộc ``warehouse/`` của Bảo."""

    def read_request_windows(self, scope_id: str, keys: Sequence[WindowKey]) -> Dict[WindowKey, Row]:
        """Các ô **writer request đã ghi**: ``request_count``, snapshot, ``request_update_version``.

        Ô chưa có, kể cả dòng mới chỉ do writer vòng đời tạo, thì không có trong kết quả.
        """
        ...

    def read_baseline_pair(self, scope_id: str, keys: Sequence[WindowKey]) -> Dict[WindowKey, Row]:
        """Cặp baseline đã công bố cho từng cửa sổ, dạng :data:`SNAPSHOT_COLUMNS`.

        Chọn ``applies_on`` = ngày New York của ``window_start``, ``slot_15m`` của cửa sổ,
        ``weekday_key = 0`` cho ``all_days`` và thứ ISO cho ``same_weekday``. Khóa không có baseline
        nào được phép vắng mặt trong kết quả.
        """
        ...

    def read_latest_trend(self, scope_id: str, zone_id: int, as_of: datetime) -> Optional[Row]:
        """Chuỗi gradient đã công bố mới nhất có ``series_end <= as_of``, hoặc ``None``."""
        ...

    def upsert_stream_request_total(self, scope_id: str, rows: Sequence[Row], update_version: int) -> None:
        """Ghi tổng **tuyệt đối** theo ``(scope_id, zone_id, window_start)``.

        Mỗi dòng gồm ``zone_id``, ``window_start`` và :data:`REQUEST_WRITER_COLUMNS`. Bỏ qua dòng có
        ``update_version`` nhỏ hơn bản đã lưu; cùng version thì ghi đè (retry giữ version và tổng).
        Cả lời gọi phải nằm trong một giao dịch.
        """
        ...


def _version_key(version: str) -> List[Tuple[int, int, str]]:
    """So sánh ``batch_version`` theo thứ tự tự nhiên: ``v10`` lớn hơn ``v9``."""
    return [(1, int(p), "") if p.isdigit() else (0, 0, p) for p in re.split(r"([0-9]+)", version)]


class InMemoryStreamRepository:
    """Repository trong bộ nhớ để test và chạy thử. Mất dữ liệu khi tiến trình dừng."""

    def __init__(self) -> None:
        self._baselines: Dict[Tuple, Row] = {}
        self._windows: Dict[Tuple[str, int, datetime], Row] = {}

    # --- baseline ---
    def load_baselines(self, rows: Iterable[Row]) -> None:
        """Nạp dòng theo cột của Batch 1. Nhiều ``batch_version`` cho cùng ô thì giữ bản lớn nhất."""
        for row in rows:
            key = (
                row["scope_id"], row["baseline_type"], row["zone_id"], row["slot_15m"],
                row["weekday_key"], row["applies_on"],
            )
            current = self._baselines.get(key)
            if current is None or _version_key(row["batch_version"]) >= _version_key(current["batch_version"]):
                self._baselines[key] = {f: row[f] for f in SNAPSHOT_FIELDS}

    def read_baseline_pair(self, scope_id: str, keys: Sequence[WindowKey]) -> Dict[WindowKey, Row]:
        found: Dict[WindowKey, Row] = {}
        for zone_id, start in keys:
            # Không có thư viện múi giờ (Python 3.8): đọc thẳng ngày/giờ theo offset New York đã truyền.
            if start.utcoffset() not in _NEW_YORK_OFFSETS:
                raise ValueError(f"window_start phải mang offset New York, nhận {start.isoformat()}")
            slot = start.hour * 4 + start.minute // 15
            pair = empty_snapshot()
            matched = False
            for baseline_type in HB.BASELINE_TYPES:
                weekday = HB.ALL_DAYS_WEEKDAY_KEY if baseline_type == HB.ALL_DAYS else start.isoweekday()
                row = self._baselines.get((scope_id, baseline_type, zone_id, slot, weekday, start.date()))
                if row is not None:
                    matched = True
                    pair.update({snapshot_column(baseline_type, f): row[f] for f in SNAPSHOT_FIELDS})
            if matched:
                found[(zone_id, start)] = pair
        return found

    def baseline_scopes(self) -> List[str]:
        return sorted({key[0] for key in self._baselines})

    # --- trend: Batch 2 chưa có ---
    def read_latest_trend(self, scope_id: str, zone_id: int, as_of: datetime) -> Optional[Row]:
        return None

    # --- cửa sổ ---
    def read_request_windows(self, scope_id: str, keys: Sequence[WindowKey]) -> Dict[WindowKey, Row]:
        found = {}
        for zone_id, start in keys:
            row = self._windows.get((scope_id, zone_id, start))
            if row is not None and row.get(REQUEST_VERSION) is not None:
                found[(zone_id, start)] = dict(row)
        return found

    def upsert_stream_request_total(self, scope_id: str, rows: Sequence[Row], update_version: int) -> None:
        allowed = {"zone_id", "window_start", *REQUEST_WRITER_COLUMNS}
        for row in rows:
            if set(row) != allowed:
                raise ValueError(f"Writer request chỉ ghi đúng các cột {sorted(allowed)}, nhận {sorted(row)}")
        for row in rows:
            key = (scope_id, row["zone_id"], row["window_start"])
            stored = self._windows.get(key, {})
            if stored.get(REQUEST_VERSION) is not None and update_version < stored[REQUEST_VERSION]:
                continue
            self._windows[key] = {
                **stored, **row, "scope_id": scope_id, REQUEST_VERSION: update_version,
            }

    def written_windows(self, scope_id: Optional[str] = None) -> List[Row]:
        """Bản sao các ô đã ghi, theo thứ tự scope, cửa sổ, vùng."""
        keys = sorted(
            (k for k in self._windows if scope_id is None or k[0] == scope_id), key=lambda k: (k[0], k[2], k[1])
        )
        return [dict(self._windows[k]) for k in keys]


def load_baseline_rows(spark: SparkSession, path: str) -> List[Row]:
    """Đọc thư mục CSV hoặc Parquet do ``run_batch.py`` ghi (cột :data:`HB.BASELINE_COLUMNS`)."""
    names = [r.path for r in spark.read.format("binaryFile").load(path).select("path").collect()]
    if names and all(n.endswith(".parquet") for n in names):
        frame = spark.read.parquet(path)
    elif names and all(n.endswith(".csv") for n in names):
        frame = (
            spark.read.schema(HB.BASELINE_SCHEMA)
            .option("header", True)
            .option("enforceSchema", False)  # Kiểm tra tên cột trong header.
            .option("mode", "FAILFAST")
            .csv(path)
        )
    else:
        raise ValueError(f"{path} phải chứa toàn file .csv hoặc toàn file .parquet, tìm thấy {names[:3]}")
    columns = ("scope_id", "baseline_type", "zone_id", "slot_15m", "weekday_key", "applies_on") + SNAPSHOT_FIELDS
    missing = [c for c in columns if c not in frame.columns]
    if missing:
        raise ValueError(f"Baseline tại {path} thiếu cột {missing}")
    return [r.asDict() for r in frame.select(*columns).collect()]
