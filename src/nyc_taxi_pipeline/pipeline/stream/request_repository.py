# 2.3 · Stream 1: giao diện kho của writer request và bản giả trong bộ nhớ.
# Guide: docs/guide/pipeline/04-demand-alerts.md; docs/guide/contracts.md (stream_window_counts)
#
# TODO: repository thật thuộc warehouse/ (Bảo). Chữ ký còn chờ chốt B4, B5, B9
# (docs/guide/pipeline/decisions.md).
"""Phần kho mà Stream 1 cần: đọc trạng thái cửa sổ, đọc baseline, ghi tổng request.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.stream.request_repository``

Dữ liệu truyền qua repository
-----------------------------
* Khóa cửa sổ là ``(zone_id, window_start)``; ``window_start``/``window_end`` là ``datetime`` có
  múi giờ. Stream 1 truyền offset New York (``-05:00``/``-04:00``).
* Snapshot baseline là các cột phẳng :data:`SNAPSHOT_COLUMNS` của cả hai loại; thiếu thì NULL.

Writer request chỉ sở hữu :data:`REQUEST_WRITER_COLUMNS` và, khi có bước chốt cửa sổ,
``request_is_final``. Cột vòng đời của Stream 2 không do writer này ghi. ``is_final`` của dòng do **kho**
tính: đúng khi cả ``request_is_final`` và ``lifecycle_is_final`` đều đúng.

Bản công bố của batch
---------------------
Kho giả nhận bản công bố qua :meth:`InMemoryStreamRepository.load_published` (kho thật đọc thẳng bảng đã
công bố). "Mới nhất" theo cutoff trong từng scope, decisions.md G27.
"""
from __future__ import annotations

import re
import threading
from datetime import date, datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Protocol, Sequence, Tuple

from pyspark.sql import SparkSession

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB

Row = Dict[str, Any]
WindowKey = Tuple[int, datetime]  # (zone_id, window_start)

SNAPSHOT_FIELDS = ("baseline_value", "reference_windows", "batch_version")
TREND_PAIR_FIELDS = ("previous_window_start", "previous_count", "current_window_start", "current_count", "gradient")


def snapshot_column(baseline_type: str, field: str) -> str:
    """Tên cột snapshot, ví dụ ``all_days_baseline_value``."""
    return f"{baseline_type}_{field}"


SNAPSHOT_COLUMNS = tuple(snapshot_column(t, f) for t in HB.BASELINE_TYPES for f in SNAPSHOT_FIELDS)
# coverage: NULL khi không chốt cửa sổ. Khi có chốt, kho đặt provisional, hoặc confirmed lúc cả hai writer
# đã chốt (xem _set_row_final).
REQUEST_WRITER_COLUMNS = ("window_end", "request_count", "coverage") + SNAPSHOT_COLUMNS
REQUEST_FINAL = "request_is_final"  # chỉ có khi writer request chốt cửa sổ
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
        """Chuỗi gradient của vùng trong **bản công bố mới nhất** của scope có ``series_end <= as_of``.

        Gồm ``K``, ``batch_version``, ``series_end`` và ``pairs`` (``previous_window_start``,
        ``previous_count``, ``current_window_start``, ``current_count``, ``gradient``); vùng thiếu dữ liệu
        thì thay ``pairs`` bằng ``status`` và ``reason``. Không có bản nào, hoặc bản đó không có vùng, thì
        ``None``.
        """
        ...

    def read_request_progress(self, replay_id: str) -> Row:
        """Chỉ dùng khi chốt cửa sổ: ``earliest_window_start``, ``latest_window_end``, ``closed_through``
        (``None`` nếu chưa có) và ``scope_ids`` của phiên."""
        ...

    def commit_request_progress(
        self, replay_id: str, earliest_window_start: datetime, latest_window_end: datetime,
        closed_through: Optional[datetime], scope_ids: Sequence[str],
    ) -> None:
        """Ghi sau cùng mỗi lô; các mốc không lùi."""
        ...

    def read_request_windows_between(self, scope_id: str, after: Optional[datetime], until: datetime) -> Dict[WindowKey, Row]:
        """Các ô writer request đã ghi có ``window_end`` trong ``(after, until]``."""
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
        self._lock = threading.RLock()  # bản công bố và API đọc từ luồng khác
        self._baselines: Dict[Tuple, Row] = {}
        self._windows: Dict[Tuple[str, int, datetime], Row] = {}
        self._request_progress: Dict[str, Row] = {}
        self._published: Dict[Tuple[str, str], Any] = {}  # (scope, version) → PublishedRun
        self._alerts: Dict[Tuple[str, str], Row] = {}  # (replay_id, id của thông điệp) → cảnh báo đã ack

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

    def load_published(self, run: Any) -> None:
        """Nạp một phiên bản đã công bố (``batch.published.PublishedRun``).

        Ô baseline trùng khóa được thay theo cutoff, dùng seq khi cùng cutoff. Snapshot đã
        lưu trong các cửa sổ không đổi.
        """
        with self._lock:
            rank = (run.batch_run["cutoff"], run.seq)
            for row in run.baselines:
                key = (
                    row["scope_id"], row["baseline_type"], row["zone_id"], row["slot_15m"],
                    row["weekday_key"], row["applies_on"],
                )
                current = self._baselines.get(key)
                if current is None or current.get("rank", ()) <= rank:
                    self._baselines[key] = {**{f: row[f] for f in SNAPSHOT_FIELDS}, "rank": rank}
            self._published[(run.scope_id, run.batch_version)] = run

    def _runs(self, scope_id: Optional[str] = None) -> List[Any]:
        """Bản công bố, mới nhất trước."""
        with self._lock:
            runs = [r for r in self._published.values() if scope_id is None or r.scope_id == scope_id]
        return sorted(runs, key=lambda r: (r.batch_run["cutoff"], r.seq), reverse=True)

    def published_batch_runs(self, scope_id: str) -> List[Row]:
        """Dòng ``batch_runs`` đã công bố của scope, theo thứ tự công bố."""
        return [dict(r.batch_run) for r in sorted(self._runs(scope_id), key=lambda r: r.seq)]

    def published_scopes(self) -> List[str]:
        return sorted({r.scope_id for r in self._runs()})

    def latest_daily_pickups(self, scope_id: str, business_date: date) -> Optional[Tuple[Row, List[Row]]]:
        """(``batch_runs``, dòng ``daily_pickup_averages``) của bản công bố mới nhất có ngày đó."""
        for run in self._runs(scope_id):
            rows = [dict(r) for r in run.daily if r["business_date"] == business_date]
            if rows:
                return dict(run.batch_run), sorted(rows, key=lambda r: r["zone_id"])
        return None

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

    # --- cảnh báo đã phát ---
    def record_alerts(self, alerts: Sequence[Row]) -> None:
        """Giữ cảnh báo đã được ack, theo ``message_id`` (baseline) hoặc ``alert_id`` (spike). Phát lại cùng
        ID thì giữ bản đầu."""
        with self._lock:
            for alert in alerts:
                key = (alert["replay_id"], alert.get("message_id") or alert["alert_id"])
                self._alerts.setdefault(key, dict(alert))

    def read_alerts(self, replay_id: str, since: datetime) -> List[Row]:
        """Cảnh báo của phiên có ``evaluated_at >= since``, theo thời điểm phát."""
        with self._lock:
            found = []
            for (replay, key), alert in self._alerts.items():
                at = datetime.fromisoformat(alert["evaluated_at"])
                if replay == replay_id and at >= since:
                    found.append((at, key, dict(alert)))
        return [alert for _, _, alert in sorted(found, key=lambda item: item[:2])]

    def replay_scopes(self, replay_id: str) -> List[str]:
        """Scope mà các writer stream đã thấy trong phiên."""
        with self._lock:
            return list(self._request_progress.get(replay_id, {}).get("scope_ids", []))

    # --- trend ---
    def read_latest_trend(self, scope_id: str, zone_id: int, as_of: datetime) -> Optional[Row]:
        for run in self._runs(scope_id):
            if not run.series or run.series[0]["series_end"] > as_of:
                continue
            status = next((s for s in run.series if s["zone_id"] == zone_id), None)
            if status is None:
                return None
            trend = {"K": status["K"], "batch_version": run.batch_version, "series_end": status["series_end"]}
            if status["status"] != "ok":
                return {**trend, "status": status["status"], "reason": status["reason"]}
            pairs = sorted((g for g in run.gradients if g["zone_id"] == zone_id), key=lambda g: g["pair_index"])
            trend["pairs"] = [{name: g[name] for name in TREND_PAIR_FIELDS} for g in pairs]
            return trend
        return None

    # --- tiến độ chốt cửa sổ của writer request ---
    def read_request_progress(self, replay_id: str) -> Row:
        with self._lock:
            state = self._request_progress.get(replay_id) or {
                "earliest_window_start": None, "latest_window_end": None, "closed_through": None, "scope_ids": [],
            }
            return {**state, "scope_ids": list(state["scope_ids"])}

    def commit_request_progress(
        self, replay_id: str, earliest_window_start: datetime, latest_window_end: datetime,
        closed_through: Optional[datetime], scope_ids: Sequence[str],
    ) -> None:
        with self._lock:
            state = self.read_request_progress(replay_id)

            def pick(choose, old, new):
                return new if old is None else old if new is None else choose(old, new)

            self._request_progress[replay_id] = {
                "earliest_window_start": pick(min, state["earliest_window_start"], earliest_window_start),
                "latest_window_end": pick(max, state["latest_window_end"], latest_window_end),
                "closed_through": pick(max, state["closed_through"], closed_through),
                "scope_ids": sorted(set(state["scope_ids"]) | set(scope_ids)),
            }

    def read_request_windows_between(
        self, scope_id: str, after: Optional[datetime], until: datetime
    ) -> Dict[WindowKey, Row]:
        with self._lock:
            return {
                (zone, start): dict(row)
                for (scope, zone, start), row in list(self._windows.items())
                if scope == scope_id and row.get(REQUEST_VERSION) is not None
                and (after is None or row["window_end"] > after) and row["window_end"] <= until
            }

    @staticmethod
    def _set_row_final(row: Row) -> None:
        """Dòng chỉ final khi cả hai writer đã chốt. Nếu writer request có chốt cửa sổ, ``coverage`` chung
        là ``confirmed`` đúng khi dòng final, ngược lại ``provisional``."""
        if REQUEST_FINAL not in row and "lifecycle_is_final" not in row:
            return
        row["is_final"] = bool(row.get(REQUEST_FINAL)) and bool(row.get("lifecycle_is_final"))
        if REQUEST_FINAL in row:
            row["coverage"] = "confirmed" if row["is_final"] else "provisional"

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
            if set(row) - {REQUEST_FINAL} != allowed:
                raise ValueError(f"Writer request chỉ ghi đúng các cột {sorted(allowed)}, nhận {sorted(row)}")
        with self._lock:
            for row in rows:
                key = (scope_id, row["zone_id"], row["window_start"])
                stored = self._windows.get(key, {})
                if stored.get(REQUEST_VERSION) is not None and update_version < stored[REQUEST_VERSION]:
                    continue
                merged = {**stored, **row, "scope_id": scope_id, REQUEST_VERSION: update_version}
                self._set_row_final(merged)
                self._windows[key] = merged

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


def _demo() -> None:
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV

    repository = TV.InMemoryTrafficRepository()
    start, key = D.at("08:00"), [(161, D.at("08:00"))]
    request = {**dict.fromkeys(REQUEST_WRITER_COLUMNS), "zone_id": 161, "window_start": start,
               "window_end": D.at("08:15"), "request_count": 3, "request_is_final": True}
    repository.upsert_stream_request_total(D.SCOPE, [request], update_version=1)
    row = repository.read_request_windows(D.SCOPE, key)[161, start]
    print(f"writer request đã chốt: is_final={row['is_final']}, cột lifecycle: {'pickup_trip_count' in row}")
    assert row["is_final"] is False and "pickup_trip_count" not in row

    lifecycle = {**dict.fromkeys(TV.WINDOW_ROW_COLUMNS), "zone_id": 161, "window_start": start,
                 "window_end": D.at("08:15"), "pickup_trip_count": 2, "lifecycle_is_final": True}
    repository.upsert_stream_lifecycle_totals(D.SCOPE, [lifecycle], update_version=1)
    row = repository.read_request_windows(D.SCOPE, key)[161, start]
    print(f"cả hai writer chốt: is_final={row['is_final']}, request_count={row['request_count']}, "
          f"pickup_trip_count={row['pickup_trip_count']}")
    assert row["is_final"] is True and (row["request_count"], row["pickup_trip_count"]) == (3, 2)
    print("OK")


if __name__ == "__main__":
    _demo()
