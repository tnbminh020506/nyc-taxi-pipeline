# Batch · giao diện staging và công bố giữa phần tính (Mạnh) và kho (Bảo).
# Guide: docs/guide/contracts.md, mục "Grain và bảng phân tích"; docs/guide/warehouse/03-batch-publication.md
#
# TODO: repository thật thuộc warehouse/ (Bảo). Chữ ký còn chờ chốt (docs/guide/pipeline/decisions.md,
# điểm B2, B3, G18; bảng trạng thái chuỗi gradient: G2; cột độ phủ của daily_pickup_averages: B8).
"""Staging kết quả batch và công bố nguyên tử theo ``(scope_id, batch_version)``.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.staging``

Thứ tự của một lượt::

    begin_batch_run → stage_baselines / stage_gradients / stage_daily_pickups → publish_batch_run
                    ↘ mark_batch_failed (một bước lỗi)

Mỗi batch chỉ **stage** kết quả. Dòng đã stage chỉ được coi là "đã công bố" khi run ở trạng thái
``published``.

Trường của ``batch_runs`` theo contracts.md, cộng ba trường **đề xuất, chưa có trong contracts**:
``snapshot_cutoff`` (G16), ``failed_branch`` và ``error``.

Dòng truyền qua repository là ``list[dict]`` thuần Python (không truyền DataFrame).
"""
from __future__ import annotations

import copy
from typing import Any, Dict, List, Mapping, Protocol, Sequence, Tuple

from nyc_taxi_pipeline.pipeline.batch import common as C

Row = Dict[str, Any]
RunKey = Tuple[str, str]  # (scope_id, batch_version)

# Giá trị trả về của begin_batch_run và của batch_runs.publication_status.
RUN_NEW = "new"  # chỉ là giá trị trả về: trước lời gọi này chưa có run
RUN_RUNNING = "running"
RUN_FAILED = "failed"
RUN_PUBLISHED = "published"

BRANCHES = ("B1", "B2", "B3")
PUBLISHABLE_STATUSES = (C.STATUS_SUCCEEDED, C.STATUS_INSUFFICIENT_DATA)
BRANCH_FAILED = "failed"

# Thông tin snapshot mà begin_batch_run nhận.
RUN_FIELDS = (
    "input_snapshot_id", "cutoff", "snapshot_cutoff", "archive_offset_ranges",
    "admission_policy_version", "coverage",
)
BATCH_RUN_COLUMNS = (
    "scope_id", "batch_version", "input_snapshot_id", "cutoff", "snapshot_cutoff", "archive_offset_ranges",
    "admission_policy_version", "coverage", "b1_status", "b2_status", "b3_status", "publication_status",
    "failed_branch", "error",
)

TABLE_BASELINE = "historical_baseline"
TABLE_GRADIENTS = "demand_gradients"
TABLE_SERIES = "series_status"
TABLE_DAILY = "daily_pickup_averages"
TABLE_WINDOWS = "batch_window_counts"

# Khóa của từng bảng trong một (scope_id, batch_version), kiểm lại trước khi công bố.
_TABLE_KEYS = {
    TABLE_BASELINE: ("baseline_type", "zone_id", "slot_15m", "weekday_key", "applies_on"),
    TABLE_GRADIENTS: ("zone_id", "business_date", "series_end", "pair_index"),
    TABLE_SERIES: ("zone_id",),
    TABLE_DAILY: ("zone_id", "business_date"),
    TABLE_WINDOWS: ("zone_id", "window_start"),
}


class BatchStagingRepository(Protocol):
    """Phần kho mà batch cần. Các hàm ``stage_*``: gọi lại cùng khóa thì thay thế, không cộng dồn."""

    def stage_baselines(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        """Batch 1: bộ baseline của một phiên bản."""
        ...

    def stage_gradients(
        self, scope_id: str, batch_version: str, gradient_rows: List[Row], status_rows: List[Row]
    ) -> None:
        """Batch 2: dòng ``demand_gradients`` và trạng thái chuỗi của mọi vùng, ghi cùng nhau."""
        ...

    def stage_daily_pickups(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        """Batch 3: một dòng ``daily_pickup_averages`` cho mỗi ``(vùng, business_date)``."""
        ...

    def begin_batch_run(self, scope_id: str, batch_version: str, run: Mapping[str, Any]) -> str:
        """Mở (hoặc mở lại) một lượt. ``run`` gồm :data:`RUN_FIELDS`.

        Trả trạng thái **trước lời gọi**: ``new``, ``running``, ``failed`` hoặc ``published``. Trừ khi đã
        ``published``, run chuyển sang ``running`` và phần đã stage của lần trước bị bỏ. Cùng version mà
        khác ``input_snapshot_id`` thì báo ``ValueError`` (G18).
        """
        ...

    def mark_batch_failed(self, scope_id: str, batch_version: str, branch: str, error: str) -> None:
        """Ghi nhánh lỗi và thông báo, đặt ``publication_status = failed``."""
        ...

    def publish_batch_run(
        self, scope_id: str, batch_version: str, statuses: Mapping[str, str], window_counts: List[Row],
        *, global_counts: Mapping[str, int] | None = None,
    ) -> bool:
        """Công bố nguyên bộ trong một giao dịch: kiểm hết rồi mới ghi.

        Trả ``True`` nếu version đã công bố từ trước (không làm gì), ``False`` nếu lần này công bố (B3).
        """
        ...

    def batch_run(self, scope_id: str, batch_version: str) -> Row:
        """Dòng ``batch_runs`` (:data:`BATCH_RUN_COLUMNS`). Chưa có thì báo ``KeyError``."""
        ...


def _copy(rows: List[Row]) -> List[Row]:
    return [dict(r) for r in rows]


def _check_rows(table: str, scope_id: str, batch_version: str, rows: Sequence[Row]) -> None:
    """Mọi dòng đúng ``(scope_id, batch_version)`` và không trùng khóa của bảng."""
    seen = set()
    for row in rows:
        owner = (row.get("scope_id"), row.get("batch_version"))
        if owner != (scope_id, batch_version):
            raise ValueError(f"{table}: dòng thuộc {owner}, khác lượt {(scope_id, batch_version)}")
        missing = [c for c in _TABLE_KEYS[table] if c not in row]
        if missing:
            raise ValueError(f"{table}: dòng thiếu cột khóa {missing}")
        key = tuple(row[c] for c in _TABLE_KEYS[table])
        if key in seen:
            raise ValueError(f"{table}: trùng khóa {dict(zip(_TABLE_KEYS[table], key))}")
        seen.add(key)


class InMemoryStagingRepository:
    """Repository trong bộ nhớ để test và chạy thử khi chưa có kho.

    Các hàm ``staged_*`` trả bản sao; chưa stage thì báo ``KeyError``. Các hàm ``published_*`` chỉ trả
    dữ liệu của version đã công bố, ngược lại cũng báo ``KeyError``. Version đã công bố thì không stage
    lại được. Không có khóa: không dùng cho nhiều luồng hay tiến trình.
    """

    def __init__(self) -> None:
        self._baselines: Dict[RunKey, List[Row]] = {}
        self._gradients: Dict[RunKey, Tuple[List[Row], List[Row]]] = {}
        self._daily_pickups: Dict[RunKey, List[Row]] = {}
        self._window_counts: Dict[RunKey, List[Row]] = {}
        self._runs: Dict[RunKey, Row] = {}
        self._published: List[RunKey] = []  # theo thứ tự công bố

    # -- Staging -------------------------------------------------------------
    def _writable(self, scope_id: str, batch_version: str) -> RunKey:
        key = (scope_id, batch_version)
        if key in self._published:
            raise ValueError(f"{key} đã công bố, không stage lại được. Dùng batch_version khác.")
        return key

    def stage_baselines(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        self._baselines[self._writable(scope_id, batch_version)] = _copy(rows)

    def staged_baselines(self, scope_id: str, batch_version: str) -> List[Row]:
        return _copy(self._baselines[(scope_id, batch_version)])

    def stage_gradients(
        self, scope_id: str, batch_version: str, gradient_rows: List[Row], status_rows: List[Row]
    ) -> None:
        self._gradients[self._writable(scope_id, batch_version)] = (_copy(gradient_rows), _copy(status_rows))

    def staged_gradients(self, scope_id: str, batch_version: str) -> Tuple[List[Row], List[Row]]:
        """(dòng gradient, dòng trạng thái)."""
        gradients, statuses = self._gradients[(scope_id, batch_version)]
        return _copy(gradients), _copy(statuses)

    def stage_daily_pickups(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        self._daily_pickups[self._writable(scope_id, batch_version)] = _copy(rows)

    def staged_daily_pickups(self, scope_id: str, batch_version: str) -> List[Row]:
        return _copy(self._daily_pickups[(scope_id, batch_version)])

    # -- Vòng đời của một lượt -----------------------------------------------
    def begin_batch_run(self, scope_id: str, batch_version: str, run: Mapping[str, Any]) -> str:
        missing = [f for f in RUN_FIELDS if f not in run]
        if missing:
            raise ValueError(f"begin_batch_run thiếu trường {missing}")
        key = (scope_id, batch_version)
        current = self._runs.get(key)
        if current is not None:
            if current["input_snapshot_id"] != run["input_snapshot_id"]:
                raise ValueError(
                    f"batch_version {batch_version!r} đã dùng cho snapshot {current['input_snapshot_id']!r}, "
                    f"không dùng lại cho snapshot {run['input_snapshot_id']!r}"
                )
            if current["publication_status"] == RUN_PUBLISHED:
                return RUN_PUBLISHED
        state = RUN_NEW if current is None else current["publication_status"]
        for staged in (self._baselines, self._gradients, self._daily_pickups):
            staged.pop(key, None)  # Chỉ công bố những gì được stage trong lần chạy này.
        record: Row = {name: None for name in BATCH_RUN_COLUMNS}
        record.update({f: copy.deepcopy(run[f]) for f in RUN_FIELDS})
        record.update(scope_id=scope_id, batch_version=batch_version, publication_status=RUN_RUNNING)
        self._runs[key] = record
        return state

    def mark_batch_failed(self, scope_id: str, batch_version: str, branch: str, error: str) -> None:
        record = self._runs[(scope_id, batch_version)]
        if record["publication_status"] == RUN_PUBLISHED:
            raise ValueError(f"{(scope_id, batch_version)} đã công bố, không đánh dấu lỗi được")
        record.update(publication_status=RUN_FAILED, failed_branch=branch, error=error)
        if branch in BRANCHES:
            record[f"{branch.lower()}_status"] = BRANCH_FAILED

    def publish_batch_run(
        self, scope_id: str, batch_version: str, statuses: Mapping[str, str], window_counts: List[Row],
        *, global_counts: Mapping[str, int] | None = None,
    ) -> bool:
        key = (scope_id, batch_version)
        record = self._runs.get(key)
        if record is None:
            raise ValueError(f"{key} chưa gọi begin_batch_run")
        if record["publication_status"] == RUN_PUBLISHED:
            return True

        # Mọi kiểm tra đứng trước mọi thao tác ghi.
        if record["publication_status"] != RUN_RUNNING:
            raise ValueError(f"{key} đang ở trạng thái {record['publication_status']!r}, cần begin lại trước khi công bố")
        if sorted(statuses) != list(BRANCHES):
            raise ValueError(f"statuses cần đúng các khóa {list(BRANCHES)}, nhận {sorted(statuses)}")
        bad = {b: s for b, s in statuses.items() if s not in PUBLISHABLE_STATUSES}
        if bad:
            raise ValueError(f"Trạng thái không công bố được: {bad}; cần một trong {list(PUBLISHABLE_STATUSES)}")
        staged = {"B1": self._baselines, "B2": self._gradients, "B3": self._daily_pickups}
        missing = [branch for branch in BRANCHES if key not in staged[branch]]
        if missing:
            raise ValueError(f"{key} chưa có staging của {missing}")
        gradients, series = self._gradients[key]
        for table, rows in (
            (TABLE_BASELINE, self._baselines[key]),
            (TABLE_GRADIENTS, gradients),
            (TABLE_SERIES, series),
            (TABLE_DAILY, self._daily_pickups[key]),
            (TABLE_WINDOWS, window_counts),
        ):
            _check_rows(table, scope_id, batch_version, rows)
        counts = _copy(window_counts)

        self._window_counts[key] = counts
        record["global_counts"] = dict(global_counts) if global_counts is not None else None
        record.update({f"{branch.lower()}_status": statuses[branch] for branch in BRANCHES})
        record["publication_status"] = RUN_PUBLISHED
        self._published.append(key)
        return False

    # -- Đọc -----------------------------------------------------------------
    def batch_run(self, scope_id: str, batch_version: str) -> Row:
        return copy.deepcopy(self._runs[(scope_id, batch_version)])

    def published_versions(self, scope_id: str) -> List[str]:
        """Các version đã công bố của scope, theo thứ tự công bố."""
        return [version for scope, version in self._published if scope == scope_id]

    def _require_published(self, scope_id: str, batch_version: str) -> None:
        if (scope_id, batch_version) not in self._published:
            raise KeyError((scope_id, batch_version))

    def published_window_counts(self, scope_id: str, batch_version: str) -> List[Row]:
        self._require_published(scope_id, batch_version)
        return _copy(self._window_counts[(scope_id, batch_version)])

    def published_baselines(self, scope_id: str, batch_version: str) -> List[Row]:
        self._require_published(scope_id, batch_version)
        return self.staged_baselines(scope_id, batch_version)

    def published_gradients(self, scope_id: str, batch_version: str) -> Tuple[List[Row], List[Row]]:
        self._require_published(scope_id, batch_version)
        return self.staged_gradients(scope_id, batch_version)

    def published_daily_pickups(self, scope_id: str, batch_version: str) -> List[Row]:
        self._require_published(scope_id, batch_version)
        return self.staged_daily_pickups(scope_id, batch_version)


def _demo() -> None:
    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D

    repository = InMemoryStagingRepository()
    D.publish_sample(repository, "v1")
    versions = repository.published_versions(D.SCOPE)
    print(f"đã công bố: {versions}, baseline: {len(repository.published_baselines(D.SCOPE, 'v1'))} dòng")
    assert versions == ["v1"] and len(repository.published_baselines(D.SCOPE, "v1")) == 2

    run = {key: repository.batch_run(D.SCOPE, "v1")[key] for key in (
        "input_snapshot_id", "cutoff", "snapshot_cutoff", "archive_offset_ranges", "admission_policy_version",
        "coverage")}
    repository.begin_batch_run(D.SCOPE, "v2", run)
    repository.stage_daily_pickups(D.SCOPE, "v2", [])
    repository.mark_batch_failed(D.SCOPE, "v2", "B2", "lỗi giả lập")
    record = repository.batch_run(D.SCOPE, "v2")
    print(f"v2: {record['publication_status']} ở {record['failed_branch']}; "
          f"công bố vẫn là {repository.published_versions(D.SCOPE)}")
    assert record["publication_status"] == "failed" and repository.published_versions(D.SCOPE) == ["v1"]
    print("OK")


if __name__ == "__main__":
    _demo()
