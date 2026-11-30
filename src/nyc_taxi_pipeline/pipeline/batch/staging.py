# Batch · giao diện staging giữa phần tính (Mạnh) và kho (Bảo).
# Guide: docs/guide/contracts.md, mục "Grain và bảng phân tích"
#
# TODO: repository thật thuộc warehouse/ (Bảo). Chữ ký còn chờ chốt (docs/guide/pipeline/decisions.md,
# điểm B2; bảng trạng thái chuỗi gradient: G2; cột độ phủ của daily_pickup_averages: B8).
"""Staging kết quả batch trước bước tổng hợp cuối.

Mỗi batch chỉ **stage** kết quả theo ``(scope_id, batch_version)``. Việc công bố
(``publish_batch_run``) thuộc bước tổng hợp cuối sau cả ba batch, không nằm ở đây.

Dòng truyền qua repository là ``list[dict]`` thuần Python (không truyền DataFrame).
"""
from __future__ import annotations

from typing import Any, Dict, List, Protocol, Tuple

Row = Dict[str, Any]


class BatchStagingRepository(Protocol):
    """Phần kho mà các batch cần. Mọi hàm: gọi lại cùng khóa thì thay thế, không cộng dồn."""

    def stage_baselines(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        """Batch 1: bộ baseline của một phiên bản."""
        ...

    def stage_gradients(
        self, scope_id: str, batch_version: str, gradient_rows: List[Row], status_rows: List[Row]
    ) -> None:
        """Batch 2: dòng ``demand_gradients`` và trạng thái chuỗi của mọi vùng, ghi cùng nhau."""
        ...

    def stage_daily_pickups(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        """Batch 3: một dòng ``daily_pickup_averages`` cho mỗi vùng."""
        ...


def _copy(rows: List[Row]) -> List[Row]:
    return [dict(r) for r in rows]


class InMemoryStagingRepository:
    """Repository trong bộ nhớ để test và chạy thử khi chưa có kho.

    Các hàm ``staged_*`` trả bản sao; chưa stage thì báo ``KeyError``.
    """

    def __init__(self) -> None:
        self._baselines: Dict[Tuple[str, str], List[Row]] = {}
        self._gradients: Dict[Tuple[str, str], Tuple[List[Row], List[Row]]] = {}
        self._daily_pickups: Dict[Tuple[str, str], List[Row]] = {}

    def stage_baselines(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        self._baselines[(scope_id, batch_version)] = _copy(rows)

    def staged_baselines(self, scope_id: str, batch_version: str) -> List[Row]:
        return _copy(self._baselines[(scope_id, batch_version)])

    def stage_gradients(
        self, scope_id: str, batch_version: str, gradient_rows: List[Row], status_rows: List[Row]
    ) -> None:
        self._gradients[(scope_id, batch_version)] = (_copy(gradient_rows), _copy(status_rows))

    def staged_gradients(self, scope_id: str, batch_version: str) -> Tuple[List[Row], List[Row]]:
        """(dòng gradient, dòng trạng thái)."""
        gradients, statuses = self._gradients[(scope_id, batch_version)]
        return _copy(gradients), _copy(statuses)

    def stage_daily_pickups(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        self._daily_pickups[(scope_id, batch_version)] = _copy(rows)

    def staged_daily_pickups(self, scope_id: str, batch_version: str) -> List[Row]:
        return _copy(self._daily_pickups[(scope_id, batch_version)])
