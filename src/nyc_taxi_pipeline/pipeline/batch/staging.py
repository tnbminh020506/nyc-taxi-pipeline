# Batch · giao diện staging giữa phần tính (Mạnh) và kho (Bảo).
# Guide: docs/guide/contracts.md, mục "Grain và bảng phân tích"
#
# TODO: repository thật thuộc warehouse/ (Bảo). Chữ ký còn chờ chốt (docs/guide/pipeline/decisions.md,
# điểm B2). Task sau thêm stage_gradients (Batch 2) và stage_daily_pickups (Batch 3).
"""Staging kết quả batch trước bước tổng hợp cuối.

Mỗi batch chỉ **stage** kết quả theo ``(scope_id, batch_version)``. Việc công bố
(``publish_batch_run``) thuộc bước tổng hợp cuối sau cả ba batch, không nằm ở đây.

Dòng truyền qua repository là ``list[dict]`` thuần Python (không truyền DataFrame).
"""
from __future__ import annotations

from typing import Any, Dict, List, Protocol, Tuple

Row = Dict[str, Any]


class BatchStagingRepository(Protocol):
    """Phần kho mà các batch cần."""

    def stage_baselines(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        """Ghi bộ baseline của một phiên bản. Gọi lại cùng khóa thì thay thế, không cộng dồn."""
        ...


class InMemoryStagingRepository:
    """Repository trong bộ nhớ để test và chạy thử khi chưa có kho."""

    def __init__(self) -> None:
        self._baselines: Dict[Tuple[str, str], List[Row]] = {}

    def stage_baselines(self, scope_id: str, batch_version: str, rows: List[Row]) -> None:
        self._baselines[(scope_id, batch_version)] = [dict(r) for r in rows]

    def staged_baselines(self, scope_id: str, batch_version: str) -> List[Row]:
        """Bản sao các dòng đã stage của một phiên bản. Chưa stage thì báo ``KeyError``."""
        return [dict(r) for r in self._baselines[(scope_id, batch_version)]]
