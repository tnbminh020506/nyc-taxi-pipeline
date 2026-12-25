# 2.2 · Vòng batch định kỳ: quét thư mục snapshot, chạy một lượt cho mỗi snapshot mới.
# Guide: docs/guide/pipeline/09-batch-summary.md; decisions.md G30
#
# TODO: kho thật của warehouse/ (Bảo) thay bằng chứng "đã công bố" dựa trên thư mục đầu ra.
"""Một vòng quét snapshot.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.watch``

Quy tắc
-------
* Snapshot là mọi tệp ``*.json`` ngay trong thư mục snapshot. Xử lý theo thứ tự ``(cutoff,
  input_snapshot_id)``; ``batch_version`` là ``run-<input_snapshot_id>`` (G18).
* Đã công bố khi ``<output>/<batch_version>/_published.json`` tồn tại: bỏ qua, **không tính lại**, kể cả
  sau khi khởi động lại tiến trình (kho giả trong bộ nhớ không nhớ được).
* Ghi theo thứ tự: các bảng, tệp dấu, rồi con trỏ ``<output>/latest``. Sập giữa chừng thì vòng sau ghi lại;
  con trỏ được sửa cho khớp tệp dấu mới nhất ở cuối mỗi vòng.
* ``seq`` là thứ tự công bố. Phiên bản phục vụ tiến theo cutoff hiệu lực trong từng scope (G27).

Khi lỗi
-------
Một snapshot lỗi (đọc, tính hay ghi) thì ghi log, **chuyển sang snapshot kế tiếp**, và được thử lại ở mọi
vòng sau. Lỗi lặp lại không chặn snapshot mới hơn, nên một snapshot cũ có thể được công bố **sau** bản mới
hơn. Lần thử lại được lưu vào lịch sử và không làm lùi cutoff phục vụ.
"""
from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field, replace
from typing import Any, Dict, List, Optional

from pyspark.sql import SparkSession

from nyc_taxi_pipeline.pipeline.batch import archive_input as AI
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB
from nyc_taxi_pipeline.pipeline.batch import orchestrator as O
from nyc_taxi_pipeline.pipeline.batch import published as PB
from nyc_taxi_pipeline.pipeline.batch import staging as S

log = logging.getLogger(__name__)

_MAX_ERROR_CHARS = 500


@dataclass
class WatchRound:
    processed: List[str] = field(default_factory=list)  # batch_version vừa công bố
    skipped: List[str] = field(default_factory=list)  # đã công bố từ trước
    failed: Dict[str, str] = field(default_factory=dict)  # đường dẫn snapshot → lỗi
    latest: Optional[str] = None


def published_markers(files: PB.Files, output: str) -> Dict[str, Dict[str, Any]]:
    """{batch_version: nội dung tệp dấu} của mọi phiên bản đã công bố trong ``output``."""
    found = {}
    for name, is_dir, _, _ in files.entries(output):
        marker = f"{output}/{name}/{PB.MARKER}"
        if is_dir and files.exists(marker):
            found[name] = json.loads(files.read_text(marker))
    return found


def watch_once(
    spark: SparkSession,
    snapshot_dir: str,
    output: str,
    config: O.BatchRunConfig,
    repository: S.InMemoryStagingRepository,
    history: Optional[HB.Manifest] = None,
    fmt: str = "csv",
) -> WatchRound:
    """Một vòng quét. ``config.batch_version`` phải để trống. Lỗi của từng snapshot không ném ra."""
    if config.batch_version is not None:
        raise ValueError("watch đặt batch_version theo snapshot, không nhận batch_version")
    files = PB.Files(spark)
    snapshot_dir, output = snapshot_dir.rstrip("/"), output.rstrip("/")
    if not files.exists(snapshot_dir):
        raise FileNotFoundError(f"Không có thư mục snapshot {snapshot_dir}")
    result = WatchRound()
    markers = published_markers(files, output)
    snapshots = []
    for name, is_dir, _, _ in files.entries(snapshot_dir):
        if is_dir or not name.endswith(".json"):
            continue
        candidate_version = f"run-{name[:-5]}"
        if candidate_version in markers:
            result.skipped.append(candidate_version)
            continue
        uri = f"{snapshot_dir}/{name}"
        try:
            snapshots.append((AI.load_snapshot(spark, uri), uri))
        except Exception as error:
            log.exception("Không đọc được snapshot %s", uri)
            result.failed[uri] = f"{type(error).__name__}: {error}"[:_MAX_ERROR_CHARS]

    seq = max((m["seq"] for m in markers.values()), default=0)
    for snapshot, uri in sorted(snapshots, key=lambda item: (item[0].cutoff, item[0].input_snapshot_id)):
        version = f"run-{snapshot.input_snapshot_id}"
        if version in markers:
            result.skipped.append(version)
            continue
        try:
            report = O.run_batch_cycle(spark, snapshot, replace(config, batch_version=version), repository, history=history)
            tables = PB.published_tables(repository, snapshot.scope_id, version)
            PB.write_published(spark, tables, f"{output}/{version}", fmt)
            marker = {
                "seq": seq + 1, "batch_version": version, "scope_id": snapshot.scope_id,
                "input_snapshot_id": snapshot.input_snapshot_id,
                "cutoff": (report.cutoff if report else snapshot.cutoff).isoformat(),
            }
            files.write_text(f"{output}/{version}/{PB.MARKER}", json.dumps(marker, sort_keys=True))
            seq += 1
            markers[version] = marker
            result.processed.append(version)
        except Exception as error:
            log.exception("Snapshot %s lỗi, thử lại ở vòng sau", uri)
            result.failed[uri] = f"{type(error).__name__}: {error}"[:_MAX_ERROR_CHARS]

    if markers:  # sửa con trỏ nếu lần trước sập giữa tệp dấu và con trỏ
        def rank(marker):
            return HB.parse_timestamp(marker["cutoff"], "cutoff"), marker["seq"]

        serving = {}
        for marker in markers.values():
            scope = marker["scope_id"]
            if scope not in serving or rank(marker) > rank(serving[scope]):
                serving[scope] = marker
        newest = max(serving.values(), key=rank)
        # Wake BatchOutputLoader even when a retry adds only a historical version.
        pointer = dict(newest, history_seq=seq, by_scope={s: m["batch_version"] for s, m in serving.items()})
        if PB.read_pointer(files, output) != pointer:
            files.write_text(f"{output}/{PB.LATEST}", json.dumps(pointer, sort_keys=True))
        result.latest = newest["batch_version"]
    return result


def _demo() -> None:
    import tempfile

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-watch", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    try:
        with tempfile.TemporaryDirectory() as root:
            archive = D.sample_archive(f"{root}/data")
            for snapshot_id, end in (("snap-a", "08:45"), ("snap-b", "09:00")):
                archive.snapshot(f"{root}/snapshots", range_end=end, cutoff=end, snapshot_id=snapshot_id)
            config = O.BatchRunConfig(range_start=D.at("08:00"), zones=(161,), include_previous_day=False)
            repository = S.InMemoryStagingRepository()
            # Lượt batch thật chậm và đã có trong demo orchestrator, e2e: ở đây chỉ công bố mẫu để thử vòng quét.
            original = O.run_batch_cycle
            O.run_batch_cycle = lambda spark, snapshot, config, repository, history=None: D.publish_sample(
                repository, config.batch_version, scope=snapshot.scope_id)
            try:
                first = watch_once(spark, f"{root}/snapshots", f"{root}/out", config, repository)
                second = watch_once(spark, f"{root}/snapshots", f"{root}/out", config, repository)
            finally:
                O.run_batch_cycle = original
            print(f"vòng 1: xử lý {first.processed}; vòng 2: bỏ qua {second.skipped}, latest {second.latest}")
            assert first.processed == ["run-snap-a", "run-snap-b"] and not first.failed
            assert second.processed == [] and second.skipped == first.processed and second.latest == "run-snap-b"
            print("OK")
    finally:
        spark.stop()


if __name__ == "__main__":
    _demo()
