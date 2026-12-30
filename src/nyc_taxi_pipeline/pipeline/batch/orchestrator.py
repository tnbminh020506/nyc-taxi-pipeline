# 2.2 · Điều phối một lượt batch định kỳ: baseline, trung bình lượt đón và số đếm 15 phút.
# Guide: docs/guide/pipeline/09-batch-summary.md; docs/guide/contracts.md (batch_runs)
#
"""Một lượt batch trên một archive snapshot.

Chạy thử: ``python -m nyc_taxi_pipeline.pipeline.batch.orchestrator``

Các bước của :func:`run_batch_cycle`
-----------------------------------
1. Cutoff hiệu lực (G16, :func:`effective_cutoff`): ``confirmed`` lấy
   ``min(snapshot.cutoff, coverage.range_end)``, ``pending`` lấy ``snapshot.cutoff``.
2. ``begin_batch_run``. Version đã công bố thì trả báo cáo ngay, không tính lại (G18).
3. ``read_archive`` một lần, dùng chung cho mọi bước.
4. Batch 1 (G7, G8): ngày áp dụng là ngày New York của cutoff hiệu lực. Có manifest history thì cộng
   request và cửa sổ đủ độ phủ của history với của archive.
5. Batch 3, thêm một lượt cho ngày hôm trước (G17).
6. Số đếm 15 phút rồi ``publish_batch_run``.

Mỗi batch stage xong thì giải phóng kết quả ngay. Một bước báo lỗi: ``mark_batch_failed``, xóa cache,
ném lại lỗi; không công bố gì. ``insufficient_data`` không phải lỗi.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import reduce
from typing import Any, Dict, List, Optional, Sequence, Tuple

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_taxi_pipeline.pipeline import normalization as P
from nyc_taxi_pipeline.pipeline.batch import archive_input as AI
from nyc_taxi_pipeline.pipeline.batch import common as C
from nyc_taxi_pipeline.pipeline.batch import daily_pickup_average as DP
from nyc_taxi_pipeline.pipeline.batch import demand_gradients as DG
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB
from nyc_taxi_pipeline.pipeline.batch import staging as S
from nyc_taxi_pipeline.pipeline.batch import window_summary as WS

log = logging.getLogger(__name__)

# Tên bước ghi vào batch_runs.failed_branch, ngoài "B1", "B2", "B3".
STEP_INPUT = "input"
STEP_WINDOW_COUNTS = "window_counts"
STEP_PUBLISH = "publish"

# Lượt Batch 3 thêm cho ngày hôm trước: quality["B3"]["previous_day"].
PREVIOUS_DAY_INCLUDED = "included"
PREVIOUS_DAY_DISABLED = "disabled"
PREVIOUS_DAY_MIDNIGHT_RUN = "skipped_midnight_run"
PREVIOUS_DAY_BEFORE_RANGE = "skipped_before_range_start"

# Chỉ dùng khi Batch 1 gộp history với archive.
DEMAND_KEY = "demand_key"
REJECT_OUTSIDE_SOURCE_COVERAGE = "outside_source_coverage"
_SOURCE_HISTORY = "history"
_SOURCE_ARCHIVE = "archive"

_MAX_ERROR_CHARS = 2000  # Lỗi Spark có thể dài hàng chục nghìn ký tự.


def publish_initial_baseline(spark, manifest, settings, repository, *, coverage=(), zones=None):
    """Publish history before replay. B2 and B3 begin with insufficient data."""
    scope, version, cutoff = settings.scope_id, settings.batch_version, settings.cutoff
    seed = {
        "input_snapshot_id": version, "cutoff": cutoff, "snapshot_cutoff": cutoff,
        "archive_offset_ranges": [], "admission_policy_version": "history", "coverage": {"status": "confirmed"},
    }
    if repository.begin_batch_run(scope, version, seed) == S.RUN_PUBLISHED:
        return repository.batch_run(scope, version)
    try:
        result = HB.compute_history_baselines(spark, manifest, settings, coverage=coverage, zones=zones)
        try:
            HB.stage_baselines(result, repository)
            repository.stage_gradients(scope, version, [], [])
            repository.stage_daily_pickups(scope, version, [])
            repository.publish_batch_run(scope, version, {"B1": result.status, "B2": C.STATUS_INSUFFICIENT_DATA,
                                                          "B3": C.STATUS_INSUFFICIENT_DATA}, [])
        finally:
            result.release()
    except Exception as error:
        repository.mark_batch_failed(scope, version, "bootstrap", str(error)[:_MAX_ERROR_CHARS])
        raise
    return repository.batch_run(scope, version)


@dataclass(frozen=True)
class BatchRunConfig:
    """Tham số của một lượt.

    ``range_start`` là mốc đầu của phiên replay (đúng mốc 15 phút). ``batch_version`` bỏ trống thì là
    ``run-<input_snapshot_id>`` (G18). ``zones`` dùng cho cả ba batch và số đếm.
    """

    range_start: datetime
    batch_version: Optional[str] = None
    K: int = DG.DEFAULT_K
    zones: Optional[Tuple[int, ...]] = None
    history_days: Optional[int] = None
    history_weeks: Optional[int] = None
    include_previous_day: bool = True
    incremental_windows: bool = False
    defer_daily: bool = False

    def __post_init__(self) -> None:
        start = self.range_start
        if not isinstance(start, datetime) or start.utcoffset() is None:
            raise ValueError(f"range_start phải là datetime có múi giờ, nhận {start!r}")
        if start.timestamp() % P.WINDOW_SECONDS:
            raise ValueError(f"range_start phải đúng mốc 15 phút, nhận {start.isoformat()}")
        version = self.batch_version
        if version is not None and (not isinstance(version, str) or not version.strip() or version != version.strip()):
            raise ValueError(f"batch_version phải là chuỗi không rỗng, không có khoảng trắng đầu/cuối: {version!r}")
        if self.zones is not None:
            zones = tuple(self.zones)
            if not zones or any(type(z) is not int or not 0 < z <= P.MAX_ZONE_ID for z in zones):
                raise ValueError(f"zones phải là danh sách mã vùng nguyên dương, nhận {self.zones!r}")
            object.__setattr__(self, "zones", zones)
        # Kiểm sớm các tham số mà batch sẽ kiểm, để lỗi cấu hình không mở một lượt rồi mới hỏng.
        if type(self.K) is not int or self.K < 2:
            raise ValueError(f"K phải là số nguyên >= 2, nhận {self.K!r}")
        for name in ("history_days", "history_weeks"):
            value = getattr(self, name)
            if value is not None and (type(value) is not int or value < 1):
                raise ValueError(f"{name} phải là số nguyên >= 1 hoặc None, nhận {value!r}")


@dataclass
class RunReport:
    """Kết quả một lượt. ``rows`` là số dòng đã stage (đã công bố khi ``publication_status = published``).

    Version đã công bố từ trước (``already_published``): trạng thái và cutoff lấy từ ``batch_runs``,
    ``quality``, ``rows`` và ``window_counts_status`` để trống vì không tính lại.
    """

    scope_id: str
    batch_version: str
    input_snapshot_id: str
    cutoff: datetime  # cutoff hiệu lực
    snapshot_cutoff: datetime
    publication_status: str = S.RUN_RUNNING
    previous_state: str = S.RUN_NEW
    already_published: bool = False
    b1_status: Optional[str] = None
    b2_status: Optional[str] = None
    b3_status: Optional[str] = None
    window_counts_status: Optional[str] = None
    quality: Dict[str, Any] = field(default_factory=dict)
    rows: Dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        """Dạng ghi được ra JSON."""
        data = dict(vars(self))
        data["cutoff"] = self.cutoff.isoformat()
        data["snapshot_cutoff"] = self.snapshot_cutoff.isoformat()
        return data


def effective_cutoff(snapshot: AI.Snapshot) -> datetime:
    """Cutoff mà mọi bước của lượt dùng (G16). Coverage sai định dạng thì báo lỗi.

    ``confirmed``: ``coverage.range_end`` có thể sớm hơn ``snapshot.cutoff`` (archive trễ), dùng mốc sớm
    hơn để Batch 2 không ra ``coverage_gap`` chỉ vì các cửa sổ chưa được xác nhận.
    """
    AI.covered_window_epochs(snapshot.coverage, snapshot.cutoff)  # kiểm coverage
    if snapshot.coverage["status"] != AI.COVERAGE_CONFIRMED:
        return snapshot.cutoff
    return min(snapshot.cutoff, HB.parse_timestamp(snapshot.coverage["range_end"], "coverage.range_end"))


# ---------------------------------------------------------------------------
# Batch 1
# ---------------------------------------------------------------------------
def _in_own_coverage(requests: DataFrame, windows: DataFrame, source: str, id_cols: Sequence[str]) -> DataFrame:
    """Request của một nguồn, chuẩn bị để gộp.

    * Cột khóa chung :data:`DEMAND_KEY`: chuỗi JSON ``[nguồn, định danh...]``; thiếu một phần định danh
      thì NULL để bị loại với ``missing_row_id`` như khi tính riêng.
    * Dòng nằm ngoài độ phủ **của chính nguồn đó** bị loại (``outside_source_coverage``), nếu không nó
      được đếm thêm vào cửa sổ mà nguồn kia phủ.
    """
    at = F.col(P.REQUESTED_AT)
    epoch = F.unix_timestamp(at)
    window = F.timestamp_seconds(epoch - epoch % P.WINDOW_SECONDS)
    covered = windows.select(F.col(P.WINDOW_START).alias("_window"), F.lit(True).alias("_covered"))
    marked = requests.withColumn("_window", window).join(covered, "_window", "left")

    def present(name: str) -> Column:
        return F.col(name).isNotNull() & (F.trim(F.col(name).cast("string")) != "")

    key = F.when(
        reduce(lambda a, b: a & b, [present(c) for c in id_cols]),
        F.to_json(F.array(F.lit(source), *[F.col(c).cast("string") for c in id_cols])),
    )
    prior = F.col(P.REJECT_REASON) if P.REJECT_REASON in requests.columns else F.lit(None).cast("string")
    outside = F.when(at.isNotNull() & F.col("_covered").isNull(), F.lit(REJECT_OUTSIDE_SOURCE_COVERAGE))
    return marked.select(
        "scope_id",
        key.alias(DEMAND_KEY),
        at.alias(P.REQUESTED_AT),
        F.col(P.PICKUP_ZONE_ID).cast("int").alias(P.PICKUP_ZONE_ID),
        F.coalesce(prior, outside).alias(P.REJECT_REASON),
    )


def _stage_and_release(result: Any, stage) -> Any:
    try:
        return stage()
    finally:
        result.release()


def _run_baselines(
    spark: SparkSession,
    snapshot: AI.Snapshot,
    inputs: AI.ArchiveInput,
    config: HB.BaselineConfig,
    zones: Optional[Sequence[int]],
    history: Optional[HB.Manifest],
    repository: S.BatchStagingRepository,
) -> Tuple[str, Dict[str, Any], int]:
    """Tính và stage Batch 1. Trả (trạng thái, quality, số dòng)."""
    if history is None:
        result = HB.compute_baselines(
            inputs.requests, inputs.covered_windows, config, zones=zones, row_id_cols=AI.REQUEST_ROW_ID_COLS
        )
        count = _stage_and_release(result, lambda: HB.stage_baselines(result, repository))
        return result.status, result.quality, count

    source = HB.read_history(spark, history, config.scope_id, zones=zones)
    try:
        archive_starts = AI.covered_window_epochs(snapshot.coverage, snapshot.cutoff)
        overlap = sorted(set(source.window_starts) & set(archive_starts))
        if overlap:
            first = datetime.fromtimestamp(overlap[0], tz=timezone.utc).isoformat()
            raise ValueError(
                f"History và archive cùng phủ {len(overlap)} cửa sổ (sớm nhất {first}). "
                "Không cộng hai lần cùng một khoảng (G7)."
            )
        requests = _in_own_coverage(
            source.requests, source.covered_windows, _SOURCE_HISTORY, (HB.SOURCE_KEY, C.ROW_ID)
        ).unionByName(
            _in_own_coverage(inputs.requests, inputs.covered_windows, _SOURCE_ARCHIVE, AI.REQUEST_ROW_ID_COLS)
        )
        result = HB.compute_baselines(
            requests,
            source.covered_windows.unionByName(inputs.covered_windows),
            config,
            zones=source.zones,
            zone_source=source.zone_source,
            row_id_cols=(DEMAND_KEY,),
        )
        count = _stage_and_release(result, lambda: HB.stage_baselines(result, repository))
        quality = {
            **result.quality,
            "history_covered_windows": len(source.window_starts),
            "archive_covered_windows": len(archive_starts),
            "history": source.quality,
        }
        return result.status, quality, count
    finally:
        source.release()


# ---------------------------------------------------------------------------
# Batch 3
# ---------------------------------------------------------------------------
def _run_daily_pickups(
    spark: SparkSession,
    inputs: AI.ArchiveInput,
    scope_id: str,
    batch_version: str,
    cutoff: datetime,
    config: BatchRunConfig,
    repository: S.BatchStagingRepository,
) -> Tuple[str, Dict[str, Any], int]:
    """Tính Batch 3 cho ngày ``d`` và, nếu cần, ngày ``d−1``; stage chung một lần.

    Không tính thêm khi cửa sổ chốt cuối kết thúc đúng 00:00 (cutoff trong [00:00, 00:15)): lượt chính
    lúc đó đã là lượt của ngày vừa hết.
    """
    day = C.current_day(spark, cutoff)
    if not config.include_previous_day:
        previous = PREVIOUS_DAY_DISABLED
    elif day.last_end == day.next_day_start:
        previous = PREVIOUS_DAY_MIDNIGHT_RUN
    elif day.day_start <= config.range_start.timestamp():
        previous = PREVIOUS_DAY_BEFORE_RANGE
    else:
        previous = PREVIOUS_DAY_INCLUDED

    def compute(at: datetime) -> Tuple[DP.DailyPickupResult, List[Dict[str, Any]]]:
        result = DP.compute_daily_pickups(
            inputs.pickups, inputs.covered_windows,
            DP.DailyPickupConfig(scope_id, batch_version, at), zones=config.zones,
        )
        return result, _stage_and_release(result, lambda: DP.staging_rows(result))

    rows: List[Dict[str, Any]] = []
    previous_quality = None
    if previous == PREVIOUS_DAY_INCLUDED:
        earlier, earlier_rows = compute(datetime.fromtimestamp(day.day_start, tz=timezone.utc))
        rows.extend(earlier_rows)
        previous_quality = earlier.quality
    current, current_rows = compute(cutoff)
    rows.extend(current_rows)
    repository.stage_daily_pickups(scope_id, batch_version, rows)
    quality = {**current.quality, "previous_day": previous, "previous_day_quality": previous_quality}
    return current.status, quality, len(rows)


# ---------------------------------------------------------------------------
# Một lượt
# ---------------------------------------------------------------------------
def _record_failure(
    spark: SparkSession, repository: S.BatchStagingRepository, report: RunReport, step: str, error: Exception,
    *, shared_cache: bool = False,
) -> None:
    """Ghi lỗi vào kho và xóa cache. Không để lỗi phụ che lỗi gốc."""
    message = f"{type(error).__name__}: {error}"[:_MAX_ERROR_CHARS]
    try:
        repository.mark_batch_failed(report.scope_id, report.batch_version, step, message)
    except Exception:
        log.exception("Không ghi được trạng thái failed của lượt %s", report.batch_version)
    if not shared_cache:
        try:
            # Spark sessions from the same worker share the catalog cache.
            spark.catalog.clearCache()
        except Exception:
            log.exception("Không xóa được cache sau lỗi")


def run_batch_cycle(
    spark: SparkSession,
    snapshot: AI.Snapshot,
    config: BatchRunConfig,
    repository: S.BatchStagingRepository,
    history: Optional[HB.Manifest] = None,
    *,
    archive_cache: Optional[AI.ArchiveFileCache] = None,
    offset_index=None,
) -> RunReport:
    """Chạy một lượt trên ``snapshot`` và công bố. Xem docstring module.

    Lỗi trước ``begin_batch_run`` (coverage sai, cutoff trước ``range_start``, version dùng cho snapshot
    khác) được ném ra mà không đổi gì trong ``batch_runs``. Khi một bước lỗi, ``spark.catalog.clearCache``
    xóa **mọi** cache của phiên Spark, nên phiên này nên dành riêng cho lượt batch.
    """
    P.ensure_business_timezone(spark)
    cutoff = effective_cutoff(snapshot)
    if cutoff < config.range_start:
        raise ValueError(
            f"Cutoff hiệu lực {cutoff.isoformat()} sớm hơn range_start {config.range_start.isoformat()}"
        )
    scope_id = snapshot.scope_id
    version = config.batch_version or f"run-{snapshot.input_snapshot_id}"
    report = RunReport(scope_id, version, snapshot.input_snapshot_id, cutoff, snapshot.cutoff)

    report.previous_state = repository.begin_batch_run(
        scope_id,
        version,
        {
            "input_snapshot_id": snapshot.input_snapshot_id,
            "cutoff": cutoff,
            "snapshot_cutoff": snapshot.cutoff,
            "archive_offset_ranges": [dict(r) for r in snapshot.archive_offset_ranges],
            "admission_policy_version": snapshot.admission_policy_version,
            "coverage": dict(snapshot.coverage),
        },
    )
    if report.previous_state == S.RUN_PUBLISHED:
        record = repository.batch_run(scope_id, version)
        report.publication_status = S.RUN_PUBLISHED
        report.already_published = True
        report.cutoff, report.snapshot_cutoff = record["cutoff"], record["snapshot_cutoff"]
        report.b1_status, report.b2_status, report.b3_status = (
            record["b1_status"], record["b2_status"], record["b3_status"]
        )
        return report

    step = STEP_INPUT
    inputs: Optional[AI.ArchiveInput] = None
    local_inputs = None
    try:
        from zoneinfo import ZoneInfo
        from .offset_index import UnsupportedManifest

        checker = getattr(repository, "has_published_baseline", None)
        cached_baseline = callable(checker) and checker(scope_id, cutoff.astimezone(ZoneInfo(P.BUSINESS_TZ)).date())
        if (offset_index is not None and config.incremental_windows and config.defer_daily and cached_baseline
                and config.zones is not None):
            try:
                local_inputs = offset_index.read_window_events(spark, snapshot, cutoff)
            except UnsupportedManifest:
                log.info("Reading full snapshot %s to verify overlapping or unconfirmed input", snapshot.input_snapshot_id)
        if local_inputs is None:
            archive_snapshot = archive_cache.localize(spark, snapshot) if archive_cache else snapshot
            inputs = AI.read_archive(spark, archive_snapshot, cache=archive_cache)
            report.quality["archive"] = inputs.quality
        else:
            report.quality["archive"] = local_inputs.quality

        def baselines():
            cutoff_day = cutoff.astimezone(ZoneInfo(P.BUSINESS_TZ)).date()
            if cached_baseline:
                repository.stage_baselines(scope_id, version, [])
                report.b1_status = C.STATUS_SUCCEEDED
                report.quality["B1"] = {"skipped_same_day_cached": True, "applies_on": [cutoff_day.isoformat()]}
                report.rows[S.TABLE_BASELINE] = 0
                return
            settings = HB.BaselineConfig(scope_id, version, cutoff, history_days=config.history_days,
                                         history_weeks=config.history_weeks)
            report.b1_status, report.quality["B1"], report.rows[S.TABLE_BASELINE] = _run_baselines(
                spark, snapshot, inputs, settings, config.zones, history, repository
            )

        def daily():
            if config.defer_daily:
                repository.stage_daily_pickups(scope_id, version, [])
                report.b3_status = C.STATUS_INSUFFICIENT_DATA
                report.quality["B3"] = {"deferred": True}
                report.rows[S.TABLE_DAILY] = 0
                return
            report.b3_status, report.quality["B3"], report.rows[S.TABLE_DAILY] = _run_daily_pickups(
                spark, inputs, scope_id, version, cutoff, config, repository
            )

        repository.stage_gradients(scope_id, version, [], [])
        report.b2_status = C.STATUS_INSUFFICIENT_DATA
        report.quality["B2"] = {"skipped": True}
        with ThreadPoolExecutor(max_workers=2) as workers:
            jobs = {workers.submit(fn): name for name, fn in (("B1", baselines), ("B3", daily))}
            for job in as_completed(jobs):
                step = jobs[job]
                job.result()

        step = STEP_WINDOW_COUNTS
        window_config = WS.WindowCountConfig(
            scope_id, version, cutoff, config.range_start, only_latest=config.incremental_windows
        )
        if local_inputs is not None:
            counts = WS.compute_window_counts_local(
                local_inputs.events,
                local_inputs.covered_window_epochs,
                scope_id=local_inputs.scope_id,
                replay_id=local_inputs.replay_id,
                config=window_config,
                zones=config.zones,
            )
        else:
            counts = WS.compute_window_counts(inputs, window_config, zones=config.zones)
        window_rows = _stage_and_release(counts, lambda: WS.staging_rows(counts))
        report.window_counts_status, report.quality["window_counts"] = counts.status, counts.quality
        report.rows[S.TABLE_WINDOWS] = len(window_rows)

        step = STEP_PUBLISH
        lease = getattr(repository, "lease", None)
        if lease is not None:
            lease.staged()
        daily_options = {"defer_daily": True} if config.defer_daily else {}
        report.already_published = repository.publish_batch_run(
            scope_id,
            version,
            {"B1": report.b1_status, "B2": report.b2_status, "B3": report.b3_status},
            window_rows,
            global_counts=counts.global_counts,
            **daily_options,
        )
    except Exception as error:
        _record_failure(spark, repository, report, step, error, shared_cache=archive_cache is not None)
        raise
    finally:
        if inputs is not None:
            inputs.release()
    report.publication_status = S.RUN_PUBLISHED
    return report


def _demo() -> None:
    import tempfile

    from nyc_taxi_pipeline.pipeline.batch import demo_snapshot as D
    from nyc_taxi_pipeline.pipeline.spark_session import build_spark

    spark = build_spark("demo-orchestrator", master="local[2]", log_level="ERROR",
                        conf={"spark.sql.shuffle.partitions": "2", "spark.ui.enabled": "false"})
    archive_cache = AI.ArchiveFileCache()
    try:
        with tempfile.TemporaryDirectory() as root:
            snapshot = AI.load_snapshot(spark, D.sample_archive(root).snapshot())
            config = BatchRunConfig(range_start=D.at("08:00"), zones=(161,), include_previous_day=False)
            repository = S.InMemoryStagingRepository()

            original = HB.compute_baselines
            HB.compute_baselines = lambda *a, **k: (_ for _ in ()).throw(RuntimeError("hỏng B1 (giả lập)"))
            try:
                run_batch_cycle(spark, snapshot, config, repository, archive_cache=archive_cache)
            except RuntimeError as error:
                print(f"lượt 1: {error}; công bố: {repository.published_versions(D.SCOPE)}")
            finally:
                HB.compute_baselines = original
            assert repository.published_versions(D.SCOPE) == []

            report = run_batch_cycle(spark, snapshot, config, repository, archive_cache=archive_cache)
            print(f"lượt 2: {report.publication_status}, {report.rows}")
            assert report.publication_status == "published"
            gradients, _ = repository.published_gradients(D.SCOPE, f"run-{D.SNAPSHOT_ID}")
            daily = repository.published_daily_pickups(D.SCOPE, f"run-{D.SNAPSHOT_ID}")
            print(f"gradient rows: {len(gradients)}, pickup TB: {daily[0]['average_pickup_trips']}")
            assert gradients == [] and report.b2_status == C.STATUS_INSUFFICIENT_DATA
            assert daily[0]["average_pickup_trips"] == 1.5
            again = run_batch_cycle(spark, snapshot, config, repository)
            print(f"chạy lại version đã publish: already_published={again.already_published}")
            assert again.already_published
            print("OK")
    finally:
        try:
            archive_cache.close()
        finally:
            spark.stop()


if __name__ == "__main__":
    _demo()
