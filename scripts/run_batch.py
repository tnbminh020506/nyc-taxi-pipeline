# Bước 2.2 | Mạnh | Điểm chạy Spark Batch.
#
# Đầu vào
# - baseline: manifest v2 có mục history, scope_id, batch_version, cutoff.
# - cycle: một archive snapshot, mốc đầu phiên replay và (tùy chọn) manifest history.
# - watch: thư mục archive snapshot, quét định kỳ; còn lại như cycle.
#
# Đầu ra
# - baseline: hai baseline đã stage (chưa công bố) ghi ra file, kèm trạng thái B1 và báo cáo chất lượng.
# - cycle: các bảng đã công bố của một lượt (ba batch và số đếm 15 phút) và RunReport.
# - watch: mỗi phiên bản một thư mục, tệp dấu và con trỏ latest cho stream và API nạp.
#
"""Chạy Spark Batch.

Truyền ``--config configs/replay.example.yaml`` để công bố vào PostgreSQL.
Các ví dụ bên dưới dùng chế độ xuất file.

``baseline``: khởi tạo hai baseline (``all_days``, ``same_weekday``) từ manifest history::

    python scripts/run_batch.py baseline \
        --manifest hdfs://namenode:9000/taxi/manifests/<publication_id>.json \
        --scope-id history-2025-q1 --batch-version b1-001 \
        --cutoff 2025-03-31T00:00:00-04:00 --applies-on 2025-03-31 \
        --history-days 28 --history-weeks 4 \
        --output hdfs://namenode:9000/taxi/processed/baseline

Đầu ra mặc định là CSV có header (một file ``part-*.csv`` trong thư mục ``--output``) với các cột
của bảng ``historical_baseline``. JSON gồm trạng thái B1 và ``quality`` được in ra, ghi thêm vào
``--report`` nếu có. ``insufficient_data`` không phải lỗi nên mã thoát vẫn là 0.

``cycle``: một lượt định kỳ trên archive snapshot, gồm ba batch, số đếm 15 phút và công bố::

    python scripts/run_batch.py cycle \
        --snapshot hdfs://namenode:9000/taxi/archive/snapshots/<input_snapshot_id>.json \
        --range-start 2025-03-31T00:00:00-04:00 \
        --history-manifest hdfs://namenode:9000/taxi/manifests/<publication_id>.json \
        --output hdfs://namenode:9000/taxi/processed/cycle

Mỗi bảng đã công bố nằm ở ``--output/<tên bảng>/``: ``batch_runs``, ``batch_window_counts``,
``historical_baseline``, ``demand_gradients``, ``series_status``, ``daily_pickup_averages``.
``RunReport`` dạng JSON được in ra, ghi thêm vào ``--report`` nếu có. Mã thoát 0 khi công bố được,
kể cả có nhánh ``insufficient_data``; 1 khi lỗi.

``watch``: quét thư mục snapshot mỗi ``--interval-seconds`` (mặc định 900), chạy một lượt cho mỗi snapshot
chưa công bố theo thứ tự cutoff (quy tắc đầy đủ ở ``pipeline/batch/watch.py``)::

    python scripts/run_batch.py watch \
        --snapshot-dir hdfs://namenode:9000/taxi/archive/snapshots \
        --range-start 2025-03-31T00:00:00-04:00 \
        --output hdfs://namenode:9000/taxi/processed/published

Kết quả nằm ở ``--output/<batch_version>/<tên bảng>/``; ``--output/latest`` trỏ phiên bản mới nhất. Mỗi
vòng in một dòng JSON. Một snapshot lỗi không chặn snapshot khác và được thử lại ở vòng sau. ``--once`` chạy
một vòng rồi thoát, mã 1 nếu có snapshot lỗi.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from functools import partial
import time
from threading import Event, Thread
from datetime import date
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nyc_taxi_pipeline.pipeline.batch import archive_input as AI  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import demand_gradients as DG  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import orchestrator as O  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import published as PB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import staging as S  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import watch as W  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark, parse_conf  # noqa: E402

def parse_args(argv=None) -> argparse.Namespace:
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--output", help="Thư mục đầu ra của bản chạy demo bằng file")
    common.add_argument("--config", type=Path, help="Cấu hình replay để công bố trực tiếp vào PostgreSQL")
    common.add_argument("--format", choices=("csv", "parquet"), default="csv", help="Định dạng đầu ra (mặc định csv)")
    common.add_argument(
        "--zones",
        help="Mã vùng cách nhau bằng dấu phẩy. Bỏ trống = vùng có trong dữ liệu; riêng Batch 1 đọc history thì "
        "ưu tiên zone_lookup của manifest",
    )
    common.add_argument("--history-days", type=int, help="all_days: số ngày trước ngày áp dụng. Bỏ trống = mọi ngày")
    common.add_argument("--history-weeks", type=int, help="same_weekday: số tuần trước. Bỏ trống = mọi tuần")
    common.add_argument("--report", help="File cục bộ để ghi báo cáo JSON")
    common.add_argument("--master", help="Spark master, ví dụ local[*] hoặc spark://spark-master:7077")
    common.add_argument(
        "--conf",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Cấu hình Spark bổ sung, ví dụ spark.hadoop.dfs.replication=3 cho cụm HDFS ba DataNode",
    )

    p = argparse.ArgumentParser(description="Bước 2.2: Spark Batch")
    commands = p.add_subparsers(dest="command", required=True)

    b = commands.add_parser("baseline", parents=[common], help="Khởi tạo Batch 1 từ manifest history")
    b.add_argument("--manifest", help="URI file manifest v2 (hdfs://... hoặc đường dẫn cục bộ)")
    b.add_argument("--scope-id", help="Phạm vi dữ liệu được tính")
    b.add_argument("--batch-version", help="Phiên bản của lần chạy")
    b.add_argument("--cutoff", help="Mốc chốt dữ liệu, ISO 8601 có offset")
    b.add_argument(
        "--applies-on",
        action="append",
        default=[],
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Ngày áp dụng (giờ New York). Lặp lại được. Bỏ trống = ngày của --cutoff",
    )
    b.add_argument(
        "--coverage",
        action="append",
        default=[],
        metavar="START/END",
        help="Khoảng cửa sổ đã xác nhận độ phủ, có offset. Lặp lại được. Bỏ trống = coverage trong manifest.",
    )
    b.add_argument("--show", type=int, default=0, help="In N dòng kết quả đầu tiên")

    rounds = argparse.ArgumentParser(add_help=False)  # tham số của một lượt, dùng cho cycle và watch
    rounds.add_argument("--range-start", help="Mốc đầu phiên replay, ISO 8601 có offset, đúng mốc 15 phút")
    rounds.add_argument("--history-manifest", help="Manifest v2 có mục history để cộng vào Batch 1 (G7)")
    rounds.add_argument(
        "--k", type=int, help=f"Số cửa sổ của chuỗi gradient (mặc định {DG.DEFAULT_K} trong chế độ file)"
    )
    rounds.add_argument("--no-previous-day", action="store_true", help="Batch 3 không tính thêm ngày hôm trước")

    c = commands.add_parser("cycle", parents=[common, rounds], help="Một lượt định kỳ: ba batch, số đếm và công bố")
    c.add_argument("--snapshot", required=True, help="URI tệp archive snapshot của ingestion")
    c.add_argument("--batch-version", help="Bỏ trống = run-<input_snapshot_id>")

    w = commands.add_parser("watch", parents=[common, rounds], help="Quét thư mục snapshot và chạy các lượt mới")
    w.add_argument("--snapshot-dir", help="Thư mục snapshot *.json, dùng trong chế độ file")
    w.add_argument("--interval-seconds", type=float, default=900, help="Nhịp quét (mặc định 900)")
    w.add_argument("--once", action="store_true", help="Chạy một vòng rồi thoát")
    args = p.parse_args(argv)
    if args.config:
        if args.output or getattr(args, "snapshot_dir", None):
            p.error("--config dùng PostgreSQL và danh sách cutoff trong kho")
    else:
        required = {"baseline": ("manifest", "scope_id", "batch_version", "cutoff"),
                    "cycle": ("range_start",), "watch": ("range_start", "snapshot_dir")}
        for name in ("output", *required[args.command]):
            if not getattr(args, name):
                p.error(f"Chế độ file cần --{name.replace('_', '-')}")
    return args


def _zones(text):
    return [int(z) for z in text.split(",") if z.strip()] if text else None


def _emit(summary, report_path) -> None:
    report = json.dumps(summary, ensure_ascii=False, indent=2, default=str)
    print(report)
    if report_path:
        Path(report_path).write_text(report + "\n", encoding="utf-8")


def run_baseline(args: argparse.Namespace, log: logging.Logger) -> int:
    config = HB.BaselineConfig(
        scope_id=args.scope_id,
        batch_version=args.batch_version,
        cutoff=HB.parse_timestamp(args.cutoff, "--cutoff"),
        applies_on=tuple(args.applies_on),
        history_days=args.history_days,
        history_weeks=args.history_weeks,
    )
    coverage = [HB.parse_time_range(c) for c in args.coverage]
    zones = _zones(args.zones)
    repository = S.InMemoryStagingRepository()

    spark = build_spark("nyc-taxi-historical-baseline", master=args.master, conf=parse_conf(args.conf))
    try:
        manifest = HB.load_manifest(spark, args.manifest)
        result = HB.compute_history_baselines(spark, manifest, config, coverage=coverage, zones=zones)
        HB.stage_baselines(result, repository)
        staged = repository.staged_baselines(config.scope_id, config.batch_version)
        frame = HB.rows_to_dataframe(spark, staged)
        HB.write_baseline(frame, args.output, args.format)
        if args.show:
            HB.baseline_for_export(frame).show(args.show, truncate=False)
    finally:
        spark.stop()

    summary = {
        "status": result.status,
        "scope_id": config.scope_id,
        "batch_version": config.batch_version,
        "output": args.output,
        "output_format": args.format,
        "output_rows": len(staged),
        "quality": result.quality,
    }
    _emit(summary, args.report)
    log.info("B1 %s: đã stage và ghi %d dòng vào %s (chưa công bố)", result.status, len(staged), args.output)
    return 0


def _round_config(args: argparse.Namespace, batch_version=None) -> O.BatchRunConfig:
    return O.BatchRunConfig(
        range_start=HB.parse_timestamp(args.range_start, "--range-start"),
        batch_version=batch_version,
        K=DG.DEFAULT_K if args.k is None else args.k,
        zones=_zones(args.zones),
        history_days=args.history_days,
        history_weeks=args.history_weeks,
        include_previous_day=not args.no_previous_day,
    )


def run_watch(args: argparse.Namespace, log: logging.Logger) -> int:
    config = _round_config(args)
    if not args.interval_seconds > 0:
        raise SystemExit("--interval-seconds phải dương")
    repository = S.InMemoryStagingRepository()
    spark = build_spark("nyc-taxi-batch-watch", master=args.master, conf=parse_conf(args.conf))
    try:
        history = HB.load_manifest(spark, args.history_manifest) if args.history_manifest else None
        while True:
            try:
                result = W.watch_once(
                    spark, args.snapshot_dir, args.output, config, repository, history=history, fmt=args.format
                )
                summary = vars(result)
                failed = bool(result.failed)
            except Exception as error:  # ví dụ thư mục snapshot chưa có
                log.exception("Vòng quét lỗi")
                summary, failed = {"error": f"{type(error).__name__}: {error}"[:2000]}, True
            _emit(summary, args.report)
            if args.once:
                return 1 if failed else 0
            time.sleep(args.interval_seconds)
    except KeyboardInterrupt:
        log.info("Nhận Ctrl+C, dừng quét")
        return 0
    finally:
        spark.stop()


def run_cycle(args: argparse.Namespace, log: logging.Logger) -> int:
    config = _round_config(args, args.batch_version)
    repository = S.InMemoryStagingRepository()
    snapshot = None

    spark = build_spark("nyc-taxi-batch-cycle", master=args.master, conf=parse_conf(args.conf))
    try:
        snapshot = AI.load_snapshot(spark, args.snapshot)
        history = HB.load_manifest(spark, args.history_manifest) if args.history_manifest else None
        report = O.run_batch_cycle(spark, snapshot, config, repository, history=history)
        tables = PB.published_tables(repository, report.scope_id, report.batch_version)
        PB.write_published(spark, tables, args.output, args.format)
    except Exception as error:
        log.exception("Lượt batch lỗi")
        batch_run = None
        if snapshot is not None:
            version = config.batch_version or f"run-{snapshot.input_snapshot_id}"
            try:
                batch_run = repository.batch_run(snapshot.scope_id, version)
            except KeyError:
                pass  # lỗi trước khi mở lượt
        _emit({"error": f"{type(error).__name__}: {error}"[:2000], "batch_run": batch_run}, args.report)
        return 1
    finally:
        spark.stop()

    _emit({**report.to_dict(), "output": args.output, "output_format": args.format}, args.report)
    log.info("Đã công bố %s/%s và ghi vào %s", report.scope_id, report.batch_version, args.output)
    return 0


def bootstrap_baseline(spark, repository, history, start, zones, *, args=None):
    cutoff = HB.parse_timestamp(args.cutoff, "--cutoff") if args and args.cutoff else start
    applies_on = tuple(args.applies_on) if args and args.applies_on else (cutoff.astimezone(ZoneInfo("America/New_York")).date(),)
    seed_version = f"seed-{history.publication_id}" if history.publication_id else "seed"
    settings = HB.BaselineConfig(
        scope_id=(args.scope_id if args else None) or repository.history_scope,
        batch_version=(args.batch_version if args else None) or seed_version,
        cutoff=cutoff, applies_on=applies_on, history_days=args.history_days if args else None,
        history_weeks=args.history_weeks if args else None,
    )
    coverage = [HB.parse_time_range(item) for item in args.coverage] if args else ()
    return O.publish_initial_baseline(spark, history, settings, repository, coverage=coverage, zones=zones)


def publish_snapshot_batch(spark, uri, settings, repository, history, *, archive_cache=None, offset_index=None):
    snapshot = AI.load_snapshot(spark, uri)
    if (snapshot.scope_id, snapshot.replay_id) != (repository.store.scope_id, repository.store.replay_id):
        raise ValueError("Archive snapshot belongs to another scope or replay")
    return O.run_batch_cycle(spark, snapshot, settings, repository, history=history, archive_cache=archive_cache,
                             offset_index=offset_index)


def _renew_batch_lease(lease, stop):
    while not stop.wait(lease.seconds / 3):
        try:
            if not lease.renew():
                return
        except Exception:
            logging.getLogger("run_batch").exception("Unable to renew cutoff lease %s", lease.cutoff)


def _publish_cutoff(row, spark, cutoffs, settings, repository, history, evidence=None, *, archive_cache=None,
                    offset_index=None):
    cutoff = row["cutoff"]
    lease = None
    heartbeat = None
    stop = Event()
    if settings.defer_daily:
        from nyc_taxi_pipeline.warehouse.batch_lease import BatchLease
        from nyc_taxi_pipeline.warehouse.connection import transaction
        from nyc_taxi_pipeline.warehouse.replay_state import execute

        with transaction(cutoffs.store.dsn) as conn:
            execute(conn, "INSERT INTO batch_cutoff_work(scope_id,cutoff) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                    (cutoffs.store.scope_id, cutoff))
        lease = BatchLease.claim(cutoffs.store.dsn, cutoffs.store.scope_id, cutoff)
        if lease is None:
            return None
        repository = type(repository)(repository.store, repository.history_scope, lease=lease)
        heartbeat = Thread(target=_renew_batch_lease, args=(lease, stop), daemon=True)
        heartbeat.start()
    cutoffs.store.put("batch_job", [(cutoff.isoformat(), {"status": "running"}, cutoff, None)], replace=True)
    try:
        report = publish_snapshot_batch(
            spark.newSession(), cutoffs.pin_snapshot(row), settings, repository, history, archive_cache=archive_cache,
            offset_index=offset_index,
        )
        if lease is not None and report.already_published:
            with transaction(cutoffs.store.dsn) as conn:
                lease.published(conn)
    except Exception as error:
        if lease is not None:
            lease.fail(error)
        cutoffs.store.put("batch_job", [(cutoff.isoformat(), {"status": "retry_wait"}, cutoff, None)], replace=True)
        logging.getLogger("run_batch").exception("Batch attempt failed for cutoff %s", cutoff)
        return str(error)[:2000]
    finally:
        stop.set()
        if heartbeat is not None:
            heartbeat.join()
    if evidence is not None and report.quality.get("B3"):
        with evidence.open("a", encoding="utf8") as sink:
            sink.write(json.dumps(dict(cutoff=report.cutoff.isoformat(), batch_version=report.batch_version,
                                       previous_day=report.quality["B3"].get("previous_day"))) + "\n")
    if report.quality.get("archive"):
        cutoffs.store.put("batch_archive_metrics", [(cutoff.isoformat(), report.quality["archive"], cutoff, None)],
                          replace=True)
    logging.getLogger("run_batch").info("Published %s at %s", report.batch_version, report.cutoff)
    return None


def _schedule_cutoffs(cutoffs, publish, workers, interval, once, report):
    failures, retry_at, running = {}, {}, {}
    with ThreadPoolExecutor(max_workers=workers) as executor:
        initial = cutoffs.pending() if once else None
        while True:
            for cutoff, future in list(running.items()):
                if not future.done():
                    continue
                error = future.result()
                del running[cutoff]
                if error:
                    failures[cutoff.isoformat()] = error
                    retry_at[cutoff] = time.monotonic() + interval
                else:
                    failures.pop(cutoff.isoformat(), None)
                    retry_at.pop(cutoff, None)
            available = workers - len(running)
            if available:
                pending = initial if once else cutoffs.pending()
                for row in pending:
                    cutoff = row["cutoff"]
                    if cutoff in running or time.monotonic() < retry_at.get(cutoff, 0):
                        continue
                    running[cutoff] = executor.submit(publish, row)
                    available -= 1
                    if not available:
                        break
                if once:
                    initial = [row for row in initial if row["cutoff"] not in running]
            if once and not running and not initial:
                _emit({"failures": failures}, report)
                return int(bool(failures))
            if running:
                wait(running.values(), timeout=interval, return_when=FIRST_COMPLETED)
            else:
                _emit({"failures": failures}, report)
                time.sleep(interval)


def run_postgres(args):
    from nyc_taxi_pipeline.ingestion.config import dataset_ranges, load_config
    from nyc_taxi_pipeline.replay_coordinator import ReplayCutoffs
    from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
    from nyc_taxi_pipeline.warehouse.zone_loader import load_manifest_zones, replay_zones

    config = load_config(args.config)
    store = ReplayStateStore.from_config(config, role="olap")
    store.initialize()
    launch = store.get("run", "launch") or {}
    repository = PostgresBatchRepository(store, config["baseline_scope_id"])
    spark_settings = config.get("spark", {})
    start = dataset_ranges(config)["replay"][0]
    baseline_manifest = (args.manifest or launch.get("manifest")) if args.command == "baseline" else None
    if args.command == "baseline" and not baseline_manifest:
        raise SystemExit("baseline cần --manifest hoặc manifest đã ghim cho replay")
    if baseline_manifest and baseline_manifest.startswith("hdfs://"):
        load_manifest_zones(store.dsn, config, baseline_manifest)
    zones = _zones(args.zones) or replay_zones(store.dsn, config)
    batch_config = config.get("batch", {})
    v3 = batch_config.get("separate_reconciliation", False) and args.command not in ("cycle", "baseline")
    spark_conf = {**spark_settings.get("conf", {}), **parse_conf(args.conf)}
    if v3:
        spark_conf.setdefault("spark.sql.shuffle.partitions", "1")
    spark = build_spark("nyc-taxi-postgres-batch", master=args.master or spark_settings.get("master"),
                        conf=spark_conf)
    archive_cache = None
    daily_stop = Event()
    daily_thread = None
    try:
        if args.command == "baseline":
            history = HB.load_manifest(spark, baseline_manifest)
            _emit(bootstrap_baseline(spark, repository, history, start, zones, args=args), args.report)
            return 0
        if args.range_start:
            start = HB.parse_timestamp(args.range_start, "--range-start")
        settings = O.BatchRunConfig(
            start, batch_version=getattr(args, "batch_version", None), zones=zones,
            K=config["hyperparameters"]["gradient_windows"] if args.k is None else args.k,
            history_days=args.history_days, history_weeks=args.history_weeks,
            include_previous_day=not args.no_previous_day,
            incremental_windows=True,
            defer_daily=v3,
        )
        manifest_uri = args.history_manifest or launch.get("manifest")
        history = HB.load_manifest(spark, manifest_uri) if manifest_uri else None
        if args.command == "cycle":
            report = publish_snapshot_batch(spark, args.snapshot, settings, repository, history)
            _emit(report.to_dict(), args.report)
            return 0
        if args.interval_seconds <= 0:
            raise SystemExit("--interval-seconds phải dương")
        offset_index = None
        master = spark.sparkContext.master
        if master == "local" or master.startswith("local["):
            archive_cache = AI.ArchiveFileCache(
                incremental=batch_config.get("incremental_archive", batch_config.get("separate_reconciliation", False))
            )
            if v3 and archive_cache.incremental:
                from nyc_taxi_pipeline.pipeline.batch.offset_index import OffsetIndex
                offset_index = OffsetIndex(Path(args.config).parent / "batch-index", archive_cache)
        if v3 and offset_index is None:
            raise ValueError("Batch V3 requires a local Spark master and batch.incremental_archive")
        cutoffs = ReplayCutoffs(config, store, start)
        workers = config.get("batch", {}).get("concurrent_jobs", 1)
        if type(workers) is not int or not 1 <= workers <= 2:
            raise ValueError("batch.concurrent_jobs must be 1 or 2")
        from nyc_taxi_pipeline.shared.clock import worker_ready
        if not args.once:
            spark.range(1).count()
            worker_ready()
        fixture = config.get("replay", {}).get("fixture_path")
        evidence = Path(args.config).parent / "batch-quality.jsonl" if fixture else None
        publish = partial(_publish_cutoff, spark=spark, cutoffs=cutoffs, settings=settings,
                          repository=repository, history=history, evidence=evidence, archive_cache=archive_cache,
                          offset_index=offset_index)
        if v3 and not args.once:
            daily_thread = Thread(target=_refresh_daily, args=(store, zones, daily_stop),
                                  kwargs=dict(spark=spark, config=config, index=offset_index), daemon=True)
            daily_thread.start()
        result = _schedule_cutoffs(cutoffs, publish, workers, args.interval_seconds, args.once, args.report)
        if v3 and args.once:
            _refresh_daily(store, zones, spark=spark, config=config, index=offset_index)
        return result
    except KeyboardInterrupt:
        return 0
    finally:
        daily_stop.set()
        if daily_thread is not None:
            daily_thread.join()
        try:
            if archive_cache is not None:
                archive_cache.close()
        finally:
            spark.stop()


def _refresh_daily(store, zones, stop=None, *, spark=None, config=None, index=None):
    from nyc_taxi_pipeline.warehouse.batch_daily_work import refresh_one

    while stop is None or not stop.is_set():
        try:
            if refresh_one(store.dsn, store.scope_id, zones):
                continue
            if index is not None:
                request = store.get("batch_correction_request", "final")
                if request and request["status"] in ("queued", "retry_wait"):
                    from nyc_taxi_pipeline.pipeline.batch.corrections import process
                    process(spark.newSession(), config, store, index, zones, "final", request)
                    continue
        except Exception:
            logging.getLogger("run_batch").exception("Daily pickup refresh failed")
            if stop is None:
                raise
        if stop is None or stop.wait(2):
            return


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    if args.config:
        return run_postgres(args)
    log = logging.getLogger("run_batch")
    runners = {"baseline": run_baseline, "cycle": run_cycle, "watch": run_watch}
    return runners[args.command](args, log)


if __name__ == "__main__":
    sys.exit(main())
