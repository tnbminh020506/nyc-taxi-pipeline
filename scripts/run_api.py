"""Chạy API PostgreSQL với --config, hoặc mở bản xuất Batch với --batch-output.

Ví dụ::

    python scripts/run_api.py --batch-output hdfs://namenode:9000/taxi/processed/published --api-port 8080

Chế độ file phục vụ ``baselines``, ``trend``, ``daily-pickups`` và ``batch-runs`` (bảng endpoint ở
``pipeline/service/api.py``). ``traffic``, ``alerts`` và phần điều phối cần tiến trình stream nên trả
``not_available``. Phiên bản mới trong thư mục được nạp khi có lời gọi đọc. Mặc định chỉ nghe ``127.0.0.1``;
**chưa có xác thực**.
"""
from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nyc_taxi_pipeline.pipeline.batch import published as PB  # noqa: E402
from nyc_taxi_pipeline.pipeline.service import api as API  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark, parse_conf  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream.request_repository import InMemoryStreamRepository  # noqa: E402


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="API đọc Batch/Stream và điều phối taxi")
    source = p.add_mutually_exclusive_group(required=True)
    source.add_argument("--config", type=Path, help="Cấu hình replay và PostgreSQL")
    source.add_argument("--batch-output", help="Thư mục bản công bố Batch cho chế độ file")
    p.add_argument("--dispatch", action="store_true", help="Mở API điều phối Single-Writer với đồng hồ replay đã cấu hình")
    p.add_argument("--no-intake", action="store_true", help="Tắt luồng intake nhúng trong Single-Writer (dùng khi chạy intake tách riêng)")
    p.add_argument("--replay-id", help="Chỉ phục vụ phiên này. Bỏ trống = nhận mọi replay_id trong đường dẫn")
    p.add_argument("--scope-id", help="Scope của phiên. Bỏ trống = scope duy nhất trong các bản đã công bố")
    p.add_argument("--baseline-scope-id", help="Scope của baseline, nếu khác scope của phiên")
    p.add_argument("--api-port", type=int, default=8080, help="Cổng (0 = hệ điều hành chọn)")
    p.add_argument("--api-host", default="127.0.0.1", help="Địa chỉ nghe. API chưa có xác thực")
    p.add_argument("--master", help="Spark master, ví dụ local[*]")
    p.add_argument("--conf", action="append", default=[], metavar="KEY=VALUE", help="Cấu hình Spark bổ sung")
    args = p.parse_args(argv)
    if args.dispatch and not args.config:
        p.error("--dispatch cần --config")
    if args.config and any((args.replay_id, args.scope_id, args.baseline_scope_id, args.master, args.conf)):
        p.error("Chế độ PostgreSQL lấy scope và replay từ cấu hình chung")
    return args


def create_server(args: argparse.Namespace, spark):
    """Máy chủ đã gắn cổng và đã nạp bản công bố hiện có; gọi ``serve_forever`` để phục vụ."""
    repository = InMemoryStreamRepository()
    loader = PB.BatchOutputLoader(spark, args.batch_output, repository)
    loaded = loader.refresh()
    if not loaded:
        logging.getLogger("run_api").warning("Chưa có bản công bố nào ở %s", args.batch_output)
    reads = API.ReadService(
        repository, replay_id=args.replay_id, scope_id=args.scope_id, baseline_scope_id=args.baseline_scope_id,
        refresh=loader.refresh, live=False,
    )
    return API.make_server(None, args.api_host, args.api_port, reads=reads)


def create_postgres_server(config, store, *, host, port, repository=None, matching=None, clock=None, zones=()):
    from nyc_taxi_pipeline.pipeline.stream.ride_matching import MatchingConfig
    from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
    from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository
    from nyc_taxi_pipeline.warehouse.stream_repository import StreamRepository

    if repository is None:
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
        analytics = ReplayStateStore.from_config(config, role="olap")
        repository = StreamRepository(analytics, PostgresBatchRepository(analytics, config["baseline_scope_id"]))
    reads = API.ReadService(repository, replay_id=store.replay_id, scope_id=store.scope_id, zones=zones)
    dispatch = None
    if clock is not None:
        parallel = config.get("topology") == "parallel"
        priority = config["hyperparameters"].get("solo_priority_window_seconds", 1) if parallel else 0
        dispatch_repo = matching or DispatchRepository(
            store, target=parallel, solo_priority_window_seconds=priority,
        )
        dispatch = API.DispatchService(dispatch_repo, clock, MatchingConfig.from_replay_config(config))
    server = API.make_server(dispatch, host, port, reads=reads)
    server.dispatch_repository = dispatch.repository if dispatch else None
    from nyc_taxi_pipeline.shared.clock import SharedClock
    if isinstance(clock, SharedClock):
        server.simulation = clock
    return server


def serve(server, log, *, config=None, store=None, clock=None, embed_intake=False):
    import threading
    from nyc_taxi_pipeline.shared.clock import worker_ready

    stop_intake = threading.Event()
    intake_ready = threading.Event()
    fatal_error: list[BaseException] = []
    intake_thread = None

    def _on_intake_fatal(exc: BaseException) -> None:
        fatal_error.append(exc)
        log.error("Embedded intake failed fatally; shutting down API server for supervisor restart: %s", exc)
        threading.Thread(target=server.shutdown, daemon=True).start()

    if embed_intake and config and store and getattr(server, "dispatch_repository", None) is not None:
        from nyc_taxi_pipeline.pipeline.dispatch_worker import run_intake_loop

        limit = int(config.get("dispatch", {}).get("batch_size", 500))
        intake_thread = threading.Thread(
            target=run_intake_loop,
            args=(config, store, server.dispatch_repository, clock, stop_intake),
            kwargs={"limit": limit, "ready_event": intake_ready, "on_fatal": _on_intake_fatal},
            name="single-writer-intake",
            daemon=True,
        )
        intake_thread.start()
        intake_ready.wait(timeout=30)
        if fatal_error:
            raise fatal_error[0]
        log.info("Single-Writer embedded intake consumer started for %s", store.replay_id)
    log.info("API listening on %s:%s", *server.server_address)
    worker_ready()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log.info("Nhận Ctrl+C, đóng API")
    finally:
        stop_intake.set()
        if intake_thread is not None:
            intake_thread.join(timeout=5)
        server.server_close()
    if fatal_error:
        raise fatal_error[0]


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    log = logging.getLogger("run_api")
    if args.config:
        from nyc_taxi_pipeline.ingestion.config import load_config
        from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore

        config = load_config(args.config)
        store = ReplayStateStore.from_config(config)
        if args.dispatch and config.get("mode") == "live":
            from datetime import datetime, timezone
            from types import SimpleNamespace
            clock = SimpleNamespace(now=lambda: datetime.now(timezone.utc))
        else:
            clock = store.replay_clock(config) if args.dispatch else None
        embed_intake = bool(args.dispatch and config.get("topology") == "parallel" and not args.no_intake)
        serve(
            create_postgres_server(config, store, host=args.api_host, port=args.api_port, clock=clock),
            log,
            config=config,
            store=store,
            clock=clock,
            embed_intake=embed_intake,
        )
        return 0
    spark = build_spark("nyc-taxi-read-api", master=args.master, conf=parse_conf(args.conf))
    try:
        serve(create_server(args, spark), log)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
