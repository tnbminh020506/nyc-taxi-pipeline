# Bước 2.3 | Mạnh | Điểm chạy Spark Structured Streaming.
#
# Đầu vào
# - Cấu hình Spark và Kafka, replay_id, checkpoint, nhịp trigger, baseline của Batch 1 và đích cảnh báo.
#
# Đầu ra
# - alerts (Stream 1): cảnh báo baseline (Kafka taxi-alerts hoặc console), tổng request theo vùng/cửa sổ.
# - lifecycle (Stream 2): bản ghi phút và số đếm vòng đời theo cửa sổ 15 phút.
# - spikes (Stream 2): cảnh báo tăng đột ngột theo bucket 15 giây.
# - matching (Stream 3): ghép chuyến, hạn chờ và vòng đời trip.
# - admission: ledger quyết định nhận/loại từng offset Kafka cho batch.
# - Log chất lượng của từng truy vấn.
#
"""Chạy các truy vấn Stream.

``--config configs/replay.example.yaml`` nối Kafka, HDFS và PostgreSQL theo cùng phiên replay.
Các ví dụ dưới đây là chế độ demo trong bộ nhớ, mặc định chỉ chạy Stream 1: đếm request, cảnh báo vượt baseline, ghi tổng sau
khi cảnh báo được ack. ``--queries alerts,lifecycle,spikes,matching`` chạy thêm truy vấn vòng đời, cảnh báo
spike của Stream 2 và ghép chuyến của Stream 3.

Ví dụ (khởi động trước khi Chính phát replay)::

    python scripts/run_stream.py --replay-id demo-01 \
        --kafka-bootstrap localhost:9092 --topic taxi-events \
        --baseline-path hdfs://namenode:9000/taxi/processed/baseline \
        --baseline-scope-id history-2025-q1 \
        --alerts kafka --alerts-topic taxi-alerts \
        --checkpoint-root hdfs://namenode:9000/taxi/checkpoints/replay-counts

* Mỗi truy vấn có checkpoint riêng: ``alerts`` tại ``<checkpoint-root>/<replay-id>``, ``lifecycle``
  tại ``<checkpoint-root>/_lifecycle/<replay-id>``, ``spikes`` tại ``<checkpoint-root>/_spikes/<replay-id>``.
  Chạy lại cùng ``--replay-id`` thì đọc tiếp từ checkpoint. Muốn demo lại từ đầu thì dùng
  ``--replay-id`` mới.
* ``spikes`` cảnh báo khi số request của một vùng trong 15 giây lớn hơn ``--spike-k`` lần 15 giây trước
  và lớn hơn ``--spike-m``. Hai tham số này **bắt buộc** khi chọn ``spikes``, ví dụ
  ``--queries alerts,spikes --spike-k 2 --spike-m 5``. Một khoảng chỉ được xét khi dữ liệu đã đi quá nó
  ``--spike-grace-seconds`` giây. Cảnh báo gửi cùng đích ``--alerts`` / ``--alerts-topic`` với ``alerts``.
  Muốn cảnh báo kịp thời thì đặt ``--trigger "15 seconds"`` hoặc nhỏ hơn.
* ``lifecycle`` chốt một bucket khi watermark của phiên (sự kiện lớn nhất trừ ``--watermark``) đi qua
  nó; ``alerts`` chốt cửa sổ 15 phút theo ``window_end`` lớn nhất trừ ``--watermark`` (G28). Cả hai ghi dòng
  0 cho mọi vùng trong ``--zones``; dòng 15 phút ``is_final`` khi cả hai đã chốt. ``--watermark none`` thì
  không chốt gì.
* ``--batch-output DIR``: nạp baseline và gradient đã công bố mà ``run_batch.py cycle`` hoặc ``watch`` ghi
  ra; trước mỗi micro-batch của ``alerts`` có phiên bản mới thì nạp thêm. Snapshot của cửa sổ đã mở không
  đổi. ``--baseline-path`` vẫn dùng được.
* ``matching`` (checkpoint ``<checkpoint-root>/_matching/<replay-id>``) cần ``--extension-seconds``. Hạn chờ
  tính theo đồng hồ mô phỏng: ``--clock-start`` (giờ mô phỏng lúc ``--clock-wall-start``, mặc định lúc khởi
  động) và ``--clock-speed``; không đặt thì dùng giờ thực, khi đó request của dữ liệu quá khứ hết hạn ngay.
  Một luồng riêng gọi nhịp ghép mỗi ``--matching-tick-seconds`` giây, cả khi không có sự kiện.
* ``admission`` (checkpoint ``<checkpoint-root>/_admission/<replay-id>``) cần ``--source kafka``,
  ``--admission-policy-version`` và ``--scope-id`` (scope của phiên). Ledger nằm trong bộ nhớ của tiến trình.
* ``--api-port N`` mở API trên **cùng** kho giả với các truy vấn (``--api-host`` mặc định ``127.0.0.1``,
  chưa có xác thực): phần đọc cho dashboard, và đồng ý, gia hạn, đi riêng khi có ``matching``. API đóng khi
  tiến trình dừng, nên không dùng cùng ``--available-now`` nếu còn muốn gọi.
* ``<checkpoint>/writer_generation`` được tạo khi checkpoint còn mới và dùng để tính
  ``update_version``; xóa checkpoint thì lần chạy sau có thế hệ mới, version lớn hơn.
* Trạng thái đã ghi nằm trong repository giả **trong bộ nhớ**: dừng tiến trình là mất, nên chạy lại
  với checkpoint cũ sẽ không còn ``prev_count`` và snapshot trước đó.
* ``--trigger`` là nhịp đọc Kafka, độc lập với cửa sổ nghiệp vụ 15 phút.
* ``--source files --input-dir DIR`` đọc JSON Lines thay Kafka để thử cục bộ.
* ``--available-now`` xử lý hết dữ liệu hiện có rồi dừng, phù hợp khi kiểm tra trên bộ mẫu.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch import published as PB  # noqa: E402
from nyc_taxi_pipeline.pipeline.service import api as API  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import admission as AD  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import alert_publisher as AP  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_spikes as DS  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import ride_matching as RM  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import request_repository as RR  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import traffic_view as TV  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import writer_version as WV  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark, parse_conf  # noqa: E402

REPLAY_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
ALERTS = "alerts"
LIFECYCLE = "lifecycle"
SPIKES = "spikes"
MATCHING = "matching"
ADMISSION = "admission"
QUERIES = (ALERTS, LIFECYCLE, SPIKES, MATCHING, ADMISSION)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bước 2.3: các truy vấn Spark Structured Streaming")
    p.add_argument("--replay-id", help="Mã phiên replay cho chế độ chạy riêng không có cấu hình chung")
    p.add_argument("--config", type=Path, help="Cấu hình replay, Kafka, HDFS và PostgreSQL")
    p.add_argument("--until", help="Chốt đến mốc 15 phút này trong chế độ --config")
    p.add_argument("--source", choices=("kafka", "files"), default="kafka")
    p.add_argument("--kafka-bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default="taxi-events")
    p.add_argument("--starting-offsets", default="earliest", help="Chỉ áp dụng khi checkpoint còn trống")
    p.add_argument("--max-offsets-per-trigger", type=int, help="Giới hạn số sự kiện mỗi micro-batch")
    p.add_argument("--input-dir", help="Thư mục JSON Lines khi --source files")
    p.add_argument("--checkpoint-root", default="checkpoints/replay-counts")
    p.add_argument("--trigger", default="10 seconds", help="Nhịp micro-batch, ví dụ '5 seconds'")
    p.add_argument("--available-now", action="store_true", help="Xử lý hết dữ liệu hiện có rồi dừng")
    p.add_argument("--watermark", default=R.DEFAULT_WATERMARK, help="Độ trễ cho phép theo event time của từng loại. 'none' để tắt (dedupe không giới hạn state)")
    p.add_argument("--baseline-path", help="Thư mục CSV/Parquet do run_batch.py ghi. Bỏ trống = không có baseline")
    p.add_argument("--baseline-scope-id", help="Scope của baseline. Bỏ trống = scope_id của sự kiện")
    p.add_argument("--batch-output", help="Thư mục run_batch.py cycle/watch ghi ra: nạp baseline và gradient đã công bố")
    p.add_argument("--alerts", choices=("kafka", "console"), default="console", help="Đích cảnh báo")
    p.add_argument("--alerts-topic", default=AP.DEFAULT_ALERTS_TOPIC)
    p.add_argument(
        "--queries",
        help="Truy vấn cần chạy, cách nhau bằng dấu phẩy: alerts, lifecycle, spikes, matching, admission",
    )
    p.add_argument("--admission-policy-version", help="admission (bắt buộc): phiên bản chính sách ghi vào ledger")
    p.add_argument("--scope-id", help="scope_id của phiên replay: bắt buộc cho admission; API đọc dùng để tra dữ liệu")
    p.add_argument("--initial-wait-seconds", type=float, default=180, help="matching: hạn chờ ban đầu (mặc định 180)")
    p.add_argument("--extension-seconds", type=float, help="matching (bắt buộc): thời lượng mỗi lần gia hạn")
    p.add_argument("--matching-tick-seconds", type=float, default=1.0, help="matching: nhịp ghép theo giờ thực")
    p.add_argument("--clock-start", help="matching: giờ mô phỏng bắt đầu, ISO 8601 có offset. Bỏ trống = giờ thực")
    p.add_argument("--clock-speed", type=float, default=1.0, help="matching: tốc độ đồng hồ mô phỏng")
    p.add_argument("--clock-wall-start", help="matching: giờ thực ứng với --clock-start, dùng chung với ingestion")
    p.add_argument("--spike-k", type=float, help="spikes (bắt buộc): hệ số k > 1 so với 15 giây trước")
    p.add_argument("--spike-m", type=int, help="spikes (bắt buộc): ngưỡng M >= 0, số request phải lớn hơn M")
    p.add_argument(
        "--spike-grace-seconds",
        type=int,
        default=DS.DEFAULT_GRACE_SECONDS,
        help=f"spikes: chờ dữ liệu đi quá khoảng đang xét bao nhiêu giây, bội của 15 (mặc định {DS.DEFAULT_GRACE_SECONDS})",
    )
    p.add_argument("--zones", help="alerts, lifecycle: mã vùng nhận dòng 0 khi bucket chốt, cách nhau bằng dấu phẩy")
    p.add_argument("--api-port", type=int, help="Mở API HTTP trên kho của tiến trình này (0 = hệ điều hành chọn cổng)")
    p.add_argument("--api-host", default="127.0.0.1", help="Địa chỉ API nghe. API chưa có xác thực")
    p.add_argument("--timeout", type=float, help="Dừng sau N giây (mặc định chạy đến khi bị ngắt)")
    p.add_argument("--report", help="File cục bộ để ghi tổng số liệu chất lượng JSON khi dừng")
    p.add_argument("--master", help="Spark master, ví dụ local[*] hoặc spark://spark-master:7077")
    p.add_argument(
        "--conf",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Cấu hình Spark bổ sung, ví dụ spark.hadoop.dfs.replication=2 cho cụm HDFS hai DataNode",
    )
    args = p.parse_args(argv)
    if args.config:
        if args.source != "kafka" or args.baseline_path or args.batch_output or args.queries:
            p.error("--config dùng Kafka, PostgreSQL và toàn bộ nhánh Stream")
        if args.available_now and args.until:
            p.error("--available-now xử lý backlog, --until chạy theo lịch chốt")
    elif not args.replay_id or args.until:
        p.error("Chế độ chạy riêng cần --replay-id, --until dùng với --config")
    else:
        args.queries = args.queries or ALERTS
    return args


def compact_quality(summary: dict) -> dict:
    """Bản rút gọn để in: bỏ các khóa ``rejected_*``, ``valid_*`` bằng 0. Khóa tổng luôn giữ."""
    return {k: v for k, v in summary.items() if not (k.startswith(("rejected_", "valid_")) and v == 0)}


def selected_queries(text: str) -> list:
    names = {name.strip() for name in text.split(",") if name.strip()}
    if not names or names - set(QUERIES):
        raise SystemExit(f"--queries chỉ nhận {', '.join(QUERIES)}, nhận {text!r}")
    return [name for name in QUERIES if name in names]


def wait_queries(queries: dict, on_progress, timeout) -> dict:
    """Chờ mọi truy vấn. Một truy vấn lỗi (hoặc Ctrl+C) thì dừng các truy vấn còn lại rồi ném lỗi."""

    def wait(name):
        return R.wait_and_log(queries[name], on_progress=on_progress(name), timeout_seconds=timeout)

    if len(queries) == 1:
        return {name: wait(name) for name in queries}
    results = {}
    with ThreadPoolExecutor(max_workers=len(queries)) as pool:
        futures = {pool.submit(wait, name): name for name in queries}
        try:
            for future in as_completed(futures):
                results[futures[future]] = future.result()
        except BaseException:
            for query in queries.values():
                query.stop()
            raise
    return results


def matching_settings(args: argparse.Namespace):
    """(MatchingConfig, hàm tạo đồng hồ). Sai tham số thì thoát trước khi mở Spark."""
    if args.extension_seconds is None:
        raise SystemExit("--queries có matching thì bắt buộc đặt --extension-seconds")
    if args.matching_tick_seconds <= 0:
        raise SystemExit("--matching-tick-seconds phải dương")
    if args.clock_start is None and (args.clock_speed != 1.0 or args.clock_wall_start):
        raise SystemExit("--clock-speed và --clock-wall-start cần --clock-start")
    try:
        config = RM.MatchingConfig(
            extension_duration=timedelta(seconds=args.extension_seconds),
            initial_wait=timedelta(seconds=args.initial_wait_seconds),
        )
        if args.clock_start is None:
            return config, RM.SystemClock
        start = HB.parse_timestamp(args.clock_start, "--clock-start")
        wall = args.clock_wall_start and HB.parse_timestamp(args.clock_wall_start, "--clock-wall-start")
        RM.ScaledClock(start, args.clock_speed, wall)  # kiểm tham số
    except ValueError as error:
        raise SystemExit(f"matching: {error}")
    return config, lambda: RM.ScaledClock(start, args.clock_speed, wall)


def refreshing(loader, sink):
    """Trước mỗi micro-batch nạp bản công bố mới (nếu có --batch-output)."""
    if loader is None:
        return sink

    def refreshed(rows, batch_id):
        loader.refresh()
        sink(rows, batch_id)

    return refreshed


def print_rows(title: str, rows: list) -> None:
    print(f"--- {len(rows)} {title} (repository trong bộ nhớ)")
    for row in rows:
        print(json.dumps(row, ensure_ascii=False, default=lambda value: value.isoformat()))


def create_postgres_consumer(spark, config, store, start, zones, *, batch=None):
    from nyc_taxi_pipeline.pipeline.stream.kafka_replay_consumer import KafkaReplayConsumer
    from nyc_taxi_pipeline.warehouse.batch_repository import PostgresBatchRepository
    from nyc_taxi_pipeline.warehouse.dispatch_repository import DispatchRepository

    batch = batch or PostgresBatchRepository(store, config["baseline_scope_id"])
    return KafkaReplayConsumer(spark, config, store, batch, DispatchRepository(store), start, zones)


def run_scheduled_workers(config, store, matching, match_config, clock, stop):
    from nyc_taxi_pipeline.ingestion.dropoff_simulator import publish_dropoff
    from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
    from nyc_taxi_pipeline.ingestion.kafka_publisher.pickup import publish_pickup
    from nyc_taxi_pipeline.warehouse.schedule_repository import ScheduleRepository

    schedule = ScheduleRepository(store.dsn)
    next_tick = 0.0
    with TaxiPublisher.from_config(config) as publisher:
        while not stop.is_set():
            now = time.monotonic()
            if now >= next_tick:
                RM.matching_tick(matching, clock, match_config)
                next_tick = now + 1
            worked = publish_pickup(schedule, publisher, clock)
            worked = publish_dropoff(schedule, publisher, clock) or worked
            if not worked:
                stop.wait(0.5)


def run_postgres_stream(args):
    from scripts.run_api import create_postgres_server
    from nyc_taxi_pipeline.ingestion.config import dataset_ranges, load_config
    from nyc_taxi_pipeline.ingestion.kafka_publisher import prepare_topics
    from nyc_taxi_pipeline.replay_coordinator import ReplayCutoffs, follow_cutoffs
    from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
    from nyc_taxi_pipeline.warehouse.zone_loader import replay_zones

    config = load_config(args.config)
    store = ReplayStateStore.from_config(config)
    if args.replay_id and args.replay_id != store.replay_id:
        raise SystemExit("--replay-id khác phiên trong cấu hình")
    start = dataset_ranges(config)["replay"][0]
    until = HB.parse_timestamp(args.until, "--until") if args.until else None
    if until and (until <= start or until.timestamp() % 900):
        raise SystemExit("--until phải là mốc 15 phút sau đầu replay")
    store.initialize()
    config_spark = config.get("spark", {})
    zones = replay_zones(store.dsn, config)
    clock = None if args.available_now else store.replay_clock(config)
    stop = threading.Event()
    with store.stream_owner():
        prepare_topics(config["kafka"])
        spark = build_spark("nyc-taxi-postgres-stream", master=args.master or config_spark.get("master"),
                            conf={**config_spark.get("conf", {}), **parse_conf(args.conf)})
        query = server = None
        try:
            stream = create_postgres_consumer(spark, config, store, start, zones)
            query = stream.start(available_now=args.available_now)
            if args.api_port is not None:
                server = create_postgres_server(
                    config, store, host=args.api_host, port=args.api_port, repository=stream.repository,
                    matching=stream.matching, clock=clock, zones=zones,
                )
                threading.Thread(target=server.serve_forever, daemon=True).start()
            if args.available_now:
                query.awaitTermination() if args.timeout is None else query.awaitTermination(args.timeout)
                return 0
            with ThreadPoolExecutor(1) as workers:
                worker = workers.submit(run_scheduled_workers, config, store, stream.matching,
                                        RM.MatchingConfig.from_replay_config(config), clock, stop)

                def check_workers(_sealed):
                    if worker.done():
                        worker.result()
                        raise RuntimeError("Scheduled workers stopped")

                try:
                    follow_cutoffs(ReplayCutoffs(config, store, start), stream, clock, query,
                                   until=until, on_tick=check_workers, timeout=args.timeout)
                finally:
                    stop.set()
        except KeyboardInterrupt:
            return 0
        finally:
            if server:
                server.shutdown()
                server.server_close()
            if query and query.isActive:
                query.stop()
            spark.stop()
    return 0


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    if args.config:
        logging.getLogger("kafka").setLevel(logging.WARNING)
        from nyc_taxi_pipeline.ingestion.config import load_config
        if load_config(args.config).get("topology") == "parallel":
            from run_q1 import main as run_accepted_query
            arguments = ["query","--config",str(args.config)]
            if args.available_now:
                arguments.append("--available-now")
            return run_accepted_query(arguments) or 0
        return run_postgres_stream(args)
    log = logging.getLogger("run_stream")

    if not REPLAY_ID_PATTERN.match(args.replay_id):
        raise SystemExit("--replay-id chỉ gồm chữ, số, '.', '_' hoặc '-' (tối đa 128 ký tự)")
    if args.source == "files" and not args.input_dir:
        raise SystemExit("--source files cần --input-dir")
    watermark = None if args.watermark.lower() == "none" else args.watermark
    queries = selected_queries(args.queries)
    checkpoint_root = args.checkpoint_root.rstrip("/")
    checkpoints = {
        ALERTS: f"{checkpoint_root}/{args.replay_id}",
        LIFECYCLE: f"{checkpoint_root}/_lifecycle/{args.replay_id}",
        SPIKES: f"{checkpoint_root}/_spikes/{args.replay_id}",
        MATCHING: f"{checkpoint_root}/_matching/{args.replay_id}",
        ADMISSION: f"{checkpoint_root}/_admission/{args.replay_id}",
    }
    if ADMISSION in queries:
        if not args.admission_policy_version or not args.scope_id:
            raise SystemExit("--queries có admission thì bắt buộc đặt --admission-policy-version và --scope-id")
        if args.source != "kafka":
            raise SystemExit("admission cần metadata Kafka (topic, partition, offset): chỉ chạy với --source kafka")
        admission_delay = TV.parse_delay(watermark) if watermark else None
    if MATCHING in queries:
        matching_config, make_clock = matching_settings(args)
    spike_args = {"k": args.spike_k, "M": args.spike_m, "grace_seconds": args.spike_grace_seconds}
    if SPIKES in queries:
        if args.spike_k is None or args.spike_m is None:
            raise SystemExit("--queries có spikes thì bắt buộc đặt --spike-k và --spike-m (không có giá trị mặc định)")
        try:
            DS.SpikeConfig(writer_generation=0, **spike_args)
        except ValueError as error:
            raise SystemExit(f"--spike-k / --spike-m / --spike-grace-seconds: {error}")
    delay, zones = None, tuple(int(z) for z in (args.zones or "").split(",") if z.strip())
    if LIFECYCLE in queries or ALERTS in queries:
        delay = TV.parse_delay(watermark) if watermark else None
        if delay is None:
            log.warning("--watermark none: không chốt bucket và cửa sổ nào")
        if not zones:
            log.warning("Không có --zones: bucket chốt không có dòng 0 cho vùng không có sự kiện")

    spark = build_spark(f"nyc-taxi-replay-counts-{args.replay_id}", master=args.master, conf=parse_conf(args.conf))
    # Mọi truy vấn dùng chung một kho (alerts và lifecycle cùng ghi stream_window_counts).
    if SPIKES in queries:
        repository = DS.InMemorySpikeRepository()
    elif LIFECYCLE in queries:
        repository = TV.InMemoryTrafficRepository()
    else:
        repository = RR.InMemoryStreamRepository()
    publisher = None
    loader = None
    if args.batch_output:
        loader = PB.BatchOutputLoader(spark, args.batch_output, repository)
        loader.refresh()
    if ALERTS in queries or SPIKES in queries:
        publisher = (
            AP.KafkaAlertPublisher(spark, args.kafka_bootstrap, args.alerts_topic)
            if args.alerts == "kafka"
            else AP.ConsoleAlertPublisher()
        )
        if args.api_port is not None:
            publisher = AP.RecordingPublisher(publisher, repository)  # API đọc lại cảnh báo đã ack
    if ALERTS in queries:
        if args.baseline_path:
            rows = RR.load_baseline_rows(spark, args.baseline_path)
            repository.load_baselines(rows)
            log.info("Đã nạp %d dòng baseline, scope: %s", len(rows), repository.baseline_scopes())
            if args.baseline_scope_id and args.baseline_scope_id not in repository.baseline_scopes():
                log.warning("Không có baseline nào cho --baseline-scope-id=%s", args.baseline_scope_id)
        elif not args.batch_output:
            log.warning("Không có --baseline-path hay --batch-output: chỉ đếm và ghi tổng, không phát cảnh báo baseline")

    if args.source == "kafka":
        raw = R.read_kafka_events(
            spark, args.kafka_bootstrap, args.topic, args.starting_offsets, args.max_offsets_per_trigger
        )
    else:
        raw = R.read_jsonl_events(spark, args.input_dir)

    suffix = args.replay_id.replace("-", "_").replace(".", "_")
    running = {}
    matching_repository, matching_loop, clock = None, None, None
    admission_repository = None
    if MATCHING in queries:  # kho điều phối riêng, tạo trước để API dùng chung
        if args.clock_start is None:
            log.warning("matching dùng giờ thực: request của dữ liệu quá khứ sẽ hết hạn ngay")
        clock = make_clock()
        matching_repository = RM.InMemoryMatchingRepository()
    server = None
    if args.api_port is not None:
        # Mở trước các truy vấn: cổng bận thì dừng ngay, chưa đụng checkpoint.
        dispatch = matching_repository and API.DispatchService(matching_repository, clock, matching_config)
        reads = API.ReadService(
            repository, replay_id=args.replay_id, scope_id=args.scope_id,
            baseline_scope_id=args.baseline_scope_id, zones=zones, refresh=loader and loader.refresh,
        )
        if args.api_host not in ("127.0.0.1", "localhost", "::1"):
            log.warning("API nghe %s và chưa có xác thực: ai tới được địa chỉ này đều điều phối được", args.api_host)
        server, _ = API.start_server(dispatch, args.api_host, args.api_port, reads=reads)
        log.info("API: http://%s:%d", args.api_host, server.server_address[1])
    for name in queries:
        checkpoint = checkpoints[name]
        if name == ADMISSION:
            admission_repository = AD.InMemoryAdmissionRepository()
            config = AD.AdmissionConfig(args.admission_policy_version, args.scope_id, admission_delay)
            running[name] = AD.start_admission(
                AD.build_admission_events(raw, args.replay_id),
                AD.admission_sink(admission_repository, config),
                checkpoint_location=checkpoint,
                trigger_interval=args.trigger,
                available_now=args.available_now,
                query_name=f"admission_{suffix}",
            )
            continue
        if name == MATCHING:
            # Không dùng writer_generation vì mọi thao tác theo trạng thái.
            running[name] = RM.start_matching(
                RM.build_matching_events(raw, args.replay_id, watermark=watermark),
                RM.matching_sink(matching_repository, clock, matching_config),
                checkpoint_location=checkpoint,
                trigger_interval=args.trigger,
                available_now=args.available_now,
                query_name=f"matching_{suffix}",
            )
            matching_loop = RM.MatchingLoop(
                matching_repository, clock, matching_config, args.matching_tick_seconds
            ).start()
            continue
        writer_generation = WV.load_writer_generation(spark, checkpoint)
        log.info("%s: writer_generation=%d (checkpoint %s)", name, writer_generation, checkpoint)
        if name == ALERTS:
            config = DA.AlertConfig(
                writer_generation=writer_generation, baseline_scope_id=args.baseline_scope_id,
                watermark_delay=delay, zones=zones,
            )
            running[name] = DA.start_replay_counts(
                DA.build_replay_counts(raw, args.replay_id, watermark=watermark),
                refreshing(loader, DA.alert_sink(repository, publisher, config)),
                checkpoint_location=checkpoint,
                trigger_interval=args.trigger,
                available_now=args.available_now,
                query_name=f"replay_counts_{suffix}",
            )
        elif name == SPIKES:
            config = DS.SpikeConfig(writer_generation=writer_generation, **spike_args)
            requests = R.route_events(raw, args.replay_id, watermark=watermark).requests
            running[name] = DS.start_spike_alerts(
                DS.count_request_buckets(requests),
                DS.spike_sink(repository, publisher, config),
                checkpoint_location=checkpoint,
                trigger_interval=args.trigger,
                available_now=args.available_now,
                query_name=f"spike_alerts_{suffix}",
            )
        else:
            config = TV.LifecycleConfig(writer_generation=writer_generation, watermark_delay=delay, zones=zones)
            running[name] = TV.start_lifecycle_counts(
                TV.build_lifecycle_events(raw, args.replay_id, watermark=watermark),
                TV.lifecycle_sink(repository, config),
                checkpoint_location=checkpoint,
                trigger_interval=args.trigger,
                available_now=args.available_now,
                query_name=f"lifecycle_counts_{suffix}",
            )
    log.info("Đã khởi động stream replay_id=%s, truy vấn=%s, alerts=%s", args.replay_id, queries, args.alerts)

    def on_progress(name):
        def report_progress(summary):
            if summary.get("input_rows") or summary.get("duplicates_dropped") or summary.get("late_rows_dropped"):
                log.info(
                    "chất lượng micro-batch (%s): %s", name, json.dumps(compact_quality(summary), ensure_ascii=False)
                )

        return report_progress

    summaries = {}
    try:
        summaries = wait_queries(running, on_progress, args.timeout)
    except KeyboardInterrupt:
        log.info("Nhận Ctrl+C, đang dừng stream. Checkpoint được giữ để chạy tiếp.")
        for query in running.values():
            query.stop()
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if matching_loop is not None:
            matching_loop.stop()
        per_query = {
            name: {**compact_quality(R.total_quality(summaries.get(name, []))), "checkpoint": checkpoints[name]}
            for name in queries
        }
        if queries == [ALERTS]:  # giữ định dạng cũ
            totals = per_query[ALERTS]
            totals.update(replay_id=args.replay_id, checkpoint=totals.pop("checkpoint"))
        else:
            totals = {"replay_id": args.replay_id, "queries": per_query}
        report = json.dumps(totals, ensure_ascii=False, indent=2)
        print(report)
        if args.report:
            Path(args.report).write_text(report + "\n", encoding="utf-8")
        print_rows("ô đã ghi", repository.written_windows())
        if admission_repository is not None:
            ledger = admission_repository.list_admissions(args.replay_id)
            totals_by = {}
            for entry in ledger:
                label = f"{entry['decision']}/{entry['reason']}"
                totals_by[label] = totals_by.get(label, 0) + 1
            watermark_at, _ = admission_repository.read_admission_watermark(args.replay_id)
            print(f"--- {len(ledger)} dòng admission: {json.dumps(totals_by, sort_keys=True)}; "
                  f"watermark {watermark_at and watermark_at.isoformat()}")
        if matching_repository is not None:
            views = matching_repository.list_requests(args.replay_id)
            states = {s: sum(v["state"] == s for v in views) for s in sorted({v["state"] for v in views})}
            print(f"--- {len(views)} request điều phối theo trạng thái: {json.dumps(states)}")
            print_rows("trip", matching_repository.list_trips(args.replay_id))
        if SPIKES in queries:
            buckets = repository.written_spike_buckets(args.replay_id)
            print(f"--- {len(buckets)} bucket 15 giây trong kho")
            print_rows("bucket đã cảnh báo spike", [b for b in buckets if b["alert_id"]])
        if LIFECYCLE in queries:
            minutes = repository.read_minute_counts(args.replay_id)
            print(f"--- {len(minutes)} dòng phút trong kho")
            print_rows("dòng phút có số đếm khác 0", [r for r in minutes if any(r[c] for c in TV.MINUTE_COUNTS)])
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
