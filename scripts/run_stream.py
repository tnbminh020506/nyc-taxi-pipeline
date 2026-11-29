# Bước 2.3 | Mạnh | Điểm chạy Spark Structured Streaming.
#
# Đầu vào
# - Cấu hình Spark và Kafka, replay_id, checkpoint, nhịp trigger, baseline của Batch 1 và đích cảnh báo.
#
# Đầu ra
# - Cảnh báo baseline (Kafka taxi-alerts hoặc console), tổng request theo vùng/cửa sổ và log chất lượng.
#
# Yêu cầu
# - Gọi pipeline/stream/router.py và demand_alerts.py. Kho thật chưa có nên ghi vào bộ nhớ.
#
# TODO (thiết kế 18/11): router.py đã tách ba nhánh (RoutedStreams). Hiện chỉ chạy Stream 1 (đếm request,
# cảnh báo baseline). Chờ repository của warehouse/ để ghi stream_window_counts.
"""Chạy Stream 1: đếm request, cảnh báo vượt baseline, ghi tổng sau khi cảnh báo được ack.

Ví dụ (khởi động trước khi Chính phát replay)::

    python scripts/run_stream.py --replay-id demo-01 \
        --kafka-bootstrap localhost:9092 --topic taxi-events \
        --baseline-path hdfs://namenode:9000/taxi/processed/baseline \
        --baseline-scope-id history-2025-q1 \
        --alerts kafka --alerts-topic taxi-alerts \
        --checkpoint-root hdfs://namenode:9000/taxi/checkpoints/replay-counts

* Checkpoint của phiên nằm tại ``<checkpoint-root>/<replay-id>``. Chạy lại cùng ``--replay-id``
  thì đọc tiếp từ checkpoint. Muốn demo lại từ đầu thì dùng ``--replay-id`` mới.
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
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nyc_taxi_pipeline.pipeline.stream import alert_publisher as AP  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import demand_alerts as DA  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import request_repository as RR  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import router as R  # noqa: E402
from nyc_taxi_pipeline.pipeline.stream import writer_version as WV  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark, parse_conf  # noqa: E402

REPLAY_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bước 2.3: Stream 1 cảnh báo baseline bằng Spark Structured Streaming")
    p.add_argument("--replay-id", required=True, help="Mã phiên replay đã chốt với Chính")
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
    p.add_argument("--alerts", choices=("kafka", "console"), default="console", help="Đích cảnh báo")
    p.add_argument("--alerts-topic", default=AP.DEFAULT_ALERTS_TOPIC)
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
    return p.parse_args(argv)


def compact_quality(summary: dict) -> dict:
    """Bản rút gọn để in: bỏ các khóa ``rejected_*``, ``valid_*`` bằng 0. Khóa tổng luôn giữ."""
    return {k: v for k, v in summary.items() if not (k.startswith(("rejected_", "valid_")) and v == 0)}


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    log = logging.getLogger("run_stream")

    if not REPLAY_ID_PATTERN.match(args.replay_id):
        raise SystemExit("--replay-id chỉ gồm chữ, số, '.', '_' hoặc '-' (tối đa 128 ký tự)")
    if args.source == "files" and not args.input_dir:
        raise SystemExit("--source files cần --input-dir")
    watermark = None if args.watermark.lower() == "none" else args.watermark
    checkpoint = f"{args.checkpoint_root.rstrip('/')}/{args.replay_id}"

    spark = build_spark(f"nyc-taxi-replay-counts-{args.replay_id}", master=args.master, conf=parse_conf(args.conf))
    repository = RR.InMemoryStreamRepository()
    if args.baseline_path:
        rows = RR.load_baseline_rows(spark, args.baseline_path)
        repository.load_baselines(rows)
        log.info("Đã nạp %d dòng baseline, scope: %s", len(rows), repository.baseline_scopes())
        if args.baseline_scope_id and args.baseline_scope_id not in repository.baseline_scopes():
            log.warning("Không có baseline nào cho --baseline-scope-id=%s", args.baseline_scope_id)
    else:
        log.warning("Không có --baseline-path: chỉ đếm và ghi tổng, không phát cảnh báo")
    publisher = (
        AP.KafkaAlertPublisher(spark, args.kafka_bootstrap, args.alerts_topic)
        if args.alerts == "kafka"
        else AP.ConsoleAlertPublisher()
    )

    if args.source == "kafka":
        raw = R.read_kafka_events(
            spark, args.kafka_bootstrap, args.topic, args.starting_offsets, args.max_offsets_per_trigger
        )
    else:
        raw = R.read_jsonl_events(spark, args.input_dir)

    counts = DA.build_replay_counts(raw, args.replay_id, watermark=watermark)
    writer_generation = WV.load_writer_generation(spark, checkpoint)
    log.info("writer_generation=%d (checkpoint %s)", writer_generation, checkpoint)
    config = DA.AlertConfig(writer_generation=writer_generation, baseline_scope_id=args.baseline_scope_id)
    query = DA.start_replay_counts(
        counts,
        DA.alert_sink(repository, publisher, config),
        checkpoint_location=checkpoint,
        trigger_interval=args.trigger,
        available_now=args.available_now,
        query_name=f"replay_counts_{args.replay_id}".replace("-", "_").replace(".", "_"),
    )
    log.info("Đã khởi động stream replay_id=%s, checkpoint=%s, alerts=%s", args.replay_id, checkpoint, args.alerts)

    def on_progress(summary):
        if summary.get("input_rows") or summary.get("duplicates_dropped") or summary.get("late_rows_dropped"):
            log.info("chất lượng micro-batch: %s", json.dumps(compact_quality(summary), ensure_ascii=False))

    summaries = []
    try:
        summaries = R.wait_and_log(query, on_progress=on_progress, timeout_seconds=args.timeout)
    except KeyboardInterrupt:
        log.info("Nhận Ctrl+C, đang dừng stream. Checkpoint được giữ để chạy tiếp.")
        query.stop()
    finally:
        totals = compact_quality(R.total_quality(summaries))
        totals["replay_id"] = args.replay_id
        totals["checkpoint"] = checkpoint
        report = json.dumps(totals, ensure_ascii=False, indent=2)
        print(report)
        if args.report:
            Path(args.report).write_text(report + "\n", encoding="utf-8")
        written = repository.written_windows()
        print(f"--- {len(written)} ô đã ghi (repository trong bộ nhớ)")
        for row in written:
            print(json.dumps(row, ensure_ascii=False, default=lambda value: value.isoformat()))
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
