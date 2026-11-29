# Bước 2.2 | Mạnh | Điểm chạy Spark Batch.
#
# Đầu vào
# - Cấu hình Spark, manifest v2 có mục history, scope_id, batch_version, cutoff và đích xuất kết quả.
#
# Đầu ra
# - Hai baseline đã stage (chưa công bố) ghi ra file, kèm trạng thái B1 và báo cáo chất lượng.
#
# Yêu cầu
# - Gọi pipeline/batch/historical_baseline.py. Kho thật chưa có nên stage vào bộ nhớ.
#
# TODO (thiết kế 18/11): điểm chạy đích là pipeline/batch/orchestrator.py, chạy ba batch
# rồi tổng hợp cuối (docs/guide/pipeline/09-batch-summary.md). Hiện chỉ chạy Batch 1.
"""Tính hai baseline (``all_days``, ``same_weekday``) từ manifest history.

Ví dụ::

    python scripts/run_batch.py \
        --manifest hdfs://namenode:9000/taxi/manifests/<publication_id>.json \
        --scope-id history-2025-q1 --batch-version b1-001 \
        --cutoff 2025-03-31T00:00:00-04:00 --applies-on 2025-03-31 \
        --history-days 28 --history-weeks 4 \
        --output hdfs://namenode:9000/taxi/processed/baseline

Đầu ra mặc định là CSV có header (một file ``part-*.csv`` trong thư mục ``--output``) với các cột
của bảng ``historical_baseline``. JSON gồm trạng thái B1 và ``quality`` được in ra, ghi thêm vào
``--report`` nếu có. ``insufficient_data`` không phải lỗi nên mã thoát vẫn là 0.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nyc_taxi_pipeline.pipeline.batch import historical_baseline as HB  # noqa: E402
from nyc_taxi_pipeline.pipeline.batch.staging import InMemoryStagingRepository  # noqa: E402
from nyc_taxi_pipeline.pipeline.spark_session import build_spark, parse_conf  # noqa: E402


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Bước 2.2: Batch 1, hai baseline lịch sử")
    p.add_argument("--manifest", required=True, help="URI file manifest v2 (hdfs://... hoặc đường dẫn cục bộ)")
    p.add_argument("--scope-id", required=True, help="Phạm vi dữ liệu được tính")
    p.add_argument("--batch-version", required=True, help="Phiên bản của lần chạy; stage lại cùng version thì thay thế")
    p.add_argument("--cutoff", required=True, help="Mốc chốt dữ liệu, ISO 8601 có offset")
    p.add_argument(
        "--applies-on",
        action="append",
        default=[],
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Ngày áp dụng (giờ New York). Lặp lại được. Bỏ trống = ngày của --cutoff",
    )
    p.add_argument("--history-days", type=int, help="all_days: số ngày trước ngày áp dụng. Bỏ trống = mọi ngày")
    p.add_argument("--history-weeks", type=int, help="same_weekday: số tuần trước. Bỏ trống = mọi tuần")
    p.add_argument("--output", required=True, help="Thư mục đầu ra, bị ghi đè mỗi lần chạy")
    p.add_argument("--format", choices=("csv", "parquet"), default="csv", help="Định dạng đầu ra (mặc định csv)")
    p.add_argument(
        "--coverage",
        action="append",
        default=[],
        metavar="START/END",
        help="Khoảng cửa sổ đã xác nhận độ phủ, có offset. Lặp lại được. Bỏ trống = coverage trong manifest.",
    )
    p.add_argument("--zones", help="Mã vùng cách nhau bằng dấu phẩy. Bỏ trống = zone_lookup, rồi vùng có trong dữ liệu")
    p.add_argument("--report", help="File cục bộ để ghi báo cáo JSON")
    p.add_argument("--master", help="Spark master, ví dụ local[*] hoặc spark://spark-master:7077")
    p.add_argument(
        "--conf",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="Cấu hình Spark bổ sung, ví dụ spark.hadoop.dfs.replication=2 cho cụm HDFS hai DataNode",
    )
    p.add_argument("--show", type=int, default=0, help="In N dòng kết quả đầu tiên")
    return p.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    log = logging.getLogger("run_batch")

    config = HB.BaselineConfig(
        scope_id=args.scope_id,
        batch_version=args.batch_version,
        cutoff=HB.parse_timestamp(args.cutoff, "--cutoff"),
        applies_on=tuple(args.applies_on),
        history_days=args.history_days,
        history_weeks=args.history_weeks,
    )
    coverage = [HB.parse_time_range(c) for c in args.coverage]
    zones = [int(z) for z in args.zones.split(",") if z.strip()] if args.zones else None
    repository = InMemoryStagingRepository()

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
    report = json.dumps(summary, ensure_ascii=False, indent=2)
    print(report)
    if args.report:
        Path(args.report).write_text(report + "\n", encoding="utf-8")
    log.info("B1 %s: đã stage và ghi %d dòng vào %s (chưa công bố)", result.status, len(staged), args.output)
    return 0


if __name__ == "__main__":
    sys.exit(main())
