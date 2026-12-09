# Sơ đồ · Điểm chạy API đọc độc lập.
# Guide: docs/guide/pipeline/06-service-api.md
#
# Đầu vào
# - Thư mục bản công bố do run_batch.py cycle hoặc watch ghi ra.
#
# Đầu ra
# - API HTTP chỉ đọc dữ liệu batch.
#
# TODO: bản demo trên kho giả trong bộ nhớ. Kho thật thuộc warehouse/ (Bảo); khi đó API đọc thẳng PostgreSQL
# và mở được cả phần điều phối. Hiện muốn gửi đồng ý, gia hạn, đi riêng thì dùng run_stream.py --api-port.
"""Chạy API **chỉ đọc** trên dữ liệu batch đã công bố.

Ví dụ::

    python scripts/run_api.py --batch-output hdfs://namenode:9000/taxi/processed/published --api-port 8080

Phục vụ ``baselines``, ``trend``, ``daily-pickups`` và ``batch-runs`` (bảng endpoint ở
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
    p = argparse.ArgumentParser(description="API chỉ đọc trên bản công bố của batch (demo)")
    p.add_argument("--batch-output", required=True, help="Thư mục run_batch.py cycle/watch ghi ra")
    p.add_argument("--replay-id", help="Chỉ phục vụ phiên này. Bỏ trống = nhận mọi replay_id trong đường dẫn")
    p.add_argument("--scope-id", help="Scope của phiên. Bỏ trống = scope duy nhất trong các bản đã công bố")
    p.add_argument("--baseline-scope-id", help="Scope của baseline, nếu khác scope của phiên")
    p.add_argument("--api-port", type=int, default=8080, help="Cổng (0 = hệ điều hành chọn)")
    p.add_argument("--api-host", default="127.0.0.1", help="Địa chỉ nghe. API chưa có xác thực")
    p.add_argument("--master", help="Spark master, ví dụ local[*]")
    p.add_argument("--conf", action="append", default=[], metavar="KEY=VALUE", help="Cấu hình Spark bổ sung")
    return p.parse_args(argv)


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


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    log = logging.getLogger("run_api")
    spark = build_spark("nyc-taxi-read-api", master=args.master, conf=parse_conf(args.conf))
    try:
        server = create_server(args, spark)
        log.info("API chỉ đọc: http://%s:%d", args.api_host, server.server_address[1])
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            log.info("Nhận Ctrl+C, đóng API")
        finally:
            server.server_close()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
