"""Consume raw Kafka events and publish durable Admission decisions."""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.pipeline.spark_session import build_spark
from nyc_taxi_pipeline.pipeline.stream.partitioned_admission import start
from nyc_taxi_pipeline.pipeline.stream.router import monitor_stream


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--available-now", action="store_true")
    args = parser.parse_args()
    config = load_config(args.config)
    spark = build_spark("taxi-admission", **config.get("spark", {}))
    try:
        query = start(spark, config, available_now=args.available_now)
        if os.getenv("TAXI_READY_DIR"):
            from nyc_taxi_pipeline.shared.clock import worker_ready
            query.processAllAvailable()
            worker_ready()
        monitor_stream(query, "admission")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
