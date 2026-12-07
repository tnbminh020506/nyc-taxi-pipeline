"""Command for ingestion/hdfs_store; see docs/ingestion-report.md."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nyc_taxi_pipeline.ingestion.hdfs_store.__main__ import main

if __name__ == "__main__":
    raise SystemExit(main())
