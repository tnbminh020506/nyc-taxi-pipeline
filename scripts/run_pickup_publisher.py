"""Run the pickup publisher over the warehouse's committed outbox."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nyc_taxi_pipeline.ingestion.kafka_publisher.__main__ import main


if __name__ == "__main__":
    main()
