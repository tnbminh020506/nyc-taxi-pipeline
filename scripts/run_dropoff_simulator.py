"""Run the dropoff simulator over the warehouse's durable schedule."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nyc_taxi_pipeline.ingestion.dropoff_simulator.__main__ import main


if __name__ == "__main__":
    main()
