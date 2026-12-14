"""Start one target dispatch worker."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from nyc_taxi_pipeline.pipeline.dispatch_worker import main

if __name__ == "__main__":
    main()
