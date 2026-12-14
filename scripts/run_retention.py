"""Preview or apply operational retention for the configured MVP replay."""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nyc_taxi_pipeline.ingestion.config import load_config
from nyc_taxi_pipeline.warehouse.replay_state import ReplayStateStore
from nyc_taxi_pipeline.warehouse.retention import cleanup_operational_data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--cutoff", required=True, help="ISO 8601 timestamp with offset")
    parser.add_argument("--min-age-seconds", type=int, default=0)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    if args.min_age_seconds < 0:
        parser.error("--min-age-seconds must be nonnegative")
    config = load_config(args.config)
    result = cleanup_operational_data(
        ReplayStateStore.from_config(config).dsn,
        analytics_dsn=ReplayStateStore.from_config(config,"olap").dsn if config.get("topology")=="parallel" else None,
        scope_id=config["replay"]["scope_id"],
        replay_id=config["replay"]["replay_id"], cutoff=args.cutoff, min_trip_age_seconds=args.min_age_seconds,
        dry_run=not args.apply,
    )
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
