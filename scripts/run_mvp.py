"""Start and coordinate the V2 parallel NYC Taxi Pipeline (demo, live, or one-command E2E)."""

import argparse
import logging
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "src")]

from nyc_taxi_pipeline.ingestion.config import dataset_ranges, load_config
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.ingestion.kafka_publisher import TaxiPublisher
from nyc_taxi_pipeline.ingestion.replay import iter_requests, publish_replay
from nyc_taxi_pipeline.replay_coordinator import WINDOW
from nyc_taxi_pipeline.warehouse.connection import parse_iso_timestamp

LOG = logging.getLogger(__name__)


def run_replay(config, store, clock, manifest_uri, stop, progress=None, until=None):
    if store.get("run", "replay_done"):
        return
    with TaxiPublisher.from_config(config) as publisher, WebHDFS(config) as hdfs:
        source = iter_requests(hdfs, manifest_uri, store.replay_id, store.scope_id,
                               seed=config["replay"]["coordinate_seed"])
        if progress:
            from itertools import takewhile
            if not publisher.producer.partitions_for(publisher.topic):
                raise RuntimeError("Replay producer could not load the raw topic")
            if until:
                source = takewhile(lambda e: parse_iso_timestamp(e["event_at"]) < until, source)
        count = publish_replay(source, publisher, clock, stop=stop, progress=progress)
    if not stop.is_set():
        store.put("run", [("replay_done", {"request_count": count}, None, None)])


def e2e_config(base, start, duration, speed):
    """Give all workers the same replay bounds and fresh Kafka/warehouse identities."""
    config = load_config(base)
    if config.get("topology") != "parallel" or config.get("mode") != "demo":
        raise ValueError("E2E requires a parallel demo configuration")
    if config.get("source", {}).get("kind") != "tlc_parquet":
        raise ValueError("E2E requires source.kind=tlc_parquet")
    if not all(math.isfinite(x) and x > 0 for x in (duration, speed)):
        raise ValueError("--duration and --speed must be finite positive numbers")
    ranges = dataset_ranges(config)
    origin = ranges["replay"][0]
    start = start.astimezone(timezone.utc) if start else origin
    end = start + timedelta(seconds=duration * speed)
    if end <= start:
        raise ValueError("The simulation interval must be at least one microsecond")

    zone = ZoneInfo(config["business_timezone"])
    # Keep the configured gap in local calendar time, including across DST.
    anchor = start - (start - origin) % WINDOW
    shift = anchor.astimezone(zone) - origin.astimezone(zone)
    first, last = ranges["history"]
    history = (first.astimezone(zone) + shift).astimezone(timezone.utc)
    tag = f"tlc-{datetime.now(timezone.utc):%Y%m%d-%H%M%S}-{uuid4().hex[:8]}"

    def interval(left, right):
        return {"range_start": left.isoformat(), "range_end": right.isoformat()}

    # Store only the overrides, never a copy of the base DSNs or secrets.
    settings = {
        "ingestion_config": str(base.resolve()), "workspace_root": str(config["_root"]),
        "datasets": {"history": interval(history, history + (last - first)), "replay": interval(start, end)},
        "clock": {"simulation_start": start.isoformat(), "speed": speed},
        "replay": {"scope_id": tag, "replay_id": tag}, "baseline_scope_id": "history-" + tag,
        "kafka": {"topic": "raw." + tag, "accepted_topic": "accepted." + tag,
                  "state_topic": "state." + tag, "alerts_topic": "alerts." + tag},
        "archive": {"group_id": "archive." + tag},
        "q1": {"checkpoint": None},  # Derive the checkpoint from the new scope, even with a custom base.
    }
    # The example version labels the original monthly files. Keep custom version strings intact.
    if config["source"].get("source_version") == origin.astimezone(zone).strftime("%Y-%m"):
        first_month = history.astimezone(zone).strftime("%Y-%m")
        last_month = (end - timedelta(microseconds=1)).astimezone(zone).strftime("%Y-%m")
        settings["source"] = {"source_version": "..".join(sorted({first_month, last_month}))}
    path = ROOT / "output" / "runs" / tag / "config.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
    LOG.info("E2E %s | TLC %s to %s | %g seconds at %gx", tag, start.astimezone(zone),
             end.astimezone(zone), duration, speed)
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="Base YAML (E2E default: configs/parallel.example.yaml)")
    parser.add_argument("--manifest", help="Reuse a pinned HDFS v2 manifest")
    parser.add_argument("--until", type=parse_iso_timestamp, help="Stop after this scheduled 15-minute cutoff")
    parser.add_argument("--e2e", action="store_true", help="Run a fresh TLC demo automatically when READY")
    parser.add_argument("--start", type=parse_iso_timestamp, help="E2E replay start, ISO 8601 with UTC offset")
    parser.add_argument("--duration", type=float, help="E2E wall seconds after READY (default 360)")
    parser.add_argument("--speed", type=float, help="E2E simulation speed (default 20)")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    for name in ("kafka", "py4j"):
        logging.getLogger(name).setLevel(logging.WARNING)
    if args.e2e:
        if args.manifest or args.until:
            parser.error("Use --start, --duration and --speed instead of --manifest or --until with --e2e")
        try:
            args.config = e2e_config(args.config or ROOT / "configs/parallel.example.yaml", args.start,
                                     360 if args.duration is None else args.duration,
                                     20 if args.speed is None else args.speed)
        except (ValueError, OverflowError) as error:
            parser.error(str(error))
    elif not args.config or any(x is not None for x in (args.start, args.duration, args.speed)):
        parser.error("Provide --config for manual execution, or --e2e for --start, --duration and --speed")
    config = load_config(args.config)
    start, end = dataset_ranges(config)["replay"]
    if args.e2e:
        args.until = end
    elif start.timestamp() % 900 or (args.until and (args.until <= start or args.until.timestamp() % 900)):
        parser.error("Replay start and --until must be on the 15-minute grid, with --until after start")
    if config.get("topology") != "parallel":
        parser.error("V2 runtime requires topology: parallel (e.g. configs/parallel.example.yaml)")
    from scripts.parallel_runtime import run as parallel_run

    return parallel_run(config, args.config.resolve(), start, args.manifest, args.until, auto_start=args.e2e)


if __name__ == "__main__":
    raise SystemExit(main())
