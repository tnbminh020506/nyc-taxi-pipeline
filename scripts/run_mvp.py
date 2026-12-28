"""Start and coordinate the V2 parallel NYC Taxi Pipeline (demo, live, or one-command E2E)."""

import argparse
import json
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


def _fixture_key(event: dict) -> bytes | None:
    replay_id = event.get("replay_id")
    entity_id = event.get("trip_id") or event.get("request_id") or event.get("event_id")
    if isinstance(replay_id, str) and replay_id and isinstance(entity_id, str) and entity_id:
        return json.dumps([replay_id, entity_id], separators=(",", ":")).encode("utf-8")
    return None


def _publish_fixture_replay(fixture_dir: Path, config, store, publisher, clock, stop, progress=None, until=None, filename="events.jsonl"):
    """Replay events from a fixture's events.jsonl (including malformed/foreign/future edge-case lines)."""
    events_file = fixture_dir / filename
    if not events_file.exists():
        raise FileNotFoundError(f"Fixture events file not found: {events_file}")
    fixture_name = fixture_dir.name
    ack_timeout = getattr(publisher, "ack_timeout_seconds", 30)
    count = 0
    max_frontier = None
    for raw_line in events_file.read_text(encoding="utf-8").splitlines():
        if stop.is_set():
            break
        line = raw_line.strip()
        if not line:
            continue
        try:
            event = json.loads(line)
        except ValueError:
            # Intentional malformed JSON edge case (e.g., case-07): send raw bytes to Kafka for Admission quarantine.
            publisher.producer.send(publisher.topic, value=line.encode("utf-8")).get(timeout=ack_timeout)
            count += 1
            continue
        if isinstance(event, dict):
            # Rewrite scope/replay to this run's IDs, preserving intentional foreign_scope tests.
            if event.get("scope_id") == fixture_name:
                event["scope_id"] = store.scope_id
            if event.get("replay_id") == fixture_name:
                event["replay_id"] = store.replay_id
            ev_at = None
            if event.get("event_at"):
                try:
                    ev_at = parse_iso_timestamp(event["event_at"])
                except ValueError:
                    ev_at = None
            is_future_outlier = ev_at is not None and until is not None and ev_at > until + timedelta(hours=1)
            # Advance replay frontier BEFORE waiting on clock so supervisor can transition WARMING_UP -> READY -> RUNNING.
            if progress and ev_at is not None and not is_future_outlier:
                capped = min(ev_at, until) if until is not None else ev_at
                if max_frontier is None or capped > max_frontier:
                    max_frontier = capped
                    progress(capped)
            # Pace normal events on the replay clock (clamping to `until` because SharedClock caps at `until`);
            # send future outliers (> until + 1h) immediately for Admission quarantine.
            if ev_at is not None and not is_future_outlier:
                wait_target = min(ev_at, until) if until is not None else ev_at
                clock.wait_until(wait_target, stop=stop)
                if stop.is_set():
                    break
            payload = json.dumps(event, ensure_ascii=False).encode("utf-8")
            publisher.producer.send(publisher.topic, key=_fixture_key(event), value=payload).get(timeout=ack_timeout)
            count += 1
    return count


def run_replay(config, store, clock, manifest_uri, stop, progress=None, until=None):
    if store.get("run", "replay_done"):
        return
    fixture_path = config.get("replay", {}).get("fixture_path")
    with TaxiPublisher.from_config(config) as publisher, WebHDFS(config) as hdfs:
        if progress and not publisher.producer.partitions_for(publisher.topic):
            raise RuntimeError("Replay producer could not load the raw topic")
        if fixture_path:
            fdir = Path(fixture_path)
            if not fdir.is_absolute():
                fdir = ROOT / fdir
            count = _publish_fixture_replay(fdir, config, store, publisher, clock, stop, progress=progress, until=until)
        else:
            source = iter_requests(hdfs, manifest_uri, store.replay_id, store.scope_id,
                                   seed=config["replay"]["coordinate_seed"])
            if progress and until:
                from itertools import takewhile
                source = takewhile(lambda e: parse_iso_timestamp(e["event_at"]) < until, source)
            count = publish_replay(source, publisher, clock, stop=stop, progress=progress)
    if not stop.is_set():
        store.put("run", [("replay_done", {"request_count": count}, None, None)])


def e2e_config(base, start, duration, speed, *, fixture=None):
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
    replay_cfg = {"scope_id": tag, "replay_id": tag}
    if fixture is not None:
        replay_cfg["fixture_path"] = str(fixture)
    settings = {
        "ingestion_config": str(base.resolve()), "workspace_root": str(config["_root"]),
        "datasets": {"history": interval(history, history + (last - first)), "replay": interval(start, end)},
        "clock": {"simulation_start": start.isoformat(), "speed": speed},
        "replay": replay_cfg, "baseline_scope_id": "history-" + tag,
        "kafka": {"topic": "raw." + tag, "accepted_topic": "accepted." + tag,
                  "state_topic": "state." + tag, "alerts_topic": "alerts." + tag},
        "archive": {"group_id": "archive." + tag},
        "q1": {"checkpoint": None},  # Derive the checkpoint from the new scope, even with a custom base.
    }
    if fixture is not None:
        from scripts.fixture_inputs import lookup, history_windows
        folder = ROOT / fixture
        settings["zones_for_demo"] = [int(r["LocationID"]) for r in lookup(folder)]
        slots = history_windows(folder)
        settings["datasets"]["history"] = interval(min(slots).replace(tzinfo=zone),
                                                   max(slots).replace(tzinfo=zone) + WINDOW)
    # The example version labels the original monthly files. Keep custom version strings intact.
    if config["source"].get("source_version") == origin.astimezone(zone).strftime("%Y-%m"):
        first_month = history.astimezone(zone).strftime("%Y-%m")
        last_month = (end - timedelta(microseconds=1)).astimezone(zone).strftime("%Y-%m")
        settings["source"] = {"source_version": "..".join(sorted({first_month, last_month}))}
    path = ROOT / "output" / "runs" / tag / "config.yaml"
    path.parent.mkdir(parents=True)
    if fixture is not None:
        import shutil
        snapshot = path.parent / "inputs" / folder.name
        snapshot.mkdir(parents=True)
        for name in ("events.jsonl", "history.json", "taxi_zone_lookup.csv", "late_after_final.jsonl", "expected.json"):
            if (folder / name).is_file():
                shutil.copyfile(folder / name, snapshot / name)
        replay_cfg["fixture_path"] = str(snapshot.relative_to(ROOT))
    path.write_text(yaml.safe_dump(settings, sort_keys=False), encoding="utf-8")
    LOG.info("E2E %s | %s %s to %s | %g seconds at %gx", tag, fixture or "TLC", start.astimezone(zone),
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
    parser.add_argument("--fixture", type=Path, help="Optional fixture directory (e.g. data/fixtures/case-03) instead of TLC HDFS")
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
                                     20 if args.speed is None else args.speed,
                                     fixture=args.fixture)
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
