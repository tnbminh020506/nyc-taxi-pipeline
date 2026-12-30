"""Archive Kafka events, drain the warehouse journal, or pin a batch snapshot."""

from contextlib import closing
from datetime import datetime, timezone
import json
import time
from pathlib import Path

from kafka import KafkaConsumer

from nyc_taxi_pipeline.ingestion.cli import config_parser
from nyc_taxi_pipeline.ingestion.config import hdfs_root, load_config, warehouse_repository
from nyc_taxi_pipeline.ingestion.event_archive import archive_journal, archive_poll, publish_snapshot
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.shared.clock import worker_ready


def main():
    parser = config_parser(__doc__)
    parser.add_argument("mode", choices=("events", "journal", "snapshot"))
    parser.add_argument("--once", action="store_true", help="Process at most one batch in events or journal mode")
    parser.add_argument("--spec", type=Path, help="JSON request for snapshot mode")
    args = parser.parse_args()
    if (args.mode == "snapshot") != (args.spec is not None):
        parser.error("snapshot mode requires --spec; other modes do not use it")
    config = load_config(args.config)
    root = hdfs_root(config)
    archive = config.get("archive", {})
    limit = archive.get("max_records", 500)
    if type(limit) is not int or not 1 <= limit <= 5000:
        raise ValueError("archive.max_records must be an integer in 1..5000")
    flush_interval = float(archive.get("flush_interval_seconds", 5.0))
    if flush_interval < 0:
        raise ValueError("archive.flush_interval_seconds must be non-negative")
    journal_flush_interval = float(archive.get("journal_flush_interval_seconds", 3.0))
    if journal_flush_interval < 0:
        raise ValueError("archive.journal_flush_interval_seconds must be non-negative")
    with WebHDFS(config) as store:
        if args.mode == "snapshot":
            spec = json.loads(args.spec.read_text(encoding="utf-8"))
            print(json.dumps(publish_snapshot(store, root, spec), ensure_ascii=True), flush=True)
            return
        configured = config.get("warehouse", {}).get("archive_repository")
        if configured:
            repository = warehouse_repository(config, "archive_repository")
        elif config.get("replay", {}).get("scope_id"):
            from ...warehouse.archive_repository import PostgresArchiveRepository
            from ...warehouse.replay_state import ReplayStateStore
            repository = PostgresArchiveRepository(ReplayStateStore.from_config(config))
        elif args.mode == "journal":
            parser.error("Journal mode requires replay.scope_id and replay.replay_id or warehouse.archive_repository")
        else:
            repository = None
        if args.mode == "events":
            kafka = config["kafka"]
            scope = config.get("replay", {}).get("scope_id", "global")
            replay = config.get("replay", {}).get("replay_id", "live")
            with closing(KafkaConsumer(kafka.get("topic", "taxi-events"), bootstrap_servers=kafka["bootstrap_servers"],
                               group_id=archive.get("group_id", f"taxi-event-archive-v3.{scope}.{replay}"),
                               fetch_min_bytes=archive.get("fetch_min_bytes", 65536),
                               enable_auto_commit=False, auto_offset_reset="earliest")) as consumer:
                last_report, archived = time.monotonic(), 0
                ready = False
                while True:
                    for receipt in archive_poll(consumer, store, root, repository=repository, max_records=limit,
                                                flush_interval_seconds=0.0 if args.once else flush_interval):
                        archived += receipt["row_count"]
                        print(json.dumps({k: receipt[k] for k in ("kind","row_count","receipt_uri")}), flush=True)
                    if not ready and consumer.assignment():
                        worker_ready()
                        ready = True
                    elapsed = time.monotonic() - last_report
                    if elapsed >= 30 or args.once:
                        ends = consumer.end_offsets(list(consumer.assignment()))
                        lag = sum(max(0, end - consumer.position(tp)) for tp, end in ends.items())
                        print(json.dumps({"at": datetime.now(timezone.utc).isoformat(), "archive_raw_backlog": lag,
                                          "records_per_second": archived / max(elapsed, 1e-6)}), flush=True)
                        last_report, archived = time.monotonic(), 0
                    if args.once:
                        return
        else:
            lease = archive.get("journal_lease_seconds", 90)
            if type(lease) is not int or lease <= 0:
                raise ValueError("archive.journal_lease_seconds must be positive")
            last_report, archived = time.monotonic(), 0
            ready = False
            while True:
                receipts = archive_journal(repository, store, root, limit=limit, lease_seconds=lease)
                if not ready:
                    worker_ready()
                    ready = True
                for receipt in receipts:
                    archived += receipt["row_count"]
                    print(json.dumps({k: receipt[k] for k in ("kind","row_count","receipt_uri")}), flush=True)
                elapsed = time.monotonic() - last_report
                if hasattr(repository, "admission_backlog") and (elapsed >= 30 or args.once):
                    print(json.dumps({"at": datetime.now(timezone.utc).isoformat(),
                                      "archive_decision_backlog": repository.admission_backlog(),
                                      "records_per_second": archived / max(elapsed, 1e-6)}), flush=True)
                    last_report, archived = time.monotonic(), 0
                if args.once:
                    return
                if not receipts:
                    time.sleep(1)
                elif sum(receipt["row_count"] for receipt in receipts) < limit and journal_flush_interval > 0:
                    time.sleep(journal_flush_interval)


if __name__ == "__main__":
    main()
