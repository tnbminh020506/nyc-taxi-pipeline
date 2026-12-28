"""Build a local Spark manifest without touching TLC or reading expected values."""
import csv
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def lookup(folder):
    with (folder / "taxi_zone_lookup.csv").open(encoding="utf-8-sig") as f:
        records = list(csv.DictReader(f))
    ids = [int(r["LocationID"]) for r in records]
    if not ids or len(ids) != len(set(ids)):
        raise ValueError("Missing or duplicate fixture zones")
    return records


def history_windows(folder):
    zones = {int(r["LocationID"]) for r in lookup(folder)}
    windows = {}
    for i, row in enumerate(json.loads((folder / "history.json").read_text(encoding="utf8"))):
        if "day" in row:
            slot = row["slot_15m"]
            if not 0 <= slot < 96 or row["requests"] < 0:
                raise ValueError(row)
            ts = datetime.fromisoformat(row["day"]) + timedelta(minutes=15 * slot)
            zone, count = row["zone_id"], row["requests"]
        else:
            ts = datetime.fromisoformat(row["tpep_pickup_datetime"])
            zone, count = int(row["pulocationid"]), 1
        if zone not in zones or ts.tzinfo:
            raise ValueError(row)
        start = ts.replace(minute=ts.minute // 15 * 15, second=0, microsecond=0)
        records = windows.setdefault(start, [])
        for j in range(count):
            records.append(dict(source_record_id=row.get("source_record_id", f"fixture-{i}-{j}"),
                                tpep_pickup_datetime=ts.isoformat(timespec="milliseconds"), pulocationid=str(zone)))
    if not windows:
        raise ValueError("Empty history")
    return windows


def prepare(folder, directory, store, timezone):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from zoneinfo import ZoneInfo
    from nyc_taxi_pipeline.warehouse.connection import transaction
    from nyc_taxi_pipeline.warehouse.replay_state import execute

    folder = Path(folder)
    # Preserve shared lookup rows, including TLC geometries. Limit the run to CSV IDs.
    with transaction(store.dsn) as conn:
        for r in lookup(folder):
            execute(conn, """INSERT INTO taxi_zones(zone_id,zone_name,borough,service_zone)
                VALUES (%s,%s,%s,%s) ON CONFLICT(zone_id) DO NOTHING""",
                    (int(r["LocationID"]), r["Zone"], r["Borough"], r["service_zone"]))
    datasets = []
    schema = pa.schema([(k, pa.string()) for k in ("source_record_id","tpep_pickup_datetime","pulocationid")])
    for i, (start, records) in enumerate(sorted(history_windows(folder).items())):
        file = directory / f"history-{i}.parquet"
        pq.write_table(pa.Table.from_pylist(records, schema=schema), file)
        start = start.replace(tzinfo=ZoneInfo(timezone))
        span = dict(range_start=start.isoformat(), range_end=(start + timedelta(minutes=15)).isoformat())
        datasets.append(dict(dataset_role="history", source_id=file.stem, source_version=folder.name,
                             status="ready", parquet_path=file.resolve().as_uri(), **span,
                             coverage=dict(status="confirmed", **span)))
    manifest = directory / "fixture-manifest.json"
    inputs = {p.name: digest(p) for p in folder.iterdir() if p.name in
              ("history.json", "taxi_zone_lookup.csv", "events.jsonl", "late_after_final.jsonl")}
    manifest.write_text(json.dumps(dict(version=2, publication_id=directory.name, datasets=datasets,
                                        inputs=inputs), indent=2), encoding="utf8")
    return manifest.resolve().as_uri()
