"""Independent consumer readback of the HDFS manifest-v2 handoff."""

from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from .common import aware_time
from .coordinates import load_boundaries
from .manifest import ROLES, ready_entry
from .trip_rows import TRIP_SCHEMA


def inspect_manifest(store, manifest_uri):
    manifest = store.json(manifest_uri)
    if len(manifest.get("datasets", ())) != len(ROLES):
        raise ValueError("Handoff readback requires all four dataset roles")
    entries = {role: ready_entry(manifest, role) for role in ROLES}
    if aware_time(entries["history"]["range_end"]) > aware_time(entries["replay"]["range_start"]):
        raise ValueError("Manifest history overlaps replay")
    result = {"manifest_uri": manifest_uri, "version": manifest["version"], "datasets": []}
    with TemporaryDirectory(prefix="taxi-handoff-") as directory:
        stage = Path(directory)
        for role, entry in entries.items():
            verified = {"dataset_role": role, "dataset_key": entry["dataset_key"], "raw_path": entry["raw_path"]}
            if role in ("history", "replay"):
                source_index = store.json(entry["raw_path"])
                if not source_index["files"]:
                    raise ValueError(f"{role} has no durable original source files")
                for source in source_index["files"]:
                    if store.sha256(source["uri"]) != source["sha256"]:
                        raise ValueError(f"{role} original source checksum differs")
                path = store.download(entry["parquet_path"], stage / f"{role}.parquet", entry["parquet_sha256"])
                with path.open("rb") as handle:
                    parquet = pq.ParquetFile(handle)
                    if parquet.schema_arrow != TRIP_SCHEMA:
                        raise ValueError(f"{role} does not use the shared Parquet schema")
                    rows = sum(batch.num_rows for batch in parquet.iter_batches(batch_size=65536))
                if rows != entry["row_count"]:
                    raise ValueError(f"{role} Parquet row count differs from manifest")
                verified.update(row_count=rows, parquet_path=entry["parquet_path"],
                                parquet_sha256=entry["parquet_sha256"], original_sources=source_index["files"])
            else:
                path = store.download(entry["raw_path"], stage / role, entry["raw_sha256"])
                original = entry["original_source"]
                if store.sha256(original["uri"]) != original["sha256"]:
                    raise ValueError(f"{role} original source checksum differs")
                if role == "zone_boundaries":
                    if len(load_boundaries(path)) != entry["row_count"]:
                        raise ValueError("Zone polygon count differs from manifest")
                verified.update(row_count=entry["row_count"], sha256=entry["raw_sha256"])
            result["datasets"].append(verified)
    return result
