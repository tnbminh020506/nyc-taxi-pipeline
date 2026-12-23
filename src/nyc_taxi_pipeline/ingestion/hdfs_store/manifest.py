# Guide ingestion 02: HDFS, Parquet và manifest.
"""Publish complete source datasets as one immutable HDFS manifest."""

import logging
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import pyarrow.compute as pc
import pyarrow.parquet as pq

from .. import source_api
from ..source_api import tlc
from ..common import file_sha256, stable_id, write_json
from ..config import dataset_ranges, hdfs_root
from . import WebHDFS, publish_json
from ..source_api.schema import TRIP_SCHEMA
from ..source_api.zones import stage_zone_source

LOG = logging.getLogger(__name__)
ROLES = ("history", "replay", "zone_lookup", "zone_boundaries")


def _source_info(settings, default_id=None):
    source_id = settings.get("source_id", default_id)
    source_version = settings.get("source_version")
    if not all(isinstance(value, str) and value.strip() for value in (source_id, source_version)):
        raise ValueError("Configure source_id and source_version for each source")
    return {"source_id": source_id, "source_version": source_version}


def _invalid_row_count(path):
    invalid = 0
    with path.open("rb") as handle:
        for batch in pq.ParquetFile(handle).iter_batches(columns=["validation_error"]):
            invalid += pc.count(batch.column(0)).as_py()
    return invalid


def _publish_tlc_sources(config, window, stage, store, root, source_cache):
    originals = tlc.monthly_files(config, window)
    files, uris, artifacts = {}, {}, []
    for month, source in originals.items():
        key = str(source)
        if key not in source_cache:
            if isinstance(source, str):
                filename = Path(urlsplit(source).path).name
                LOG.info("Fetching TLC monthly file %s (%s)", month, filename)
                artifact = store.import_http(source, f"{root}/raw/trips/files", filename)
                path = stage.parent / "originals" / artifact["sha256"] / filename
                store.download(artifact["uri"], path, artifact["sha256"])
            else:
                path = source
                LOG.info("Uploading local TLC monthly file %s (%s) to HDFS", month, path.name)
                digest = file_sha256(path)
                artifact = store.put(path, f"{root}/raw/trips/files/{digest}/{path.name}")
            tlc.validate_original(path)
            with path.open("rb") as handle:
                source_rows = pq.ParquetFile(handle).metadata.num_rows
            source_cache[key] = (path, {**artifact, "source_rows": source_rows})
        path, artifact = source_cache[key]
        files[month], uris[path] = path, artifact["uri"]
        artifacts.append(artifact)
    return files, uris, artifacts


def _publish_trips(config, role, window, stage, store, root, source_cache):
    kind = config.get("source", {}).get("kind", "api")
    if kind == "api":
        source = _source_info(config["api"], config["api"]["dataset_id"])
        pages, metadata = source_api.collect_pages(config, window, stage)
        paths = sorted(stage.glob("*.json"))
    elif kind == "tlc_parquet":
        source = _source_info(config["source"])
        monthly, uris, raw_files = _publish_tlc_sources(config, window, stage, store, root, source_cache)
        paths = list(dict.fromkeys(monthly.values()))
        metadata = {"method": "original_monthly_parquet_scan", "months": list(monthly)}
    else:
        raise ValueError("source.kind must be api or tlc_parquet")
    digests = [(path.name, file_sha256(path)) for path in paths]
    ranges = [stamp.isoformat() for stamp in window]
    dataset_id = stable_id(role, source, ranges, digests, metadata, 2)
    raw_root = f"{root}/raw/trips/{dataset_id}"
    if kind == "api":
        raw_files, uris = [], {}
        # Source provenance identifies the original page, not the derived file.
        for path, (_, digest) in zip(paths, digests):
            artifact = store.put(path, f"{root}/raw/trips/files/{digest}/{path.name}")
            raw_files.append(artifact)
            uris[path] = artifact["uri"]
    raw_index = publish_json(store, f"{raw_root}/index.json", {**metadata, "files": raw_files})
    output = stage / "trips.parquet"
    LOG.info("Normalizing %s trips into Parquet...", role)
    if kind == "api":
        source_api.write_parquet(pages, uris, output, config["business_timezone"], window)
    else:
        tlc.write_parquet(monthly, uris, output, window)
    with output.open("rb") as handle:
        parquet = pq.ParquetFile(handle)
        count = parquet.metadata.num_rows
        if parquet.schema_arrow != TRIP_SCHEMA or (kind == "api" and count != metadata["row_count"]):
            raise ValueError("Derived Parquet does not match the expected schema/row count")
    invalid = _invalid_row_count(output)
    artifact = store.put(output, f"{root}/parquet/{dataset_id}/{file_sha256(output)}.parquet")
    entry = {
        **source, "dataset_key": stable_id(role, source["source_id"], *ranges),
        "range_start": ranges[0], "range_end": ranges[1], "raw_path": raw_index["uri"],
        "parquet_path": artifact["uri"], "parquet_sha256": artifact["sha256"], "row_count": count,
        "invalid_row_count": invalid, "coverage": {
            "status": "confirmed", "range_start": ranges[0], "range_end": ranges[1],
            "zone_scope": "all_zones_in_source", "basis": metadata["method"],
            "invalid_pickup_rows": invalid,
            "dst_policy": "reject_ambiguous_or_nonexistent_local_timestamps",
        },
    }
    return entry


def _publish_zones(config, role, stage, store, root):
    source = _source_info(config["zones"][role])
    path, identifiers, source_metadata = stage_zone_source(config, role, stage)
    original = source_metadata.pop("original_path")
    original_digest = file_sha256(original)
    original_artifact = store.put(original, f"{root}/raw/{role}/{original_digest}/{original.name}")
    digest = file_sha256(path)
    artifact = original_artifact if path == original else store.put(
        path, f"{root}/raw/{role}/{digest}/{path.name}")
    return {
        **source, "dataset_key": stable_id(role, source["source_id"], source["source_version"]),
        "range_start": None, "range_end": None,
        "raw_path": artifact["uri"], "raw_sha256": artifact["sha256"],
        "original_source": {**original_artifact, "source": config["zones"][role]["source"], **source_metadata},
        "parquet_path": None, "row_count": len(identifiers), "coverage": {
            "status": "confirmed", "zone_ids": identifiers, "basis": "validated_source_file",
        },
        **({"crs": "EPSG:4326"} if role == "zone_boundaries" else {}),
    }


def publish_datasets(config, roles=ROLES, *, store=None, status_path=None):
    roles = tuple(dict.fromkeys(roles))
    if not roles or set(roles) - set(ROLES):
        raise ValueError("Select one or more supported dataset roles")
    root = hdfs_root(config)
    windows = dataset_ranges(config) if set(roles) & {"history", "replay"} else {}
    if store is None:
        with WebHDFS(config) as store:
            return publish_datasets(config, roles, store=store, status_path=status_path)
    if status_path:
        write_json(status_path, {"status": "publishing", "roles": list(roles)})
    active = "initialization"
    datasets, source_cache = [], {}
    try:
        with TemporaryDirectory(prefix="taxi-ingestion-") as directory:
            for active in roles:
                LOG.info("Preparing dataset %s...", active)
                stage = Path(directory) / active
                stage.mkdir()
                if active in windows:
                    entry = _publish_trips(config, active, windows[active], stage, store, root, source_cache)
                else:
                    entry = _publish_zones(config, active, stage, store, root)
                datasets.append({"dataset_role": active, "status": "ready", **entry})
                LOG.info("Verified %s: %s rows", active, entry["row_count"])
        active = "manifest"
        datasets.sort(key=lambda entry: entry["dataset_role"])
        publication_id = stable_id(datasets)
        manifest = {"version": 2, "publication_id": publication_id, "datasets": datasets}
        published = publish_json(store, f"{root}/manifests/{publication_id}.json", manifest)
    except Exception as error:
        if status_path:
            write_json(status_path, {"status": "failed", "role": active, "error": str(error)})
        raise
    result = {"status": "ready", "manifest_uri": published["uri"], **manifest}
    if status_path:
        write_json(status_path, result)
    return result


def ready_entry(manifest, role):
    if manifest.get("version") != 2:
        raise ValueError("Replay requires a v2 ingestion manifest")
    entries = [entry for entry in manifest.get("datasets", ())
               if entry.get("dataset_role") == role and entry.get("status") == "ready"]
    if len(entries) != 1 or entries[0].get("coverage", {}).get("status") != "confirmed":
        raise ValueError(f"Need exactly one ready {role} dataset with confirmed coverage")
    return entries[0]
