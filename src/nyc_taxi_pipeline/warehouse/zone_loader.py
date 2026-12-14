"""Bước 3.2 | Bảo | Nạp bảng tra khu vực (zone_lookup) và ranh giới vùng (zone_boundaries).

Tasks thực hiện (docs/guide/warehouse/):
- Task 02 (02-zone-lookup.md): 3.2 · Nạp bảng tra và dữ liệu vùng.
"""
from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union

from nyc_taxi_pipeline.warehouse.connection import REPO_ROOT, read_sql, transaction

log = logging.getLogger(__name__)

ZONE_LOOKUP_SQL_REL = "load/zone_lookup.sql"
VALID_WGS84_CRS = {
    "EPSG:4326",
    "CRS84",
    "OGC:CRS84",
    "URN:OGC:DEF:CRS:OGC:1.3:CRS84",
    "URN:OGC:DEF:CRS:EPSG::4326",
}


def _extract_field(row: Mapping[str, Any], candidates: Sequence[str]) -> Any:
    lower_map = {str(k).strip().lower(): v for k, v in row.items() if k is not None}
    for key in candidates:
        if key in row and row[key] is not None:
            return row[key]
        lk = key.lower()
        if lk in lower_map and lower_map[lk] is not None:
            return lower_map[lk]
    return None


def resolve_zone_entry_from_manifest(
    manifest_path: Union[str, Path],
    dataset_role: str = "zone_lookup",
    base_dir: Optional[Union[str, Path]] = None,
) -> Dict[str, Any]:
    """Tìm mục ``dataset_role`` có ``status = ready`` trong manifest.json."""
    mpath = Path(manifest_path)
    payload = json.loads(mpath.read_text(encoding="utf-8"))
    entries: List[Mapping[str, Any]] = (
        payload.get("datasets", []) if isinstance(payload, Mapping) else list(payload)
    )
    ready_entries = [
        e
        for e in entries
        if str(e.get("dataset_role") or e.get("role") or "").strip() == dataset_role
        and str(e.get("status") or "").strip().lower() == "ready"
    ]
    if not ready_entries:
        raise ValueError(f"Không tìm thấy mục '{dataset_role}' có status='ready' trong manifest: {mpath}")

    entry = dict(ready_entries[-1])
    raw_path_str = str(entry.get("raw_path") or "").strip()
    if not raw_path_str:
        raise ValueError(f"Mục '{dataset_role}' trong manifest thiếu trường 'raw_path'")

    resolved_path: Union[str, Path] = raw_path_str
    if not raw_path_str.startswith(("hdfs://", "http://", "https://")):
        p = Path(raw_path_str)
        if not p.is_absolute():
            root = Path(base_dir) if base_dir is not None else mpath.parent
            candidate = root / p
            resolved_path = candidate if candidate.exists() else (REPO_ROOT / p)
        else:
            resolved_path = p

    return {
        "raw_path": resolved_path,
        "source_version": entry.get("source_version") or entry.get("source_id"),
        "crs": entry.get("crs") or entry.get("source_crs") or "EPSG:4326",
        "entry": entry,
    }


def _iter_lookup_rows(
    source: Union[str, Path, Iterable[Mapping[str, Any]]],
    hdfs_downloader: Optional[Callable[[str], Path]] = None,
) -> Iterable[Mapping[str, Any]]:
    if isinstance(source, str) and source.startswith("hdfs://"):
        if hdfs_downloader is None:
            raise ValueError(
                f"PostgreSQL không tự đọc URI HDFS ({source}). "
                "Cần truyền hdfs_downloader hoặc tải file về cục bộ trước khi nạp."
            )
        source = hdfs_downloader(source)

    if isinstance(source, (str, Path)):
        path = Path(source)
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                yield row
    else:
        for row in source:
            yield row


def parse_zone_lookup_rows(
    source: Union[str, Path, Iterable[Mapping[str, Any]]],
    hdfs_downloader: Optional[Callable[[str], Path]] = None,
) -> Tuple[Dict[int, Dict[str, Any]], List[Dict[str, Any]]]:
    """Kiểm tra schema và chuẩn hóa danh sách dòng từ Taxi Zone Lookup CSV."""
    valid_by_id: Dict[int, Dict[str, Any]] = {}
    errors: List[Dict[str, Any]] = []

    for idx, raw_row in enumerate(_iter_lookup_rows(source, hdfs_downloader=hdfs_downloader), start=1):
        raw_id = _extract_field(raw_row, ("zone_id", "LocationID", "pickup_zone_id", "location_id"))
        raw_zone = _extract_field(raw_row, ("zone_name", "Zone", "zone"))
        raw_borough = _extract_field(raw_row, ("borough", "Borough"))
        raw_service = _extract_field(raw_row, ("service_zone", "ServiceZone"))

        try:
            if raw_id is None or str(raw_id).strip() == "":
                raise ValueError("missing_zone_id")
            zone_id = int(str(raw_id).strip())
            if zone_id <= 0:
                raise ValueError("zone_id_must_be_positive")
        except ValueError as exc:
            errors.append({"row": idx, "reason": str(exc), "raw": dict(raw_row)})
            continue

        zone_name = str(raw_zone or "").strip()
        borough = str(raw_borough or "").strip()
        service_zone = str(raw_service).strip() if raw_service is not None and str(raw_service).strip() else None

        if not zone_name or zone_name.upper() in ("N/A", "NA", "NULL"):
            errors.append({"row": idx, "reason": "missing_zone_name", "raw": dict(raw_row)})
            continue
        if not borough or borough.upper() in ("N/A", "NA", "NULL"):
            errors.append({"row": idx, "reason": "missing_borough", "raw": dict(raw_row)})
            continue

        valid_by_id[zone_id] = {
            "zone_id": zone_id,
            "zone_name": zone_name,
            "borough": borough,
            "service_zone": service_zone,
        }

    if errors:
        log.warning("zone_lookup phát hiện %d dòng lỗi trong quá trình kiểm tra schema", len(errors))
    return valid_by_id, errors


def _validate_ring_coords(coords: Any) -> None:
    if not isinstance(coords, list) or not coords:
        raise ValueError("invalid_ring_coordinates")
    for pt in coords:
        if not isinstance(pt, (list, tuple)) or len(pt) < 2:
            raise ValueError("invalid_point_tuple")
        lon, lat = float(pt[0]), float(pt[1])
        if not (-180.0 <= lon <= 180.0 and -90.0 <= lat <= 90.0):
            raise ValueError(f"out_of_range_wgs84_coord: ({lon}, {lat})")


def _validate_polygon_geometry(geometry: Mapping[str, Any]) -> None:
    gtype = geometry.get("type")
    coords = geometry.get("coordinates")
    if gtype == "Polygon":
        if not isinstance(coords, list) or not coords:
            raise ValueError("empty_polygon")
        for ring in coords:
            _validate_ring_coords(ring)
    elif gtype == "MultiPolygon":
        if not isinstance(coords, list) or not coords:
            raise ValueError("empty_multipolygon")
        for poly in coords:
            if not isinstance(poly, list) or not poly:
                raise ValueError("empty_polygon_in_multipolygon")
            for ring in poly:
                _validate_ring_coords(ring)
    else:
        raise ValueError(f"unsupported_geometry_type: {gtype!r}")


def parse_zone_boundaries_geojson(
    source: Union[str, Path, Mapping[str, Any]],
    expected_crs: str = "EPSG:4326",
    hdfs_downloader: Optional[Callable[[str], Path]] = None,
) -> Tuple[Dict[int, str], str, List[Dict[str, Any]]]:
    """Đọc và kiểm tra CRS + geometry từ file GeoJSON ranh giới vùng."""
    if isinstance(source, str) and source.startswith("hdfs://"):
        if hdfs_downloader is None:
            raise ValueError(f"Cần hdfs_downloader để tải zone_boundaries từ HDFS: {source}")
        source = hdfs_downloader(source)

    if isinstance(source, (str, Path)):
        payload = json.loads(Path(source).read_text(encoding="utf-8"))
    else:
        payload = dict(source)

    if payload.get("type") != "FeatureCollection" or not isinstance(payload.get("features"), list):
        raise ValueError("zone_boundaries phải là GeoJSON FeatureCollection hợp lệ")

    declared_crs = expected_crs
    crs_obj = payload.get("crs")
    if isinstance(crs_obj, Mapping):
        props = crs_obj.get("properties")
        if isinstance(props, Mapping) and props.get("name"):
            declared_crs = str(props["name"]).strip()

    if declared_crs.upper() not in VALID_WGS84_CRS:
        raise ValueError(f"CRS không được hỗ trợ cho PostGIS EPSG:4326: {declared_crs!r}")

    polygons: Dict[int, List[Any]] = {}
    errors: List[Dict[str, Any]] = []

    for idx, feature in enumerate(payload["features"], start=1):
        props = feature.get("properties") if isinstance(feature, Mapping) else None
        geom = feature.get("geometry") if isinstance(feature, Mapping) else None
        if not isinstance(props, Mapping) or not isinstance(geom, Mapping):
            errors.append({"feature": idx, "reason": "missing_properties_or_geometry"})
            continue

        raw_id = _extract_field(props, ("zone_id", "LocationID", "location_id", "OBJECTID"))
        try:
            zone_id = int(str(raw_id).strip())
            if zone_id <= 0:
                raise ValueError("zone_id_must_be_positive")
            _validate_polygon_geometry(geom)
        except (TypeError, ValueError) as exc:
            errors.append({"feature": idx, "reason": str(exc)})
            continue

        # Keep each polygon's exterior and interior rings together.
        coords = geom["coordinates"]
        polygons.setdefault(zone_id, []).extend([coords] if geom["type"] == "Polygon" else coords)

    if errors:
        log.warning("zone_boundaries phát hiện %d feature lỗi", len(errors))
    geoms_by_id = {
        zone: json.dumps({"type": "MultiPolygon", "coordinates": parts}, separators=(",", ":"))
        for zone, parts in polygons.items()
    }
    return geoms_by_id, declared_crs, errors


def load_zone_lookup(
    conn_or_dsn: Optional[Union[str, Any]] = None,
    source: Optional[Union[str, Path, Iterable[Mapping[str, Any]]]] = None,
    boundaries_source: Optional[Union[str, Path, Mapping[str, Any]]] = None,
    manifest_path: Optional[Union[str, Path]] = None,
    source_version: Optional[str] = None,
    source_crs: str = "EPSG:4326",
    hdfs_downloader: Optional[Callable[[str], Path]] = None,
) -> Dict[str, Any]:
    """Nạp idempotent bảng ``taxi_zones`` từ CSV lookup và (tùy chọn) GeoJSON ranh giới."""
    resolved_version = source_version
    resolved_crs = source_crs

    if source is None:
        if manifest_path is None:
            raise ValueError("Cần truyền 'source' hoặc 'manifest_path' để nạp zone_lookup")
        meta = resolve_zone_entry_from_manifest(manifest_path, dataset_role="zone_lookup")
        source = meta["raw_path"]
        resolved_version = resolved_version or meta.get("source_version")

    if boundaries_source is None and manifest_path is not None:
        try:
            bmeta = resolve_zone_entry_from_manifest(manifest_path, dataset_role="zone_boundaries")
            boundaries_source = bmeta["raw_path"]
            resolved_crs = bmeta.get("crs") or resolved_crs
        except ValueError:
            boundaries_source = None

    valid_by_id, lookup_errors = parse_zone_lookup_rows(source, hdfs_downloader=hdfs_downloader)
    geoms_by_id: Dict[int, str] = {}
    boundary_errors: List[Dict[str, Any]] = []

    if boundaries_source is not None:
        geoms_by_id, resolved_crs, boundary_errors = parse_zone_boundaries_geojson(
            boundaries_source,
            expected_crs=resolved_crs,
            hdfs_downloader=hdfs_downloader,
        )

    upsert_sql = read_sql(ZONE_LOOKUP_SQL_REL)
    records: List[Dict[str, Any]] = []
    boundaries_attached = 0

    for zone_id in sorted(valid_by_id):
        row = valid_by_id[zone_id]
        geom_json = geoms_by_id.get(zone_id)
        if geom_json is not None:
            boundaries_attached += 1
        records.append(
            {
                "zone_id": zone_id,
                "zone_name": row["zone_name"],
                "borough": row["borough"],
                "service_zone": row["service_zone"],
                "geom_geojson": geom_json,
                "source_version": resolved_version,
                "source_crs": resolved_crs if geom_json is not None else None,
            }
        )

    with transaction(conn_or_dsn) as conn:
        with conn.cursor() as cur:
            for rec in records:
                cur.execute(upsert_sql, rec)

    summary = {
        "table": "taxi_zones",
        "loaded_rows": len(records),
        "boundaries_attached": boundaries_attached,
        "invalid_lookup_rows": len(lookup_errors),
        "invalid_boundary_features": len(boundary_errors),
        "source_version": resolved_version,
        "source_crs": resolved_crs,
        "errors": lookup_errors + boundary_errors,
    }
    log.info(
        "Nạp taxi_zones hoàn tất: %d vùng hợp lệ (%d có polygon), %d lỗi lookup, %d lỗi boundary",
        len(records),
        boundaries_attached,
        len(lookup_errors),
        len(boundary_errors),
    )
    return summary


def replay_zones(dsn, config):
    from .replay_state import rows

    with transaction(dsn) as conn:
        known = {r["zone_id"] for r in rows(conn, "SELECT zone_id FROM taxi_zones")}
    configured = set(config.get("zones_for_demo") or known)
    if not configured or configured - known:
        raise ValueError("zones_for_demo must contain IDs from the zone lookup")
    return tuple(sorted(configured))


def load_manifest_zones(dsn, config, manifest_uri):
    from tempfile import TemporaryDirectory

    from ..ingestion.hdfs_store import WebHDFS
    from ..ingestion.hdfs_store.manifest import ready_entry

    with WebHDFS(config) as hdfs, TemporaryDirectory() as directory:
        manifest = hdfs.json(manifest_uri)
        files = {}
        for role in ("zone_lookup", "zone_boundaries"):
            entry = ready_entry(manifest, role)
            target = Path(directory) / role
            hdfs.download(entry["raw_path"], target, entry["raw_sha256"])
            files[role] = target
        load_zone_lookup(dsn, source=files["zone_lookup"], boundaries_source=files["zone_boundaries"],
                         source_version=ready_entry(manifest, "zone_lookup")["source_version"])
    return replay_zones(dsn, config)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Nạp bảng tra taxi_zones từ CSV/GeoJSON/manifest (Task 02).")
    parser.add_argument("--dsn", default=None, help="Chuỗi kết nối PostgreSQL.")
    parser.add_argument("--csv", default=None, help="Đường dẫn file taxi_zone_lookup.csv.")
    parser.add_argument("--boundaries", default=None, help="Đường dẫn file GeoJSON ranh giới vùng.")
    parser.add_argument("--manifest", default=None, help="Đường dẫn manifest.json.")
    args = parser.parse_args()
    if args.csv or args.manifest:
        print(json.dumps(load_zone_lookup(args.dsn, source=args.csv, boundaries_source=args.boundaries, manifest_path=args.manifest), ensure_ascii=False, indent=2))
    else:
        print("[warehouse.zone_loader] Dùng --csv <file> hoặc --manifest <file> để nạp taxi_zones.")
