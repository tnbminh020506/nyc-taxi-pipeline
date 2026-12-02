# Guide ingestion 01: nguồn API/TLC và dữ liệu vùng.
"""Validate the independently versioned lookup and polygon inputs."""

import csv
import io
import shutil
from zipfile import ZipFile
from urllib.parse import urlsplit

import requests
import shapefile
from pyproj import CRS, Transformer
from shapely.geometry import mapping, shape
from shapely.ops import transform

from ..common import atomic_write, resolve_path, write_json
from .coordinates import load_boundaries
from . import fetch_bytes
from .schema import zone_id


def stage_zone_source(config, role, stage):
    section = config["zones"][role]
    source = section["source"]
    source_format = section.get("format", "csv" if role == "zone_lookup" else "geojson")
    if source_format not in ({"csv"} if role == "zone_lookup" else {"geojson", "shapefile_zip"}):
        raise ValueError("Zone source format does not match its dataset role")
    target = stage / ("lookup.csv" if role == "zone_lookup" else "boundaries.geojson")
    original = stage / "boundaries.zip" if source_format == "shapefile_zip" else target
    if urlsplit(source).scheme in ("https", "http"):
        with requests.Session() as session:
            atomic_write(original, fetch_bytes(session, "GET", source, section))
    else:
        shutil.copyfile(resolve_path(config, source), original)
    source_crs = _convert_shapefile(original, target) if source_format == "shapefile_zip" else None
    if role == "zone_boundaries":
        identifiers = set(load_boundaries(target))
    else:
        identifiers = set()
        with target.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if not {"LocationID", "Zone", "Borough"}.issubset(reader.fieldnames or []):
                raise ValueError("Zone Lookup needs LocationID, Zone and Borough")
            for row in reader:
                identifier = zone_id(row["LocationID"])
                if identifier is None or identifier in identifiers or not row["Zone"] or not row["Borough"]:
                    raise ValueError("Zone Lookup contains invalid or repeated LocationID/labels")
                identifiers.add(identifier)
        if not identifiers:
            raise ValueError("Zone Lookup is empty")
    return target, sorted(identifiers), {"original_path": original, "format": source_format, "source_crs": source_crs}


def _convert_shapefile(original, target):
    with ZipFile(original) as archive:
        names = archive.namelist()
        shapes = [name for name in names if name.lower().endswith(".shp")]
        if len(shapes) != 1:
            raise ValueError("Zone ZIP must contain exactly one shapefile")
        stem = shapes[0][:-4]
        parts = {}
        for extension in ("shp", "shx", "dbf", "prj"):
            name = next((name for name in names if name.lower() == (stem + "." + extension).lower()), None)
            if name is None:
                raise ValueError(f"Zone ZIP is missing .{extension}")
            if archive.getinfo(name).file_size > 64 * 1024 * 1024:
                raise ValueError("Zone ZIP member exceeds 64 MiB")
            parts[extension] = archive.read(name)
    source_crs = CRS.from_wkt(parts["prj"].decode("utf-8-sig"))
    transformer = Transformer.from_crs(source_crs, CRS.from_epsg(4326), always_xy=True)
    features = []
    with shapefile.Reader(shp=io.BytesIO(parts["shp"]), shx=io.BytesIO(parts["shx"]),
                          dbf=io.BytesIO(parts["dbf"])) as reader:
        for record in reader.iterShapeRecords():
            geometry = transform(transformer.transform, shape(record.shape.__geo_interface__))
            features.append({"type": "Feature", "properties": record.record.as_dict(), "geometry": mapping(geometry)})
    write_json(target, {"type": "FeatureCollection", "features": features})
    return source_crs.to_string()
