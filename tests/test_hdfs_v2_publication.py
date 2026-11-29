"""Regression coverage for remote originals and v2 HDFS consumer handoff."""

import io
import json
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
import requests
import shapefile
from pyproj import CRS
from zipfile import ZipFile

from test_ingestion_v2 import ingestion_config, source_server
from nyc_taxi_pipeline.ingestion.handoff import inspect_manifest
from nyc_taxi_pipeline.ingestion.hdfs_store import WebHDFS
from nyc_taxi_pipeline.ingestion.manifest import publish_datasets
from standalone_hdfs_v2 import _fixture


def test_real_cluster_stress_fixture_generates_pickup_and_dropoff_columns(tmp_path):
    config = {"_root": tmp_path, "zones": {"zone_lookup": {}, "zone_boundaries": {}}}
    path, _ = _fixture(config, tmp_path, 10000)
    with path.open("rb") as handle:
        parquet = pq.ParquetFile(handle)
        assert parquet.metadata.num_rows == 10000
        assert {"tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
                "diagnostic_payload"}.issubset(parquet.schema_arrow.names)


def test_remote_original_streams_to_hdfs_and_is_reused_between_roles(tmp_path, monkeypatch):
    original = io.BytesIO()
    pq.write_table(pa.table({
        "tpep_pickup_datetime": [datetime(2025, 1, 6, 8), datetime(2025, 1, 20, 8)],
        "tpep_dropoff_datetime": [datetime(2025, 1, 6, 8, 10), datetime(2025, 1, 20, 8, 10)],
        "PULocationID": [1, 1], "DOLocationID": [2, 2],
        "extra_source_column": ["preserve", "all columns"],
    }), original)
    content = original.getvalue()
    get = requests.Session.get
    imports = []

    def source_get(session, url, **kwargs):
        if not url.startswith("https://fixture.invalid/"):
            return get(session, url, **kwargs)
        imports.append(url)
        response = requests.Response()
        response.status_code, response.url = 200, url
        response.headers.update({"Content-Length": str(len(content)), "ETag": "fixture"})
        response.raw = io.BytesIO(content)
        return response

    monkeypatch.setattr(requests.Session, "get", source_get)
    with source_server() as server:
        config = ingestion_config(tmp_path, server)
        config["source"] = {"kind": "tlc_parquet", "source_id": "remote-fixture", "source_version": "1",
                            "url_template": "https://fixture.invalid/yellow_tripdata_{month}.parquet"}
        manifest = publish_datasets(config)
        assert len(imports) == 1
        with WebHDFS(config) as store:
            readback = inspect_manifest(store, manifest["manifest_uri"])
            sources = [entry["original_sources"] for entry in readback["datasets"] if "original_sources" in entry]
            assert sources[0] == sources[1]
            source = sources[0][0]
            with store.open(source["uri"]) as response:
                assert response.content == content
            assert publish_datasets(config)["manifest_uri"] == manifest["manifest_uri"]
        assert not list(tmp_path.glob("**/*.parquet"))
        assert len(imports) == 2


def test_shapefile_original_is_retained_with_wgs84_handoff(tmp_path):
    shp, shx, dbf = io.BytesIO(), io.BytesIO(), io.BytesIO()
    with shapefile.Writer(shp=shp, shx=shx, dbf=dbf, shapeType=shapefile.POLYGON) as writer:
        writer.field("LocationID", "N")
        writer.poly([[[-74.1, 40], [-74.1, 40.1], [-74, 40.1], [-74, 40], [-74.1, 40]]])
        writer.record(1)
    original = tmp_path / "source-zones.zip"
    with ZipFile(original, "w") as archive:
        for extension, value in (("shp", shp.getvalue()), ("shx", shx.getvalue()), ("dbf", dbf.getvalue()),
                                 ("prj", CRS.from_epsg(4326).to_wkt().encode())):
            archive.writestr("zones." + extension, value)
    with source_server() as server:
        config = ingestion_config(tmp_path, server)
        config["zones"]["zone_boundaries"].update(source=str(original), format="shapefile_zip")
        manifest = publish_datasets(config, ["zone_boundaries"])
        entry = manifest["datasets"][0]
        assert entry["row_count"] == 1 and entry["crs"] == "EPSG:4326"
        assert entry["original_source"]["source_crs"] == "EPSG:4326"
        with WebHDFS(config) as store:
            with store.open(entry["original_source"]["uri"]) as response:
                assert response.content == original.read_bytes()
            data = store.json(entry["raw_path"])
            assert data["features"][0]["properties"]["LocationID"] == 1
            assert data["features"][0]["geometry"]["type"] == "Polygon"
