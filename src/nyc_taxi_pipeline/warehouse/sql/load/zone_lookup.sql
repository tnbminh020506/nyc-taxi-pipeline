-- Bước 3.2 | Bảo | Nạp và cập nhật danh mục khu vực + hình học ranh giới (taxi_zones).
-- Guide: docs/guide/warehouse/02-zone-lookup.md
--
-- Quy ước:
-- - Nạp idempotent theo khóa zone_id (LocationID -> zone_id, Zone -> zone_name, Borough -> borough).
-- - Nếu chỉ nạp CSV lookup (geom_geojson IS NULL), giữ lại hình học đã có trong taxi_zones.geom.
-- - Hình học GeoJSON được kiểm tra CRS EPSG:4326 ở tầng Python và chuẩn hóa sang MultiPolygon SRID 4326.

INSERT INTO taxi_zones (
    zone_id,
    zone_name,
    borough,
    service_zone,
    geom,
    source_version,
    source_crs,
    updated_at
)
VALUES (
    %(zone_id)s,
    %(zone_name)s,
    %(borough)s,
    %(service_zone)s,
    CASE
        WHEN %(geom_geojson)s IS NOT NULL AND btrim(%(geom_geojson)s) <> ''
            THEN ST_Multi(ST_UnaryUnion(ST_SetSRID(ST_GeomFromGeoJSON(%(geom_geojson)s), 4326)))
        ELSE NULL
    END,
    %(source_version)s,
    %(source_crs)s,
    NOW()
)
ON CONFLICT (zone_id) DO UPDATE SET
    zone_name       = EXCLUDED.zone_name,
    borough         = EXCLUDED.borough,
    service_zone    = COALESCE(EXCLUDED.service_zone, taxi_zones.service_zone),
    geom            = COALESCE(EXCLUDED.geom, taxi_zones.geom),
    source_version  = COALESCE(EXCLUDED.source_version, taxi_zones.source_version),
    source_crs      = COALESCE(EXCLUDED.source_crs, taxi_zones.source_crs),
    updated_at      = NOW();
