-- Bước 3.2 | Tìm ứng viên ghép cặp 1-1 thuần B-Tree + Haversine (0 PostGIS, đón & đến <= 500 m).
-- Thứ tự ưu tiên ổn định:
-- 1. Người chờ lâu nhất (requested_at ASC)
-- 2. Điểm đón gần nhất (pickup_distance_m ASC)
-- 3. Điểm đến gần nhất (dropoff_distance_m ASC)
-- 4. request_id ASC để phá hòa

WITH anchor AS (
    SELECT
        replay_id,
        scope_id,
        request_id,
        pickup_lat,
        pickup_lon,
        dropoff_lat,
        dropoff_lon
    FROM ride_requests
    WHERE replay_id = %(replay_id)s
      AND request_id = %(request_id)s
      AND status = 'waiting'
      AND match_eligible = TRUE
      AND pickup_lat IS NOT NULL
      AND pickup_lon IS NOT NULL
      AND dropoff_lat IS NOT NULL
      AND dropoff_lon IS NOT NULL
      AND expires_at > %(now)s::TIMESTAMPTZ
      AND requested_at <= %(now)s::TIMESTAMPTZ
),
scored AS (
    SELECT
        c.request_id AS candidate_request_id,
        c.requested_at AS candidate_requested_at,
        c.expires_at AS candidate_expires_at,
        c.pickup_zone_id AS candidate_pickup_zone_id,
        c.dropoff_zone_id AS candidate_dropoff_zone_id,
        c.version AS candidate_version,
        haversine_meters(a.pickup_lat, a.pickup_lon, c.pickup_lat, c.pickup_lon) AS pickup_distance_m,
        haversine_meters(a.dropoff_lat, a.dropoff_lon, c.dropoff_lat, c.dropoff_lon) AS dropoff_distance_m
    FROM anchor a
    INNER JOIN ride_requests c
        ON c.replay_id = a.replay_id
       AND c.scope_id IS NOT DISTINCT FROM a.scope_id
       AND c.request_id <> a.request_id
       AND c.status = 'waiting'
       AND c.match_eligible = TRUE
       AND c.pickup_lat IS NOT NULL
       AND c.pickup_lon IS NOT NULL
       AND c.dropoff_lat IS NOT NULL
       AND c.dropoff_lon IS NOT NULL
       AND c.expires_at > %(now)s::TIMESTAMPTZ
       AND c.requested_at <= %(now)s::TIMESTAMPTZ
       AND ABS(c.pickup_lat - a.pickup_lat) <= (%(pickup_radius_m)s / 110574.0) + 0.0005
       AND ABS(c.dropoff_lat - a.dropoff_lat) <= (%(dropoff_radius_m)s / 110574.0) + 0.0005
    WHERE NOT EXISTS (
        SELECT 1
        FROM rejected_pairs rp
        WHERE rp.replay_id = a.replay_id
          AND rp.request_low_id = LEAST(a.request_id, c.request_id)
          AND rp.request_high_id = GREATEST(a.request_id, c.request_id)
    )
)
SELECT *
FROM scored
WHERE pickup_distance_m <= %(pickup_radius_m)s
  AND dropoff_distance_m <= %(dropoff_radius_m)s
ORDER BY
    candidate_requested_at ASC,
    pickup_distance_m ASC,
    dropoff_distance_m ASC,
    candidate_request_id ASC
LIMIT %(limit)s;
