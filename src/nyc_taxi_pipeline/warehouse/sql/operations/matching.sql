-- Bước 3.2 | Bảo | Tìm ứng viên ghép cặp 1-1 bằng PostGIS (cả đón và đến <= 500 m, không lọc theo zone).
-- Guide: docs/guide/warehouse/05-matching-transactions.md; docs/guide/contracts.md
--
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
        pickup_point,
        dropoff_point
    FROM ride_requests
    WHERE replay_id = %(replay_id)s
      AND request_id = %(request_id)s
      AND status = 'waiting'
      AND match_eligible = TRUE
      AND pickup_point IS NOT NULL
      AND dropoff_point IS NOT NULL
      AND expires_at > %(now)s::TIMESTAMPTZ
      AND requested_at <= %(now)s::TIMESTAMPTZ
)
SELECT
    c.request_id AS candidate_request_id,
    c.requested_at AS candidate_requested_at,
    c.expires_at AS candidate_expires_at,
    c.pickup_zone_id AS candidate_pickup_zone_id,
    c.dropoff_zone_id AS candidate_dropoff_zone_id,
    c.version AS candidate_version,
    ST_Distance(a.pickup_point, c.pickup_point, false) AS pickup_distance_m,
    ST_Distance(a.dropoff_point, c.dropoff_point, false) AS dropoff_distance_m
FROM anchor a
INNER JOIN ride_requests c
    ON c.replay_id = a.replay_id
   AND c.scope_id IS NOT DISTINCT FROM a.scope_id
   AND c.request_id <> a.request_id
   AND c.status = 'waiting'
   AND c.match_eligible = TRUE
   AND c.pickup_point IS NOT NULL
   AND c.dropoff_point IS NOT NULL
   AND c.expires_at > %(now)s::TIMESTAMPTZ
   AND c.requested_at <= %(now)s::TIMESTAMPTZ
   AND ST_DWithin(a.pickup_point, c.pickup_point, %(pickup_radius_m)s, false)
   AND ST_DWithin(a.dropoff_point, c.dropoff_point, %(dropoff_radius_m)s, false)
WHERE NOT EXISTS (
    SELECT 1
    FROM rejected_pairs rp
    WHERE rp.replay_id = a.replay_id
      AND rp.request_low_id = LEAST(a.request_id, c.request_id)
      AND rp.request_high_id = GREATEST(a.request_id, c.request_id)
)
ORDER BY
    c.requested_at ASC,
    pickup_distance_m ASC,
    dropoff_distance_m ASC,
    c.request_id ASC
LIMIT %(limit)s;
