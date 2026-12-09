-- Bước 3.3 | Bảo | Đối soát độc lập Batch View vs Stream View trên cùng scope, zone và cửa sổ 15 phút.
-- Guide: docs/guide/warehouse/07-reconciliation.md; docs/guide/contracts.md
--
-- Quy tắc:
-- - FULL OUTER JOIN để lộ rõ dòng thiếu ở một phía (không mặc định thiếu thành 0).
-- - Chỉ đánh equal / mismatch khi cả hai phía đều final và coverage đã confirmed.
-- - Hiện đủ 5 chỉ số (request, pickup_trip, dropoff_request, completed_trip, shared_trip) và 5 delta riêng.

WITH batch_side AS (
    SELECT
        b.scope_id,
        b.batch_version,
        b.zone_id,
        b.window_start,
        b.window_end,
        b.request_count,
        b.pickup_trip_count,
        b.dropoff_request_count,
        b.completed_trip_count,
        b.shared_trip_count,
        b.coverage_status,
        b.is_final
    FROM batch_window_counts b
    WHERE b.scope_id = %(scope_id)s
      AND b.batch_version = %(batch_version)s
      AND (%(window_start)s IS NULL OR b.window_start = %(window_start)s::TIMESTAMPTZ)
),
stream_side AS (
    SELECT
        s.scope_id,
        s.replay_id,
        s.zone_id,
        s.window_start,
        s.window_end,
        s.request_count,
        s.pickup_trip_count,
        s.dropoff_request_count,
        s.completed_trip_count,
        s.shared_trip_count,
        s.request_coverage_status,
        s.lifecycle_coverage_status,
        s.request_is_final,
        s.lifecycle_is_final,
        s.is_final,
        s.baseline_publication_version
    FROM stream_window_counts s
    WHERE s.scope_id = %(scope_id)s
      AND (%(window_start)s IS NULL OR s.window_start = %(window_start)s::TIMESTAMPTZ)
)
SELECT
    COALESCE(b.scope_id, s.scope_id) AS scope_id,
    %(batch_version)s AS batch_version,
    s.replay_id,
    COALESCE(b.zone_id, s.zone_id) AS zone_id,
    COALESCE(NULLIF(btrim(z.zone_name), ''), COALESCE(b.zone_id, s.zone_id)::TEXT) AS zone_name,
    COALESCE(NULLIF(btrim(z.borough), ''), 'Unknown') AS borough,
    COALESCE(b.window_start, s.window_start) AS window_start,
    COALESCE(b.window_end, s.window_end) AS window_end,
    -- 5 chỉ số Batch
    b.request_count AS batch_request_count,
    b.pickup_trip_count AS batch_pickup_trip_count,
    b.dropoff_request_count AS batch_dropoff_request_count,
    b.completed_trip_count AS batch_completed_trip_count,
    b.shared_trip_count AS batch_shared_trip_count,
    -- 5 chỉ số Stream
    s.request_count AS stream_request_count,
    s.pickup_trip_count AS stream_pickup_trip_count,
    s.dropoff_request_count AS stream_dropoff_request_count,
    s.completed_trip_count AS stream_completed_trip_count,
    s.shared_trip_count AS stream_shared_trip_count,
    -- 5 Delta (Stream - Batch; NULL nếu một phía thiếu dòng)
    (s.request_count - b.request_count) AS delta_request_count,
    (s.pickup_trip_count - b.pickup_trip_count) AS delta_pickup_trip_count,
    (s.dropoff_request_count - b.dropoff_request_count) AS delta_dropoff_request_count,
    (s.completed_trip_count - b.completed_trip_count) AS delta_completed_trip_count,
    (s.shared_trip_count - b.shared_trip_count) AS delta_shared_trip_count,
    -- Trạng thái đối soát
    b.coverage_status AS batch_coverage_status,
    b.is_final AS batch_is_final,
    s.request_coverage_status AS stream_request_coverage_status,
    s.lifecycle_coverage_status AS stream_lifecycle_coverage_status,
    s.is_final AS stream_is_final,
    s.baseline_publication_version,
    CASE
        WHEN b.zone_id IS NULL OR s.zone_id IS NULL THEN 'pending'
        WHEN b.is_final IS NOT TRUE OR s.is_final IS NOT TRUE THEN 'pending'
        WHEN b.coverage_status <> 'confirmed'
             OR s.request_coverage_status <> 'confirmed'
             OR s.lifecycle_coverage_status <> 'confirmed' THEN 'pending'
        WHEN s.request_count = b.request_count
             AND s.pickup_trip_count = b.pickup_trip_count
             AND s.dropoff_request_count = b.dropoff_request_count
             AND s.completed_trip_count = b.completed_trip_count
             AND s.shared_trip_count = b.shared_trip_count THEN 'equal'
        ELSE 'mismatch'
    END AS reconciliation_status,
    CASE
        WHEN b.zone_id IS NULL THEN 'missing_batch_row'
        WHEN s.zone_id IS NULL THEN 'missing_stream_row'
        WHEN b.is_final IS NOT TRUE THEN 'batch_not_final'
        WHEN s.is_final IS NOT TRUE THEN 'stream_not_final'
        WHEN b.coverage_status <> 'confirmed' THEN 'batch_coverage_not_confirmed'
        WHEN s.request_coverage_status <> 'confirmed' OR s.lifecycle_coverage_status <> 'confirmed'
            THEN 'stream_coverage_not_confirmed'
        WHEN s.request_count = b.request_count
             AND s.pickup_trip_count = b.pickup_trip_count
             AND s.dropoff_request_count = b.dropoff_request_count
             AND s.completed_trip_count = b.completed_trip_count
             AND s.shared_trip_count = b.shared_trip_count THEN 'exact_match'
        ELSE 'count_divergence'
    END AS reconciliation_reason
FROM batch_side b
FULL OUTER JOIN stream_side s
    ON b.scope_id = s.scope_id
   AND b.zone_id = s.zone_id
   AND b.window_start = s.window_start
LEFT JOIN taxi_zones z
    ON z.zone_id = COALESCE(b.zone_id, s.zone_id)
ORDER BY
    COALESCE(b.window_start, s.window_start) ASC,
    COALESCE(b.zone_id, s.zone_id) ASC;
