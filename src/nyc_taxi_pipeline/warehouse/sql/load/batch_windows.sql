-- Bước 3.2 | Bảo | Công bố bảng batch_window_counts (tổng hợp độc lập 5 chỉ số sau ba batch).
-- Guide: docs/guide/warehouse/03-batch-publication.md; docs/guide/contracts.md

INSERT INTO batch_window_counts (
    scope_id,
    batch_version,
    replay_id,
    zone_id,
    window_start,
    window_end,
    request_count,
    pickup_trip_count,
    dropoff_request_count,
    completed_trip_count,
    shared_trip_count,
    coverage_status,
    coverage,
    is_final,
    updated_at
)
VALUES (
    %(scope_id)s,
    %(batch_version)s,
    %(replay_id)s,
    %(zone_id)s,
    %(window_start)s,
    %(window_end)s,
    %(request_count)s,
    %(pickup_trip_count)s,
    %(dropoff_request_count)s,
    %(completed_trip_count)s,
    %(shared_trip_count)s,
    %(coverage_status)s,
    %(coverage)s::jsonb,
    %(is_final)s,
    NOW()
)
ON CONFLICT (scope_id, batch_version, zone_id, window_start)
DO UPDATE SET
    replay_id             = COALESCE(EXCLUDED.replay_id, batch_window_counts.replay_id),
    window_end            = EXCLUDED.window_end,
    request_count         = EXCLUDED.request_count,
    pickup_trip_count     = EXCLUDED.pickup_trip_count,
    dropoff_request_count = EXCLUDED.dropoff_request_count,
    completed_trip_count  = EXCLUDED.completed_trip_count,
    shared_trip_count     = EXCLUDED.shared_trip_count,
    coverage_status       = EXCLUDED.coverage_status,
    coverage              = EXCLUDED.coverage,
    is_final              = EXCLUDED.is_final,
    updated_at            = NOW();
