-- Bước 3.2 | Bảo | Upsert tổng tuyệt đối theo phút vào stream_minute_counts (Stream 2).
-- Guide: docs/guide/warehouse/04-demand-storage.md; docs/guide/contracts.md
--
-- Quy tắc:
-- - Gán tổng tuyệt đối (vd 2, 3, 6, 8) thay vì cộng delta; bỏ qua update_version cũ/trùng để retry không làm sai tổng.
-- - Cho phép dữ liệu muộn cập nhật bucket cũ khi is_final = FALSE.

INSERT INTO stream_minute_counts (
    replay_id,
    scope_id,
    zone_id,
    minute_start,
    minute_end,
    request_count,
    pickup_trip_count,
    dropoff_request_count,
    completed_trip_count,
    shared_trip_count,
    update_version,
    coverage_status,
    coverage,
    is_final,
    updated_at
)
VALUES (
    %(replay_id)s,
    %(scope_id)s,
    %(zone_id)s,
    %(minute_start)s,
    %(minute_end)s,
    %(request_count)s,
    %(pickup_trip_count)s,
    %(dropoff_request_count)s,
    %(completed_trip_count)s,
    %(shared_trip_count)s,
    %(update_version)s,
    %(coverage_status)s,
    %(coverage)s::jsonb,
    %(is_final)s,
    NOW()
)
ON CONFLICT (replay_id, zone_id, minute_start)
DO UPDATE SET
    scope_id              = COALESCE(stream_minute_counts.scope_id, EXCLUDED.scope_id),
    minute_end            = EXCLUDED.minute_end,
    request_count         = EXCLUDED.request_count,
    pickup_trip_count     = EXCLUDED.pickup_trip_count,
    dropoff_request_count = EXCLUDED.dropoff_request_count,
    completed_trip_count  = EXCLUDED.completed_trip_count,
    shared_trip_count     = EXCLUDED.shared_trip_count,
    update_version        = EXCLUDED.update_version,
    coverage_status       = EXCLUDED.coverage_status,
    coverage              = stream_minute_counts.coverage || EXCLUDED.coverage,
    is_final              = stream_minute_counts.is_final OR EXCLUDED.is_final,
    updated_at            = NOW()
WHERE stream_minute_counts.is_final = FALSE
  AND EXCLUDED.update_version > stream_minute_counts.update_version;
