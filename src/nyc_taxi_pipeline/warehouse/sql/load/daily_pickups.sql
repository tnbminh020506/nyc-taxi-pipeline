-- Bước 3.2 | Bảo | Staging / nạp bảng daily_pickup_averages (Batch 3: trung bình khung dương P > 0).
-- Guide: docs/guide/warehouse/03-batch-publication.md; docs/guide/contracts.md

INSERT INTO daily_pickup_averages (
    scope_id,
    batch_version,
    zone_id,
    business_date,
    cutoff,
    pickup_trip_sum,
    active_window_count,
    average_pickup_trips,
    is_day_final
)
VALUES (
    %(scope_id)s,
    %(batch_version)s,
    %(zone_id)s,
    %(business_date)s,
    %(cutoff)s,
    %(pickup_trip_sum)s,
    %(active_window_count)s,
    %(average_pickup_trips)s,
    %(is_day_final)s
)
ON CONFLICT (scope_id, batch_version, zone_id, business_date)
DO UPDATE SET
    cutoff               = EXCLUDED.cutoff,
    pickup_trip_sum      = EXCLUDED.pickup_trip_sum,
    active_window_count  = EXCLUDED.active_window_count,
    average_pickup_trips = EXCLUDED.average_pickup_trips,
    is_day_final         = EXCLUDED.is_day_final;
