-- Bước 3.2 | Bảo | Staging / nạp bảng demand_gradients (Batch 2: K khung liên tiếp trong ngày).
-- Guide: docs/guide/warehouse/03-batch-publication.md; docs/guide/contracts.md

INSERT INTO demand_gradients (
    scope_id,
    batch_version,
    zone_id,
    business_date,
    series_end,
    pair_index,
    previous_window_start,
    current_window_start,
    previous_count,
    current_count,
    gradient,
    trend_window_count,
    cutoff
)
VALUES (
    %(scope_id)s,
    %(batch_version)s,
    %(zone_id)s,
    %(business_date)s,
    %(series_end)s,
    %(pair_index)s,
    %(previous_window_start)s,
    %(current_window_start)s,
    %(previous_count)s,
    %(current_count)s,
    %(gradient)s,
    %(trend_window_count)s,
    %(cutoff)s
)
ON CONFLICT (scope_id, batch_version, zone_id, business_date, series_end, pair_index)
DO UPDATE SET
    previous_window_start = EXCLUDED.previous_window_start,
    current_window_start  = EXCLUDED.current_window_start,
    previous_count        = EXCLUDED.previous_count,
    current_count         = EXCLUDED.current_count,
    gradient              = EXCLUDED.gradient,
    trend_window_count    = EXCLUDED.trend_window_count,
    cutoff                = EXCLUDED.cutoff;
