-- Bước 3.3 | Bảo | Truy vấn chuỗi xu hướng gradient (đủ K khung và K-1 cặp liên tiếp trong ngày).
-- Guide: docs/guide/warehouse/07-reconciliation.md; docs/guide/contracts.md

WITH chosen_series AS (
    SELECT
        dg.scope_id,
        dg.batch_version,
        dg.zone_id,
        dg.business_date,
        dg.series_end,
        br.cutoff
    FROM demand_gradients dg
    INNER JOIN batch_runs br
        ON br.scope_id = dg.scope_id
       AND br.batch_version = dg.batch_version
    WHERE dg.scope_id = %(scope_id)s
      AND br.publication_status = 'published'
      AND dg.series_end <= %(as_of)s::TIMESTAMPTZ
      AND (%(zone_id)s IS NULL OR dg.zone_id = %(zone_id)s)
      AND (%(batch_version)s IS NULL OR dg.batch_version = %(batch_version)s)
    GROUP BY dg.scope_id, dg.batch_version, dg.zone_id, dg.business_date, dg.series_end, br.cutoff
    ORDER BY dg.series_end DESC, br.cutoff DESC
),
latest_per_zone AS (
    SELECT DISTINCT ON (zone_id)
        scope_id,
        batch_version,
        zone_id,
        business_date,
        series_end
    FROM chosen_series
    ORDER BY zone_id ASC, series_end DESC, cutoff DESC
)
SELECT
    dg.scope_id,
    dg.batch_version,
    dg.zone_id,
    COALESCE(NULLIF(btrim(z.zone_name), ''), dg.zone_id::TEXT) AS zone_name,
    COALESCE(NULLIF(btrim(z.borough), ''), 'Unknown') AS borough,
    dg.business_date,
    dg.series_end,
    dg.trend_window_count AS k_windows,
    dg.pair_index,
    dg.previous_window_start,
    dg.current_window_start,
    dg.previous_count,
    dg.current_count,
    dg.gradient,
    dg.cutoff
FROM latest_per_zone lpz
INNER JOIN demand_gradients dg
    ON dg.scope_id = lpz.scope_id
   AND dg.batch_version = lpz.batch_version
   AND dg.zone_id = lpz.zone_id
   AND dg.business_date = lpz.business_date
   AND dg.series_end = lpz.series_end
LEFT JOIN taxi_zones z
    ON z.zone_id = dg.zone_id
ORDER BY
    dg.zone_id ASC,
    dg.pair_index ASC;
