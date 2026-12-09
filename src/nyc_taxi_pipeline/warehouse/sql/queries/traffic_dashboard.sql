-- Bước 3.3 | Bảo | Truy vấn Dashboard lưu lượng: Rolling 60 phút (stream_minute_counts) + Daily Pickup Average (Batch 3).
-- Guide: docs/guide/warehouse/04-demand-storage.md; docs/guide/warehouse/07-reconciliation.md

WITH rolling_60m AS (
    SELECT
        m.zone_id,
        SUM(m.pickup_trip_count) AS pickup_trip_count_60m,
        SUM(m.request_count) AS request_count_60m,
        SUM(m.dropoff_request_count) AS dropoff_request_count_60m,
        SUM(m.completed_trip_count) AS completed_trip_count_60m,
        SUM(m.shared_trip_count) AS shared_trip_count_60m,
        COUNT(*) AS minute_buckets_present,
        COUNT(*) FILTER (WHERE m.coverage_status = 'provisional') AS provisional_buckets,
        COUNT(*) FILTER (WHERE m.coverage_status = 'missing') AS missing_buckets,
        MIN(m.minute_start) AS rolling_from,
        MAX(m.minute_end) AS rolling_to
    FROM stream_minute_counts m
    WHERE m.replay_id = %(replay_id)s
      AND m.minute_start >= (%(as_of)s::TIMESTAMPTZ - INTERVAL '60 minutes')
      AND m.minute_start < %(as_of)s::TIMESTAMPTZ
    GROUP BY m.zone_id
),
latest_daily_batch AS (
    SELECT br.batch_version
    FROM batch_runs br
    WHERE br.scope_id = %(scope_id)s
      AND br.publication_status = 'published'
      AND (
          (%(batch_version)s IS NOT NULL AND br.batch_version = %(batch_version)s)
          OR (%(batch_version)s IS NULL AND br.cutoff <= %(as_of)s::TIMESTAMPTZ)
      )
    ORDER BY br.cutoff DESC, br.published_at DESC NULLS LAST
    LIMIT 1
),
daily_avg AS (
    SELECT
        d.zone_id,
        d.batch_version,
        d.business_date,
        d.pickup_trip_sum,
        d.active_window_count,
        d.average_pickup_trips,
        d.is_day_final,
        d.cutoff
    FROM daily_pickup_averages d
    INNER JOIN latest_daily_batch ldb
        ON ldb.batch_version = d.batch_version
    WHERE d.scope_id = %(scope_id)s
      AND d.business_date = (%(as_of)s::TIMESTAMPTZ AT TIME ZONE 'America/New_York')::DATE
),
all_zones AS (
    SELECT zone_id FROM rolling_60m
    UNION
    SELECT zone_id FROM daily_avg
)
SELECT
    az.zone_id,
    COALESCE(NULLIF(btrim(z.zone_name), ''), az.zone_id::TEXT) AS zone_name,
    COALESCE(NULLIF(btrim(z.borough), ''), 'Unknown') AS borough,
    r.pickup_trip_count_60m,
    r.request_count_60m,
    r.dropoff_request_count_60m,
    r.completed_trip_count_60m,
    r.shared_trip_count_60m,
    r.minute_buckets_present,
    r.provisional_buckets,
    r.missing_buckets,
    r.rolling_from,
    r.rolling_to,
    d.batch_version AS daily_batch_version,
    d.business_date,
    d.pickup_trip_sum AS daily_pickup_trip_sum,
    d.active_window_count AS daily_active_window_count,
    d.average_pickup_trips AS daily_pickup_average,
    d.is_day_final
FROM all_zones az
LEFT JOIN rolling_60m r ON r.zone_id = az.zone_id
LEFT JOIN daily_avg d ON d.zone_id = az.zone_id
LEFT JOIN taxi_zones z ON z.zone_id = az.zone_id
ORDER BY
    COALESCE(r.pickup_trip_count_60m, 0) DESC,
    COALESCE(d.average_pickup_trips, 0) DESC,
    az.zone_id ASC;
