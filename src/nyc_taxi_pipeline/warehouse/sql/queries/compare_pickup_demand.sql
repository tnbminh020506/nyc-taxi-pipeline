-- Bước 3.3 | Bảo | Đối soát điểm nóng theo snapshot hai baseline của cửa sổ (stream_window_counts).
-- Guide: docs/guide/warehouse/07-reconciliation.md; docs/guide/contracts.md
--
-- Quy tắc:
-- - Đọc trực tiếp snapshot hai baseline đã giữ lúc mở cửa sổ (không join historical_baseline hiện hành thay thế).
-- - LEFT JOIN taxi_zones để giữ mã vùng chưa có tên trong lookup.
-- - Tỷ lệ vượt = 100 * (request_count - baseline) / baseline; trả NULL kèm lý do nếu baseline thiếu hoặc = 0.

SELECT
    s.scope_id,
    s.replay_id,
    s.zone_id,
    COALESCE(NULLIF(btrim(z.zone_name), ''), s.zone_id::TEXT) AS zone_name,
    COALESCE(NULLIF(btrim(z.borough), ''), 'Unknown') AS borough,
    s.window_start,
    s.window_end,
    s.request_count,
    s.baseline_publication_version,
    -- Baseline 1: all_days
    s.baseline_all_days_value,
    s.baseline_all_days_ref_windows,
    CASE
        WHEN s.baseline_all_days_value IS NULL THEN FALSE
        ELSE s.request_count::NUMERIC > s.baseline_all_days_value
    END AS exceeded_all_days,
    CASE
        WHEN s.baseline_all_days_value IS NULL OR s.baseline_all_days_value = 0 THEN NULL
        ELSE ROUND(100.0 * (s.request_count::NUMERIC - s.baseline_all_days_value) / s.baseline_all_days_value, 2)
    END AS all_days_change_pct,
    CASE
        WHEN s.baseline_all_days_value IS NULL THEN 'missing_baseline'
        WHEN s.baseline_all_days_value = 0 THEN 'zero_baseline'
        ELSE NULL
    END AS all_days_unavailable_reason,
    -- Baseline 2: same_weekday
    s.baseline_same_weekday_value,
    s.baseline_same_weekday_ref_windows,
    CASE
        WHEN s.baseline_same_weekday_value IS NULL THEN FALSE
        ELSE s.request_count::NUMERIC > s.baseline_same_weekday_value
    END AS exceeded_same_weekday,
    CASE
        WHEN s.baseline_same_weekday_value IS NULL OR s.baseline_same_weekday_value = 0 THEN NULL
        ELSE ROUND(100.0 * (s.request_count::NUMERIC - s.baseline_same_weekday_value) / s.baseline_same_weekday_value, 2)
    END AS same_weekday_change_pct,
    CASE
        WHEN s.baseline_same_weekday_value IS NULL THEN 'missing_baseline'
        WHEN s.baseline_same_weekday_value = 0 THEN 'zero_baseline'
        ELSE NULL
    END AS same_weekday_unavailable_reason,
    s.request_coverage_status,
    s.request_is_final
FROM stream_window_counts s
LEFT JOIN taxi_zones z
    ON z.zone_id = s.zone_id
WHERE s.scope_id = %(scope_id)s
  AND s.window_start = %(window_start)s::TIMESTAMPTZ
  AND (%(replay_id)s IS NULL OR s.replay_id = %(replay_id)s)
ORDER BY
    GREATEST(
        COALESCE(
            CASE WHEN s.baseline_all_days_value > 0
                 THEN 100.0 * (s.request_count::NUMERIC - s.baseline_all_days_value) / s.baseline_all_days_value
                 ELSE NULL END,
            -999999
        ),
        COALESCE(
            CASE WHEN s.baseline_same_weekday_value > 0
                 THEN 100.0 * (s.request_count::NUMERIC - s.baseline_same_weekday_value) / s.baseline_same_weekday_value
                 ELSE NULL END,
            -999999
        )
    ) DESC,
    s.request_count DESC,
    s.zone_id ASC;
