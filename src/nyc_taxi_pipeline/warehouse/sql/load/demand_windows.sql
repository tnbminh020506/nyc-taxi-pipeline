-- Bước 3.2 | Bảo | Upsert tổng số yêu cầu & snapshot hai baseline từ Stream 1 vào stream_window_counts.
-- Guide: docs/guide/warehouse/04-demand-storage.md; docs/guide/contracts.md
--
-- Quy tắc:
-- - Chỉ cập nhật khi request_update_version mới lớn hơn version hiện tại và cửa sổ request chưa chốt.
-- - Giữ nguyên snapshot hai baseline đã ghi lúc mở cửa sổ (không ghi đè khi retry hoặc batch công bố bản mới).
-- - Không đụng vào 4 cột lifecycle của Stream 2 (pickup/dropoff/completed/shared).

INSERT INTO stream_window_counts (
    scope_id,
    replay_id,
    zone_id,
    window_start,
    window_end,
    request_count,
    request_update_version,
    request_coverage_status,
    baseline_publication_version,
    baseline_all_days_value,
    baseline_all_days_ref_windows,
    baseline_same_weekday_value,
    baseline_same_weekday_ref_windows,
    baseline_snapshot,
    coverage,
    updated_at
)
VALUES (
    %(scope_id)s,
    %(replay_id)s,
    %(zone_id)s,
    %(window_start)s,
    %(window_end)s,
    %(request_count)s,
    %(update_version)s,
    %(coverage_status)s,
    %(baseline_publication_version)s,
    %(baseline_all_days_value)s,
    %(baseline_all_days_ref_windows)s,
    %(baseline_same_weekday_value)s,
    %(baseline_same_weekday_ref_windows)s,
    %(baseline_snapshot)s::jsonb,
    %(coverage)s::jsonb,
    NOW()
)
ON CONFLICT (scope_id, zone_id, window_start)
DO UPDATE SET
    replay_id                       = COALESCE(stream_window_counts.replay_id, EXCLUDED.replay_id),
    window_end                      = EXCLUDED.window_end,
    request_count                   = EXCLUDED.request_count,
    request_update_version          = EXCLUDED.request_update_version,
    request_coverage_status         = EXCLUDED.request_coverage_status,
    baseline_publication_version    = COALESCE(stream_window_counts.baseline_publication_version, EXCLUDED.baseline_publication_version),
    baseline_all_days_value         = COALESCE(stream_window_counts.baseline_all_days_value, EXCLUDED.baseline_all_days_value),
    baseline_all_days_ref_windows   = COALESCE(stream_window_counts.baseline_all_days_ref_windows, EXCLUDED.baseline_all_days_ref_windows),
    baseline_same_weekday_value     = COALESCE(stream_window_counts.baseline_same_weekday_value, EXCLUDED.baseline_same_weekday_value),
    baseline_same_weekday_ref_windows = COALESCE(stream_window_counts.baseline_same_weekday_ref_windows, EXCLUDED.baseline_same_weekday_ref_windows),
    baseline_snapshot               = COALESCE(stream_window_counts.baseline_snapshot, EXCLUDED.baseline_snapshot),
    coverage                        = stream_window_counts.coverage || EXCLUDED.coverage,
    updated_at                      = NOW()
WHERE stream_window_counts.request_is_final = FALSE
  AND EXCLUDED.request_update_version > stream_window_counts.request_update_version;
