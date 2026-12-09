-- Bước 3.2 | Bảo | Staging / nạp bảng historical_baseline (Batch 1: all_days & same_weekday).
-- Guide: docs/guide/warehouse/03-batch-publication.md; docs/guide/contracts.md

INSERT INTO historical_baseline (
    scope_id,
    batch_version,
    baseline_type,
    zone_id,
    slot_15m,
    weekday_key,
    applies_on,
    request_sum,
    reference_windows,
    baseline_value,
    history_start,
    history_end,
    cutoff
)
VALUES (
    %(scope_id)s,
    %(batch_version)s,
    %(baseline_type)s,
    %(zone_id)s,
    %(slot_15m)s,
    %(weekday_key)s,
    %(applies_on)s,
    %(request_sum)s,
    %(reference_windows)s,
    %(baseline_value)s,
    %(history_start)s,
    %(history_end)s,
    %(cutoff)s
)
ON CONFLICT (scope_id, batch_version, baseline_type, zone_id, slot_15m, weekday_key, applies_on)
DO UPDATE SET
    request_sum       = EXCLUDED.request_sum,
    reference_windows = EXCLUDED.reference_windows,
    baseline_value    = EXCLUDED.baseline_value,
    history_start     = EXCLUDED.history_start,
    history_end       = EXCLUDED.history_end,
    cutoff            = EXCLUDED.cutoff;
