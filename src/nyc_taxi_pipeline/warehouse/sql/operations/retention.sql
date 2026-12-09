-- Bước 3.2 | Bảo | Chọn danh sách trip vận hành đã kết thúc và đủ điều kiện dọn (retention).
-- Guide: docs/guide/warehouse/06-schedule-retention.md; docs/guide/contracts.md
--
-- Điều kiện:
-- 1. Trip đã completed/cancelled trước mốc cutoff.
-- 2. Pickup outbox đã acked và toàn bộ lịch scheduled_events đã acked/quarantined.
-- 3. Không có request thành viên nào còn đang chờ/gia hạn.
-- Lưu ý: Tuyệt đối KHÔNG xóa dedup_ledger, stream_minute_counts hay batch/stream_window_counts.

SELECT t.trip_id
FROM trips t
WHERE t.replay_id = %(replay_id)s
  AND t.status IN ('completed', 'cancelled')
  AND COALESCE(t.completed_at, t.updated_at) <= %(eligible_before)s::TIMESTAMPTZ
  AND NOT EXISTS (
      SELECT 1
      FROM pickup_outbox po
      WHERE po.trip_id = t.trip_id
        AND po.status <> 'acked'
  )
  AND NOT EXISTS (
      SELECT 1
      FROM scheduled_events se
      WHERE se.trip_id = t.trip_id
        AND se.status NOT IN ('acked', 'quarantined')
  )
  AND NOT EXISTS (
      SELECT 1
      FROM trip_requests tr
      INNER JOIN ride_requests rr
          ON rr.replay_id = tr.replay_id AND rr.request_id = tr.request_id
      WHERE tr.trip_id = t.trip_id
        AND rr.status IN ('waiting', 'reserved', 'awaiting_extension')
  );
