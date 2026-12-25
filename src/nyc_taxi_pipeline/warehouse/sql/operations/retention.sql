-- Bước 3.2 | Bảo | Chọn danh sách trip vận hành đã kết thúc và đủ điều kiện dọn (retention).
-- Guide: docs/guide/warehouse/06-schedule-retention.md; docs/guide/contracts.md
--
-- Điều kiện:
-- 1. Trip đã completed/cancelled trước mốc cutoff.
-- 2. Pickup outbox đã acked và toàn bộ lịch scheduled_events đã acked/quarantined.
-- 3. Không có request thành viên nào còn đang chờ/gia hạn.
-- Lưu ý: Tuyệt đối KHÔNG xóa dedup_ledger, stream_minute_counts hay batch/stream_window_counts.

SELECT t.trip_id, t.completed_at, coalesce(t.completed_zone_ids, ARRAY[t.completed_zone_id]), t.status
FROM trips t
WHERE t.replay_id = %(replay_id)s
  AND COALESCE(t.scope_id, %(scope_id)s) = %(scope_id)s
  AND t.status IN ('completed', 'cancelled')
  AND COALESCE(t.completed_at, t.updated_at) <= %(eligible_before)s::TIMESTAMPTZ
  AND NOT EXISTS (
      SELECT 1
      FROM pickup_outbox po
      WHERE po.trip_id = t.trip_id
        AND (po.status <> 'acked' OR NOT EXISTS (
            SELECT 1 FROM archive_receipts ar
            WHERE ar.scope_id = %(scope_id)s AND ar.replay_id = t.replay_id
              AND ar.kind = 'events' AND ar.status = 'committed' AND ar.covered_ids ? po.event_id
        ))
  )
  AND NOT EXISTS (
      SELECT 1
      FROM scheduled_events se
      WHERE se.trip_id = t.trip_id
        AND (se.status <> 'acked' OR NOT EXISTS (
            SELECT 1 FROM archive_receipts ar
            WHERE ar.scope_id = %(scope_id)s AND ar.replay_id = t.replay_id
              AND ar.kind = 'events' AND ar.status = 'committed' AND ar.covered_ids ? se.event_id
        ))
  )
  AND NOT EXISTS (
      SELECT 1
      FROM trip_requests tr
      INNER JOIN ride_requests rr
          ON rr.replay_id = tr.replay_id AND rr.request_id = tr.request_id
      WHERE tr.trip_id = t.trip_id
        AND rr.status IN ('waiting', 'reserved', 'awaiting_extension')
  )
  AND (
      NOT %(require_journal_receipt)s OR NOT EXISTS (
          SELECT 1 FROM transition_journal j
          WHERE j.replay_id = t.replay_id
            AND (j.entity_id IN (t.trip_id, t.proposal_id)
                OR EXISTS (SELECT 1 FROM trip_requests tr WHERE tr.trip_id = t.trip_id AND tr.request_id = j.entity_id))
            AND NOT EXISTS (
                SELECT 1 FROM archive_receipts ar WHERE ar.archive_id = j.archived_receipt_id
                  AND ar.kind = 'journal' AND ar.status = 'committed'
                  AND ar.scope_id = %(scope_id)s AND ar.replay_id = t.replay_id
            )
      )
  )
  -- @publication_proof
  AND (
      t.status = 'cancelled'
      OR EXISTS (
          SELECT 1 FROM q1_final_trip f
          JOIN q1_publication q USING (scope_id, cutoff, snapshot_id)
          JOIN batch_runs r ON (r.scope_id,r.replay_id,r.cutoff,r.input_snapshot_id,
                                r.admission_policy_version,r.archive_offset_ranges)
                             = (q.scope_id,q.replay_id,q.cutoff,q.snapshot_id,q.policy_version,q.raw_ranges)
          JOIN batch_window_counts b ON (b.scope_id,b.batch_version) = (r.scope_id,r.batch_version)
          WHERE f.scope_id = %(scope_id)s AND q.replay_id = t.replay_id AND f.trip_id = t.trip_id
            AND r.publication_status='published' AND r.coverage->>'status'='confirmed'
            AND b.zone_id = ANY(coalesce(t.completed_zone_ids, ARRAY[t.completed_zone_id]))
            AND b.window_end = f.cutoff
            AND b.window_start <= t.completed_at AND t.completed_at < b.window_end
            AND b.coverage_status='confirmed' AND b.is_final AND b.completed_trip_count > 0
          GROUP BY b.batch_version
          HAVING count(*) = cardinality(coalesce(t.completed_zone_ids, ARRAY[t.completed_zone_id]))
      )
  );
