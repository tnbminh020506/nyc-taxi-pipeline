-- Bước 3.3 | Bảo | Truy vết vòng đời ghép xe & vận hành: request -> proposal -> trip -> outbox -> lịch trả -> HDFS receipt.
-- Guide: docs/guide/warehouse/07-reconciliation.md; docs/guide/contracts.md

WITH archive_summary AS (
    SELECT
        replay_id,
        COUNT(*) FILTER (WHERE kind = 'events' AND status = 'committed') AS committed_events_receipts,
        COUNT(*) FILTER (WHERE kind = 'journal' AND status = 'committed') AS committed_journal_receipts
    FROM archive_receipts
    WHERE replay_id = %(replay_id)s
    GROUP BY replay_id
)
SELECT
    rr.replay_id,
    rr.request_id,
    rr.status AS request_status,
    rr.requested_at,
    rr.expires_at,
    rr.extension_count,
    rr.pickup_zone_id,
    COALESCE(NULLIF(btrim(zp.zone_name), ''), rr.pickup_zone_id::TEXT) AS pickup_zone_name,
    rr.dropoff_zone_id,
    COALESCE(NULLIF(btrim(zd.zone_name), ''), rr.dropoff_zone_id::TEXT) AS dropoff_zone_name,
    mp.proposal_id,
    mp.status AS proposal_status,
    mp.pickup_distance_m,
    mp.dropoff_distance_m,
    t.trip_id,
    t.trip_mode,
    t.status AS trip_status,
    t.trip_started_at,
    t.completed_at AS trip_completed_at,
    tr.member_order,
    tr.consent_reference,
    tr.dropoff_completed_at AS member_dropoff_completed_at,
    tr.status AS member_status,
    po.outbox_id,
    po.status AS pickup_outbox_status,
    po.acked_at AS pickup_acked_at,
    se.scheduled_event_id,
    se.due_at AS dropoff_due_at,
    se.status AS dropoff_schedule_status,
    se.acked_at AS dropoff_acked_at,
    COALESCE(ars.committed_events_receipts, 0) AS committed_events_receipts,
    COALESCE(ars.committed_journal_receipts, 0) AS committed_journal_receipts,
    (
        t.status IN ('completed', 'cancelled')
        AND po.status = 'acked'
        AND se.status IN ('acked', 'quarantined')
        AND rr.status IN ('completed', 'cancelled')
        AND COALESCE(ars.committed_events_receipts, 0) > 0
        AND COALESCE(ars.committed_journal_receipts, 0) > 0
    ) AS retention_eligible
FROM ride_requests rr
LEFT JOIN taxi_zones zp ON zp.zone_id = rr.pickup_zone_id
LEFT JOIN taxi_zones zd ON zd.zone_id = rr.dropoff_zone_id
LEFT JOIN trip_requests tr
    ON tr.replay_id = rr.replay_id AND tr.request_id = rr.request_id
LEFT JOIN trips t
    ON t.trip_id = tr.trip_id
LEFT JOIN match_proposals mp
    ON mp.proposal_id = t.proposal_id
    OR (
        t.proposal_id IS NULL
        AND mp.replay_id = rr.replay_id
        AND (mp.request_a_id = rr.request_id OR mp.request_b_id = rr.request_id)
        AND mp.status = 'pending'
    )
LEFT JOIN pickup_outbox po
    ON po.trip_id = t.trip_id
LEFT JOIN scheduled_events se
    ON se.replay_id = rr.replay_id AND se.trip_id = t.trip_id AND se.request_id = rr.request_id
LEFT JOIN archive_summary ars
    ON ars.replay_id = rr.replay_id
WHERE rr.replay_id = %(replay_id)s
  AND (%(request_id)s IS NULL OR rr.request_id = %(request_id)s)
  AND (%(trip_id)s IS NULL OR t.trip_id = %(trip_id)s)
ORDER BY
    rr.requested_at ASC,
    rr.request_id ASC;
