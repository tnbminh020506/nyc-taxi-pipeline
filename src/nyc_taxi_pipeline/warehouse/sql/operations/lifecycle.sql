-- Bước 3.2 | Bảo | Claim 1 lịch trả khách đến hạn (CHỈ khi pickup_outbox của trip đã acked).
-- Guide: docs/guide/warehouse/06-schedule-retention.md; docs/guide/contracts.md

WITH candidate AS (
    SELECT se.scheduled_event_id
    FROM scheduled_events se
    INNER JOIN pickup_outbox po
        ON po.trip_id = se.trip_id
       AND po.status = 'acked'
    WHERE se.due_at <= %(now)s::TIMESTAMPTZ
      AND (
          se.status = 'pending'
          OR (se.status = 'claimed' AND se.lease_expires_at <= %(now)s::TIMESTAMPTZ)
      )
    ORDER BY se.due_at ASC, se.scheduled_event_id ASC
    FOR UPDATE OF se SKIP LOCKED
    LIMIT 1
)
UPDATE scheduled_events se
SET status           = 'claimed',
    lease_token      = %(lease_token)s,
    lease_expires_at = %(lease_expires_at)s::TIMESTAMPTZ
FROM candidate c
WHERE se.scheduled_event_id = c.scheduled_event_id
RETURNING
    se.scheduled_event_id,
    se.event_id,
    se.trip_id,
    se.request_id,
    se.trip_started_at,
    se.due_at,
    se.source_duration_seconds,
    se.payload,
    se.lease_token,
    TRUE AS pickup_acked;
