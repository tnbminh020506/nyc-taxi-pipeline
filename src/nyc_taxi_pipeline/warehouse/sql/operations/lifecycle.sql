-- Bước 3.2 | Bảo | Claim 1 lịch trả khách đến hạn (CHỈ khi pickup_outbox của trip đã acked).
-- Guide: docs/guide/warehouse/06-schedule-retention.md; docs/guide/contracts.md

WITH candidate AS (
    SELECT se.scheduled_event_id
    FROM scheduled_events se
    INNER JOIN pickup_outbox po
        ON po.trip_id = se.trip_id
       AND po.status = 'acked'
    JOIN trip_requests member ON member.trip_id = se.trip_id AND member.request_id = se.request_id
    WHERE (%(scope_id)s::text IS NULL OR se.scope_id = %(scope_id)s)
      AND se.due_at <= %(now)s::TIMESTAMPTZ
      AND (
          se.status = 'pending'
          -- Worker leases must expire even if the simulation clock is paused at a cutoff.
          OR (se.status = 'claimed' AND se.lease_expires_at <= CURRENT_TIMESTAMP)
      )
      AND NOT EXISTS (
          SELECT 1
          FROM trip_requests previous
          JOIN scheduled_events earlier
            ON earlier.trip_id = previous.trip_id AND earlier.request_id = previous.request_id
          WHERE previous.trip_id = member.trip_id AND previous.member_order < member.member_order
            AND earlier.status NOT IN ('acked', 'quarantined')
      )
    ORDER BY se.due_at ASC, se.trip_id ASC, member.member_order ASC
    FOR UPDATE OF se SKIP LOCKED
    LIMIT 1
)
UPDATE scheduled_events se
SET status           = 'claimed',
    lease_token      = %(lease_token)s,
    lease_expires_at = CURRENT_TIMESTAMP + %(lease_seconds)s * INTERVAL '1 second'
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
