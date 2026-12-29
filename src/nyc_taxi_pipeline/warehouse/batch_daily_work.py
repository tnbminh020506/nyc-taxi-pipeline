"""Refresh daily pickup summaries after window publication."""
from .connection import transaction
from .replay_state import execute, rows


def refresh_one(dsn, scope, zones):
    with transaction(dsn) as conn:
        work = rows(conn, """
            SELECT business_date FROM batch_daily_work WHERE scope_id=%s
              AND (refreshed_at IS NULL OR requested_at>refreshed_at)
            ORDER BY requested_at LIMIT 1 FOR UPDATE SKIP LOCKED
        """, (scope,))
        if not work:
            return False
        day = work[0]["business_date"]
        execute(conn, """
            WITH bounds AS (
                SELECT %s::date AS day, %s::date::timestamp AT TIME ZONE 'America/New_York' AS lo,
                       (%s::date + 1)::timestamp AT TIME ZONE 'America/New_York' AS hi
            ), versions AS (
                SELECT DISTINCT ON (w.window_start) w.window_start, w.batch_version, b.cutoff
                FROM batch_window_counts w JOIN batch_runs b USING (scope_id,batch_version) CROSS JOIN bounds
                WHERE w.scope_id=%s AND w.window_start>=lo AND w.window_start<hi AND b.publication_status='published'
                  AND w.is_final AND w.coverage_status='confirmed'
                ORDER BY w.window_start,b.published_at DESC,w.batch_version DESC
            ), anchor AS (
                SELECT batch_version,cutoff FROM versions ORDER BY window_start DESC LIMIT 1
            ), grid AS (
                SELECT unnest(%s::int[]) AS zone_id UNION
                SELECT DISTINCT w.zone_id FROM batch_window_counts w JOIN versions USING (window_start,batch_version)
                WHERE w.scope_id=%s
            ), pickup AS (
                SELECT w.zone_id,sum(w.pickup_trip_count) AS total,
                       count(*) FILTER(WHERE w.pickup_trip_count>0) AS active
                FROM batch_window_counts w JOIN versions USING (window_start,batch_version)
                WHERE w.scope_id=%s AND w.is_final AND w.coverage_status='confirmed'
                GROUP BY w.zone_id
            ), coverage AS (
                SELECT count(*) AS covered, extract(epoch FROM least(max(v.cutoff),hi)-lo)::int/900 AS expected
                FROM versions v CROSS JOIN bounds GROUP BY lo,hi
            )
            INSERT INTO daily_pickup_averages(
                scope_id,batch_version,zone_id,business_date,cutoff,pickup_trip_sum,active_window_count,
                average_pickup_trips,is_day_final,covered_window_count,expected_window_count,coverage_status
            )
            SELECT %s,a.batch_version,g.zone_id,b.day,a.cutoff,coalesce(p.total,0),coalesce(p.active,0),
                   p.total::numeric/nullif(p.active,0),a.cutoff>=b.hi AND c.covered=c.expected,
                   c.covered,c.expected,CASE WHEN c.covered=c.expected THEN 'complete' ELSE 'partial' END
            FROM grid g LEFT JOIN pickup p USING(zone_id) CROSS JOIN bounds b CROSS JOIN anchor a CROSS JOIN coverage c
            ON CONFLICT(scope_id,batch_version,zone_id,business_date) DO UPDATE SET
                pickup_trip_sum=excluded.pickup_trip_sum,active_window_count=excluded.active_window_count,
                average_pickup_trips=excluded.average_pickup_trips,is_day_final=excluded.is_day_final,
                covered_window_count=excluded.covered_window_count,expected_window_count=excluded.expected_window_count,
                coverage_status=excluded.coverage_status
        """, (day, day, day, scope, list(zones or ()), scope, scope, scope))
        execute(conn, """
            UPDATE batch_daily_work SET refreshed_at=clock_timestamp() WHERE scope_id=%s AND business_date=%s
        """, (scope, day))
        return True
