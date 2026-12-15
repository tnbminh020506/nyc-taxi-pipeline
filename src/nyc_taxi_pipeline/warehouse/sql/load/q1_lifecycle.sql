-- q1_input is a bounded, transaction-local selection from the S2 queue.
CREATE TEMP TABLE q1_delta (event_time timestamptz,zone_id int,work_id bigint,dependencies bigint[],
 r int,p int,d int,c int,s int,contributes_global boolean) ON COMMIT DROP;
INSERT INTO q1_delta
 SELECT event_time,zone_id,id,ARRAY[id],1,0,0,0,0,true FROM q1_input WHERE kind='ride_requested';
WITH picked AS (
 INSERT INTO q1_pickup(scope_id,replay_id,trip_id,members,ordered,work_id)
 SELECT scope_id,replay_id,trip_id,ARRAY(SELECT jsonb_array_elements_text(payload->'request_ids')),
        coalesce((payload->>'dropoff_ordered')::boolean,false),id
 FROM q1_input WHERE kind='pickup_completed' ON CONFLICT DO NOTHING
 RETURNING scope_id,replay_id,trip_id,cardinality(members) AS passengers
)
INSERT INTO q1_delta SELECT i.event_time,i.zone_id,i.id,ARRAY[i.id],0,1,0,0,(p.passengers>1)::int,true
 FROM picked p JOIN q1_input i USING(scope_id,replay_id,trip_id) WHERE i.kind='pickup_completed';
INSERT INTO q1_dropoff(scope_id,replay_id,trip_id,request_id,event_time,zone_id,work_id)
 SELECT scope_id,replay_id,trip_id,payload->>'request_id',event_time,zone_id,id
 FROM q1_input WHERE kind='dropoff_completed' ON CONFLICT DO NOTHING;
CREATE TEMP TABLE q1_touched ON COMMIT DROP AS
 SELECT DISTINCT scope_id,replay_id,trip_id FROM q1_input WHERE trip_id IS NOT NULL;
WITH resolved AS (
 UPDATE q1_dropoff d SET status=CASE WHEN (pw.payload->>'event_time')::timestamptz >= d.event_time + interval '24 hours' THEN 'pickup_timeout'
 WHEN d.request_id=ANY(p.members) THEN 'valid' ELSE 'wrong_member' END
 FROM q1_touched t JOIN q1_pickup p USING(scope_id,replay_id,trip_id) JOIN q1_work pw ON pw.id=p.work_id
 WHERE (d.scope_id,d.replay_id,d.trip_id)=(t.scope_id,t.replay_id,t.trip_id) AND d.status='pending'
 RETURNING d.*,p.work_id AS pickup_id
)
INSERT INTO q1_delta SELECT event_time,zone_id,work_id,ARRAY[pickup_id,work_id],0,0,1,0,0,true FROM resolved WHERE status='valid';
WITH complete AS (
 UPDATE q1_pickup p SET completed=true FROM q1_touched t
 WHERE (p.scope_id,p.replay_id,p.trip_id)=(t.scope_id,t.replay_id,t.trip_id) AND NOT p.completed
 AND NOT EXISTS (SELECT 1 FROM unnest(p.members) member WHERE NOT EXISTS (
   SELECT 1 FROM q1_dropoff d WHERE (d.scope_id,d.replay_id,d.trip_id)=(p.scope_id,p.replay_id,p.trip_id)
   AND d.request_id=member AND d.status='valid'))
 RETURNING p.*
)
-- A trip has one or two members. Keep the final dropoff and, for a tie in
-- different zones, its companion. Both depend on the full trip membership.
INSERT INTO q1_delta SELECT last.event_time,z.zone_id,z.work_id,ARRAY[p.work_id] || ARRAY(
 SELECT d.work_id FROM q1_dropoff d WHERE (d.scope_id,d.replay_id,d.trip_id)=(p.scope_id,p.replay_id,p.trip_id)
 AND d.status='valid' ORDER BY d.request_id),0,0,0,1,0,z.work_id=last.work_id FROM complete p
 CROSS JOIN LATERAL (SELECT d.event_time,d.zone_id,d.work_id FROM q1_dropoff d
 WHERE (d.scope_id,d.replay_id,d.trip_id)=(p.scope_id,p.replay_id,p.trip_id) AND d.status='valid'
 ORDER BY (p.ordered AND d.request_id=p.members[cardinality(p.members)]) DESC,
 d.event_time DESC,d.request_id COLLATE "C" DESC LIMIT 1) last
 JOIN q1_dropoff z ON (z.scope_id,z.replay_id,z.trip_id)=(p.scope_id,p.replay_id,p.trip_id)
 AND z.status='valid' AND z.event_time=last.event_time
 AND (z.work_id=last.work_id OR z.zone_id<>last.zone_id);
INSERT INTO q1_fact(scope_id,replay_id,event_time,zone_id,work_id,dependencies,measure,contributes_global)
 SELECT %(scope)s,%(replay)s,event_time,zone_id,work_id,dependencies,name,contributes_global FROM q1_delta
 CROSS JOIN LATERAL (VALUES ('request_count',r),('pickup_trip_count',p),('dropoff_request_count',d),
 ('completed_trip_count',c),('shared_trip_count',s)) AS measure(name,amount) WHERE amount=1;
INSERT INTO stream_minute_counts(scope_id,replay_id,zone_id,minute_start,minute_end,
 request_count,pickup_trip_count,dropoff_request_count,completed_trip_count,shared_trip_count,update_version)
 SELECT %(scope)s,%(replay)s, zone_id,date_trunc('minute',event_time),date_trunc('minute',event_time)+interval '1 minute',
 sum(r),sum(p),sum(d),sum(c),sum(s),1 FROM q1_delta GROUP BY 3,4,5 ORDER BY 3,4
 ON CONFLICT(replay_id,zone_id,minute_start) DO UPDATE SET
 request_count=stream_minute_counts.request_count+excluded.request_count,
 pickup_trip_count=stream_minute_counts.pickup_trip_count+excluded.pickup_trip_count,
 dropoff_request_count=stream_minute_counts.dropoff_request_count+excluded.dropoff_request_count,
 completed_trip_count=stream_minute_counts.completed_trip_count+excluded.completed_trip_count,
 shared_trip_count=stream_minute_counts.shared_trip_count+excluded.shared_trip_count,
 update_version=stream_minute_counts.update_version+1, updated_at=now() WHERE NOT stream_minute_counts.is_final;
INSERT INTO stream_window_counts(scope_id,replay_id,zone_id,window_start,window_end,
 pickup_trip_count,dropoff_request_count,completed_trip_count,shared_trip_count,lifecycle_update_version)
 SELECT %(scope)s,%(replay)s,zone_id,date_bin('15 minutes',event_time,'2000-01-01 00:00Z'::timestamptz) AS starts,
 date_bin('15 minutes',event_time,'2000-01-01 00:00Z'::timestamptz)+interval '15 minutes',
 sum(p),sum(d),sum(c),sum(s),1 FROM q1_delta GROUP BY 3,4,5 ORDER BY 3,4
 ON CONFLICT(scope_id,zone_id,window_start) DO UPDATE SET
 pickup_trip_count=stream_window_counts.pickup_trip_count+excluded.pickup_trip_count,
 dropoff_request_count=stream_window_counts.dropoff_request_count+excluded.dropoff_request_count,
 completed_trip_count=stream_window_counts.completed_trip_count+excluded.completed_trip_count,
 shared_trip_count=stream_window_counts.shared_trip_count+excluded.shared_trip_count,
 lifecycle_update_version=stream_window_counts.lifecycle_update_version+1,updated_at=now()
 WHERE NOT stream_window_counts.lifecycle_is_final;
