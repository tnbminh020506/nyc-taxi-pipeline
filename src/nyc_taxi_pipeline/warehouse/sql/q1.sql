-- One accepted log fanned out atomically. Each branch claims its own delivery rows.
CREATE TABLE IF NOT EXISTS q1_work (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scope_id text NOT NULL, replay_id text NOT NULL, raw_topic text NOT NULL,
    raw_partition int NOT NULL, raw_offset bigint NOT NULL, payload jsonb NOT NULL,
    UNIQUE(scope_id,replay_id,raw_topic,raw_partition,raw_offset)
);
CREATE TABLE IF NOT EXISTS q1_delivery (
    work_id bigint NOT NULL REFERENCES q1_work(id), branch text NOT NULL CHECK (branch IN ('s1','s2')),
    done boolean NOT NULL DEFAULT false,
    PRIMARY KEY(work_id,branch)
);
CREATE INDEX IF NOT EXISTS q1_delivery_pending ON q1_delivery(branch,work_id) WHERE NOT done;
CREATE OR REPLACE VIEW q1_receipt AS
 SELECT d.branch,w.scope_id,w.replay_id,w.raw_topic,w.raw_partition,w.raw_offset
 FROM q1_delivery d JOIN q1_work w ON w.id=d.work_id WHERE d.done;
CREATE TABLE IF NOT EXISTS q1_pickup (
 scope_id text NOT NULL,replay_id text NOT NULL,trip_id text NOT NULL,members text[] NOT NULL,
 ordered boolean NOT NULL, work_id bigint NOT NULL REFERENCES q1_work(id), completed boolean NOT NULL DEFAULT false,
 PRIMARY KEY(scope_id,replay_id,trip_id)
);
CREATE TABLE IF NOT EXISTS q1_dropoff (
 scope_id text NOT NULL,replay_id text NOT NULL,trip_id text NOT NULL,request_id text NOT NULL,
 event_time timestamptz NOT NULL,zone_id int NOT NULL,work_id bigint NOT NULL REFERENCES q1_work(id),
 status text NOT NULL DEFAULT 'pending' CHECK(status IN ('pending','valid','wrong_member','pickup_timeout')),
 policy_version text NOT NULL DEFAULT 'pickup_wait_v1',
 PRIMARY KEY(scope_id,replay_id,trip_id,request_id)
);
CREATE INDEX IF NOT EXISTS q1_dropoff_pending ON q1_dropoff(scope_id,replay_id,event_time) WHERE status='pending';
CREATE TABLE IF NOT EXISTS q1_spike_bucket (
 scope_id text NOT NULL,replay_id text NOT NULL,zone_id int NOT NULL, start_at timestamptz NOT NULL,
 requests bigint NOT NULL, alerted boolean NOT NULL DEFAULT false,
 PRIMARY KEY(scope_id,replay_id,zone_id,start_at)
);
CREATE TABLE IF NOT EXISTS q1_s1_stage (
 scope_id text NOT NULL,replay_id text NOT NULL, work_ids bigint[] NOT NULL,
 outputs jsonb NOT NULL,alerts jsonb NOT NULL,
 PRIMARY KEY(scope_id,replay_id)
);
CREATE TABLE IF NOT EXISTS q1_spike_progress (
 scope_id text NOT NULL,replay_id text NOT NULL,first_start timestamptz NOT NULL,through_time timestamptz NOT NULL,
 PRIMARY KEY(scope_id,replay_id)
);

-- A snapshot can select a fact only when every contributing accepted raw offset is pinned.
CREATE TABLE IF NOT EXISTS q1_fact (
 scope_id text NOT NULL,replay_id text NOT NULL,measure text NOT NULL,work_id bigint NOT NULL REFERENCES q1_work(id),
 event_time timestamptz NOT NULL,zone_id int NOT NULL,dependencies bigint[] NOT NULL,
 PRIMARY KEY(scope_id,replay_id,measure,work_id)
);
CREATE INDEX IF NOT EXISTS q1_fact_window ON q1_fact(scope_id,replay_id,event_time);
-- One row per final zone. Only the primary contribution counts at system scope.
ALTER TABLE q1_fact ADD COLUMN IF NOT EXISTS contributes_global boolean NOT NULL DEFAULT true;
