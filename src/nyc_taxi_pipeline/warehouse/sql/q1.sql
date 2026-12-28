-- V2 OLAP Streaming metadata & Serving View 60m (0 DB queue: bỏ q1_work / q1_delivery / q1_fact).
-- Spark S1 và Spark S2 đọc trực tiếp taxi.accepted.v1 song song theo partition và batch-upsert kết quả gọn.

CREATE TABLE IF NOT EXISTS q1_offset_receipt (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    branch text NOT NULL CHECK (branch IN ('s1', 's2')),
    raw_topic text NOT NULL,
    raw_partition int NOT NULL,
    raw_offset bigint NOT NULL,
    PRIMARY KEY (scope_id, replay_id, branch, raw_topic, raw_partition, raw_offset)
);

CREATE OR REPLACE VIEW q1_receipt AS
SELECT branch, scope_id, replay_id, raw_topic, raw_partition, raw_offset
FROM q1_offset_receipt;

-- Lightweight trip-completion state for out-of-order pickup/dropoff resolution across Spark micro-batches.
CREATE TABLE IF NOT EXISTS q1_pickup (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    trip_id text NOT NULL,
    members text[] NOT NULL,
    ordered boolean NOT NULL,
    event_time timestamptz NOT NULL,
    raw_topic text NOT NULL,
    raw_partition int NOT NULL,
    raw_offset bigint NOT NULL,
    completed boolean NOT NULL DEFAULT false,
    PRIMARY KEY (scope_id, replay_id, trip_id)
);

CREATE TABLE IF NOT EXISTS q1_dropoff (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    trip_id text NOT NULL,
    request_id text NOT NULL,
    event_time timestamptz NOT NULL,
    zone_id int NOT NULL,
    raw_topic text NOT NULL,
    raw_partition int NOT NULL,
    raw_offset bigint NOT NULL,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'valid', 'wrong_member', 'pickup_timeout')),
    policy_version text NOT NULL DEFAULT 'pickup_wait_v1',
    PRIMARY KEY (scope_id, replay_id, trip_id, request_id)
);
CREATE INDEX IF NOT EXISTS q1_dropoff_pending
    ON q1_dropoff (scope_id, replay_id, event_time)
    WHERE status = 'pending';

-- Completed trip evidence (for global reconciliation & retention publication proof).
CREATE TABLE IF NOT EXISTS q1_completed_trip (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    trip_id text NOT NULL,
    completed_at timestamptz NOT NULL,
    primary_zone_id int NOT NULL,
    zone_ids int[] NOT NULL,
    PRIMARY KEY (scope_id, replay_id, trip_id)
);
CREATE INDEX IF NOT EXISTS q1_completed_trip_window
    ON q1_completed_trip (scope_id, replay_id, completed_at);

-- S1 15-second spike state (partitioned by zone_id on Spark Executors).
CREATE TABLE IF NOT EXISTS q1_spike_bucket (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    zone_id int NOT NULL,
    start_at timestamptz NOT NULL,
    requests bigint NOT NULL,
    alerted boolean NOT NULL DEFAULT false,
    PRIMARY KEY (scope_id, replay_id, zone_id, start_at)
);

CREATE INDEX IF NOT EXISTS idx_q1_spike_bucket_time
    ON q1_spike_bucket (scope_id, replay_id, start_at);

CREATE TABLE IF NOT EXISTS q1_spike_arrival_observations (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    zone_id int NOT NULL,
    bucket_start timestamptz NOT NULL,
    request_count bigint NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS idx_q1_spike_arrival_replay
    ON q1_spike_arrival_observations (scope_id, replay_id, bucket_start);

CREATE TABLE IF NOT EXISTS q1_spike_seal_observations (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    start_at timestamptz NOT NULL,
    through_at timestamptz NOT NULL,
    evaluated_at timestamptz NOT NULL,
    simulation_anchor timestamptz,
    wall_anchor timestamptz,
    speed double precision,
    PRIMARY KEY (scope_id, replay_id, through_at)
);

CREATE TABLE IF NOT EXISTS q1_zone_spike_progress (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    zone_id int NOT NULL,
    first_start timestamptz NOT NULL,
    through_time timestamptz NOT NULL,
    PRIMARY KEY (scope_id, replay_id, zone_id)
);

-- Serving view 60 phút gần nhất (rolling [t-60m, t), auto-evicted by S2, rebuildable from stream_minute_counts).
CREATE TABLE IF NOT EXISTS stream_serving_60m (
    scope_id text NOT NULL,
    replay_id text NOT NULL,
    zone_id int NOT NULL,
    minute_start timestamptz NOT NULL,
    minute_end timestamptz NOT NULL,
    request_count bigint NOT NULL DEFAULT 0,
    pickup_trip_count bigint NOT NULL DEFAULT 0,
    dropoff_request_count bigint NOT NULL DEFAULT 0,
    completed_trip_count bigint NOT NULL DEFAULT 0,
    shared_trip_count bigint NOT NULL DEFAULT 0,
    is_final boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (replay_id, zone_id, minute_start)
);
ALTER TABLE stream_serving_60m ADD COLUMN IF NOT EXISTS is_final boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS idx_stream_serving_60m_scope_time
    ON stream_serving_60m (scope_id, replay_id, minute_start DESC);
