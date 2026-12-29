-- Schema additions for durable replay, admission and batch publication.
ALTER TABLE historical_baseline
    ALTER COLUMN history_start DROP NOT NULL,
    ALTER COLUMN history_end DROP NOT NULL;
ALTER TABLE batch_window_counts
    ALTER COLUMN request_count DROP NOT NULL,
    ALTER COLUMN pickup_trip_count DROP NOT NULL,
    ALTER COLUMN dropoff_request_count DROP NOT NULL,
    ALTER COLUMN completed_trip_count DROP NOT NULL,
    ALTER COLUMN shared_trip_count DROP NOT NULL;
ALTER TABLE batch_runs ADD COLUMN IF NOT EXISTS snapshot_cutoff TIMESTAMPTZ;
ALTER TABLE batch_runs ADD COLUMN IF NOT EXISTS failed_branch TEXT;
ALTER TABLE batch_runs ADD COLUMN IF NOT EXISTS error TEXT;
ALTER TABLE daily_pickup_averages ADD COLUMN IF NOT EXISTS covered_window_count INTEGER;
ALTER TABLE daily_pickup_averages ADD COLUMN IF NOT EXISTS expected_window_count INTEGER;
ALTER TABLE daily_pickup_averages ADD COLUMN IF NOT EXISTS coverage_status TEXT;
-- @oltp
ALTER TABLE transition_journal ADD COLUMN IF NOT EXISTS archive_lease_token TEXT;
ALTER TABLE transition_journal ADD COLUMN IF NOT EXISTS archive_lease_until TIMESTAMPTZ;

-- @olap
ALTER TABLE q1_publication ADD COLUMN IF NOT EXISTS frozen_at TIMESTAMPTZ;
ALTER TABLE q1_publication ALTER COLUMN frozen_at SET DEFAULT clock_timestamp();

CREATE TABLE IF NOT EXISTS batch_series_status (
    scope_id TEXT NOT NULL,
    batch_version TEXT NOT NULL,
    zone_id INTEGER NOT NULL,
    series_end TIMESTAMPTZ NOT NULL,
    trend_window_count INTEGER NOT NULL,
    status TEXT NOT NULL,
    reason TEXT,
    PRIMARY KEY (scope_id, batch_version, zone_id),
    FOREIGN KEY (scope_id, batch_version) REFERENCES batch_runs ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS batch_daily_work (
    scope_id TEXT NOT NULL,
    business_date DATE NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    refreshed_at TIMESTAMPTZ,
    PRIMARY KEY(scope_id, business_date)
);

CREATE TABLE IF NOT EXISTS batch_cutoff_work (
    scope_id TEXT NOT NULL,
    cutoff TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    attempt INTEGER NOT NULL DEFAULT 0,
    token TEXT,
    lease_until TIMESTAMPTZ,
    available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    error TEXT,
    PRIMARY KEY (scope_id, cutoff)
);
ALTER TABLE batch_cutoff_work ADD COLUMN IF NOT EXISTS started_at TIMESTAMPTZ;
ALTER TABLE batch_cutoff_work ADD COLUMN IF NOT EXISTS staged_at TIMESTAMPTZ;
ALTER TABLE batch_cutoff_work ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS batch_corrections (
    scope_id TEXT NOT NULL,
    cutoff TIMESTAMPTZ NOT NULL,
    batch_version TEXT NOT NULL,
    parent_version TEXT NOT NULL,
    snapshot_uri TEXT NOT NULL,
    PRIMARY KEY (scope_id, batch_version),
    FOREIGN KEY (scope_id,batch_version) REFERENCES batch_runs(scope_id,batch_version),
    FOREIGN KEY (scope_id,parent_version) REFERENCES batch_runs(scope_id,batch_version)
);
CREATE INDEX IF NOT EXISTS batch_corrections_window ON batch_corrections(scope_id,cutoff);

-- @shared
-- PostgreSQL stores retry state and deduplication keys separately from serving tables.
CREATE TABLE IF NOT EXISTS mvp_state (
    scope_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    item_key TEXT NOT NULL,
    event_at TIMESTAMPTZ,
    entity_id TEXT,
    payload JSONB NOT NULL,
    lease_token TEXT,
    lease_until TIMESTAMPTZ,
    archived BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (scope_id, kind, item_key)
);
CREATE INDEX IF NOT EXISTS mvp_state_time ON mvp_state (scope_id, kind, event_at);
CREATE INDEX IF NOT EXISTS mvp_state_entity ON mvp_state (scope_id, kind, entity_id);
CREATE INDEX IF NOT EXISTS admission_origin_range ON mvp_state
    (scope_id, (payload->>'topic'), ((payload->>'partition')::integer), ((payload->>'offset')::bigint))
    WHERE kind = 'admission';

CREATE TABLE IF NOT EXISTS mvp_cutoffs (
    scope_id TEXT NOT NULL,
    cutoff TIMESTAMPTZ NOT NULL,
    snapshot_spec JSONB NOT NULL,
    snapshot_uri TEXT,
    PRIMARY KEY (scope_id, cutoff)
);
