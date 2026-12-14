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
