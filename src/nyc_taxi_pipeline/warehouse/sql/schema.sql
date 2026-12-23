-- Bước 3.1 | Bảo | Schema phân tích và vận hành (PostgreSQL / PostGIS).
-- Guide: docs/guide/warehouse/01-schema.md; docs/guide/contracts.md
--
-- Quy ước:
-- - Mọi mốc thời gian dùng TIMESTAMPTZ (trao đổi ISO 8601 có offset/UTC; nghiệp vụ America/New_York).
-- - Số đếm nguyên không âm (BIGINT >= 0); trung bình/gradient dùng NUMERIC.
-- - Tọa độ dùng geography(Point, 4326) (đưa vào theo thứ tự (lon, lat)), bán kính đơn vị mét.
-- - Không đặt FK cứng từ các bảng số liệu sang taxi_zones để giữ mã vùng chưa có tên lookup.

CREATE EXTENSION IF NOT EXISTS postgis;

-- =============================================================================
-- 1. DANH MỤC KHU VỰC (3.2 Zone Lookup & Boundaries)
-- =============================================================================
CREATE TABLE IF NOT EXISTS taxi_zones (
    zone_id         INTEGER PRIMARY KEY,
    zone_name       TEXT NOT NULL,
    borough         TEXT NOT NULL,
    service_zone    TEXT,
    geom            geometry(MultiPolygon, 4326),
    source_version  TEXT,
    source_crs      TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_taxi_zones_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_taxi_zones_zone_name_not_blank CHECK (btrim(zone_name) <> ''),
    CONSTRAINT chk_taxi_zones_borough_not_blank CHECK (btrim(borough) <> '')
);

CREATE INDEX IF NOT EXISTS idx_taxi_zones_geom
    ON taxi_zones USING GIST (geom);

-- =============================================================================
-- 2. CỤM PHÂN TÍCH — BA BATCH & BA STREAM
-- =============================================================================

-- 2.1. Quản lý phiên bản chạy và trạng thái công bố sau ba nhánh Batch (B1/B2/B3)
CREATE TABLE IF NOT EXISTS batch_runs (
    scope_id                    TEXT NOT NULL,
    batch_version               TEXT NOT NULL,
    replay_id                   TEXT,
    input_snapshot_id           TEXT NOT NULL,
    cutoff                      TIMESTAMPTZ NOT NULL,
    archive_offset_ranges       JSONB NOT NULL DEFAULT '{}'::jsonb,
    admission_policy_version    TEXT NOT NULL,
    coverage                    JSONB NOT NULL DEFAULT '{}'::jsonb,
    b1_status                   TEXT NOT NULL DEFAULT 'pending',
    b2_status                   TEXT NOT NULL DEFAULT 'pending',
    b3_status                   TEXT NOT NULL DEFAULT 'pending',
    publication_status          TEXT NOT NULL DEFAULT 'staging',
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at                TIMESTAMPTZ,
    PRIMARY KEY (scope_id, batch_version),
    CONSTRAINT chk_batch_runs_scope_not_blank CHECK (btrim(scope_id) <> ''),
    CONSTRAINT chk_batch_runs_version_not_blank CHECK (btrim(batch_version) <> ''),
    CONSTRAINT chk_batch_runs_snapshot_not_blank CHECK (btrim(input_snapshot_id) <> ''),
    CONSTRAINT chk_batch_runs_policy_not_blank CHECK (btrim(admission_policy_version) <> ''),
    CONSTRAINT chk_batch_runs_b1_status CHECK (b1_status IN ('pending', 'staged', 'insufficient_data', 'failed')),
    CONSTRAINT chk_batch_runs_b2_status CHECK (b2_status IN ('pending', 'staged', 'insufficient_data', 'failed')),
    CONSTRAINT chk_batch_runs_b3_status CHECK (b3_status IN ('pending', 'staged', 'insufficient_data', 'failed')),
    CONSTRAINT chk_batch_runs_pub_status CHECK (publication_status IN ('staging', 'published', 'failed', 'rolled_back'))
);

CREATE INDEX IF NOT EXISTS idx_batch_runs_scope_published
    ON batch_runs (scope_id, publication_status, cutoff DESC);

-- 2.2. Batch view 15 phút (tổng hợp độc lập sau ba batch)
CREATE TABLE IF NOT EXISTS batch_window_counts (
    scope_id                TEXT NOT NULL,
    batch_version           TEXT NOT NULL,
    replay_id               TEXT,
    zone_id                 INTEGER NOT NULL,
    window_start            TIMESTAMPTZ NOT NULL,
    window_end              TIMESTAMPTZ NOT NULL,
    request_count           BIGINT DEFAULT 0,
    pickup_trip_count       BIGINT DEFAULT 0,
    dropoff_request_count   BIGINT DEFAULT 0,
    completed_trip_count    BIGINT DEFAULT 0,
    shared_trip_count       BIGINT DEFAULT 0,
    coverage_status         TEXT NOT NULL DEFAULT 'pending',
    coverage                JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_final                BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (scope_id, batch_version, zone_id, window_start),
    FOREIGN KEY (scope_id, batch_version)
        REFERENCES batch_runs (scope_id, batch_version)
        ON DELETE CASCADE,
    CONSTRAINT chk_bwc_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_bwc_window CHECK (window_end > window_start),
    CONSTRAINT chk_bwc_counts_nonneg CHECK (
        request_count >= 0
        AND pickup_trip_count >= 0
        AND dropoff_request_count >= 0
        AND completed_trip_count >= 0
        AND shared_trip_count >= 0
    ),
    CONSTRAINT chk_bwc_coverage_status CHECK (coverage_status IN ('pending', 'confirmed', 'partial', 'missing'))
);

CREATE INDEX IF NOT EXISTS idx_batch_window_counts_scope_ver_win
    ON batch_window_counts (scope_id, batch_version, window_start);

-- 2.3. Stream view 15 phút (tách version & cờ final riêng cho writer S1 request và writer S2 lifecycle)
CREATE TABLE IF NOT EXISTS stream_window_counts (
    scope_id                            TEXT NOT NULL,
    replay_id                           TEXT,
    zone_id                             INTEGER NOT NULL,
    window_start                        TIMESTAMPTZ NOT NULL,
    window_end                          TIMESTAMPTZ NOT NULL,
    -- Writer S1: nhu cầu & snapshot hai baseline lúc mở cửa sổ
    request_count                       BIGINT NOT NULL DEFAULT 0,
    request_update_version              BIGINT NOT NULL DEFAULT 0,
    request_coverage_status             TEXT NOT NULL DEFAULT 'pending',
    request_is_final                    BOOLEAN NOT NULL DEFAULT FALSE,
    baseline_publication_version        TEXT,
    baseline_all_days_value             NUMERIC,
    baseline_all_days_ref_windows       INTEGER,
    baseline_same_weekday_value         NUMERIC,
    baseline_same_weekday_ref_windows   INTEGER,
    baseline_snapshot                   JSONB,
    -- Writer S2: bốn chỉ số vòng đời chuyến
    pickup_trip_count                   BIGINT NOT NULL DEFAULT 0,
    dropoff_request_count               BIGINT NOT NULL DEFAULT 0,
    completed_trip_count                BIGINT NOT NULL DEFAULT 0,
    shared_trip_count                   BIGINT NOT NULL DEFAULT 0,
    lifecycle_update_version            BIGINT NOT NULL DEFAULT 0,
    lifecycle_coverage_status           TEXT NOT NULL DEFAULT 'pending',
    lifecycle_is_final                  BOOLEAN NOT NULL DEFAULT FALSE,
    -- Trạng thái chốt chung (chỉ TRUE khi cả hai writer đã hoàn tất cùng phạm vi)
    coverage                            JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_final                            BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at                          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (scope_id, zone_id, window_start),
    CONSTRAINT chk_swc_scope_not_blank CHECK (btrim(scope_id) <> ''),
    CONSTRAINT chk_swc_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_swc_window CHECK (window_end > window_start),
    CONSTRAINT chk_swc_counts_nonneg CHECK (
        request_count >= 0
        AND pickup_trip_count >= 0
        AND dropoff_request_count >= 0
        AND completed_trip_count >= 0
        AND shared_trip_count >= 0
    ),
    CONSTRAINT chk_swc_versions_nonneg CHECK (
        request_update_version >= 0 AND lifecycle_update_version >= 0
    ),
    CONSTRAINT chk_swc_baseline_nonneg CHECK (
        (baseline_all_days_value IS NULL OR baseline_all_days_value >= 0)
        AND (baseline_all_days_ref_windows IS NULL OR baseline_all_days_ref_windows >= 0)
        AND (baseline_same_weekday_value IS NULL OR baseline_same_weekday_value >= 0)
        AND (baseline_same_weekday_ref_windows IS NULL OR baseline_same_weekday_ref_windows >= 0)
    ),
    CONSTRAINT chk_swc_req_cov CHECK (request_coverage_status IN ('pending', 'confirmed', 'partial', 'missing')),
    CONSTRAINT chk_swc_life_cov CHECK (lifecycle_coverage_status IN ('pending', 'confirmed', 'partial', 'missing'))
);

CREATE INDEX IF NOT EXISTS idx_stream_window_counts_replay_win
    ON stream_window_counts (replay_id, window_start);

CREATE INDEX IF NOT EXISTS idx_stream_window_counts_scope_win
    ON stream_window_counts (scope_id, window_start);

-- Snapshot evidence used by both the integrated and parallel writers.
CREATE TABLE IF NOT EXISTS q1_publication (
    scope_id text NOT NULL, replay_id text NOT NULL, cutoff timestamptz NOT NULL,
    snapshot_id text NOT NULL, policy_version text NOT NULL, raw_ranges jsonb NOT NULL,
    PRIMARY KEY(scope_id, cutoff, snapshot_id)
);
-- One independent five-counter projection for [cutoff-15min,cutoff).
-- Existing versions without global evidence must remain distinguishable from zero.
ALTER TABLE batch_runs ADD COLUMN IF NOT EXISTS global_counts JSONB;
ALTER TABLE q1_publication ADD COLUMN IF NOT EXISTS global_counts JSONB;
CREATE TABLE IF NOT EXISTS q1_published_window (
    scope_id text NOT NULL, cutoff timestamptz NOT NULL, snapshot_id text NOT NULL,
    zone_id integer NOT NULL, projection jsonb NOT NULL,
    PRIMARY KEY(scope_id, cutoff, snapshot_id, zone_id),
    FOREIGN KEY(scope_id, cutoff, snapshot_id) REFERENCES q1_publication
);
CREATE TABLE IF NOT EXISTS q1_final_trip (
    scope_id text NOT NULL,cutoff timestamptz NOT NULL,snapshot_id text NOT NULL,trip_id text NOT NULL,
    PRIMARY KEY(scope_id,cutoff,snapshot_id,trip_id),
    FOREIGN KEY(scope_id,cutoff,snapshot_id) REFERENCES q1_publication
);

-- 2.4. Lịch sử số đếm theo phút (giữ toàn bộ trong PostgreSQL, không TTL 60 phút)
CREATE TABLE IF NOT EXISTS stream_minute_counts (
    replay_id               TEXT NOT NULL,
    scope_id                TEXT,
    zone_id                 INTEGER NOT NULL,
    minute_start            TIMESTAMPTZ NOT NULL,
    minute_end              TIMESTAMPTZ NOT NULL,
    request_count           BIGINT NOT NULL DEFAULT 0,
    pickup_trip_count       BIGINT NOT NULL DEFAULT 0,
    dropoff_request_count   BIGINT NOT NULL DEFAULT 0,
    completed_trip_count    BIGINT NOT NULL DEFAULT 0,
    shared_trip_count       BIGINT NOT NULL DEFAULT 0,
    update_version          BIGINT NOT NULL DEFAULT 0,
    coverage_status         TEXT NOT NULL DEFAULT 'provisional',
    coverage                JSONB NOT NULL DEFAULT '{}'::jsonb,
    is_final                BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (replay_id, zone_id, minute_start),
    CONSTRAINT chk_smc_replay_not_blank CHECK (btrim(replay_id) <> ''),
    CONSTRAINT chk_smc_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_smc_minute CHECK (minute_end > minute_start),
    CONSTRAINT chk_smc_counts_nonneg CHECK (
        request_count >= 0
        AND pickup_trip_count >= 0
        AND dropoff_request_count >= 0
        AND completed_trip_count >= 0
        AND shared_trip_count >= 0
    ),
    CONSTRAINT chk_smc_version_nonneg CHECK (update_version >= 0),
    CONSTRAINT chk_smc_cov_status CHECK (coverage_status IN ('provisional', 'confirmed', 'missing'))
);

CREATE INDEX IF NOT EXISTS idx_stream_minute_counts_replay_min
    ON stream_minute_counts (replay_id, minute_start DESC, zone_id);

-- 2.5. Batch 1: Hai baseline nhu cầu (all_days với weekday_key=0, same_weekday với 1..7)
CREATE TABLE IF NOT EXISTS historical_baseline (
    scope_id            TEXT NOT NULL,
    batch_version       TEXT NOT NULL,
    baseline_type       TEXT NOT NULL,
    zone_id             INTEGER NOT NULL,
    slot_15m            INTEGER NOT NULL,
    weekday_key         INTEGER NOT NULL,
    applies_on          DATE NOT NULL,
    request_sum         BIGINT NOT NULL DEFAULT 0,
    reference_windows   INTEGER NOT NULL DEFAULT 0,
    baseline_value      NUMERIC,
    history_start       TIMESTAMPTZ,
    history_end         TIMESTAMPTZ,
    cutoff              TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope_id, batch_version, baseline_type, zone_id, slot_15m, weekday_key, applies_on),
    FOREIGN KEY (scope_id, batch_version)
        REFERENCES batch_runs (scope_id, batch_version)
        ON DELETE CASCADE,
    CONSTRAINT chk_hb_type CHECK (baseline_type IN ('all_days', 'same_weekday')),
    CONSTRAINT chk_hb_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_hb_slot_15m CHECK (slot_15m BETWEEN 0 AND 95),
    CONSTRAINT chk_hb_weekday_key CHECK (
        (baseline_type = 'all_days' AND weekday_key = 0)
        OR (baseline_type = 'same_weekday' AND weekday_key BETWEEN 1 AND 7)
    ),
    CONSTRAINT chk_hb_counts CHECK (request_sum >= 0 AND reference_windows >= 0),
    CONSTRAINT chk_hb_value_consistency CHECK (
        (reference_windows = 0 AND baseline_value IS NULL)
        OR (reference_windows > 0 AND baseline_value IS NOT NULL AND baseline_value >= 0)
    ),
    CONSTRAINT chk_hb_time_range CHECK (history_end >= history_start)
);

CREATE INDEX IF NOT EXISTS idx_historical_baseline_lookup
    ON historical_baseline (scope_id, applies_on, zone_id, slot_15m, batch_version);

-- 2.6. Batch 2: Chuỗi gradient nhu cầu trong ngày (K khung, K-1 cặp liên tiếp)
CREATE TABLE IF NOT EXISTS demand_gradients (
    scope_id                TEXT NOT NULL,
    batch_version           TEXT NOT NULL,
    zone_id                 INTEGER NOT NULL,
    business_date           DATE NOT NULL,
    series_end              TIMESTAMPTZ NOT NULL,
    pair_index              INTEGER NOT NULL,
    previous_window_start   TIMESTAMPTZ NOT NULL,
    current_window_start    TIMESTAMPTZ NOT NULL,
    previous_count          BIGINT NOT NULL,
    current_count           BIGINT NOT NULL,
    gradient                NUMERIC NOT NULL,
    trend_window_count      INTEGER NOT NULL,
    cutoff                  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope_id, batch_version, zone_id, business_date, series_end, pair_index),
    FOREIGN KEY (scope_id, batch_version)
        REFERENCES batch_runs (scope_id, batch_version)
        ON DELETE CASCADE,
    CONSTRAINT chk_dg_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_dg_pair_index CHECK (pair_index >= 1),
    CONSTRAINT chk_dg_windows CHECK (current_window_start > previous_window_start),
    CONSTRAINT chk_dg_counts CHECK (previous_count >= 0 AND current_count >= 0),
    CONSTRAINT chk_dg_k CHECK (trend_window_count >= 2 AND pair_index < trend_window_count)
);

CREATE INDEX IF NOT EXISTS idx_demand_gradients_latest
    ON demand_gradients (scope_id, zone_id, series_end DESC, batch_version);

-- 2.7. Batch 3: Trung bình lượt đón trong ngày (chỉ tính khung có P > 0)
CREATE TABLE IF NOT EXISTS daily_pickup_averages (
    scope_id                TEXT NOT NULL,
    batch_version           TEXT NOT NULL,
    zone_id                 INTEGER NOT NULL,
    business_date           DATE NOT NULL,
    cutoff                  TIMESTAMPTZ NOT NULL,
    pickup_trip_sum         BIGINT NOT NULL DEFAULT 0,
    active_window_count     INTEGER NOT NULL DEFAULT 0,
    average_pickup_trips    NUMERIC,
    is_day_final            BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (scope_id, batch_version, zone_id, business_date),
    FOREIGN KEY (scope_id, batch_version)
        REFERENCES batch_runs (scope_id, batch_version)
        ON DELETE CASCADE,
    CONSTRAINT chk_dpa_zone_id CHECK (zone_id > 0),
    CONSTRAINT chk_dpa_counts CHECK (pickup_trip_sum >= 0 AND active_window_count >= 0),
    CONSTRAINT chk_dpa_avg_consistency CHECK (
        (active_window_count = 0 AND average_pickup_trips IS NULL)
        OR (active_window_count > 0 AND average_pickup_trips IS NOT NULL AND average_pickup_trips >= 0)
    )
);

-- =============================================================================
-- @oltp
-- 3. CỤM VẬN HÀNH — KHO 3A OLTP THUẦN B-TREE (0 POSTGIS), TRIP, OUTBOX & RETENTION
-- =============================================================================

CREATE OR REPLACE FUNCTION haversine_meters(
    lat1 DOUBLE PRECISION,
    lon1 DOUBLE PRECISION,
    lat2 DOUBLE PRECISION,
    lon2 DOUBLE PRECISION
) RETURNS DOUBLE PRECISION LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT 2.0 * 6371008.8 * ASIN(
        LEAST(1.0, SQRT(
            POWER(SIN(RADIANS(lat2 - lat1) / 2.0), 2) +
            COS(RADIANS(lat1)) * COS(RADIANS(lat2)) *
            POWER(SIN(RADIANS(lon2 - lon1) / 2.0), 2)
        ))
    );
$$;

-- 3.1. Yêu cầu đặt xe đang vận hành (metadata gọn, thuần B-Tree, không PostGIS)
CREATE TABLE IF NOT EXISTS ride_requests (
    replay_id               TEXT NOT NULL,
    request_id              TEXT NOT NULL,
    scope_id                TEXT,
    source_file             TEXT,
    source_record_id        TEXT,
    requested_at            TIMESTAMPTZ NOT NULL,
    pickup_zone_id          INTEGER NOT NULL,
    dropoff_zone_id         INTEGER,
    pickup_lat              DOUBLE PRECISION,
    pickup_lon              DOUBLE PRECISION,
    dropoff_lat             DOUBLE PRECISION,
    dropoff_lon             DOUBLE PRECISION,
    coordinates_simulated   BOOLEAN NOT NULL DEFAULT FALSE,
    source_duration_seconds DOUBLE PRECISION,
    match_eligible          BOOLEAN NOT NULL DEFAULT TRUE,
    ineligible_reason       TEXT,
    status                  TEXT NOT NULL DEFAULT 'waiting',
    expires_at              TIMESTAMPTZ NOT NULL,
    extension_count         INTEGER NOT NULL DEFAULT 0,
    consent_reference       TEXT,
    version                 INTEGER NOT NULL DEFAULT 1,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (replay_id, request_id),
    CONSTRAINT chk_rr_ids_not_blank CHECK (btrim(replay_id) <> '' AND btrim(request_id) <> ''),
    CONSTRAINT chk_rr_pickup_zone CHECK (pickup_zone_id > 0),
    CONSTRAINT chk_rr_dropoff_zone CHECK (dropoff_zone_id IS NULL OR dropoff_zone_id > 0),
    CONSTRAINT chk_rr_coords CHECK (
        (pickup_lat IS NULL OR pickup_lat BETWEEN -90 AND 90)
        AND (pickup_lon IS NULL OR pickup_lon BETWEEN -180 AND 180)
        AND (dropoff_lat IS NULL OR dropoff_lat BETWEEN -90 AND 90)
        AND (dropoff_lon IS NULL OR dropoff_lon BETWEEN -180 AND 180)
    ),
    CONSTRAINT chk_rr_duration CHECK (source_duration_seconds IS NULL OR source_duration_seconds >= 0),
    CONSTRAINT chk_rr_status CHECK (
        status IN ('waiting', 'reserved', 'awaiting_extension', 'matched', 'solo', 'completed', 'cancelled')
    ),
    CONSTRAINT chk_rr_ext_ver CHECK (extension_count >= 0 AND version >= 1)
);

CREATE INDEX IF NOT EXISTS idx_ride_requests_waiting_btree
    ON ride_requests (replay_id, requested_at, request_id)
    WHERE status = 'waiting' AND match_eligible = TRUE;

CREATE INDEX IF NOT EXISTS idx_ride_requests_status_expires
    ON ride_requests (replay_id, status, expires_at);

-- 3.2. Đề xuất ghép cặp 1-1 (một request chỉ nằm trong tối đa một đề xuất đang pending)
CREATE TABLE IF NOT EXISTS match_proposals (
    proposal_id         TEXT PRIMARY KEY,
    replay_id           TEXT NOT NULL,
    request_a_id        TEXT NOT NULL,
    request_b_id        TEXT NOT NULL,
    pickup_distance_m   DOUBLE PRECISION NOT NULL,
    dropoff_distance_m  DOUBLE PRECISION NOT NULL,
    consent_a_ref       TEXT,
    consent_b_ref       TEXT,
    status              TEXT NOT NULL DEFAULT 'pending',
    version             INTEGER NOT NULL DEFAULT 1,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    FOREIGN KEY (replay_id, request_a_id)
        REFERENCES ride_requests (replay_id, request_id)
        ON DELETE CASCADE,
    FOREIGN KEY (replay_id, request_b_id)
        REFERENCES ride_requests (replay_id, request_id)
        ON DELETE CASCADE,
    CONSTRAINT chk_mp_distinct_requests CHECK (request_a_id <> request_b_id),
    CONSTRAINT chk_mp_distances CHECK (
        pickup_distance_m >= 0 AND pickup_distance_m <= 500
        AND dropoff_distance_m >= 0 AND dropoff_distance_m <= 500
    ),
    CONSTRAINT chk_mp_status CHECK (status IN ('pending', 'confirmed', 'rejected', 'expired', 'cancelled')),
    CONSTRAINT chk_mp_version CHECK (version >= 1)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_match_proposals_active_req_a
    ON match_proposals (replay_id, request_a_id)
    WHERE status = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS uq_match_proposals_active_req_b
    ON match_proposals (replay_id, request_b_id)
    WHERE status = 'pending';

-- Both consents are durable during this inclusive, business-time solo window.
ALTER TABLE match_proposals ADD COLUMN IF NOT EXISTS solo_until TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS idx_proposals_ready ON match_proposals (replay_id, solo_until)
    WHERE status = 'pending' AND solo_until IS NOT NULL;

-- 3.3. Cặp đã chủ động từ chối (chuẩn hóa thứ tự ID để chặn cả B-A)
CREATE TABLE IF NOT EXISTS rejected_pairs (
    replay_id               TEXT NOT NULL,
    request_low_id          TEXT NOT NULL,
    request_high_id         TEXT NOT NULL,
    proposal_id             TEXT,
    rejected_by_request_id  TEXT,
    rejected_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (replay_id, request_low_id, request_high_id),
    CONSTRAINT chk_rp_ordered CHECK (request_low_id < request_high_id)
);

-- 3.4. Chuyến đã chốt (solo hoặc shared) và bảng thành viên trip_requests
CREATE TABLE IF NOT EXISTS trips (
    trip_id             TEXT PRIMARY KEY,
    replay_id           TEXT NOT NULL,
    scope_id            TEXT,
    trip_mode           TEXT NOT NULL,
    proposal_id         TEXT REFERENCES match_proposals (proposal_id) ON DELETE SET NULL,
    pickup_zone_id      INTEGER NOT NULL,
    pickup_lat          DOUBLE PRECISION,
    pickup_lon          DOUBLE PRECISION,
    trip_started_at     TIMESTAMPTZ NOT NULL,
    completed_at        TIMESTAMPTZ,
    completed_zone_id   INTEGER,
    status              TEXT NOT NULL DEFAULT 'active',
    idempotency_key     TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_trips_mode CHECK (trip_mode IN ('solo', 'shared')),
    CONSTRAINT chk_trips_pickup_zone CHECK (pickup_zone_id > 0),
    CONSTRAINT chk_trips_completed_zone CHECK (completed_zone_id IS NULL OR completed_zone_id > 0),
    CONSTRAINT chk_trips_status CHECK (status IN ('active', 'completed', 'cancelled'))
);

ALTER TABLE trips ADD COLUMN IF NOT EXISTS completed_zone_ids INTEGER[];

CREATE UNIQUE INDEX IF NOT EXISTS uq_trips_replay_idempotency
    ON trips (replay_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS trip_requests (
    replay_id               TEXT NOT NULL,
    request_id              TEXT NOT NULL,
    trip_id                 TEXT NOT NULL REFERENCES trips (trip_id) ON DELETE CASCADE,
    member_order            SMALLINT NOT NULL,
    consent_reference       TEXT,
    dropoff_zone_id         INTEGER,
    dropoff_lat             DOUBLE PRECISION,
    dropoff_lon             DOUBLE PRECISION,
    source_duration_seconds DOUBLE PRECISION NOT NULL,
    dropoff_completed_at    TIMESTAMPTZ,
    status                  TEXT NOT NULL DEFAULT 'in_progress',
    PRIMARY KEY (replay_id, request_id),
    FOREIGN KEY (replay_id, request_id)
        REFERENCES ride_requests (replay_id, request_id)
        ON DELETE CASCADE,
    UNIQUE (trip_id, member_order),
    CONSTRAINT chk_tr_member_order CHECK (member_order IN (1, 2)),
    CONSTRAINT chk_tr_duration CHECK (source_duration_seconds >= 0),
    CONSTRAINT chk_tr_dropoff_zone CHECK (dropoff_zone_id IS NULL OR dropoff_zone_id > 0),
    CONSTRAINT chk_tr_status CHECK (status IN ('in_progress', 'completed', 'quarantined'))
);

CREATE INDEX IF NOT EXISTS idx_trip_requests_trip_id
    ON trip_requests (trip_id);

-- 3.5. Pickup Outbox (một pickup_completed duy nhất cho mỗi trip đã chốt)
CREATE TABLE IF NOT EXISTS pickup_outbox (
    outbox_id       TEXT PRIMARY KEY,
    event_id        TEXT NOT NULL UNIQUE,
    replay_id       TEXT NOT NULL,
    scope_id        TEXT,
    trip_id         TEXT NOT NULL UNIQUE REFERENCES trips (trip_id) ON DELETE CASCADE,
    picked_up_at    TIMESTAMPTZ NOT NULL,
    payload         JSONB NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    lease_token     TEXT,
    lease_expires_at TIMESTAMPTZ,
    kafka_topic     TEXT,
    kafka_partition INTEGER,
    kafka_offset    BIGINT,
    acked_at        TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_po_status CHECK (status IN ('pending', 'claimed', 'acked', 'failed'))
);

CREATE INDEX IF NOT EXISTS idx_pickup_outbox_claim
    ON pickup_outbox (status, picked_up_at, lease_expires_at);

-- 3.6. Lịch phát sự kiện trả khách (một lịch duy nhất cho mỗi thành viên trip)
CREATE TABLE IF NOT EXISTS scheduled_events (
    scheduled_event_id      TEXT PRIMARY KEY,
    event_id                TEXT NOT NULL UNIQUE,
    replay_id               TEXT NOT NULL,
    scope_id                TEXT,
    trip_id                 TEXT NOT NULL REFERENCES trips (trip_id) ON DELETE CASCADE,
    request_id              TEXT NOT NULL,
    trip_started_at         TIMESTAMPTZ NOT NULL,
    due_at                  TIMESTAMPTZ NOT NULL,
    source_duration_seconds DOUBLE PRECISION NOT NULL,
    payload                 JSONB NOT NULL,
    status                  TEXT NOT NULL DEFAULT 'pending',
    lease_token             TEXT,
    lease_expires_at        TIMESTAMPTZ,
    kafka_topic             TEXT,
    kafka_partition         INTEGER,
    kafka_offset            BIGINT,
    acked_at                TIMESTAMPTZ,
    quarantine_reason       TEXT,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (replay_id, trip_id, request_id),
    CONSTRAINT chk_se_duration CHECK (source_duration_seconds >= 0),
    CONSTRAINT chk_se_status CHECK (status IN ('pending', 'claimed', 'acked', 'quarantined'))
);

CREATE INDEX IF NOT EXISTS idx_scheduled_events_claim
    ON scheduled_events (status, due_at, lease_expires_at);

-- 3.7. Sổ khử trùng, nhật ký chuyển trạng thái và xác nhận lưu trữ HDFS
CREATE TABLE IF NOT EXISTS dedup_ledger (
    replay_id       TEXT NOT NULL,
    dedup_kind      TEXT NOT NULL,
    dedup_key       TEXT NOT NULL,
    result_ref      TEXT,
    result_payload  JSONB,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    retain_until    TIMESTAMPTZ,
    PRIMARY KEY (replay_id, dedup_kind, dedup_key),
    CONSTRAINT chk_dl_kind CHECK (dedup_kind IN ('event', 'request', 'idempotency', 'dropoff', 'alert'))
);

CREATE INDEX IF NOT EXISTS idx_dedup_ledger_retain
    ON dedup_ledger (retain_until);

CREATE TABLE IF NOT EXISTS transition_journal (
    journal_id          BIGSERIAL PRIMARY KEY,
    replay_id           TEXT NOT NULL,
    entity_type         TEXT NOT NULL,
    entity_id           TEXT NOT NULL,
    action              TEXT NOT NULL,
    from_status         TEXT,
    to_status           TEXT,
    idempotency_key     TEXT,
    details             JSONB NOT NULL DEFAULT '{}'::jsonb,
    archived_receipt_id TEXT,
    occurred_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_transition_journal_entity
    ON transition_journal (replay_id, entity_type, entity_id, occurred_at);

CREATE TABLE IF NOT EXISTS archive_receipts (
    archive_id      TEXT PRIMARY KEY,
    kind            TEXT NOT NULL,
    status          TEXT NOT NULL,
    scope_id        TEXT NOT NULL,
    replay_id       TEXT NOT NULL,
    hdfs_path       TEXT NOT NULL,
    receipt_uri     TEXT,
    sha256          TEXT,
    topic           TEXT,
    partition_id    INTEGER,
    offset_start    BIGINT,
    offset_end      BIGINT,
    covered_ids     JSONB NOT NULL DEFAULT '[]'::jsonb,
    metadata        JSONB NOT NULL DEFAULT '{}'::jsonb,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_ar_kind CHECK (kind IN ('events', 'journal', 'admission')),
    CONSTRAINT chk_ar_status CHECK (status IN ('pending', 'committed', 'failed'))
);

CREATE INDEX IF NOT EXISTS idx_archive_receipts_scope_replay
    ON archive_receipts (scope_id, replay_id, kind, status);
