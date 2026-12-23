-- Kho 3A OLTP (V2): thuần B-Tree, 0 PostGIS, 0 q2_request_state / q2_match_work trên DB.
-- Trigger outbox đẩy thay đổi trạng thái điều phối & cặp từ chối ra Kafka state topic.

CREATE TABLE IF NOT EXISTS dispatch_state_outbox (
    sequence bigserial PRIMARY KEY,
    scope_id text NOT NULL,
    message_key text NOT NULL,
    payload jsonb NOT NULL
);
CREATE INDEX IF NOT EXISTS dispatch_outbox_scope ON dispatch_state_outbox(scope_id, sequence);

CREATE OR REPLACE FUNCTION dispatch_request_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO dispatch_state_outbox(scope_id, message_key, payload)
    VALUES (coalesce(NEW.scope_id, NEW.replay_id), NEW.request_id, jsonb_build_object(
        'type', 'request_state',
        'scope_id', coalesce(NEW.scope_id, NEW.replay_id),
        'replay_id', NEW.replay_id,
        'request_id', NEW.request_id,
        'version', NEW.version,
        'status', NEW.status,
        'expires_at', NEW.expires_at,
        'requested_at', NEW.requested_at,
        'pickup_lat', NEW.pickup_lat,
        'pickup_lon', NEW.pickup_lon,
        'dropoff_lat', NEW.dropoff_lat,
        'dropoff_lon', NEW.dropoff_lon,
        'match_eligible', NEW.match_eligible
    ));
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER dispatch_change AFTER INSERT OR UPDATE OF version ON ride_requests
FOR EACH ROW EXECUTE FUNCTION dispatch_request_changed();

CREATE OR REPLACE FUNCTION dispatch_trip_committed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO dispatch_state_outbox(scope_id, message_key, payload)
    VALUES (coalesce(NEW.scope_id, NEW.replay_id), NEW.trip_id, jsonb_build_object(
        'type', 'dispatch_committed',
        'scope_id', coalesce(NEW.scope_id, NEW.replay_id),
        'replay_id', NEW.replay_id,
        'pickup', NEW.payload
    ));
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER dispatch_new_trip AFTER INSERT ON pickup_outbox
FOR EACH ROW EXECUTE FUNCTION dispatch_trip_committed();

CREATE OR REPLACE FUNCTION dispatch_pair_rejected() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    target_scope text;
BEGIN
    SELECT coalesce(scope_id, replay_id) INTO target_scope
    FROM ride_requests
    WHERE replay_id = NEW.replay_id AND request_id = NEW.request_low_id
    LIMIT 1;
    INSERT INTO dispatch_state_outbox(scope_id, message_key, payload)
    VALUES (coalesce(target_scope, NEW.replay_id), NEW.request_low_id, jsonb_build_object(
        'type', 'pair_rejected',
        'scope_id', coalesce(target_scope, NEW.replay_id),
        'replay_id', NEW.replay_id,
        'request_low_id', NEW.request_low_id,
        'request_high_id', NEW.request_high_id
    ));
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER dispatch_rejected_pair AFTER INSERT ON rejected_pairs
FOR EACH ROW EXECUTE FUNCTION dispatch_pair_rejected();

CREATE TABLE IF NOT EXISTS dispatch_pending_dropoff (
    scope_id text NOT NULL,
    trip_id text NOT NULL,
    request_id text NOT NULL,
    event_at timestamptz NOT NULL,
    zone integer,
    event_id text NOT NULL,
    PRIMARY KEY(scope_id, trip_id, request_id)
);

-- Keep request identity after operational detail is retired, including stale Kafka deliveries.
CREATE TABLE IF NOT EXISTS retired_request (
    replay_id text NOT NULL,
    request_id text NOT NULL,
    PRIMARY KEY(replay_id, request_id)
);
CREATE OR REPLACE FUNCTION dispatch_preserve_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO retired_request VALUES (OLD.replay_id, OLD.request_id) ON CONFLICT DO NOTHING;
        RETURN OLD;
    END IF;
    IF EXISTS (SELECT FROM retired_request WHERE (replay_id, request_id) = (NEW.replay_id, NEW.request_id)) THEN
        RETURN NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER dispatch_identity BEFORE INSERT OR DELETE ON ride_requests
FOR EACH ROW EXECUTE FUNCTION dispatch_preserve_identity();

-- Replay customers page only through requests that can still receive decisions.
CREATE INDEX IF NOT EXISTS customer_active_request ON ride_requests(scope_id, replay_id, request_id)
    WHERE status IN ('waiting', 'reserved', 'awaiting_extension');
