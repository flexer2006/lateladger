CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS schema_migrations (
    version BIGINT PRIMARY KEY,
    name TEXT NOT NULL,
    checksum VARCHAR(64) NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE tenants (
    tenant_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED', 'TERMINATED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE accounts (
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    account_id VARCHAR(64) NOT NULL,
    name TEXT NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED', 'TERMINATED')),
    metadata TEXT NOT NULL DEFAULT '',
    admission_epoch BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, account_id)
);

CREATE TABLE meters (
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    meter_id VARCHAR(64) NOT NULL,
    name TEXT,
    unit VARCHAR(32) NOT NULL,
    reset_frequency VARCHAR(32) NOT NULL,
    allow_overage BOOLEAN NOT NULL DEFAULT FALSE,
    overage_limit BIGINT NOT NULL DEFAULT 0 CHECK (overage_limit <= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, meter_id)
);

CREATE TABLE quota_balances (
    tenant_id UUID NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    allocated_amount BIGINT NOT NULL DEFAULT 0 CHECK (allocated_amount >= 0),
    consumed_amount BIGINT NOT NULL DEFAULT 0 CHECK (consumed_amount >= 0),
    remaining_amount BIGINT GENERATED ALWAYS AS (allocated_amount - consumed_amount) STORED,
    version BIGINT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, account_id, meter_id),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT
);

CREATE TABLE reservations (
    tenant_id UUID NOT NULL,
    reservation_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    reserved_amount BIGINT NOT NULL CHECK (reserved_amount > 0),
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'COMMITTED', 'SETTLED', 'RELEASED', 'EXPIRED')),
    expires_at TIMESTAMPTZ NOT NULL,
    settled_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, reservation_id),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT
);

CREATE INDEX idx_reservations_status_expiry ON reservations (tenant_id, account_id, meter_id, status);
CREATE INDEX idx_reservations_reaper ON reservations (expires_at) WHERE status = 'PENDING';

CREATE TABLE billing_windows (
    tenant_id UUID NOT NULL REFERENCES tenants(tenant_id) ON DELETE RESTRICT,
    window_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time TIMESTAMPTZ NOT NULL CHECK (end_time > start_time),
    watermark_time TIMESTAMPTZ NOT NULL CHECK (watermark_time >= end_time),
    grace_period_seconds INT NOT NULL DEFAULT 900,
    status VARCHAR(32) NOT NULL DEFAULT 'INIT' CHECK (status IN ('INIT', 'OPEN', 'PENDING_CLOSE', 'CLOSED', 'ARCHIVED')),
    final_units BIGINT NOT NULL DEFAULT 0 CHECK (final_units >= 0),
    closed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, window_id),
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT
);

CREATE INDEX idx_billing_windows_range ON billing_windows (tenant_id, meter_id, start_time, end_time);
CREATE INDEX idx_billing_windows_status ON billing_windows (tenant_id, status);

CREATE TABLE usage_events (
    tenant_id UUID NOT NULL,
    event_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    amount BIGINT NOT NULL CHECK (amount > 0),
    idempotency_key VARCHAR(128) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    arrival_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    trace_context VARCHAR(256),
    target_window_id VARCHAR(64),
    status VARCHAR(32) NOT NULL DEFAULT 'ACCEPTED' CHECK (status IN ('ACCEPTED', 'SUPPRESSED', 'REJECTED')),
    metadata TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, event_id),
    CONSTRAINT uq_usage_events_tenant_idem UNIQUE (tenant_id, idempotency_key),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, target_window_id) REFERENCES billing_windows(tenant_id, window_id) ON DELETE RESTRICT
);

CREATE INDEX idx_usage_events_window ON usage_events (tenant_id, target_window_id, account_id, meter_id);
CREATE INDEX idx_usage_events_time ON usage_events (tenant_id, event_time);
CREATE INDEX idx_usage_events_arrival_time ON usage_events (tenant_id, arrival_time);
CREATE INDEX idx_usage_events_account ON usage_events (tenant_id, account_id, meter_id);

CREATE TABLE window_snapshots (
    snapshot_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    window_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    total_amount BIGINT NOT NULL CHECK (total_amount >= 0),
    event_count BIGINT NOT NULL CHECK (event_count >= 0),
    payload_checksum VARCHAR(64) NOT NULL,
    closed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_by VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, window_id, account_id, meter_id),
    FOREIGN KEY (tenant_id, window_id) REFERENCES billing_windows(tenant_id, window_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT
);

CREATE INDEX idx_window_snapshots_lookup ON window_snapshots (tenant_id, window_id);

CREATE OR REPLACE VIEW billing_window_snapshots WITH (security_invoker = true) AS
SELECT * FROM window_snapshots;

CREATE TABLE window_seals (
    tenant_id UUID NOT NULL,
    window_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count >= 0),
    total_microunits BIGINT NOT NULL CHECK (total_microunits >= 0),
    seal_sha256 VARCHAR(64) NOT NULL,
    sealed_by VARCHAR(64) NOT NULL,
    closed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, window_id),
    FOREIGN KEY (tenant_id, window_id) REFERENCES billing_windows(tenant_id, window_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT
);

CREATE TABLE late_adjustments (
    adjustment_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    source_event_id VARCHAR(64),
    closed_window_id VARCHAR(64),
    effective_window_id VARCHAR(64) NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    amount BIGINT NOT NULL CHECK (amount <> 0),
    reason VARCHAR(64) NOT NULL CHECK (reason IN ('LATE_ARRIVAL', 'DISPUTE_REMISSION', 'METER_RECALCULATION')),
    metadata TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_late_adjustments_tenant_event_reason UNIQUE (tenant_id, source_event_id, reason),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, source_event_id) REFERENCES usage_events(tenant_id, event_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, closed_window_id) REFERENCES billing_windows(tenant_id, window_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, effective_window_id) REFERENCES billing_windows(tenant_id, window_id) ON DELETE RESTRICT
);

CREATE INDEX idx_late_adjustments_effective ON late_adjustments (tenant_id, effective_window_id, account_id);
CREATE INDEX idx_late_adjustments_closed ON late_adjustments (tenant_id, closed_window_id);
CREATE INDEX idx_late_adjustments_source_event ON late_adjustments (tenant_id, source_event_id);

CREATE TABLE kafka_consumer_inbox (
    consumer_group VARCHAR(128) NOT NULL,
    topic VARCHAR(128) NOT NULL,
    partition INT NOT NULL,
    last_processed_offset BIGINT NOT NULL,
    fencing_token BIGINT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_group, topic, partition)
);

CREATE TABLE redis_invalidation_outbox (
    outbox_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id UUID NOT NULL,
    account_id VARCHAR(64) NOT NULL,
    meter_id VARCHAR(64) NOT NULL,
    reason VARCHAR(64) NOT NULL,
    target_epoch BIGINT NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'PROCESSED')),
    attempts INT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ,
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts(tenant_id, account_id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, meter_id) REFERENCES meters(tenant_id, meter_id) ON DELETE RESTRICT
);

CREATE INDEX idx_redis_invalidation_outbox_pending
    ON redis_invalidation_outbox (created_at ASC)
    WHERE status = 'PENDING';
CREATE INDEX idx_redis_invalidation_outbox_tenant_pending
    ON redis_invalidation_outbox (tenant_id, created_at ASC)
    WHERE status = 'PENDING';

ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenants FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON tenants
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
ALTER TABLE accounts FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON accounts
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE meters ENABLE ROW LEVEL SECURITY;
ALTER TABLE meters FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON meters
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE quota_balances ENABLE ROW LEVEL SECURITY;
ALTER TABLE quota_balances FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON quota_balances
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE reservations ENABLE ROW LEVEL SECURITY;
ALTER TABLE reservations FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON reservations
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE billing_windows ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing_windows FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON billing_windows
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE usage_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_events FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON usage_events
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE window_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE window_snapshots FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON window_snapshots
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE window_seals ENABLE ROW LEVEL SECURITY;
ALTER TABLE window_seals FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON window_seals
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE late_adjustments ENABLE ROW LEVEL SECURITY;
ALTER TABLE late_adjustments FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON late_adjustments
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

ALTER TABLE redis_invalidation_outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE redis_invalidation_outbox FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_policy ON redis_invalidation_outbox
    FOR ALL
    USING (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid)
    WITH CHECK (tenant_id = NULLIF(current_setting('app.current_tenant_id', true), '')::uuid);

CREATE OR REPLACE FUNCTION enforce_usage_event_immutability()
RETURNS TRIGGER AS $$
DECLARE
    v_window_status VARCHAR(32);
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.target_window_id IS NOT NULL THEN
            SELECT status INTO v_window_status
            FROM billing_windows
            WHERE window_id = NEW.target_window_id
              AND tenant_id = NEW.tenant_id
            FOR SHARE;

            IF v_window_status IN ('CLOSED', 'ARCHIVED') THEN
                RAISE EXCEPTION 'ILLEGAL_MUTATION: cannot insert usage event for closed window % (INV-08).', NEW.target_window_id
                USING ERRCODE = 'check_violation';
            END IF;
        END IF;
        RETURN NEW;
    END IF;

    IF OLD.target_window_id IS NOT NULL THEN
        SELECT status INTO v_window_status
        FROM billing_windows
        WHERE window_id = OLD.target_window_id
          AND tenant_id = OLD.tenant_id
        FOR SHARE;

        IF v_window_status IN ('CLOSED', 'ARCHIVED') THEN
            RAISE EXCEPTION 'ILLEGAL_MUTATION: Billing window % is CLOSED. Direct UPDATE and DELETE on historical usage_events are strictly prohibited (INV-08).', OLD.target_window_id
            USING ERRCODE = 'check_violation';
        END IF;
    END IF;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    ELSE
        RETURN NEW;
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_usage_events_immutable
BEFORE INSERT OR UPDATE OR DELETE ON usage_events
FOR EACH ROW
EXECUTE FUNCTION enforce_usage_event_immutability();

CREATE OR REPLACE FUNCTION enforce_billing_window_immutability()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF OLD.status IN ('CLOSED', 'ARCHIVED') THEN
            RAISE EXCEPTION 'ILLEGAL_WINDOW_MUTATION: Closed billing window % cannot be deleted (INV-08).', OLD.window_id
            USING ERRCODE = 'check_violation';
        END IF;
        RETURN OLD;
    END IF;

    IF OLD.status IN ('CLOSED', 'ARCHIVED') AND NEW.status NOT IN ('CLOSED', 'ARCHIVED') THEN
        RAISE EXCEPTION 'ILLEGAL_STATE_TRANSITION: Closed billing window % cannot be re-opened. Transition from % to % is prohibited (INV-08).', OLD.window_id, OLD.status, NEW.status
        USING ERRCODE = 'check_violation';
    END IF;

    IF OLD.status IN ('CLOSED', 'ARCHIVED') THEN
        IF NEW.start_time <> OLD.start_time OR NEW.end_time <> OLD.end_time OR NEW.watermark_time <> OLD.watermark_time THEN
            RAISE EXCEPTION 'ILLEGAL_WINDOW_MUTATION: Temporal boundaries of CLOSED window % are permanently immutable (INV-08).', OLD.window_id
            USING ERRCODE = 'check_violation';
        END IF;
        IF NEW.tenant_id <> OLD.tenant_id OR NEW.window_id <> OLD.window_id OR NEW.meter_id <> OLD.meter_id THEN
            RAISE EXCEPTION 'ILLEGAL_WINDOW_MUTATION: Window identifiers of CLOSED window % are permanently immutable (INV-08).', OLD.window_id
            USING ERRCODE = 'check_violation';
        END IF;
    END IF;

    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_billing_windows_immutable
BEFORE UPDATE OR DELETE ON billing_windows
FOR EACH ROW
EXECUTE FUNCTION enforce_billing_window_immutability();

CREATE OR REPLACE FUNCTION enforce_snapshot_immutability()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'ILLEGAL_SNAPSHOT_MUTATION: Records in window_snapshots are strictly append-only and immutable. UPDATE and DELETE are permanently prohibited (INV-08).'
    USING ERRCODE = 'check_violation';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_freeze_window_snapshots
BEFORE UPDATE OR DELETE ON window_snapshots
FOR EACH ROW
EXECUTE FUNCTION enforce_snapshot_immutability();

CREATE OR REPLACE FUNCTION enforce_window_seal_immutability()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'ILLEGAL_SEAL_MUTATION: Records in window_seals are strictly append-only and immutable. UPDATE and DELETE are permanently prohibited (INV-08).'
    USING ERRCODE = 'check_violation';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_freeze_window_seals
BEFORE UPDATE OR DELETE ON window_seals
FOR EACH ROW
EXECUTE FUNCTION enforce_window_seal_immutability();

CREATE OR REPLACE FUNCTION enforce_adjustment_immutability()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'ILLEGAL_MUTATION: Records in late_adjustments are strictly append-only and immutable. UPDATE and DELETE are permanently prohibited (INV-09).'
    USING ERRCODE = 'check_violation';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_freeze_adjustments
BEFORE UPDATE OR DELETE ON late_adjustments
FOR EACH ROW
EXECUTE FUNCTION enforce_adjustment_immutability();

CREATE OR REPLACE FUNCTION fn_get_active_tenants()
RETURNS TABLE(tenant_id UUID)
SECURITY DEFINER
SET search_path = public
AS $$
    SELECT tenant_id FROM tenants WHERE status = 'ACTIVE';
$$ LANGUAGE sql;

DO $$
DECLARE
    r TEXT;
BEGIN
    FOREACH r IN ARRAY ARRAY['lateledger_app_role', 'lateledger_ingest', 'lateledger_consumer', 'lateledger_closer', 'lateledger_reader']
    LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOBYPASSRLS', r);
        END IF;
    END LOOP;
END
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA public FROM PUBLIC, lateledger_app_role, lateledger_ingest, lateledger_consumer, lateledger_closer, lateledger_reader;
REVOKE ALL ON SCHEMA public FROM lateledger_app_role, lateledger_ingest, lateledger_consumer, lateledger_closer, lateledger_reader;

GRANT USAGE ON SCHEMA public TO lateledger_app_role, lateledger_ingest, lateledger_consumer, lateledger_closer, lateledger_reader;

GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA public TO lateledger_app_role;
REVOKE ALL ON TABLE schema_migrations FROM lateledger_app_role;
REVOKE DELETE, TRUNCATE ON TABLE usage_events, billing_windows, window_snapshots, window_seals, late_adjustments FROM lateledger_app_role;

GRANT SELECT ON tenants, accounts, meters, quota_balances, billing_windows, usage_events, reservations, redis_invalidation_outbox TO lateledger_ingest;
GRANT INSERT, UPDATE ON quota_balances, reservations, redis_invalidation_outbox TO lateledger_ingest;
GRANT UPDATE ON accounts TO lateledger_ingest;
REVOKE DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM lateledger_ingest;

GRANT SELECT ON tenants, accounts, meters, quota_balances, billing_windows, reservations TO lateledger_consumer;
GRANT SELECT, INSERT ON usage_events, late_adjustments TO lateledger_consumer;
GRANT SELECT, INSERT, UPDATE ON kafka_consumer_inbox, quota_balances, billing_windows, reservations TO lateledger_consumer;
REVOKE UPDATE, DELETE, TRUNCATE ON usage_events, late_adjustments FROM lateledger_consumer;
REVOKE DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM lateledger_consumer;

GRANT SELECT ON tenants, accounts, meters, usage_events, late_adjustments TO lateledger_closer;
GRANT SELECT, INSERT, UPDATE ON billing_windows TO lateledger_closer;
GRANT SELECT, INSERT ON window_snapshots, window_seals TO lateledger_closer;
REVOKE DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM lateledger_closer;

GRANT SELECT ON tenants, accounts, meters, quota_balances, billing_windows, usage_events, window_snapshots, billing_window_snapshots, window_seals, late_adjustments TO lateledger_reader;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM lateledger_reader;

REVOKE ALL ON FUNCTION fn_get_active_tenants() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION fn_get_active_tenants() TO lateledger_closer, lateledger_ingest, lateledger_app_role;

DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'lateledger_app') THEN
        GRANT lateledger_app_role TO lateledger_app;
        REVOKE DELETE, TRUNCATE ON TABLE usage_events, billing_windows, window_snapshots, window_seals, late_adjustments FROM lateledger_app;
    END IF;
END
$$;
