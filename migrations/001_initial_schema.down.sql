DO $$
DECLARE
    r TEXT;
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'lateledger_app')
       AND EXISTS (SELECT FROM pg_roles WHERE rolname = 'lateledger_app_role') THEN
        REVOKE lateledger_app_role FROM lateledger_app;
    END IF;
    FOREACH r IN ARRAY ARRAY['lateledger_reader', 'lateledger_closer', 'lateledger_consumer', 'lateledger_ingest', 'lateledger_app_role']
    LOOP
        IF EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('REVOKE ALL ON ALL TABLES IN SCHEMA public FROM %I', r);
            EXECUTE format('REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM %I', r);
            EXECUTE format('REVOKE ALL ON ALL FUNCTIONS IN SCHEMA public FROM %I', r);
            EXECUTE format('REVOKE ALL ON SCHEMA public FROM %I', r);
        END IF;
    END LOOP;
END
$$;

DROP FUNCTION IF EXISTS fn_get_active_tenants();

DROP TRIGGER IF EXISTS trg_freeze_adjustments ON late_adjustments;
DROP FUNCTION IF EXISTS enforce_adjustment_immutability();

DROP TRIGGER IF EXISTS trg_freeze_window_seals ON window_seals;
DROP FUNCTION IF EXISTS enforce_window_seal_immutability();

DROP TRIGGER IF EXISTS trg_freeze_window_snapshots ON window_snapshots;
DROP FUNCTION IF EXISTS enforce_snapshot_immutability();

DROP TRIGGER IF EXISTS trg_billing_windows_immutable ON billing_windows;
DROP FUNCTION IF EXISTS enforce_billing_window_immutability();

DROP TRIGGER IF EXISTS trg_usage_events_immutable ON usage_events;
DROP FUNCTION IF EXISTS enforce_usage_event_immutability();

DROP VIEW IF EXISTS billing_window_snapshots;

DROP TABLE IF EXISTS redis_invalidation_outbox;
DROP TABLE IF EXISTS kafka_consumer_inbox;
DROP TABLE IF EXISTS late_adjustments;
DROP TABLE IF EXISTS window_seals;
DROP TABLE IF EXISTS window_snapshots;
DROP TABLE IF EXISTS usage_events;
DROP TABLE IF EXISTS billing_windows;
DROP TABLE IF EXISTS reservations;
DROP TABLE IF EXISTS quota_balances;
DROP TABLE IF EXISTS meters;
DROP TABLE IF EXISTS accounts;
DROP TABLE IF EXISTS tenants;
DROP TABLE IF EXISTS schema_migrations;

DO $$
DECLARE
    r TEXT;
BEGIN
    FOREACH r IN ARRAY ARRAY['lateledger_reader', 'lateledger_closer', 'lateledger_consumer', 'lateledger_ingest', 'lateledger_app_role']
    LOOP
        IF EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
            BEGIN
                EXECUTE format('DROP ROLE %I', r);
            EXCEPTION
                WHEN dependent_objects_still_exist THEN
                    NULL;
            END;
        END IF;
    END LOOP;
END
$$;

DROP EXTENSION IF EXISTS "pgcrypto";
DROP EXTENSION IF EXISTS "uuid-ossp";
