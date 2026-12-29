-- Reverses migrations/0045_alerts.sql. Run as the schema owner, in one
-- transaction, then delete its row from the schema's schema_migrations. A
-- downgrade cannot discard an alert: it would stop checking unannounced.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM lakespace_engine.engine_objects WHERE kind = 'alert') THEN
        RAISE EXCEPTION 'alert metadata requires migration 0045';
    END IF;
END $$;
ALTER TABLE lakespace_engine.engine_notifications
    DROP CONSTRAINT engine_notifications_dedup_key,
    DROP COLUMN dedup_key;
ALTER TABLE lakespace_engine.engine_objects DROP CONSTRAINT engine_objects_kind_check,
    ADD CONSTRAINT engine_objects_kind_check
        CHECK (kind IN ('table','view','schema','stream','task','dynamic_table','stage','pipe','function'));
