-- Reverses migrations/0046_table_freshness.sql. Run as the schema owner, in
-- one transaction, then delete its row from the schema's schema_migrations.
-- A downgrade cannot discard a freshness target or its messages: tables
-- would stop being watched unannounced.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM lakespace_engine.engine_table_freshness)
       OR EXISTS (SELECT 1 FROM lakespace_engine.engine_notifications WHERE source = 'freshness') THEN
        RAISE EXCEPTION 'freshness metadata requires migration 0046';
    END IF;
END $$;
ALTER TABLE lakespace_engine.engine_notifications DROP CONSTRAINT engine_notifications_source_check,
    ADD CONSTRAINT engine_notifications_source_check
        CHECK (source IN ('task', 'alert', 'call'));
DROP TABLE lakespace_engine.engine_table_freshness;
