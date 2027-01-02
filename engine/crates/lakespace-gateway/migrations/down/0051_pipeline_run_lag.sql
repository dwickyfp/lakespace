-- Reverses migrations/0051_pipeline_run_lag.sql. Run as the schema owner,
-- in one transaction, then delete its row from the schema's schema_migrations.
-- The recorded lags go; the refreshes stay.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP COLUMN IF EXISTS source_lag_ms;
