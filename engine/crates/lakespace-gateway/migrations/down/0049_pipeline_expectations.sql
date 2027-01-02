-- Reverses migrations/0049_pipeline_expectations.sql. Run as the schema owner,
-- in one transaction, then delete its row from the schema's schema_migrations.
-- The recorded expectation counts go; the pipelines keep their conditions.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP COLUMN IF EXISTS expectation_failures;
