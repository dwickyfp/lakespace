-- Reverses migrations/0042_stream_pipelines.sql. Run as the schema owner,
-- in one transaction, after dropping every stream pipeline, then delete its
-- row from the schema's schema_migrations.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP CONSTRAINT engine_dynamic_refreshes_refresh_mode_check,
    ADD CONSTRAINT engine_dynamic_refreshes_refresh_mode_check
        CHECK (refresh_mode IN ('full','incremental')),
    DROP CONSTRAINT engine_dynamic_refreshes_reason_check,
    ADD CONSTRAINT engine_dynamic_refreshes_reason_check
        CHECK (reason IN ('create','manual','lag','downstream'));
ALTER TABLE lakespace_engine.engine_dynamic_tables
    DROP CONSTRAINT engine_dynamic_tables_chosen_mode_check,
    ADD CONSTRAINT engine_dynamic_tables_chosen_mode_check
        CHECK (chosen_mode IN ('full','incremental')),
    DROP COLUMN commits_since_compaction,
    DROP COLUMN pipeline;
