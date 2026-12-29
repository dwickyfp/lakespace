-- Reverses migrations/0043_pipeline_aggregate_state.sql. Run as the schema
-- owner, in one transaction, after dropping every stream pipeline whose mode
-- is aggregate, then delete its row from the schema's schema_migrations.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP CONSTRAINT engine_dynamic_refreshes_refresh_mode_check,
    ADD CONSTRAINT engine_dynamic_refreshes_refresh_mode_check
        CHECK (refresh_mode IN ('full','incremental','keyed','grouped','compact'));
ALTER TABLE lakespace_engine.engine_dynamic_tables
    DROP CONSTRAINT engine_dynamic_tables_chosen_mode_check,
    ADD CONSTRAINT engine_dynamic_tables_chosen_mode_check
        CHECK (chosen_mode IN ('full','incremental','keyed','grouped'));
