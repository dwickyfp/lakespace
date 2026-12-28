-- Stream pipelines (grammar/pipelines.md §7): a dynamic table whose
-- refreshes follow its sources' commits and apply their changes by key.
-- `pipeline` holds the pipeline's options (NULL for a dynamic table);
-- `commits_since_compaction` counts the pipeline's publications since it
-- last compacted its target. A pipeline run may be started by a source
-- change (`change`), compact the target (`compact`) or rebuild it after a
-- schema change (`evolve`); its writer is `keyed` (the rows of the touched
-- keys), `grouped` (the touched groups) or `compact`.
-- Read and written by the engine's application login only (default
-- privileges of the schema).
ALTER TABLE lakespace_engine.engine_dynamic_tables
    ADD COLUMN pipeline jsonb CHECK (pipeline IS NULL OR jsonb_typeof(pipeline)='object'),
    ADD COLUMN commits_since_compaction bigint NOT NULL DEFAULT 0
        CHECK (commits_since_compaction >= 0),
    DROP CONSTRAINT engine_dynamic_tables_chosen_mode_check,
    ADD CONSTRAINT engine_dynamic_tables_chosen_mode_check
        CHECK (chosen_mode IN ('full','incremental','keyed','grouped'));

ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    DROP CONSTRAINT engine_dynamic_refreshes_reason_check,
    ADD CONSTRAINT engine_dynamic_refreshes_reason_check
        CHECK (reason IN ('create','manual','lag','downstream','change','compact','evolve')),
    DROP CONSTRAINT engine_dynamic_refreshes_refresh_mode_check,
    ADD CONSTRAINT engine_dynamic_refreshes_refresh_mode_check
        CHECK (refresh_mode IN ('full','incremental','keyed','grouped','compact'));
