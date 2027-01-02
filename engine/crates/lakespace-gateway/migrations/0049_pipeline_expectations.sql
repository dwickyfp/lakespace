-- Stream pipeline expectations (grammar/pipelines.md §7, CONSTRAINT ...
-- EXPECT): each refresh records how many result rows failed each of its
-- pipeline's expectations, as a JSON array of {name, action, rows}. The
-- conditions themselves are kept with the pipeline's options
-- (engine_dynamic_tables.pipeline). No row value is kept: counts only.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    ADD COLUMN expectation_failures jsonb;
