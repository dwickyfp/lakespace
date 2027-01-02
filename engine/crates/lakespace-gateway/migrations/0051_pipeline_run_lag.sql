-- How far behind its sources a dynamic table or stream pipeline was when a
-- refresh published it (grammar/pipelines.md §8, SHOW PIPELINE EVENTS): the
-- milliseconds from the oldest source change it had not yet applied to the
-- publication. NULL when no source change was waiting, and for a refresh
-- recorded before this migration.
ALTER TABLE lakespace_engine.engine_dynamic_refreshes
    ADD COLUMN source_lag_ms bigint;
