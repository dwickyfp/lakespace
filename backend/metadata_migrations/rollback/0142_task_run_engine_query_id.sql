-- Reverses 0142_task_run_engine_query_id.sql. Run only by the metadata
-- migrator (--revert 142), in maintenance, as the schema owner.
ALTER TABLE lakespace_meta.config_task_runs RENAME COLUMN engine_query_id TO starrocks_query_id;
