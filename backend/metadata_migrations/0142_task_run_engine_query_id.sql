-- A task run's engine query id loses the StarRocks name: the column
-- config_task_runs.starrocks_query_id becomes engine_query_id. The rows,
-- the length check and the workload column grants (UPDATE for the task
-- worker) follow the column; nothing else names it. The metadata import
-- contract keeps reading the source column by its old name.
--
-- Reversal: rollback/0142_task_run_engine_query_id.sql (metadata migrator --revert 142).

ALTER TABLE lakespace_meta.config_task_runs RENAME COLUMN starrocks_query_id TO engine_query_id;
