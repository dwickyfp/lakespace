-- Alerts (grammar/pipelines.md §5b): an alert is an object of kind 'alert'
-- in the engine object catalog, so it shares the name space of its schema
-- and has an owner, comment, DROP and a revision like the others. It runs
-- on the task schedule: its definition is one row in engine_tasks whose
-- body is its condition query and then its action, and each check is one
-- row in engine_task_runs ('skipped' when the query returned no row).
--
-- SYSTEM$SEND_NOTIFICATION inside a task or alert run gives its message a
-- key made of the run and the call's place in it, so an attempt that runs
-- the statements again queues the message once. A call outside a run has
-- no key.
ALTER TABLE lakespace_engine.engine_objects DROP CONSTRAINT engine_objects_kind_check,
    ADD CONSTRAINT engine_objects_kind_check
        CHECK (kind IN ('table','view','schema','stream','task','dynamic_table','stage','pipe','function','alert'));

ALTER TABLE lakespace_engine.engine_notifications
    ADD COLUMN dedup_key text CHECK (dedup_key <> '' AND length(dedup_key) <= 200),
    ADD CONSTRAINT engine_notifications_dedup_key UNIQUE (dedup_key);
