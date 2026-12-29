---
title: Task and stream SQL reference
description: The exact SQL for creating, changing, running and listing tasks and streams.
---

## CREATE TASK

```sql no-run
CREATE [ OR REPLACE ] TASK [ IF NOT EXISTS ] <name>
  [ AFTER <task> [, <task> ...] ]
  [ WHEN STREAM <stream> HAS DATA [ { AND | OR } STREAM <stream> HAS DATA ... ] ]
  [ SCHEDULE = { EVERY <number> <unit> | CRON '<five fields>' [ TIMEZONE '<zone>' ] } ]
  [ OVERLAP = { SKIP | QUEUE | ALLOW } ]
  [ FINALIZER_OF = <root task> ]
  [ RETRIES = <0 to 10> ]
  [ TIMEOUT = <number> <unit> ]
  [ ERROR_INTEGRATION = <notification integration> ]
  [ COMMENT = '<text>' ]
AS { <statement> | BEGIN <statement>; [ <statement>; ... ] END }
```

- `<unit>` is `SECONDS`, `MINUTES`, `HOURS` or `DAYS` (or the singular).
- `WHEN` comes before the other settings; the settings can be in any order.
- A task that is neither `AFTER` another task nor a finalizer needs
  `SCHEDULE`, `WHEN`, or both.
- A task that runs `AFTER` another has no `SCHEDULE`. A finalizer has neither
  `AFTER` nor `SCHEDULE`.
- `OR REPLACE` and `IF NOT EXISTS` cannot be combined.
- A new or replaced task is suspended.
- `ERROR_INTEGRATION` posts a message to that notification integration when
  a run fails or times out; see
  [Get told when a task fails](/docs/tasks/manage-and-monitor-tasks#get-told-when-a-task-fails).

Example:

```sql
CREATE OR REPLACE TASK reference_log
  SCHEDULE = CRON '0 6 * * 1-5' TIMEZONE 'UTC'
  OVERLAP = SKIP
  RETRIES = 1
  TIMEOUT = 30 MINUTES
  COMMENT = 'Weekday order count'
AS INSERT INTO order_log SELECT CURRENT_TIMESTAMP, COUNT(*), SUM(amount) FROM orders;
```

## ALTER TASK

```sql no-run
ALTER TASK [ IF EXISTS ] <name> RESUME
ALTER TASK [ IF EXISTS ] <name> SUSPEND
ALTER TASK [ IF EXISTS ] <name> SET <setting> = <value> [ ... ]
ALTER TASK [ IF EXISTS ] <name> UNSET <setting> [, ...]
ALTER TASK [ IF EXISTS ] <name> ADD AFTER <task> [, ...]
ALTER TASK [ IF EXISTS ] <name> REMOVE AFTER <task> [, ...]
ALTER TASK [ IF EXISTS ] <name> SET RUN_AS_USER = <user>
```

- `RESUME` and `SUSPEND` apply to the root of a graph.
- `SET RUN_AS_USER` changes the user that scheduled runs run as. It is set on
  its own, and needs ownership of the task and permission to act as that user.

```sql
ALTER TASK reference_log SET SCHEDULE = EVERY 12 HOURS COMMENT = 'Twice a day';
ALTER TASK reference_log UNSET COMMENT;
ALTER TASK reference_log RESUME;
ALTER TASK reference_log SUSPEND;
```

## EXECUTE TASK

```sql
EXECUTE TASK reference_log;
```

Queues one run of a graph's root now, even when the task is suspended, and
returns its `run_id`. The run runs as you, under your active role.

## CREATE ALERT

```sql no-run
CREATE [ OR REPLACE ] ALERT [ IF NOT EXISTS ] <name>
  SCHEDULE = { EVERY <number> <unit> | CRON '<five fields>' [ TIMEZONE '<zone>' ] }
  [ TIMEOUT = <number> <unit> ]
  [ ERROR_INTEGRATION = <notification integration> ]
  [ COMMENT = '<text>' ]
IF ( EXISTS ( <query> ) )
THEN <statement>
```

```sql no-run
ALTER ALERT [ IF EXISTS ] <name> { RESUME | SUSPEND }
ALTER ALERT [ IF EXISTS ] <name> SET <setting> = <value> [ ... ]
ALTER ALERT [ IF EXISTS ] <name> UNSET { TIMEOUT | ERROR_INTEGRATION | COMMENT } [, ...]
EXECUTE ALERT <name>
SHOW ALERTS [ LIKE '<pattern>' ] [ IN { ACCOUNT | DATABASE <db> | SCHEMA <schema> } ]
DESCRIBE ALERT <name>
DROP ALERT [ IF EXISTS ] <name>
CALL SYSTEM$SEND_NOTIFICATION('<integration>', '<message>')
```

- A new or replaced alert is suspended.
- Each check runs the query; with no row it is `skipped`, with a row it runs
  the statement. Checks never overlap and are not retried.
- See [Alerts](/docs/tasks/alerts) for privileges and examples.

## SHOW and DESCRIBE

```sql
SHOW TASKS LIKE 'reference%' IN SCHEMA lake.task_demo;
DESCRIBE TASK reference_log;
SHOW TASK RUNS IN SCHEMA lake.task_demo LIMIT 20;
```

- `SHOW TASKS [LIKE '<pattern>'] [IN ACCOUNT | DATABASE <db> | SCHEMA <schema>]`
- `SHOW TASK RUNS [LIKE '<pattern>'] [IN ACCOUNT | DATABASE <db> | SCHEMA <schema>] [LIMIT <n>]`
- `SHOW PIPELINE EVENTS [LIKE '<pattern>'] [IN ACCOUNT | DATABASE <db> | SCHEMA <schema>] [LIMIT <n>]`
  lists runs, loads, refreshes and notification messages together; see
  [All pipeline events in one list](/docs/tasks/manage-and-monitor-tasks#all-pipeline-events-in-one-list).
- `information_schema.tasks`, `information_schema.task_runs` and
  `information_schema.pipeline_events` hold the same rows.

## DROP TASK

```sql
DROP TASK IF EXISTS reference_log;
```

## Streams

```sql no-run
CREATE [ OR REPLACE ] STREAM [ IF NOT EXISTS ] <name> ON TABLE <table>
  [ MODE = { ALL | APPEND_ONLY } ]
  [ INITIAL_ROWS = { TRUE | FALSE } ]
  [ COMMENT = '<text>' ]
ALTER STREAM [ IF EXISTS ] <name> SET COMMENT = '<text>'
DROP STREAM [ IF EXISTS ] <name>
SHOW STREAMS [ LIKE '<pattern>' ] [ IN ACCOUNT | DATABASE <db> | SCHEMA <schema> ]
DESCRIBE STREAM <name>
```

A stream's extra columns are `lakespace$action`, `lakespace$is_update`,
`lakespace$row_id` and `lakespace$commit_sequence`. See
[Streams](/docs/tasks/streams).

## Writing SQL in a task

- Use `CURRENT_TIMESTAMP` and `CURRENT_DATE` for the current time and date.
  `NOW()`, `GETDATE()` and `SYSDATE` are refused.
- Use `TIMESTAMP` for a date and time without a time zone and `TIMESTAMPTZ`
  for a moment in time. `DATETIME` is refused.
- Names in the body are fixed when the task is created: a task keeps reading
  the same table if it is renamed.
