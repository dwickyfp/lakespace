---
title: Alerts
description: Check your data on a schedule and act, or send a message, when a query finds rows.
---

## What an alert is

An **alert** runs a query on a schedule. When the query returns at least one
row, the alert runs one statement you choose: for example, it records the
rows in a table or sends a message to Slack. When the query returns nothing,
the check is skipped and nothing runs.

An alert reads and writes as the role that created it, with that role's
privileges and data policies, so it never sees a row that role may not.

## Before you start

- Prepare the example tables in [Prepare the task examples](/docs/tasks/example-tables).
- Your active role needs `CREATE ALERT` on the schema, for example:

```sql no-run
GRANT CREATE ALERT ON SCHEMA lake.task_demo TO ROLE analyst;
```

- To send messages, an administrator first creates a notification
  integration your role may use; see
  [Get told when a task fails](/docs/tasks/manage-and-monitor-tasks#get-told-when-a-task-fails).

## Create an alert

1. Open a SQL worksheet with `lake.task_demo` selected.
2. Write the check as a query inside `IF (EXISTS (...))`, and the statement
   to run after `THEN`:

```sql
CREATE ALERT big_open_orders
  SCHEDULE = EVERY 5 MINUTES
  COMMENT = 'Open orders over 250'
  IF (EXISTS (SELECT order_id FROM orders WHERE status = 'open' AND amount > 250))
  THEN INSERT INTO order_log
    SELECT CURRENT_TIMESTAMP, COUNT(*), SUM(amount) FROM orders WHERE status = 'open';
```

3. Start it. A new alert is suspended until you resume it:

```sql
ALTER ALERT big_open_orders RESUME;
```

Every five minutes the alert checks for open orders over 250. With the
example rows there are none, so each check is recorded as `skipped`. Once such
an order exists, the next check adds a row to `order_log`.

`SCHEDULE` is required and takes the same forms as a task's, `EVERY` or
`CRON`; see [Schedules](/docs/tasks/schedules). `TIMEOUT` limits how long one
check and its statement may take.

## Send a message when the alert fires

Use `CALL SYSTEM$SEND_NOTIFICATION` as the statement after `THEN`, with the
integration's name and the message:

```sql no-run
CREATE OR REPLACE ALERT big_open_orders
  SCHEDULE = EVERY 5 MINUTES
  IF (EXISTS (SELECT order_id FROM orders WHERE status = 'open' AND amount > 250))
  THEN CALL SYSTEM$SEND_NOTIFICATION('slack_ops', 'An open order is over 250. Check lake.task_demo.orders.');
```

The message is at most 4000 characters. LakeSpace records it first and then
sends it, retrying when the service is briefly down, as it does for task
failures. You can also run `CALL SYSTEM$SEND_NOTIFICATION(...)` on its own in a
worksheet, or inside a task. When a check is tried again, the same message is
not sent twice.

To be told when the check itself fails (for example, a table it reads was
dropped), set `ERROR_INTEGRATION = slack_ops` on the alert.

## Manage an alert

Run one check now:

```sql
EXECUTE ALERT big_open_orders;
```

Look at the alert, change it, or stop it:

```sql
SHOW ALERTS LIKE 'big_open%';
DESCRIBE ALERT big_open_orders;
ALTER ALERT big_open_orders SET SCHEDULE = EVERY 15 MINUTES;
ALTER ALERT big_open_orders SUSPEND;
```

- `EXECUTE ALERT` runs one check now, even when the alert is suspended, and
  returns its `run_id`.
- `SHOW ALERTS` and `DESCRIBE ALERT` show the schedule, the state, the
  check (`condition`) and the statement it runs (`definition`).
- `SHOW TASK RUNS LIKE 'big_open%'` lists each check, with `kind` `alert`
  and `state` `skipped`, `succeeded` or `failed`.
- Changing an alert with `SET`, `UNSET` or `CREATE OR REPLACE` cancels a
  check that is waiting to start; the next check uses the new definition.
- `DROP ALERT big_open_orders` removes it.

Who can do what:

| Action | Needs |
| --- | --- |
| Create an alert | `CREATE ALERT` on the schema |
| Resume, suspend or run it now | `OPERATE` on the alert, or its ownership |
| See it in `SHOW ALERTS` | `MONITOR` or `OPERATE` on the alert, or its ownership |
| Change, replace or drop it | Ownership of the alert |

An administrator can grant `OPERATE` or `MONITOR` on one alert, for example
`GRANT OPERATE ON ALERT lake.task_demo.big_open_orders TO ROLE ops`, or on
every alert of a schema, now and later:

```sql no-run
GRANT MONITOR ON ALL ALERTS IN SCHEMA lake.task_demo TO ROLE ops;
GRANT MONITOR ON FUTURE ALERTS IN SCHEMA lake.task_demo TO ROLE ops;
```

The owner of an alert, or an administrator, can hand it to another role:

```sql no-run
GRANT OWNERSHIP ON ALERT lake.task_demo.big_open_orders TO ROLE ops;
```

From its next check the alert runs under the new role. Add
`DROP CURRENT GRANTS` to remove the grants others held on it.

## Limits and errors

- The check is one query and the action is one statement. Use a task when
  you need several statements.
- Checks never overlap, and a failed check is not tried again: the next
  scheduled check looks again.

| Error | What to do |
| --- | --- |
| `an alert needs SCHEDULE` | Add `SCHEDULE = EVERY ...` or `SCHEDULE = CRON '...'`. |
| `an alert condition is one query` | Put a `SELECT` inside `IF (EXISTS (...))`. |
| `notification integration ... does not exist` | Check the name, and that your active role is in its `ALLOWED_ROLES`. |
| `a notification message is at most 4000 characters` | Shorten the message. |
