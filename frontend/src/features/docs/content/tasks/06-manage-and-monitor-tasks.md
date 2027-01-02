---
title: Manage and monitor tasks
description: Find your tasks, run, resume or suspend them, read their run history and errors, and remove them.
---

## The Tasks page

Open **Tasks** in the sidebar, under **Develop**. Four figures at the top are
counted from the tasks you can see:

- **Active tasks**, with how many are paused.
- **Runs today**: runs started in the last 24 hours.
- **Success rate**: the share of runs in the last 30 days that succeeded.
- **Failed**: runs in the last 24 hours that failed.

The figures that compare show the change against the period before, for
example **+4.1%**. The **⋯** on **Active tasks** and **Failed** filters the list
to those tasks. Each row below is one task, or one
[task graph](/docs/tasks/task-graphs) named after its first task.

| Column | What it shows |
| --- | --- |
| **Task** | The task name. A scheduled task that is not started also shows **Paused**. Click the header to sort by name. |
| **Schedule** | The schedule in words, such as **Daily 06:00**, **Every 15 min**, **Hourly**, **Mondays 02:00**, **On new data** for a stream-triggered task, or **Not scheduled**. Other cron patterns read `Cron · 0 6 1 * *`. Hold the pointer over it for the exact schedule. |
| **Owner** | The role the task runs as. |
| **Last run** | The state of its last run: **Succeeded**, **Failed**, **Running**, **Pending**, or **Never run**. Hold the pointer over it for when it started. Click **Failed** to open **Run error**, with the message of each step that failed. |
| **Success** | The share of finished runs that succeeded. Cancelled runs are not counted. |
| **Avg time** | How long a successful run takes on average. |
| **Next run** | When the schedule starts it next, in the deployment time zone: a time today, **Tomorrow 06:00**, a weekday, or a date. A paused, manual or stream-triggered task shows **—**. |
| **Database** | The database and schema the task lives in. Shown on wide screens. |
| **Created** | When the task was created. Shown on wide screens. |
| **On** | A switch on scheduled and stream-triggered tasks. On means the schedule is started; turning it off stops new runs (a run in progress finishes). A manual task shows **Manual**. |

Type in **Search tasks** to filter by task name, database, schedule or owner
role, and use **All**, **Active**, **Paused** and **Failed** to filter by
state. **Owner** lists the owner roles of your tasks with how many tasks each
owns: tick one or more roles and choose **Apply**. **Schedule** filters to
**On a schedule**, **On new data** or **Not scheduled**, and **Last run** to
**Succeeded**, **Running**, **Failed** or **Never run**. The **×** on a filter
clears it. The foot of the list shows the page and **Rows per page**.

### The row menu

The **⋯** button at the end of a row opens its menu:

- **Retry failed run** appears when the last run failed and starts a new run.
- **Run now** starts a run now, the same as `EXECUTE TASK`.
- **View runs** and **Edit** open the task's detail page.
- **Duplicate** opens **New task** with a copy of each step's SQL and the name
  *task*`_copy`. Nothing is created until you choose **Create task**.
- **Change owner…** is available to administrators.
- **Pause** or **Resume** appears on scheduled and stream-triggered tasks and
  does the same as the **On** switch.
- **Delete task…** asks first, then drops every step of the task, children
  before their parents, as your active role. It cannot be undone. If your role
  may not drop a step, LakeSpace stops and names the steps it already dropped.

### Act on several tasks

Tick the box at the start of a row, or the box in the header for every task on
the page. A bar at the bottom shows how many are selected, with
**Select all** to include every task that matches the filters. **Run now**,
**Pause** and **Resume** act on each selected task you can run; a task your
active role cannot run is left out. **Change owner** is for administrators.
**Delete** asks first, then deletes each selected task as **Delete task…**
does. Each task is changed on its own, so one refusal does not stop the
others.

## A task's detail page

Click a row to open the task.

1. The top shows the task name and its state: **Active** or **Paused** for a
   scheduled task, **Runs on demand** for a manual one, or **Last run failed
   at** the time it stopped, with the number of runs. **Run now** (**Retry
   run** after a failed run) starts a run, like `EXECUTE TASK`. For
   a scheduled or stream-triggered task, the **Active** switch resumes or
   suspends it, like `ALTER TASK ... RESUME` and `SUSPEND`. These controls
   appear only when your active role may run the task.
2. The middle shows the schedule first, then each step as a box, with lines
   for the order they run in. A finalizer comes last, with a dashed border,
   because it runs once the other steps have finished. Each box shows the
   step's kind (SQL, Python or Finalizer) and its last state. The line at the
   top says which role the task runs as; after a failed run it says which step
   the run stopped at. Use **−**, **+** and **Fit** in the corner to zoom.
3. The page opens on the first step, or on the step that failed in the last
   run. Click another box to open that step on the right. **Query** (**Code** for a Python
   step) shows its code; **Open in editor** opens SQL in a new worksheet and
   **Copy SQL** copies it. **Settings** shows its schedule, time zone,
   condition, overlap rule and creator. **Runs** shows the last 30 runs as
   bars by length (failed runs in red), how many succeeded and failed, and the
   latest six with their day, time and length. Click a run to see what the step
   did in it: its error, its output and how long it took. After a failed run
   the error opens by itself, with **Ask Astro** to have Astro explain it and
   **Copy error**. Steps are changed with SQL, so the panel only reads them.
4. **Open all runs** opens the **Run history** panel at the bottom. It lists
   runs, newest first, with
   **Started**, **Finished**, **State**, **Trigger** (`manual`, `schedule` or
   `stream`) and **Duration**. Drag its top edge to make it taller, or click the
   arrow to fold it away.
5. Click a run to see each step: its name, state, attempt, start and finish
   times, and duration. It also shows who the run ran as (for example
   `Executed as admin · ACCOUNTADMIN`), the **Error** of a failed step, and
   the **Output** of a multi-statement or Python step.

The **Tasks** list refreshes by itself while a run is pending or running.

## Manage tasks with SQL

List the tasks in the selected schema, or in a named one:

```sql
SHOW TASKS;
SHOW TASKS IN SCHEMA lake.task_demo;
```

Each row has the task's `name`, `database_name`, `schema_name`, `state`
(`STARTED` or `SUSPENDED`), `schedule`, `condition`, `overlap`, `retries`,
`timeout_seconds`, `owner_role`, `run_as_user`, `run_as_role`, `definition`,
`comment`, `created_at`, `next_run_at`, `last_run_state`, `last_run_at`,
`after` and `finalizer_of`.

See everything about one task, one property per row:

```sql
DESCRIBE TASK log_orders;
```

Run, start and stop:

```sql
EXECUTE TASK log_orders;
ALTER TASK log_orders RESUME;
ALTER TASK log_orders SUSPEND;
```

List recent runs, newest first:

```sql
SHOW TASK RUNS LIKE 'log_orders' IN SCHEMA lake.task_demo LIMIT 10;
```

Each run has its `run_id`, `name`, `trigger` (`execute` for a manual run,
`schedule`, `stream` or `graph`), `state`, `run_as_user`, `run_as_role`,
`requested_by`, `scheduled_at`, `started_at`, `finished_at`, `attempt`,
`failed_statement`, `error_code` and `reason`. The same rows are in
`information_schema.task_runs`.

### Check whether a table is up to date

A freshness target sets the longest expected gap between data commits.
For a table that has never received data, the clock starts when you set
the target. Compacting files leaves the clock unchanged.

Use a role with `ALTER` on the table. This example uses `lake.task_demo.orders` from
the example tables. Run each statement separately in the SQL workspace.

```sql
ALTER TABLE lake.task_demo.orders SET FRESHNESS = 1 HOUR;
SHOW FRESHNESS IN SCHEMA lake.task_demo;
```

You can see tables you have `SELECT` or `ALTER` on. The state starts as
`pending`. After the first check it becomes `on_time` or `late`. See
`last_commit_at`, `late_since` and `checked_at` for the times in UTC.
You can also query `lake.information_schema.table_freshness`.

To send a message when the table becomes late, use an existing notification
integration that allows your active role. For an integration named `ops`, run
`ALTER TABLE lake.task_demo.orders SET FRESHNESS_INTEGRATION = ops`. A table
that stays late sends no reminders. After it recovers, a new delay can
trigger another message. To stop monitoring and remove the integration
from this table, run `ALTER TABLE lake.task_demo.orders UNSET FRESHNESS`.

### All pipeline events in one list

`SHOW PIPELINE EVENTS` lists, newest first, what your pipelines did: task,
pipe and alert runs, file loads, refreshes of dynamic tables and stream
pipelines, and notification messages.

```sql
SHOW PIPELINE EVENTS IN SCHEMA lake.task_demo LIMIT 20;
```

Each row has `event_at`, `kind` (`task`, `pipe`, `alert`, `load`,
`dynamic_table`, `stream_pipeline`, `freshness` or `notification`), `database_name`,
`schema_name`, `name`, `event` (what started it, such as `schedule`,
`execute` or a refresh's reason), `state`, `error_code`, `role`, `id`,
`row_count` (for an `expectation` event, the rows that failed it),
`duration_ms` (how long a finished run, load or refresh took) and `lag_ms`
(for a published refresh, how many milliseconds the oldest source change it
applied waited before the target showed it).
`LIKE` matches the object's name. You see the events of the objects your role
may monitor or operate, your own loads, and messages of the integrations your
role may use. A late table you can read or alter appears once as
`freshness` until it recovers or its target is removed. A standalone
message sent with `SYSTEM$SEND_NOTIFICATION` is listed only with
`IN ACCOUNT`. The same rows are in `information_schema.pipeline_events`.

Remove a task:

```sql
DROP TASK IF EXISTS log_orders;
```

`DROP TASK` asks you to confirm.

## Run states

| State | Meaning |
| --- | --- |
| `pending` | The run is waiting to start, for example behind a running run with `OVERLAP = QUEUE`, or before a retry. |
| `running` | The run is in progress. |
| `succeeded` | Every statement succeeded. |
| `failed` | A statement failed. `failed_statement` says which one (counting from 0), and `error_code` gives its code. Statements after it did not run. |
| `skipped` | The run did not start its work: its stream had no new changes, or a task before it in the graph failed. |
| `timed_out` | The run took longer than the task's `TIMEOUT`. |
| `interrupted` | LakeSpace stopped while the run was going. Its outcome is checked before anything else reads the stream it consumed; nothing is applied twice. |

## Failures and retries

A run that fails for a temporary reason before it wrote anything is tried
again when the task has `RETRIES`; otherwise LakeSpace does **not** retry it.
Read the error, fix the cause, and run the task again (or wait for its next
scheduled start).

Common errors:

| Error | What to do |
| --- | --- |
| `EXECUTE TASK starts at the graph root` | Run the first task of the graph. |
| `RESUME and SUSPEND apply to the graph root` | Resume or suspend the first task of the graph. |
| `drop dependent tasks first` | Drop the tasks that run after this one first. |
| `role ... does not hold OPERATE on task ...` | Your active role may not run, resume or suspend the task. Switch to its owner role, or ask its owner to grant `OPERATE`. |
| `task ... does not exist` | Check the name, and that your active role can see the task. |

## Get told when a task fails

A task can post a message to Slack, Microsoft Teams, Discord or any other
service that takes an incoming webhook each time one of its runs fails or
runs out of time. The message names the task, the run, the statement that
failed and the error code. It never holds the statement text or any data
the run read.

### Before you start

An account administrator (the `ACCOUNTADMIN` role) creates the destination,
a **notification integration**, from the webhook URL the service gives
(for example a Slack **Incoming Webhook** URL), and names the roles that may
use it:

```sql no-run
CREATE NOTIFICATION INTEGRATION slack_ops
  TYPE = WEBHOOK
  URL = 'https://hooks.slack.com/services/T000/B000/XXXXXXXX'
  ALLOWED_ROLES = (data_engineer)
  COMMENT = 'Data team alerts';
```

LakeSpace keeps the URL encrypted and never shows it again: `SHOW
NOTIFICATION INTEGRATIONS` and `DESCRIBE NOTIFICATION INTEGRATION` show only
its host. Only a role in `ALLOWED_ROLES` (or `ACCOUNTADMIN`) can see and use
the integration.

To get the messages by email instead, create an email integration with your
mail relay and the addresses it may write to:

```sql no-run
CREATE NOTIFICATION INTEGRATION ops_mail
  TYPE = EMAIL
  SMTP_URL = 'smtps://lakespace:relay-password@smtp.example.com'
  FROM_ADDRESS = 'lakespace@example.com'
  ALLOWED_RECIPIENTS = ('oncall@example.com', 'data-team@example.com')
  ALLOWED_ROLES = (data_engineer);
```

- `SMTP_URL` starting with `smtps://` uses TLS from the start (port 465 by
  default). `smtp://` needs a relay that offers `STARTTLS` (port 587 by
  default); LakeSpace sends nothing to a relay without it. The user name and
  password in the URL are kept encrypted like a webhook URL, and only the
  relay's host is shown.
- A task failure, an alert or `SYSTEM$SEND_NOTIFICATION` mails every address
  in `ALLOWED_RECIPIENTS`. To write to some of them, with your own subject:

```sql no-run
CALL SYSTEM$SEND_EMAIL('ops_mail', 'oncall@example.com', 'Nightly load', 'The nightly load finished.');
```

  An address that is not in `ALLOWED_RECIPIENTS` is refused, and nothing is
  sent. `ALTER NOTIFICATION INTEGRATION ops_mail SET ALLOWED_RECIPIENTS = (...)`
  or `SET FROM_ADDRESS = '...'` changes the list or the sender.

### Steps

1. Use a role the integration allows.
2. Set `ERROR_INTEGRATION` on the task:

```sql no-run
ALTER TASK nightly_load SET ERROR_INTEGRATION = slack_ops;
```

3. Check it with `DESCRIBE TASK nightly_load`: the `error_integration` row
   names the integration.

A failed run then posts a message such as `LakeSpace task
lake.task_demo.nightly_load failed at statement 2 (LAKESPACE_CONSTRAINT_VIOLATION)
at 2026-12-29 01:00:04 UTC.` A run that is tried again under `RETRIES` posts
only when its last attempt fails. To stop the messages, run `ALTER TASK
nightly_load UNSET ERROR_INTEGRATION`.

### Delivery

LakeSpace records each message first and then sends it, so a message is not
lost when the service is briefly down: it is tried again after 30 seconds,
then at growing intervals up to an hour, eight times in all. A service that
refuses the message (for example because the webhook was deleted) is not
tried again. `SHOW NOTIFICATION INTEGRATIONS` shows how many messages are
`pending` and `failed`, `last_sent_at`, and the reason of the latest failure,
such as `HTTP 404`. Each message carries an ID in the
`X-LakeSpace-Notification-Id` header, which stays the same when it is sent
again.

| Error | What to do |
| --- | --- |
| `notification integration ... does not exist` | Check the name, and that your active role is in its `ALLOWED_ROLES`. |
| `only the ACCOUNTADMIN role manages notification integrations` | Ask an account administrator to create or change the integration. |
| `URL must start with https://` and other `URL ...` errors | Use the HTTPS webhook URL the service gave. Addresses inside your own network are refused. |
| `SMTP_URL ...` errors | Use `smtps://` or `smtp://` with your relay's public host name, and the user and password it gave you. |
| `... is not an allowed recipient of notification integration ...` | Ask an account administrator to add the address to `ALLOWED_RECIPIENTS`. |
| `SMTP 535 at AUTH` in `last_error` | The relay refused the user or password. Set a new `SMTP_URL`. |
| `NOTIFICATION INTEGRATION is not served on this gateway` | Ask your administrator to set up notifications for LakeSpace. |

## Who can see and run a task

The **Tasks** page, `SHOW TASKS` and `DESCRIBE TASK` show the tasks your
**active role** may monitor or operate. A manual run runs as you, under your
active role, and needs `OPERATE` on the task (its owner role has it). A
scheduled or stream-triggered run runs as the user who created the task,
under the task's owner role.

## Change the owner of a graph

An active task administrator opens the task’s actions, chooses **Change owner…**, enters the target role and selects **Suspend and start transfer**. A pending transfer suspends scheduling and prevents new runs. An existing run keeps its original identity and must settle before acceptance.

A person with the target role activates it, opens **Pending ownership transfers** on **Tasks**, reviews the definitions and selects **Accept ownership**. The graph stays suspended. Its new owner can resume it explicitly. An active task administrator can choose **Cancel transfer** before acceptance. Cancellation leaves the original owner and the suspended schedule in place.
