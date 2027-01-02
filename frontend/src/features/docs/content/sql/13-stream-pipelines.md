---
title: Stream pipelines
description: Keep a table up to date with a query's results as its source tables change, by applying only the changed rows.
---

## What it is

A **stream pipeline** keeps a table (its **target**) equal to the result of
a query. Each time a table the query reads (a **source**) changes, LakeSpace
works out which rows of the result changed and writes only those. You don't
schedule it, and you don't refresh it by hand.

A pipeline is like a [dynamic table](/docs/sql/views-and-materialized-views)
that follows every change instead of a target lag. LakeSpace checks the
sources every second by default, and writes nothing when nothing changed.

## Before you start

- Your active role needs `CREATE DYNAMIC TABLE` on the schema and `SELECT` on
  the tables the query reads. Reading the pipeline needs `SELECT` on it and
  on its sources, as for a dynamic table.
- The examples below create their own tables in `lake.sql_demo`.

```sql
USE SCHEMA lake.sql_demo;

CREATE TABLE shop_customers (customer_id BIGINT, city VARCHAR);
CREATE TABLE shop_orders (order_id BIGINT, customer_id BIGINT, amount BIGINT);

INSERT INTO shop_customers VALUES (1, 'Jakarta'), (2, 'Bandung');
INSERT INTO shop_orders VALUES (10, 1, 100), (11, 1, 50), (12, 2, 70);
```

## Create a pipeline

Name the target after `INTO`, then give the query:

```sql
CREATE STREAM PIPELINE INTO shop_city_revenue AS
SELECT c.city, SUM(o.amount) AS revenue, COUNT(*) AS orders
FROM shop_orders o
JOIN shop_customers c ON c.customer_id = o.customer_id
GROUP BY c.city;
```

LakeSpace runs the whole query once to fill the target. Until that first run
has finished, reading the target is refused; try again a moment later:

```sql waits
SELECT * FROM shop_city_revenue ORDER BY city;
```

```text
city     revenue  orders
Bandung  70       1
Jakarta  150      2
```

Creating a pipeline turns on change tracking for each source table, so
every later change to a source is recorded.

## Change the sources

Change the tables as you normally would:

```sql
INSERT INTO shop_orders VALUES (13, 2, 30);
UPDATE shop_orders SET amount = 20 WHERE order_id = 10;
DELETE FROM shop_orders WHERE order_id = 11;
```

About a second later, the target shows the new totals. Only the groups the
changes touched, `Bandung` and `Jakarta` here, were worked out again:

```sql waits
SELECT * FROM shop_city_revenue ORDER BY city;
```

```text
city     revenue  orders
Bandung  100      2
Jakarta  20       1
```

## Queries a pipeline updates by changed rows

How a pipeline applies changes depends on its query. `DESCRIBE STREAM
PIPELINE` shows the method LakeSpace chose as `refresh_mode`.

| Query | `refresh_mode` | What each change costs |
| --- | --- | --- |
| `GROUP BY` over filters and inner joins, with every `GROUP BY` column and every aggregate but `AVG` in the result, only `SUM`, `AVG` (of whole numbers or decimals), `COUNT`, `MIN` and `MAX`, and any `HAVING` over result columns | `aggregate` | The pipeline keeps running totals for each group and adds the totals of the changed rows to them. The sources are read only where the changed rows join them. A group is worked out again from the sources only when a deleted row held its `MIN` or `MAX`, or when `HAVING` may have left it out of the result before. |
| Any other `GROUP BY` over filters and inner joins, with every `GROUP BY` column in the result | `grouped` | Only the groups the changed rows belong to are worked out again, from the whole sources. Any aggregate works, `COUNT(DISTINCT ...)` included. |
| Filters and inner joins with a `PRIMARY KEY` | `keyed` | Only the result rows of the changed source rows are written. |
| Filters over one table that only ever gets new rows | `incremental` | New rows are added. |
| Anything else | `full` | The whole query runs again on each change. |

A query with an outer join, a window function, a subquery, `UNION`, `LIMIT`,
an aggregate without `GROUP BY`, or a source that is itself a dynamic table
or pipeline runs as `full`. A `HAVING` over an aggregate the result does not
show, a `SUM` of `DOUBLE` or `REAL` values, or `SCHEMA_EVOLUTION = ON` runs
as `grouped`.

An `aggregate` pipeline stores its running totals in extra columns of its
target whose names start with `lakespace$`. Reading the pipeline in LakeSpace
never shows them; another engine that reads the Iceberg table directly does.

For a query without `GROUP BY`, give the columns that identify each result
row as its `PRIMARY KEY`:

```sql
CREATE STREAM PIPELINE INTO shop_order_cities PRIMARY KEY (order_id) AS
SELECT o.order_id, o.amount, c.city
FROM shop_orders o
JOIN shop_customers c ON c.customer_id = o.customer_id;
```

Every value of the key must appear only once in the result. If a change
makes two different rows share a key, that run fails and the target keeps
its last rows.

`REFRESH_MODE = INCREMENTAL` refuses a query that would run as `full`, and
`REFRESH_MODE = FULL` always runs the whole query.

## Schema evolution

A source table can gain columns, for example with `ALTER TABLE ... ADD
COLUMN`. `SCHEMA_EVOLUTION` decides what the pipeline does with a new
column in its query's result:

- `OFF` (the default): the target keeps the columns it was created with, and
  the new column is left out.
- `ON`: the new column is added to the target, and LakeSpace fills the
  target again from the whole query once.

```sql
CREATE STREAM PIPELINE INTO shop_order_copy PRIMARY KEY (order_id)
  SCHEMA_EVOLUTION = ON
AS SELECT * FROM shop_orders;

ALTER TABLE shop_orders ADD COLUMN note VARCHAR;
INSERT INTO shop_orders VALUES (14, 1, 5, 'gift');
```

```sql waits
SELECT order_id, note FROM shop_order_copy WHERE order_id = 14;
```

```text
order_id  note
14        gift
```

Either way, a pipeline never removes a column from its target. If a column
the query uses is dropped or renamed, or changes type, the pipeline stops and
keeps its last rows. Create it again for the new query.

## Check the rows a pipeline writes

Give a pipeline expectations: conditions each result row should meet. Each
has a name, a condition over the result columns, and what happens to a row
that fails it:

- No `ON VIOLATION`: the row is written, and counted.
- `ON VIOLATION DROP ROW`: the row is left out of the target, and counted.
- `ON VIOLATION QUARANTINE INTO <table>`: the row goes to that table instead
  of the target, and is counted.
- `ON VIOLATION FAIL`: the run fails and writes nothing. The target keeps its
  last rows until the source rows are fixed.

A condition that is `NULL` for a row counts as met, as a `CHECK` would.

```sql
CREATE STREAM PIPELINE INTO shop_checked_orders PRIMARY KEY (order_id)
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
  CONSTRAINT known_customer EXPECT (customer_id IS NOT NULL)
AS SELECT order_id, customer_id, amount FROM shop_orders;

INSERT INTO shop_orders (order_id, customer_id, amount) VALUES (15, 2, -3);
```

```sql waits
SELECT order_id, amount FROM shop_checked_orders WHERE order_id >= 14 ORDER BY order_id;
```

```text
order_id  amount
14        5
```

Order 15 fails `positive_amount`, so the pipeline leaves it out. Each run
that found failing rows lists one `expectation` event per expectation, with
the number of rows in `row_count`:

```sql waits
SELECT event, state, row_count
FROM information_schema.pipeline_events
WHERE kind = 'expectation' AND name = 'shop_checked_orders';
```

```text
event            state  row_count
positive_amount  drop   1
```

To keep the failing rows, create a table for them first. Give it the result
columns you want to keep, and two optional columns: `expectation`, which
gets the name of the expectation the row failed, and `run_id`, which gets
the ID of the run. Any other column must allow `NULL`.

```sql
CREATE TABLE shop_bad_orders (
  order_id BIGINT, customer_id BIGINT, amount BIGINT,
  expectation VARCHAR, run_id VARCHAR
);

CREATE STREAM PIPELINE INTO shop_kept_orders PRIMARY KEY (order_id)
  CONSTRAINT positive_amount EXPECT (amount > 0)
    ON VIOLATION QUARANTINE INTO shop_bad_orders
AS SELECT order_id, customer_id, amount FROM shop_orders;
```

```sql waits
SELECT order_id, amount, expectation FROM shop_bad_orders;
```

```text
order_id  amount  expectation
15        -3      positive_amount
```

- Your role needs `INSERT` on the quarantine table. The pipeline writes to
  it as the pipeline's owner role, so other roles can read or clean it up
  with their own grants.
- The rows reach the quarantine table before the pipeline's target changes.
  If the run then fails, its rows stay there, with that run's `run_id`.
- A full run checks every row again, so a row that still fails is added
  again on each full run.

`SHOW STREAM PIPELINES` and `DESCRIBE STREAM PIPELINE` list the expectations.
They are set when the pipeline is created; to change them, create the
pipeline again. A pipeline with expectations runs its `GROUP BY` as
`grouped` rather than `aggregate`, since a group left out would lose its
running totals.

## Keep the latest row or the history of each key

When a source table holds changes, such as the rows a change data capture
tool writes, `APPLY CHANGES` turns them into a table of the current rows, or
of every version of each row. Each change row names its key, carries a
sequence value that orders the changes of that key, and is an update unless
`APPLY AS DELETE WHEN` says it is a delete.

```sql
CREATE TABLE shop_customer_changes (
  customer_id BIGINT, city VARCHAR, changed_at BIGINT, op VARCHAR
);
INSERT INTO shop_customer_changes VALUES
  (1, 'Jakarta', 1, 'U'), (2, 'Bandung', 1, 'U'), (1, 'Surabaya', 3, 'U');

CREATE STREAM PIPELINE INTO shop_customer_latest
  APPLY CHANGES KEYS (customer_id) SEQUENCE BY changed_at
    APPLY AS DELETE WHEN op = 'D'
    COLUMNS * EXCEPT (op)
AS SELECT customer_id, city, changed_at, op FROM shop_customer_changes;
```

```sql waits
SELECT * FROM shop_customer_latest ORDER BY customer_id;
```

```text
customer_id  city      changed_at
1            Surabaya  3
2            Bandung   1
```

`STORED AS SCD TYPE 2` keeps every version instead, with two more columns:
`valid_from`, the sequence value the version starts at, and `valid_to`, the
one it ends at, or `NULL` for the current version.

```sql
CREATE STREAM PIPELINE INTO shop_customer_history
  APPLY CHANGES KEYS (customer_id) SEQUENCE BY changed_at
    APPLY AS DELETE WHEN op = 'D'
    COLUMNS * EXCEPT (op)
    STORED AS SCD TYPE 2
AS SELECT customer_id, city, changed_at, op FROM shop_customer_changes;

INSERT INTO shop_customer_changes VALUES (1, 'Medan', 2, 'U'), (2, NULL, 4, 'D');
```

```sql waits
SELECT * FROM shop_customer_history ORDER BY customer_id, valid_from;
```

```text
customer_id  city      changed_at  valid_from  valid_to
1            Jakarta   1           1           2
1            Medan     2           2           3
1            Surabaya  3           3           NULL
2            Bandung   1           1           4
```

- Changes are applied in sequence order, not in the order they arrive. The
  late change to Medan lands between Jakarta and Surabaya, and the latest
  row of customer 1 stays Surabaya.
- A delete removes the key from `SCD TYPE 1` and ends its current version in
  `SCD TYPE 2`. A later change brings the key back.
- In `SCD TYPE 2`, a change that repeats the values of the version before it
  starts no new version.
- `COLUMNS * EXCEPT` leaves query columns out of the target. The delete
  condition can still read them. The keys and the sequence column stay.
- A change whose sequence value is `NULL` is skipped. When two changes of a
  key share a sequence value, a delete wins; otherwise the one whose other
  columns sort last wins. Exact repeats count once.
- The target always equals the fold of the change rows in the source. If
  you delete change rows from the source, the keys they belong to are
  folded again from what is left.
- Each run reads the changes of the keys it touches again, across all the
  source's rows for those keys.

## Compaction

Each run that changes rows adds a few small files to the target. With
`AUTO_COMPACT = ON` (the default), the pipeline rewrites them into larger
files after every `COMPACT_EVERY` runs (32 by default), so reading the
target stays fast. Compaction never changes the target's rows.

## Manage a pipeline

```sql
SHOW STREAM PIPELINES IN SCHEMA lake.sql_demo;
DESCRIBE STREAM PIPELINE shop_city_revenue;
ALTER STREAM PIPELINE shop_city_revenue SET CHECK_INTERVAL = 5 SECONDS;
ALTER STREAM PIPELINE shop_city_revenue SUSPEND;
ALTER STREAM PIPELINE shop_city_revenue RESUME;
ALTER STREAM PIPELINE shop_city_revenue REFRESH;
```

- In **Database Explorer**, each schema lists its pipelines under
  **Stream pipelines**, with their state and how they run.
- `SUSPEND` stops following the sources; the target keeps its rows.
  `RESUME` catches up with every change made meanwhile.
- `REFRESH` runs the pipeline now. When no source changed since the last
  run, it runs the whole query.
- `SET` takes `SCHEMA_EVOLUTION`, `AUTO_COMPACT`, `COMPACT_EVERY` and
  `CHECK_INTERVAL`.

To see how each run went, read the pipeline's events. `duration_ms` is how
long a run took, and `lag_ms` is how long the oldest source change it
applied waited before the target showed it:

```sql waits
SELECT event_at, event, state, duration_ms, lag_ms
FROM information_schema.pipeline_events
WHERE kind = 'stream_pipeline' AND name = 'shop_city_revenue'
ORDER BY event_at DESC;
```

Rows that an expectation dropped or quarantined are listed as separate
`expectation` events of the same run, as shown in
[Check the rows a pipeline writes](#check-the-rows-a-pipeline-writes).

### Replay changes from a point in time

When the target needs the sources' changes applied again, for example after
you fixed a source's rows, replay them from an instant:

```sql waits
ALTER STREAM PIPELINE shop_order_cities REPLAY FROM TIMESTAMP => '2026-12-06T09:00:00Z';
```

- The next run reads every change the sources made since that instant and
  writes the current rows of the keys or groups they touched.
- A pipeline that keeps running totals (`refresh_mode` `aggregate`), or one
  that only appends, runs its whole query instead, so nothing is counted
  twice. So does a replay from before a source's oldest kept version.
- The instant is written with its offset, such as `Z` or `+07:00`, and can't
  be in the future. `REPLAY` needs `OPERATE` on the pipeline.
- While a run is in progress the replay is refused. Run it again when the
  run ends.

| Property | Default | Meaning |
| --- | --- | --- |
| `SCHEMA_EVOLUTION` | `OFF` | `ON` adds new result columns to the target. |
| `AUTO_COMPACT` | `ON` | The pipeline compacts its target. |
| `COMPACT_EVERY` | `32` | Runs between compactions. |
| `CHECK_INTERVAL` | `1 SECOND` | How often LakeSpace checks the sources. |
| `REFRESH_MODE` | `AUTO` | `INCREMENTAL` or `FULL`; fixed at creation. |

## Remove a pipeline

`DROP STREAM PIPELINE` removes the pipeline and its target table. It asks you
to confirm before it runs.

```sql
DROP STREAM PIPELINE shop_order_copy;
DROP STREAM PIPELINE shop_checked_orders;
DROP STREAM PIPELINE shop_kept_orders;
DROP TABLE shop_bad_orders;
DROP STREAM PIPELINE shop_customer_latest;
DROP STREAM PIPELINE shop_customer_history;
DROP TABLE shop_customer_changes;
DROP STREAM PIPELINE shop_order_cities;
DROP STREAM PIPELINE shop_city_revenue;
DROP TABLE shop_orders;
DROP TABLE shop_customers;
```

A table that a pipeline reads cannot be dropped until you drop the pipeline.

## Limits and errors

| Message | What it means |
| --- | --- |
| `the stream pipeline cannot apply changes incrementally` | `REFRESH_MODE = INCREMENTAL` was given for a query that runs as `full`. Change the query or leave out `REFRESH_MODE`. |
| `LAKESPACE_CONSTRAINT_VIOLATION` | Two rows of the result have the same `PRIMARY KEY`, or rows fail an expectation with `ON VIOLATION FAIL`. Choose a key that is unique in the result, or fix the source rows. |
| `quarantine table ... does not exist` or `... is NOT NULL and the result has no such column` | Create the quarantine table first, with the result's columns, and let every other column allow `NULL`. |
| `the APPLY CHANGES key ... is not a column of the pipeline query` | `KEYS`, `SEQUENCE BY` and `COLUMNS * EXCEPT` name columns of the query's `SELECT` list. |
| `an SCD TYPE 2 target adds the column valid_from` | The query already returns `valid_from` or `valid_to`. Rename it with `AS`, or leave it out with `COLUMNS * EXCEPT`. |
| `an APPLY CHANGES stream pipeline takes its key from KEYS, not PRIMARY KEY` | Leave out `PRIMARY KEY` and the column list. `SCHEMA_EVOLUTION` is not available with `APPLY CHANGES` either. |
| `expectation ... does not compile` | An `EXPECT` condition reads a column the result does not have, is not a true or false condition, or reads another table. |
| `the stream pipeline query no longer produces column ...` | A column the query uses was dropped, renamed or changed type in a source. |

- The target is read-only: only the pipeline changes it.
- A pipeline creates its target. It can't write into a table that already
  exists.
- Sources are tables in the same database. A stage, a view or an external
  catalog can't be a source.
- Time travel with `AT` or `BEFORE` is not available on the target.
- If one source can't be read for a while, only the pipelines that read it
  wait; the others keep running, and the waiting pipeline catches up once
  the source can be read again.
