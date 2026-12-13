---
title: Protect and restore data
description: Bring back a dropped table, schema or database, read or restore a table as it was earlier, copy a table or schema without copying its data, and choose how long LakeSpace keeps the history that makes this possible.
---

## What it is

Every change to a LakeSpace table is saved as a new version, and LakeSpace
keeps the earlier versions for the table's **retention**. Within that time
you can:

- bring back a table, schema or database you dropped, with `UNDROP`;
- read a table as it was earlier (**time travel**);
- put earlier rows back, or keep them as a copy in another table;
- copy a table or a whole schema in seconds, without copying its data,
  with `CLONE`.

There are no backup jobs or repositories to manage: `BACKUP`, `RESTORE` and
the repository statements are not LakeSpace SQL, and stop with the message
`backup is not a LakeSpace statement`.

## Before you start

- Run the examples on [Create schemas and tables](/docs/sql/databases-and-tables)
  first. They use `orders` and `customers` in `lake.sql_demo`.
- Reading a table's earlier versions needs the same access as reading the
  table now; row filters and masked columns apply to them too. Changing a
  table's retention needs its ownership.

## Choose how long history is kept

A table keeps its history, and can be restored after a drop, for **1 day**
unless it sets `RETENTION`. Set a longer time on a table, or on a schema for
its tables that set none:

```sql
USE SCHEMA lake.sql_demo;

ALTER TABLE customers SET RETENTION = 7 DAYS;
```

`RETENTION` takes whole days. A longer retention keeps more old files in
storage. Your administrator's storage policy sets the longest retention
allowed.

## Bring back a dropped table

`DROP TABLE` asks you to confirm. Within the retention, `UNDROP TABLE` brings
the table back with its rows:

```sql
CREATE TABLE customers_copy AS SELECT * FROM customers;
DROP TABLE customers_copy;
UNDROP TABLE customers_copy;
```

- When another table has taken the name since, restore under a new name:
  `UNDROP TABLE customers_copy RENAME TO customers_restored`. The new name
  stays in the table's schema.
- `UNDROP TABLE` restores the table only; create its views again, or
  restore the whole schema with `UNDROP SCHEMA`.

## Bring back a dropped schema or database

`UNDROP SCHEMA` brings back a schema dropped with `DROP SCHEMA ... CASCADE`,
with the tables and views that were dropped with it, while the schema is
within its retention. It needs `CREATE` on the database:

```sql
CREATE SCHEMA IF NOT EXISTS lake.restore_demo;
CREATE TABLE IF NOT EXISTS lake.restore_demo.notes (note VARCHAR);
INSERT INTO lake.restore_demo.notes VALUES ('kept');
DROP SCHEMA lake.restore_demo CASCADE;
UNDROP SCHEMA lake.restore_demo;
SELECT COUNT(*) AS notes FROM lake.restore_demo.notes;
```

`UNDROP DATABASE` brings back a database you created with
`CREATE DATABASE` and dropped with `DROP DATABASE`, with its schemas,
tables and views. It needs the `CREATE DATABASE` permission, and the
database belongs to the role that created it, as before:

```sql no-run
UNDROP DATABASE iceberg_demo;
```

- Both restore the copy dropped last under that name. When a schema or
  database of that name exists now, drop or rename it first.
- A database can be brought back while one of its schemas is within its
  retention (one day unless the schema sets `RETENTION`).
- Permissions other roles were given on the database go with the drop; give
  them again after `UNDROP DATABASE`.

## Copy a table or schema without copying its data

`CREATE TABLE ... CLONE` makes a new table with the rows of another table
at once, whatever its size: the copy shares the files the rows are stored
in instead of copying them. After that, the two tables are independent:
changes to one never show in the other, and the copy stays readable if the
original is dropped. You need to be able to read the table, and `CREATE` on
the schema:

```sql
USE SCHEMA lake.sql_demo;

CREATE OR REPLACE TABLE customers_clone CLONE customers;
SELECT COUNT(*) AS customers FROM customers_clone;
```

Add `AT (...)` or `BEFORE (...)` to copy the table as it was earlier, with
the same points as time travel:

```sql waits
CREATE OR REPLACE TABLE orders_a_minute_ago CLONE orders AT (OFFSET => -1 MINUTE);
```

`CREATE SCHEMA ... CLONE` copies every table of a schema the same way, and
makes its views again so that they read the copies:

```sql
CREATE SCHEMA IF NOT EXISTS lake.restore_demo_copy CLONE lake.restore_demo;
SELECT COUNT(*) AS notes FROM lake.restore_demo_copy.notes;
DROP SCHEMA lake.restore_demo_copy CASCADE;
```

- The copy belongs to your role. Permissions given on the original are not
  copied; give them on the copy if others need it.
- A table with a row access or masking policy is not copied, because the
  copy would not have the policy. Use `CREATE TABLE ... AS SELECT`, which
  reads it through the policy.
- A schema copy leaves out streams, tasks and dynamic tables, and the
  message names them. Copy a schema with a time (`TIMESTAMP` or `OFFSET`),
  not with a `SNAPSHOT` ID.
- A whole database is not copied with `CLONE`; copy its schemas instead.

## Read a table as it was earlier

Add `AT (...)` after a table name to read the version current at that point,
or `BEFORE (...)` to read the version just before it:

```sql waits
SELECT COUNT(*) AS orders_a_minute_ago
FROM orders AT (OFFSET => -1 MINUTE);
```

| Point | Reads |
| --- | --- |
| `AT (OFFSET => -1 HOUR)` | The version current one hour ago. |
| `AT (TIMESTAMP => TIMESTAMPTZ '2026-05-07 09:00:00+07:00')` | The version current at that moment. Write the time with its time zone. |
| `BEFORE (QUERY => '<query ID>')` | The version just before a statement you ran changed the table. Copy the query ID from the statement's result or from `SHOW QUERIES`. |

A point before the table's first version, or older than its retention,
fails with `LAKESPACE_SNAPSHOT_EXPIRED`; LakeSpace never reads a newer
version instead.

## Put earlier rows back

Undo a mistaken change by replacing the table's rows with an earlier
version. `INSERT OVERWRITE` asks you to confirm:

```sql no-run
INSERT OVERWRITE INTO orders
SELECT * FROM orders BEFORE (QUERY => '<query ID of the mistaken DELETE>');
```

Or keep an earlier version in a table of its own:

```sql waits
CREATE TABLE IF NOT EXISTS orders_earlier AS
SELECT * FROM orders AT (OFFSET => -1 MINUTE);
```

## Keep a copy outside LakeSpace

To keep a table's rows as files, for example for another system, unload them
to a stage with `COPY INTO @<stage>`. See
[Unload data to a stage](/docs/sql/unload-data-to-stages).

## Limits and errors

| Message | What it means |
| --- | --- |
| `backup is not a LakeSpace statement` | `BACKUP`, `RESTORE`, `CREATE REPOSITORY` and `SHOW BACKUP` are not LakeSpace SQL. Use the statements on this page. |
| `LAKESPACE_SNAPSHOT_EXPIRED` | The point is before the table's first version or older than its retention. |
| `LAKESPACE_TYPE_MISMATCH` with the hint `write TIMESTAMPTZ '... +07:00'` | Write the time of a `TIMESTAMP` point with its time zone. |

| `LAKESPACE_OBJECT_EXISTS` from `UNDROP` | A table, schema or database of that name exists now. Drop or rename it first, or restore a table under another name with `RENAME TO`. |
| `LAKESPACE_DEPENDENT_OBJECTS` from `CLONE` | The table has a row access or masking policy. Copy it with `CREATE TABLE ... AS SELECT`. |

- A dynamic table has no earlier versions to read.
- Your administrator protects the deployment itself, including its storage
  and metadata. Ask them how long those copies are kept.
