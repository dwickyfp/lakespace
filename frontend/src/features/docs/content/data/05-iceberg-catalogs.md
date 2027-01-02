---
title: Iceberg databases and tables
description: Every LakeSpace table is an Apache Iceberg table. Create a database of your own, partition its tables, read earlier versions, and keep tables fast with maintenance.
---

## What it is

**Apache Iceberg** is an open table format: a table is a set of data files in
object storage, plus metadata that records every change as a new version
(a **snapshot**). Every table you create in LakeSpace is an Iceberg table.
There is no table kind to choose and no separate Iceberg setup.

Tables live in schemas, and schemas in **databases**. Each database is an
Iceberg catalog of its own, with its own storage folder. You can create a
database with `CREATE DATABASE`, or use one your administrator set up, such
as `lake`.

Because the format keeps every version, you can read a table as it was
earlier, restore a dropped table, and compact a table's files without
changing its rows.

## Before you start

- Creating a database needs `CREATE DATABASE` on the account. Ask an
  administrator to grant it to your role.
- In a database someone else created, you need `USAGE` on the database and
  `CREATE SCHEMA` on it to create schemas, and `CREATE` on a schema to
  create tables.
- Run the examples in a SQL file in **Workspaces**, in page order. See
  [Use the SQL worksheet](/docs/sql/sql-workspace).

## Create a database

```sql
CREATE DATABASE iceberg_demo;
SHOW DATABASES LIKE 'iceberg_demo';
```

- The name uses lower-case letters, digits and underscores, and starts with
  a letter.
- Your role becomes able to use the database and to create schemas in it.
  Grant other roles `USAGE` on it so they can see it.
- A new database has one schema, `public`, which your role owns. Create
  more schemas for your tables as you need them.
- `CREATE DATABASE IF NOT EXISTS` does nothing when the name is taken.
- **Database Explorer** does the same: **+** above the tree, then
  **Add catalog** and **LakeSpace (internal)**. See
  [Add a LakeSpace (internal) catalog](/docs/data/connections-and-catalogs#add-a-lakespace-internal-catalog).

## Drop a database

`DROP DATABASE` removes a database made with `CREATE DATABASE`, with its
catalog. The role that created it can drop it. The worksheet asks you to
confirm. Within the retention of its schemas, `UNDROP DATABASE` brings it
back; see [Protect and restore data](/docs/administration/backup-and-restore#bring-back-a-dropped-schema-or-database).

```sql no-run
DROP DATABASE iceberg_demo CASCADE;
```

- Without `CASCADE` (or with `RESTRICT`), a database that holds a table,
  view or other object is not dropped, and the message lists what it holds.
  A database with only empty schemas is dropped.
- `CASCADE` drops every schema in it and everything in them, as
  `DROP SCHEMA ... CASCADE` does. `UNDROP DATABASE` restores them with the
  database; `UNDROP TABLE` cannot restore a table while its database is
  gone.
- Permissions given on the database go with it. A database created later
  with the same name starts without them.
- A database with a row access or masking policy defined in it, or attached
  to one of its tables, is not dropped. An administrator removes the
  policies first.
- `IF EXISTS` reports that nothing was dropped when there is no such
  database.
- A database your administrator set up, such as `lake`, is not dropped in
  SQL. To remove a linked database, see
  [Connections and catalogs](/docs/data/connections-and-catalogs).
- If a drop stops part way, for example when storage is unavailable, the
  message says so. Run the same `DROP DATABASE` again to finish it.

## Create schemas and partitioned tables

```sql
CREATE SCHEMA iceberg_demo.sales COMMENT = 'Iceberg examples';
USE SCHEMA iceberg_demo.sales;

CREATE TABLE orders (
  order_id BIGINT NOT NULL,
  customer_id INT NOT NULL,
  order_time TIMESTAMP NOT NULL,
  amount DECIMAL(10,2),
  region VARCHAR(20)
) PARTITION BY (DAY(order_time), BUCKET(8, customer_id));
```

A **partition** groups rows by a value computed from a column, so a query
that filters on the column reads only the matching files. You never write
the partition value yourself: LakeSpace computes it from each row, and
queries filter on the column as usual.

| Partition | Groups rows by |
| --- | --- |
| `region` | The column's own value. |
| `YEAR(col)`, `MONTH(col)`, `DAY(col)`, `HOUR(col)` | The year, month, day or hour of a date or time column. |
| `BUCKET(n, col)` | One of `n` groups, from a hash of the value. Spreads many distinct values evenly. |
| `TRUNCATE(n, col)` | The first `n` characters of text, or the value rounded down to a multiple of `n`. |

For column types, comments and retention, see
[Create schemas and tables](/docs/sql/databases-and-tables).

## Write and read data

```sql
INSERT INTO iceberg_demo.sales.orders VALUES
  (1, 10, TIMESTAMP '2026-11-16 09:00:00', 10.50, 'north'),
  (2, 11, TIMESTAMP '2026-11-16 14:30:00', 20.00, 'south'),
  (3, 12, TIMESTAMP '2026-11-17 08:15:00', 7.25, 'north');

SELECT DATE_TRUNC(DAY, order_time) AS order_day, COUNT(*) AS orders, SUM(amount) AS total
FROM iceberg_demo.sales.orders
WHERE order_time >= TIMESTAMP '2026-11-16 00:00:00'
GROUP BY DATE_TRUNC(DAY, order_time)
ORDER BY order_day;
```

```text
order_day            orders  total
2026-11-16 00:00:00  2       30.50
2026-11-17 00:00:00  1       7.25
```

Each write saves all its rows as one new version, or nothing if it fails.
Readers see the table before or after a write, never halfway. `UPDATE`,
`DELETE`, `MERGE INTO` and `INSERT OVERWRITE` work on every table; see
[Add, change, and delete rows](/docs/sql/changing-data).

Tables in different databases can be joined in one query by their full
names, such as `iceberg_demo.sales.orders` and `lake.sql_demo.customers`.

## Read earlier versions

Every write makes a new version, and LakeSpace keeps the earlier ones for
the table's retention (1 day unless the table sets `RETENTION`). Read one
with `AT (...)` or `BEFORE (...)` after the table name:

```sql waits
SELECT COUNT(*) AS orders_a_minute_ago
FROM iceberg_demo.sales.orders AT (OFFSET => -1 MINUTE);
```

### Name a version with a tag or branch

A **tag** is a name you give one version of a table, such as the version
before a cleanup. A **branch** is a name for a version that you can also
write to, apart from the table itself. Both stay until you drop them, and
the version they name is never removed from the table's history while they
exist:

```sql
ALTER TABLE iceberg_demo.sales.orders CREATE TAG before_cleanup;
ALTER TABLE iceberg_demo.sales.orders CREATE BRANCH review AT (TAG => 'before_cleanup') RETAIN 7 DAYS;
SHOW BRANCHES IN TABLE iceberg_demo.sales.orders;
```

Read a tag or branch with `AT (TAG => ...)` or `AT (BRANCH => ...)`, and
compare it with the table as it is now with `DIFF`
([See what changed between two versions](/docs/sql/changing-data#see-what-changed-between-two-versions)):

```sql
SELECT COUNT(*) AS orders_then
FROM iceberg_demo.sales.orders AT (TAG => 'before_cleanup');

ALTER TABLE iceberg_demo.sales.orders DROP BRANCH review;
```

- `CREATE TAG name` names the current version; add `AT (...)` or
  `BEFORE (...)` to name an earlier one. `RETAIN 7 DAYS` drops the name
  after seven days. `CREATE OR REPLACE TAG` moves a tag to the current
  version.
- `SHOW BRANCHES IN TABLE` lists the table's tags and branches with their
  `kind`, the version they name and when that version was written.
- Creating or dropping one needs `ALTER` on the table. Reading one needs
  what reading the table needs, and your role's row filters and masks apply.
- A name the table already has, or does not have, is refused, and so is
  `main`: that is the table itself.

### Check new rows on a branch before they go live

Write new rows to a branch, check them there, then publish the branch so
the table shows them. Readers of the table see nothing until you publish:

```sql
ALTER TABLE iceberg_demo.sales.orders CREATE BRANCH staging;

INSERT INTO iceberg_demo.sales.orders AT (BRANCH => 'staging') VALUES
  (10, 20, TIMESTAMP '2026-11-18 10:00:00', 42.00, 'south');

SELECT COUNT(*) AS on_staging FROM iceberg_demo.sales.orders AT (BRANCH => 'staging');
SELECT COUNT(*) AS in_table FROM iceberg_demo.sales.orders;

ALTER TABLE iceberg_demo.sales.orders PUBLISH BRANCH staging;
ALTER TABLE iceberg_demo.sales.orders DROP BRANCH staging;
```

- `PUBLISH BRANCH` works when no one changed the table since the branch was
  created. If the table changed, publishing is refused: create a new branch
  and write the rows again.
- Writing to a branch needs `INSERT` on the table, and publishing needs
  `ALTER` and `INSERT`. Only `INSERT` writes to a branch for now, without
  `OVERWRITE`; a tag can't be written to.

### Try changes in a development environment

An **environment** gives every table of a schema a branch with the same
name, so you can run and check a whole pipeline before the tables change
for everyone else:

```sql
CREATE ENVIRONMENT dev IN SCHEMA iceberg_demo.sales;
USE ENVIRONMENT dev;

INSERT INTO iceberg_demo.sales.orders VALUES
  (11, 21, TIMESTAMP '2026-11-19 11:00:00', 15.00, 'north');
SELECT COUNT(*) AS in_dev FROM iceberg_demo.sales.orders;

USE ENVIRONMENT NONE;
PROMOTE ENVIRONMENT dev IN SCHEMA iceberg_demo.sales;
DROP ENVIRONMENT dev IN SCHEMA iceberg_demo.sales;
```

- While you use an environment, your reads and `INSERT`s of its tables go to
  their branch. Other sessions keep seeing the tables as they are.
  `UPDATE`, `DELETE` and `MERGE` aren't available inside an environment yet.
- `PROMOTE ENVIRONMENT` makes every table show its branch. If someone changed
  one of the tables since the environment was created, nothing is promoted:
  create a new environment and run your changes again.
- `SHOW ENVIRONMENTS IN SCHEMA iceberg_demo.sales` lists the environments
  and how many tables each covers.
- Creating, promoting or dropping an environment needs `ALTER` on every table
  of the schema, and promoting also needs `INSERT`.

To restore earlier rows or a dropped table, see
[Protect and restore data](/docs/administration/backup-and-restore). To
read the rows that changed between versions, create a
[stream](/docs/tasks/streams) on the table.

## Keep tables fast

Many small writes leave many small files, and old versions keep files in
storage. Check a table's state:

```sql
SHOW TABLE HEALTH IN SCHEMA iceberg_demo.sales;
```

Each row shows a table's `snapshot_count`, `data_file_count`,
`small_file_ratio`, `delete_vector_ratio`, `oldest_snapshot_at`,
`last_optimize_at` and a `recommended_action`. A clustered table also shows
its `cluster_by` keys and its `clustering_depth`; `OPTIMIZE` reclusters the
files that overlap
([Cluster a table](/docs/sql/databases-and-tables#cluster-a-table)).

Then ask LakeSpace to tidy it up. Each statement queues a maintenance job
and returns its `status` and `job_id`:

```sql
ALTER TABLE iceberg_demo.sales.orders OPTIMIZE;
ALTER TABLE iceberg_demo.sales.orders EXPIRE SNAPSHOTS OLDER THAN 30 DAYS DRY RUN;
```

| Statement | What it does |
| --- | --- |
| `ALTER TABLE t OPTIMIZE` | Merges small files into larger ones. The rows do not change. |
| `ALTER TABLE t EXPIRE SNAPSHOTS OLDER THAN 30 DAYS` | Removes versions older than 30 days from the table's history. `RETAIN LAST n` keeps the newest `n` instead. The files only those versions used stay until `REMOVE ORPHAN FILES` deletes them. |
| `ALTER TABLE t REMOVE ORPHAN FILES OLDER THAN 7 DAYS` | Deletes files in the table's folder that no version uses. |
| `ALTER TABLE t REWRITE MANIFESTS` | Rewrites the table's file lists so queries plan faster. |
| `ALTER TABLE t REFRESH STATISTICS` | Counts the distinct values of each column of the current version, so joins and groupings are planned with better estimates. A later change to the table makes the counts older but does not discard them. |

- Add `DRY RUN` to see what would be removed without removing anything.
- `EXPIRE SNAPSHOTS` and `REMOVE ORPHAN FILES` delete history, so they ask
  you to confirm and need the table's ownership. LakeSpace never removes a
  version inside the table's retention (including the version a read at
  the start of the retention sees), the current version, a tagged or
  branched version, or one a stream, a dynamic table, a stream pipeline or
  a running query still reads; the result lists what it kept and why.
- Values below LakeSpace's safety limits are raised to them.

### Automatic maintenance

LakeSpace also looks after tables without being asked. About once an hour
it checks the health of every table and queues the work its
`recommended_action` names: `OPTIMIZE`, rewriting delete files and file
lists, `REFRESH STATISTICS` and `EXPIRE SNAPSHOTS`. A job already queued
for a table is not queued twice, and the table's maintenance policy still
decides what may run.

Automatic `EXPIRE SNAPSHOTS` removes only versions older than the table's
retention and its expiry settings, and keeps every version listed above:
time travel inside `RETENTION` keeps working, and streams, dynamic tables
and stream pipelines carry on from where they stopped. It is queued only
when it would remove a version, and not at all when LakeSpace cannot check
what the table's readers still need. Set a longer `RETENTION` to keep more
history.

`REMOVE ORPHAN FILES` deletes files for good, so LakeSpace never runs it on
its own: run it yourself when you want the storage back. Dynamic tables
are maintained by their own refreshes and are left out.

## Limits and errors

| Message | What it means |
| --- | --- |
| `role ... does not hold CREATE DATABASE ...` | Ask an administrator for `CREATE DATABASE`, or create a schema in a database you may use. |
| `database ... already exists` | Pick another name, or add `IF NOT EXISTS`. |
| `CREATE DATABASE is not served: this deployment has no internal catalog configured` | Your deployment is not set up to create databases. Ask your administrator. |
| `database ... cannot be dropped: it holds ...` | Drop what it lists first, or add `CASCADE`. |
| `only the role that created database ... may drop it` | Switch to the role that created it, or ask that role's members. |
| `database ... is configured by the deployment and is not dropped in SQL` | Ask your administrator. |
| `database ... is being dropped: run DROP DATABASE ... again to finish` | A drop stopped part way. Run it again. |
| `LAKESPACE_SNAPSHOT_EXPIRED` | The version you asked for is older than the table's retention, or before its first write. |

- `CREATE OR REPLACE DATABASE`, and a comment or other properties on
  `CREATE DATABASE`, are not available.
- Connecting another team's Iceberg REST catalog from **Add catalog** is not
  available on the LakeSpace engine yet. Ask your administrator to add it to
  the deployment.
- `OPTIMIZE WHERE ...` on a part of a table is not available yet; `OPTIMIZE`
  rewrites only the files that need it.
