---
title: Create schemas and tables
description: Create a schema and tables with column types and partitions, copy a table from a query, look at what exists, and change or remove tables.
---

## What it is

LakeSpace keeps data in **tables**. A table stores rows in named columns, and
every column has a **type**: a number, text, a date and so on.

Tables are grouped in **schemas**, and schemas in **databases**. A table's
full name has three parts, `database.schema.table`, for example
`lake.sql_demo.orders`. Once you choose a schema with `USE SCHEMA`, a short
name such as `orders` is enough.

## Before you start

- The examples use the schema `sql_demo` in the database `lake`. Creating a
  schema needs `CREATE` on the database; creating a table needs `CREATE` on
  the schema. If you are refused, ask an administrator for them, or for a
  schema you may use.
- To make a database of your own, see
  [Create a database](/docs/data/iceberg-catalogs#create-a-database).
- Run the examples in a SQL file in **Workspaces**, in page order. See
  [Use the SQL worksheet](/docs/sql/sql-workspace). The next SQL guides use
  the same tables.

## Create a schema

```sql
CREATE SCHEMA lake.sql_demo COMMENT = 'Examples for the SQL guides';
USE SCHEMA lake.sql_demo;
```

`USE SCHEMA` makes the schema current for the SQL file, so the statements
after it can use short table names.

## Create a table

Give each column a name and a type. `NOT NULL` refuses rows without a value
in that column, and `COMMENT` describes a column or the table:

```sql
CREATE TABLE customers (
  customer_id INT NOT NULL,
  name VARCHAR(100),
  city VARCHAR(50),
  signup_date DATE
) COMMENT = 'People who bought from us';

CREATE TABLE orders (
  order_id BIGINT NOT NULL,
  customer_id INT NOT NULL,
  order_date DATE NOT NULL,
  amount DECIMAL(10,2) COMMENT = 'Order total',
  status VARCHAR(20)
);

INSERT INTO customers VALUES
  (1, 'Ana', 'Jakarta', DATE '2026-01-15'),
  (2, 'Budi', 'Bandung', DATE '2026-02-03'),
  (3, 'Citra', 'Jakarta', DATE '2026-03-20'),
  (4, 'Dewi', 'Surabaya', DATE '2026-04-11');

INSERT INTO orders VALUES
  (101, 1, DATE '2026-05-01', 120.00, 'new'),
  (102, 1, DATE '2026-05-03', 80.50, 'new'),
  (103, 2, DATE '2026-05-03', 42.00, 'new'),
  (104, 3, DATE '2026-05-04', 310.25, 'new'),
  (105, 4, DATE '2026-05-06', 15.00, 'new');
```

Every table is an Iceberg table. There is no key type or distribution to
choose: write the columns and, for a large table, its partitions.

A `PRIMARY KEY` names the columns that identify a row, for people and tools
that read the table. LakeSpace does not enforce it: it makes the key columns
`NOT NULL`, but it does not refuse a second row with the same key. Write it
as the last element, for example `PRIMARY KEY (order_id)`.

### Check constraints

A `CHECK` constraint is a condition every row of the table meets. LakeSpace
checks it on every write: `INSERT`, `UPDATE`, `MERGE`, `COPY INTO`, pipes and
stream pipelines. A statement that would store a row where the condition is
false fails with `LAKESPACE_CONSTRAINT_VIOLATION` and changes nothing. A
condition that is `NULL`, because a column it reads is `NULL`, passes.

```sql
CREATE TABLE payments (
  payment_id INT NOT NULL,
  amount DECIMAL(12,2),
  currency VARCHAR(3),
  CONSTRAINT positive_amount CHECK (amount > 0),
  CONSTRAINT known_currency CHECK (currency IN ('IDR', 'USD', 'SGD'))
);

INSERT INTO payments VALUES (1, 150000.00, 'IDR');
```

Add a constraint to a table that already has rows, or remove one, with
`ALTER TABLE`. LakeSpace first checks the rows already in the table, and
refuses the constraint when one of them breaks it:

```sql
ALTER TABLE payments ADD CONSTRAINT short_code CHECK (LENGTH(currency) = 3);
ALTER TABLE payments DROP CONSTRAINT short_code;
```

- A condition reads the table's own columns, and uses literals, comparisons,
  arithmetic, `AND`, `OR`, `NOT`, `IS [NOT] NULL`, `[NOT] IN (...)`,
  `[NOT] BETWEEN`, `[NOT] LIKE` and the functions `LENGTH`, `LOWER`, `UPPER`,
  `ABS` and `COALESCE`. A subquery, another table, or a value that
  changes from run to run, such as `RANDOM()`, is refused.
- A constraint without a name is called `check_1`, `check_2` and so on, in
  the order written.
- A column a constraint reads cannot be renamed or dropped. Drop the
  constraint first.
- Changing constraints needs ownership of the table.

### Default values

`DEFAULT` gives a column the value to write when an `INSERT` leaves the
column out or writes `DEFAULT` for it. The default must be a constant: a
value, or an expression of values such as `2 + 3` or `'nor' || 'th'`.

```sql
CREATE TABLE support_tickets (
  ticket_id INT NOT NULL,
  status VARCHAR(20) NOT NULL DEFAULT 'open',
  priority INT DEFAULT 3
);

INSERT INTO support_tickets (ticket_id) VALUES (1);
INSERT INTO support_tickets VALUES (2, 'closed', DEFAULT);
UPDATE support_tickets SET status = DEFAULT WHERE ticket_id = 2;

SELECT * FROM support_tickets ORDER BY ticket_id;
```

```text
ticket_id  status  priority
1          open    3
2          open    3
```

- `UPDATE ... SET column = DEFAULT` writes the default too.
- A default that changes from row to row, such as `random()` or
  `CURRENT_TIMESTAMP`, is refused. So is `DEFAULT` in `CREATE TABLE ... AS`.
- To give an existing table a new column with a default, see
  [Change a table](#change-a-table).

## Column types

| Type | Holds |
| --- | --- |
| `SMALLINT`, `INT`, `BIGINT` | Whole numbers. |
| `DECIMAL(p,s)` | Exact numbers with `p` digits, `s` of them after the point, such as money. |
| `REAL`, `DOUBLE` | Approximate numbers. |
| `VARCHAR(n)`, `VARCHAR` | Text, at most `n` characters when you give `n`. |
| `BOOLEAN` | `TRUE` or `FALSE`. |
| `DATE` | A day, written `DATE '2026-05-01'`. |
| `TIMESTAMP` | A date and time without a time zone, written `TIMESTAMP '2026-05-01 09:00:00'`. |
| `TIMESTAMPTZ` | A moment in time, with a time zone. |
| `VARIANT` | JSON-like values: objects, arrays, text and numbers. |
| `ARRAY(T)`, `MAP(K, V)`, `STRUCT(...)` | Lists, maps and records of other types. |
| `BINARY` | Bytes. |
| `GEOGRAPHY` | A point, line or shape on the earth, in longitude and latitude. See [Places and distances](/docs/sql/querying-data#places-and-distances). |
| `VECTOR(FLOAT, n)`, `VECTOR(INT, n)` | Exactly `n` numbers, such as an embedding. See [Find similar rows with vectors](/docs/sql/querying-data#find-similar-rows-with-vectors). |

Each type has one name. Other spellings are refused with the name to use:
`INTEGER` is `INT`, `TEXT` and `STRING` are `VARCHAR`, `DATETIME` is
`TIMESTAMP`, and `JSON` is `VARIANT`.

## Partitions

A **partition** splits a large table by a column's value, so a query that
filters on that column reads only the matching parts. Name the column, or a
day, month, year or hour of a date or time column:

```sql
CREATE TABLE events (
  event_time TIMESTAMP NOT NULL,
  event_type VARCHAR(30),
  payload VARIANT
) PARTITION BY (DAY(event_time));

INSERT INTO events VALUES
  (TIMESTAMP '2026-05-01 09:00:00', 'login', PARSE_JSON('{"user": "ana"}')),
  (TIMESTAMP '2026-05-01 09:15:00', 'purchase', PARSE_JSON('{"user": "budi", "amount": 120}'));
```

Each row is stored in the partition for its day. LakeSpace makes partitions
as rows arrive; you never create them yourself. The JSON example in
[Query data with SELECT](/docs/sql/querying-data#read-json-values) reads these
rows.

Partition by more than one column, and keep a dropped table restorable for
seven days instead of one:

```sql
CREATE TABLE monthly_targets (
  month_start DATE NOT NULL,
  city VARCHAR(50) NOT NULL,
  target DECIMAL(12,2)
) PARTITION BY (MONTH(month_start), city) RETENTION = 7 DAYS;
```

### Change how a table is partitioned

Partition a table differently as it grows, without rewriting its rows:

```sql
ALTER TABLE events PARTITION BY (DAY(event_time), event_type);
```

The list replaces the table's partitions. Rows written from now on use it.
Rows already stored keep the partitions they were written with, and queries
still skip the parts they do not need under both. Giving the partitions the
table already has changes nothing. Changing them needs ownership of the
table.

Partitions take the transforms `CREATE TABLE` takes: a column, `YEAR`,
`MONTH`, `DAY`, `HOUR`, `BUCKET(n, column)` and `TRUNCATE(n, column)`.

## Cluster a table

**Clustering** keeps rows with close values of one to four columns, the
clustering keys, in the same files. A query that filters on a key then skips
the files that cannot hold matching rows, even when the table is not
partitioned by it. Name the keys with `CLUSTER BY`:

```sql
CREATE TABLE page_views (
  viewed_at TIMESTAMP NOT NULL,
  country VARCHAR(2),
  page VARCHAR(200)
) CLUSTER BY (country, viewed_at);

INSERT INTO page_views VALUES
  (TIMESTAMP '2026-05-01 09:05:00', 'SG', '/docs'),
  (TIMESTAMP '2026-05-01 09:00:00', 'ID', '/pricing');
```

`INSERT` and `COPY INTO` write their rows sorted by the keys (a
`COPY INTO` with `ON_ERROR = CONTINUE` keeps each file's order). Over time, new files cover the same values as older ones:
`ALTER TABLE page_views OPTIMIZE` rewrites only the files that overlap, so
running it again is cheap (see
[Keep tables fast](/docs/data/iceberg-catalogs#keep-tables-fast)).
`SHOW TABLE HEALTH` shows the keys and the table's `clustering_depth`: 1
means no two files share values of the keys; higher means more files to read
for one value.

Change the keys, or stop clustering, at any time. Rows already written keep
their order until the next `OPTIMIZE`:

```sql
ALTER TABLE page_views CLUSTER BY (country);
ALTER TABLE page_views DROP CLUSTER BY;
```

Clustering keys are columns of number, text, date, time or timestamp types,
each named once. Renaming a key column keeps it a key; dropping it removes
it from the keys. `CREATE TABLE ... AS` does not take `CLUSTER BY`: add the
keys with `ALTER TABLE` after it.

## Create a table from a query

`CREATE TABLE ... AS` makes the table and fills it with the query's rows in
one step. Other sessions see the whole table or none of it:

```sql
CREATE TABLE big_orders AS
SELECT order_id, customer_id, amount FROM orders WHERE amount > 100;
```

Without a column list the table takes the query's column names and types.
With a list, the query's columns are matched to it by position:

```sql
CREATE TABLE order_totals (order_id BIGINT NOT NULL, amount DECIMAL(12,2))
AS SELECT order_id, amount FROM orders;
```

- The query reads only the rows and values your role can see, and your role
  owns the new table.
- `CREATE TABLE IF NOT EXISTS ... AS` does nothing when the table exists.
- `CREATE OR REPLACE TABLE ... AS` and a query that reads a stream are not
  available yet. Drop the table first, or create it and then insert the
  rows.

## Look at what exists

```sql
SHOW SCHEMAS IN DATABASE lake;
SHOW TABLES;
SHOW TABLES IN lake.sql_demo;
SHOW TABLES LIKE 'order%';
SHOW COLUMNS IN TABLE orders;
```

`SHOW` returns the same rows as the matching `information_schema` view,
which you can filter like any table:

```sql
SELECT name, owner_role, created_at, comment
FROM lake.information_schema.tables
WHERE schema_name = 'sql_demo'
ORDER BY name;
```

You can also browse all of this without SQL in
[Database Explorer](/docs/data/database-explorer).

## Change a table

```sql
ALTER TABLE customers ADD COLUMN email VARCHAR(200) COMMENT = 'Contact email';
ALTER TABLE customers RENAME COLUMN email TO contact_email;
ALTER TABLE customers SET COMMENT = 'People who bought from us, with contacts';
```

Existing rows have no value in a new column, unless you give the column a
`DEFAULT`: then existing rows read the default, and new rows get it when an
`INSERT` leaves the column out. A new `NOT NULL` column needs a `DEFAULT`, so
the rows already in the table have a value:

```sql
ALTER TABLE customers ADD COLUMN tier VARCHAR(10) DEFAULT 'standard';
ALTER TABLE customers ADD COLUMN active BOOLEAN NOT NULL DEFAULT TRUE;
SELECT customer_id, tier, active FROM customers WHERE customer_id = 1;
ALTER TABLE customers DROP COLUMN tier;
ALTER TABLE customers DROP COLUMN active;
```

Removing a column asks you to confirm first:

```sql
ALTER TABLE customers DROP COLUMN contact_email;
```

Rename a table with `ALTER TABLE ... RENAME TO`. It stays in its schema and
keeps its rows, history, owner and grants:

```sql
CREATE TABLE draft_notes (note VARCHAR);
ALTER TABLE draft_notes RENAME TO notes;
DROP TABLE notes;
```

Renaming needs ownership of the table. It is refused while a view or dynamic
table reads the table, or while a row access or masking policy is attached
to it.

A column can be widened in place, for example from `INT` to `BIGINT` or
from `VARCHAR(20)` to `VARCHAR(50)`, with
`ALTER TABLE ... ALTER COLUMN ... SET DATA TYPE`. Other type changes need a
new table made with `CREATE TABLE ... AS`.

Adding, renaming or widening a column doesn't rewrite the table's files.
Queries usually read the files written before the change as quickly as the
ones written after it.

## Remove and restore tables

`DROP TABLE` asks you to confirm. A dropped table can be restored with
`UNDROP TABLE` while it is within its retention (one day unless the table
sets `RETENTION`):

```sql
DROP TABLE big_orders;
UNDROP TABLE big_orders;
```

A schema dropped with `DROP SCHEMA ... CASCADE` comes back with its tables
and views with `UNDROP SCHEMA`, and a database you created with
`UNDROP DATABASE`. To copy a table or schema in seconds without copying its
data, use `CREATE TABLE ... CLONE` or `CREATE SCHEMA ... CLONE`. See
[Protect and restore data](/docs/administration/backup-and-restore).

With `IF EXISTS`, dropping something that is not there does nothing and
reports that nothing was dropped, if your role may use the schema. This holds
for every kind of object: `DROP TABLE`, `VIEW`, `STREAM`, `TASK`, `PIPE`,
`DYNAMIC TABLE`, `STAGE`, `FUNCTION` and `SCHEMA`. To drop something that does
exist, your role still needs `DROP` on it or must own it:

```sql
DROP TABLE IF EXISTS old_orders;
```

To remove every row and keep the table, use `DELETE FROM orders` or
`INSERT OVERWRITE INTO`; see
[Add, change, and delete rows](/docs/sql/changing-data). Only run the next
statement when you have finished the SQL guides; it removes the schema and
every table in it:

```sql no-run
DROP SCHEMA lake.sql_demo CASCADE;
```

To remove a whole database you created, with every schema in it, use
`DROP DATABASE`; see
[Drop a database](/docs/data/iceberg-catalogs#drop-a-database).

## Limits and errors

| Message | What it means |
| --- | --- |
| `duplicate is not a LakeSpace table clause` | `DUPLICATE KEY`, `UNIQUE KEY`, `AGGREGATE KEY`, `DISTRIBUTED BY`, `BUCKETS` and `PROPERTIES (...)` are not LakeSpace SQL. Write the columns and `PARTITION BY (...)`. |
| `adding a NOT NULL column without a DEFAULT` | Give the new column a `DEFAULT` for the rows already in the table, or add it without `NOT NULL`. |
| `row breaks CHECK constraint ...` | A row the statement would store breaks the named constraint. Nothing was written. |
| `existing rows break constraint ...` | Rows already in the table break the constraint `ADD CONSTRAINT` names. Fix or delete them, then add it. |
| `constraint ... reads column ...` | Drop the constraint before you rename or drop that column. |
| `PRIMARY KEY with AS SELECT` | Create the table with its columns and `PRIMARY KEY`, then fill it with `INSERT INTO ... SELECT`. |
| `DEFAULT ... is not a constant` | Use a value, or an expression of values, as the default. |
| `datetime is not a LakeSpace type` | Use `TIMESTAMP`. The message names each type spelling LakeSpace does not use. |
| `CREATE TABLE ... LIKE is not a LakeSpace form` | Write the columns, or use `CREATE TABLE ... AS` with a query. |
| `table ... already exists` | Pick another name, add `IF NOT EXISTS`, or use `CREATE OR REPLACE TABLE`. |
| `role ... does not hold CREATE on schema ...` | Your active role may not create tables in that schema. |
