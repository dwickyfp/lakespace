---
title: Load new files with Auto Loader
description: Load files into a table that LakeSpace creates from the files, and keep loading as new files and new columns arrive, without losing values that do not fit.
---

## What it is

**Auto Loader** loads the files in a [stage](/docs/data/stages) folder into a
table and keeps up with what arrives later:

- **The table comes from the files.** If the table does not exist yet,
  LakeSpace creates it with the columns it finds in the files.
- **New columns are handled.** When a later file has a column the table does
  not have, LakeSpace adds it, keeps its values aside, ignores it, or stops,
  as you choose.
- **Nothing is lost.** A value that does not fit its column, such as text in
  a number column, is kept in a column called `_rescued_data` instead of
  failing the row.
- **Each file loads once.** LakeSpace remembers the files the table loaded,
  as for every [`COPY INTO`](/docs/sql/load-data-from-files).

You turn it on by adding `SCHEMA_EVOLUTION_MODE` to a `COPY INTO`. Put that
`COPY INTO` in a [pipe](/docs/sql/pipes) to load new files on a schedule.

## Before you start

- Run the examples on [Stages](/docs/data/stages) first. They create the
  stage `landing` in `lake.stage_demo`.
- Your **active role** needs `READ` on the stage and, to create the table,
  `CREATE` on the schema. Your role then owns the new table. To add columns
  to a table that exists, it needs `INSERT` and `ALTER` on the table, or its
  ownership.

## Load files into a new table

Write two events as a JSON file into the folder `events` of the stage:

```sql
USE SCHEMA lake.stage_demo;

COPY INTO @landing/events/ FROM (
  SELECT 1 AS event_id, 'click' AS kind, 'home' AS page
  UNION ALL
  SELECT 2, 'view', 'cart'
) FORMAT = (TYPE = JSON);
```

Load the folder into `events_bronze`, which does not exist yet:

```sql
COPY INTO events_bronze
  FROM @landing/events/
  FORMAT = (TYPE = JSON)
  SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS
  INFER_COLUMN_TYPES = TRUE
  INCLUDE_METADATA = TRUE;

SELECT event_id, kind, page, _file_path
FROM events_bronze
ORDER BY event_id;
```

LakeSpace creates `events_bronze` with the columns `event_id` (`BIGINT`),
`kind` and `page`, plus `_rescued_data`, `_file_path` and `_file_modified`,
and loads both rows. The statement's message says how many columns the new
table has.

## When files bring a new column

Write a file that has a column the table does not have yet, and run the same
load again:

```sql
COPY INTO @landing/events/ FROM (
  SELECT 3 AS event_id, 'click' AS kind, 'home' AS page, 'ID' AS country
) FORMAT = (TYPE = JSON);

COPY INTO events_bronze
  FROM @landing/events/
  FORMAT = (TYPE = JSON)
  SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS
  INFER_COLUMN_TYPES = TRUE
  INCLUDE_METADATA = TRUE;

DESCRIBE TABLE events_bronze;
```

The first file is skipped as already loaded. The table gains the column
`country` and the new file loads in the same statement; the rows loaded
before have `NULL` there. The message names the columns added.

`SCHEMA_EVOLUTION_MODE` says what happens to a column the table does not
have:

| Mode | What happens |
| --- | --- |
| `ADD_NEW_COLUMNS` | The column is added to the table, and the file loads. |
| `RESCUE` | The table stays as it is; the column's values go into `_rescued_data`. |
| `FAIL_ON_NEW_COLUMNS` | The file does not load until you add the column to the table. |
| `NONE` | The column is left out. |

A column never changes its type and is never removed.

## Values that do not fit

A value that does not convert to its column's type goes into `_rescued_data`
with the path of its file, and the rest of the row loads:

```sql
COPY INTO @landing/events/ FROM (
  SELECT 'four' AS event_id, 'view' AS kind, 'cart' AS page, 'SG' AS country
) FORMAT = (TYPE = JSON);

COPY INTO events_bronze
  FROM @landing/events/
  FORMAT = (TYPE = JSON)
  SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS
  INFER_COLUMN_TYPES = TRUE
  INCLUDE_METADATA = TRUE;

SELECT kind, country, _rescued_data
FROM events_bronze
WHERE _rescued_data IS NOT NULL;
```

`_rescued_data` holds the values as a JSON object, for example
`{"_file_path":"events/data_..._0.json","event_id":"four"}`. A row with
nothing to rescue has `NULL` there.

## Choose the columns' types

| Option | What it does |
| --- | --- |
| `INFER_COLUMN_TYPES = TRUE` | Give CSV and JSON columns the types their values have, such as `BIGINT` or `DOUBLE`. Without it they are `VARCHAR`. Parquet columns always keep their types. |
| `SCHEMA_HINTS = 'name TYPE, ...'` | Give these columns these types, for example `SCHEMA_HINTS = 'amount DECIMAL(10,2), ordered_at TIMESTAMP'`. A hinted column no file has yet is created too. |
| `RESCUED_DATA_COLUMN = <name>` | Keep the values that do not fit in this column instead of `_rescued_data`. With `FAIL_ON_NEW_COLUMNS` or `NONE` the table only gets a rescued data column when you name one. |
| `INCLUDE_METADATA = TRUE` | Fill `_file_path` with each row's file and `_file_modified` with the time the file was last changed. |
| `MAX_FILES_PER_RUN = <n>` | Load at most `n` new files, the oldest first. The others wait for the next load. From 1 to 1000. |

CSV files need a header line, because Auto Loader matches columns by name:

```sql
COPY INTO orders_bronze
  FROM @landing/orders/
  FORMAT = (TYPE = CSV HEADER = TRUE)
  SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS
  SCHEMA_HINTS = 'order_id INT, amount DECIMAL(10,2), order_date DATE';

SELECT * FROM orders_bronze ORDER BY order_id;
```

## Load new files on a schedule

Put the load in a pipe. If the table does not exist, the pipe creates it from
the files when you create the pipe. `SCHEDULE` sets how often the pipe looks
for new files; without it, every minute:

```sql
CREATE PIPE events_pipe
  SCHEDULE = EVERY 30 SECONDS
AS COPY INTO events_bronze
  FROM @landing/events/
  FORMAT = (TYPE = JSON)
  SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS
  INFER_COLUMN_TYPES = TRUE
  INCLUDE_METADATA = TRUE
  MAX_FILES_PER_RUN = 100;

ALTER PIPE events_pipe REFRESH;
```

`ALTER PIPE ... REFRESH` loads what is there now, once. A pipe loads at most
1000 new files a run unless you set `MAX_FILES_PER_RUN`, so a large backlog
loads over a few runs. Change the schedule, or remove the pipe:

```sql
ALTER PIPE events_pipe SET SCHEDULE = EVERY 5 MINUTES;
DROP PIPE events_pipe;
```

[Pipes](/docs/sql/pipes) shows how to start, pause and monitor a pipe.

## Bronze, silver and gold

A common layout keeps three kinds of tables:

1. **Bronze:** the raw rows, exactly as the files had them. Auto Loader
   fills it.
2. **Silver:** the rows cleaned, with duplicates removed.
3. **Gold:** totals and other figures ready for dashboards.

Fill silver and gold from bronze with
[stream pipelines](/docs/sql/stream-pipelines), which follow each new load of
the bronze table and update only the rows and groups it changed:

```sql no-run
CREATE STREAM PIPELINE INTO events_silver PRIMARY KEY (event_id) AS
SELECT event_id, LOWER(kind) AS kind, page, country
FROM events_bronze
WHERE event_id IS NOT NULL;

CREATE STREAM PIPELINE INTO events_gold AS
SELECT kind, COUNT(*) AS events
FROM events_bronze
GROUP BY kind;
```

## Limits and errors

| Message | What it means |
| --- | --- |
| `SCHEMA_HINTS needs SCHEMA_EVOLUTION_MODE` | The Auto Loader options work only with `SCHEMA_EVOLUTION_MODE`. The same goes for `INFER_COLUMN_TYPES`, `RESCUED_DATA_COLUMN` and `INCLUDE_METADATA`. |
| `no file to infer the table's columns from` | The folder has no files yet. Add a file, give `SCHEMA_HINTS`, or create the table first. |
| `... reads CSV columns by name; the FORMAT needs HEADER = TRUE` | Add `HEADER = TRUE` to the `FORMAT`. |
| `file ... has columns table ... does not have` | `FAIL_ON_NEW_COLUMNS` stopped a file. Add the columns with `ALTER TABLE ... ADD COLUMN`; the next load loads the file. |

- The table is created from up to 100 files, the oldest first.
- A new CSV column is added as `VARCHAR` unless `SCHEMA_HINTS` gives its type.
- Auto Loader matches columns by name, so `COPY INTO` with a column list and
  `MATCH_BY_NAME = FALSE` are not available with it.
- A pipe looks for new files on its schedule; the stage does not send an
  event when a file arrives. Files are not removed or moved after they load.
