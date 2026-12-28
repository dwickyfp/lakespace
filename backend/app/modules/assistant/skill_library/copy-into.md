---
name: copy-into
title: Load data from a stage
summary: Load stage files into a table with COPY INTO, list and remove stage files, and unload query results to a stage.
triggers: copy into, load, ingest, export, unload, import data, muat data, ekspor, list stage, remove files, auto loader, autoloader, schema evolution
source: docs/architecture/native-engine/grammar/pipelines.md
---

# Skill: copy-into

`COPY INTO` loads the files of a stage into a table, each file once. Name the
stage with its `@` form (`@database.schema.stage[/path]`), never a storage path
or credential.

## Templates

Load every new file under a path:

```sql
COPY INTO sales.public.orders FROM @sales.public.landing/orders;
```

Choose files, the format and what an error does:

```sql
COPY INTO sales.public.orders FROM @sales.public.landing
  PATTERN = '.*[.]csv'
  FORMAT = (TYPE = CSV HEADER = TRUE NULL_IF = ('NA'))
  ON_ERROR = SKIP_FILE;
```

JSON files map fields to columns by name:

```sql
COPY INTO sales.public.events FROM @sales.public.landing/events
  FORMAT = (TYPE = JSON) MATCH_BY_NAME = TRUE;
```

Auto Loader: create the table from the files when it does not exist, add new
file columns, and keep values that do not fit in `_rescued_data` (needs
`CREATE` on the schema for a new table and `ALTER` on the table to add
columns):

```sql
COPY INTO sales.public.events_bronze FROM @sales.public.landing/events
  FORMAT = (TYPE = JSON)
  SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS
  INFER_COLUMN_TYPES = TRUE
  INCLUDE_METADATA = TRUE;
```

Load with a projection or a filter instead:

```sql
INSERT INTO sales.public.orders (order_id, amount)
SELECT $1, $2 FROM @sales.public.landing/orders.csv (FORMAT => (TYPE = CSV HEADER = TRUE));
```

Unload a table or a query to a stage (needs `WRITE` on the stage; the person
runs it in the SQL worksheet, which asks to confirm, because Astro's query
tools cannot unload):

```sql
COPY INTO @sales.public.exports/daily FROM (SELECT * FROM sales.public.orders)
  FORMAT = (TYPE = PARQUET);
```

List or remove stage files:

```sql
LIST @sales.public.landing/2026 LIKE '%.csv';
REMOVE @sales.public.landing/2026 LIKE '%.csv';
```

## Options

- `PATTERN` is a regular expression that must match the whole file path.
- `FORMAT` takes `TYPE = CSV | JSON | PARQUET` with CSV options such as
  `HEADER`, `DELIMITER` and `NULL_IF`. A stage without a format needs one here.
- `ON_ERROR = ABORT` (default) fails at the first error; `SKIP_FILE` skips a
  file with an error; `CONTINUE` skips bad rows and reports them.
- `FORCE = TRUE` loads files again that were already loaded.
- `MAX_FILES_PER_RUN = n` loads the `n` oldest new files; the rest wait.
- `SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS | RESCUE | FAIL_ON_NEW_COLUMNS | NONE`
  turns on Auto Loader, with `SCHEMA_HINTS = 'col TYPE, ...'`,
  `INFER_COLUMN_TYPES`, `RESCUED_DATA_COLUMN` and `INCLUDE_METADATA`. CSV needs
  `HEADER = TRUE`. In a pipe it creates the table at `CREATE PIPE`.
  `ADD_NEW_COLUMNS_WITH_TYPE_WIDENING` also widens columns (INT to BIGINT).
  Hive folders (`region=ID/`) become columns; `PARTITION_COLUMNS = ('k')`
  adds a new folder key later.
- `CLEAN_SOURCE = DELETE | MOVE` (default `OFF`) removes or moves files the
  table loaded once `CLEAN_SOURCE_RETENTION` (default 30 days) has passed;
  `MOVE` needs `CLEAN_SOURCE_MOVE_TO = 'folder'` outside the folder loaded and
  `WRITE` on the stage. It deletes data: confirm with the person first.

## Notes

- Loading needs `INSERT` on the table and `READ` on the stage.
- One `COPY INTO` commits once: the whole load or nothing. The result lists the
  files loaded and skipped.
- For explicitly requested loads use query_mutate with approval. Drafts do not execute.
- Before loading, inspect a file with `SELECT * FROM @stage/file LIMIT n` through
  the read-only tool, and compare its columns with the table.
- Success comes from the result's explicit status, not its shape.
