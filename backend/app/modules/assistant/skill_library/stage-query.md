---
name: stage-query
title: Query files through @stage
summary: Read and load files with LakeSpace's @stage paths and FORMAT options, without storage paths or credentials.
triggers: stage, @stage, file, csv, parquet, load file, read file, copy into, s3, bucket, upload, export
source: frontend/src/features/docs/content/sql/06-query-files-in-stages.md, frontend/src/features/docs/content/data/02-stages.md
---

# Skill: stage-query

`@stage` is LakeSpace's file-access abstraction and the **required** way to read files.
Never write a storage path (S3/MinIO/Azure/GCS) or a credential in SQL; `@stage`
exists so the user never types one. LakeSpace checks the role's `READ` on the
stage and supplies storage access itself.

## Forms

```
@landing                              -- every file in the stage
@landing/orders/                      -- every file in a folder
@landing/orders/data_1.csv            -- one file
@lake.stage_demo.landing/orders/      -- the same folder, by full stage name
```

The stage name is a table-style name (`stage`, `schema.stage` or
`database.schema.stage`); the path after it uses `/`.

## Format

Give the format after the path with `(FORMAT => (...))`. Without it the
stage's own `FORMAT` applies; a stage without one refuses the query.

- CSV with a header line: `(FORMAT => (TYPE = CSV HEADER = TRUE))`
- CSV with `;` between values: `(FORMAT => (TYPE = CSV DELIMITER = ';'))`
- JSON, one record per line: `(FORMAT => (TYPE = JSON))`
- Parquet: `(FORMAT => (TYPE = PARQUET))`

CSV columns are text named `$1`, `$2`, … by position; a header line is skipped,
not used for names. Parquet and JSON files carry their own column names.

## Templates

Read CSV files:

```sql
SELECT CAST($1 AS INT) AS order_id, CAST($4 AS DECIMAL(10,2)) AS amount
FROM @lake.stage_demo.landing/orders/ (FORMAT => (TYPE = CSV HEADER = TRUE))
ORDER BY order_id;
```

Read Parquet files:

```sql
SELECT order_id, amount
FROM @lake.stage_demo.landing/prices/ (FORMAT => (TYPE = PARQUET));
```

Load into a table:

```sql
INSERT INTO lake.stage_demo.orders (order_id, amount)
SELECT CAST($1 AS INT), CAST($4 AS DECIMAL(10,2))
FROM @lake.stage_demo.landing/orders/ (FORMAT => (TYPE = CSV HEADER = TRUE));
```

Inspect source and target columns before loading. `COPY INTO` loads each file
once; load copy-into for it, for `LIST`/`REMOVE` and for unloading to a stage.

## Errors and limits

- `stage ... has no FORMAT; give one` → add `(FORMAT => (TYPE = ...))`.
- `role ... does not hold READ on stage ...` → the active role may not read the
  stage; its owner grants `READ`.
- Point a path at files of one kind; `AVRO` and `ORC` cannot be read yet.
- A view, task or dynamic table cannot read a stage; load the files into a table.
- `FILES(...)`, `FILE_FORMAT = (...)` and dotted file paths such as
  `@stage.file.csv` are not LakeSpace SQL.
