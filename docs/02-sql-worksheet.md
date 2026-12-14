# Module 02: SQL Worksheet

> SQL editor with execution, results visualization, and @stage integration.

---

## Features

### Editor

| Feature | Description |
|---------|-------------|
| Monaco Editor | Full SQL editor with syntax highlighting |
| Multi-tab | Multiple worksheet tabs, preserved across sessions |
| Context switch | Database + Schema selector dropdown (sets USE context) |
| Auto-complete | Tables, columns, functions, @stage files |
| Format query | SQL formatting (sql-formatter) |
| Keyboard shortcuts | Cmd+Enter (run), Cmd+Shift+F (format), etc. |
| Find & Replace | Standard editor find/replace |
| Word wrap | Toggle word wrap |

### Execution

| Feature | Description |
|---------|-------------|
| Run selection | Execute selected text only |
| Run statement | Execute statement under cursor (detect `;` boundaries) |
| Run all | Execute entire worksheet sequentially |
| Execution time | Show elapsed time per query |
| Multi-statement | Execute multiple statements separated by `;` sequentially |

### Results

| Feature | Description |
|---------|-------------|
| Table view | Paginated result table |
| Column sort | Click column header to sort |
| Copy selection | Copy cells/rows/columns to clipboard |
| Export CSV | Download results as CSV |
| Export JSON | Download results as JSON |
| Row count | Show total rows returned |
| Truncation | Indicate when results are truncated (LIMIT) |
| Binary values | `VARBINARY`/`BINARY` cells show as text when they are UTF-8, otherwise as `0x` hex (`0xCAFE`), like the MySQL client |

### @stage Integration

| Feature | Description |
|---------|-------------|
| Stage autocomplete | Type `@` → suggest stages, then files |
| @stage read | The gateway reads `@stage/path` directly, after checking `READ` on the stage |
| Error on missing stage | Clear error if stage not found |

### Query History

| Feature | Description |
|---------|-------------|
| History list | All executed queries with timestamp |
| Re-run | Click to re-run historical query |
| Filter by status | Success / Failed |
| Filter by database | Filter by database context |
| Pin queries | Pin frequently used queries |

---

## @stage Syntax Reference

The full syntax is in [02 — Stage Queries](sql_docs/02-stage-queries.md).
A stage name is an object name; the file path follows the first `/`.
Without a stage `FORMAT`, the read names one.

```sql
-- A file in the stage
SELECT $1, $2 FROM @landing/orders.csv (FORMAT => (TYPE = CSV HEADER = TRUE));

-- Every file below a folder
SELECT * FROM @landing/2026/;

-- A stage in another schema, or fully qualified
SELECT * FROM @silver.landing/orders.parquet;
SELECT * FROM @datalake.bronze.landing/orders.json;

-- CTAS and INSERT from a stage
CREATE TABLE new_orders AS SELECT * FROM @landing/import/orders.parquet;
INSERT INTO orders SELECT * FROM @landing/daily/orders.parquet;

-- Load and unload
COPY INTO sales.public.orders FROM @landing/2026/ FORMAT = (TYPE = CSV HEADER = TRUE);
COPY INTO @exports/orders/ FROM (SELECT * FROM sales.public.orders) FORMAT = (TYPE = PARQUET);
```

---

## How a Stage Read Runs

There is no SQL rewrite. The worksheet sends the statement to the LakeSpace
gateway on the caller's session, and the gateway reads the stage itself:

```
User writes:
  SELECT $1, $2 FROM @landing/orders.csv (FORMAT => (TYPE = CSV HEADER = TRUE)) LIMIT 10;

Gateway:
  checks READ on the stage when the statement is planned
  → issues a short-lived storage key for that stage's folder only
  → reads the files and returns rows to the UI
```

No storage location or credential appears in the SQL, the results, or the
query history. The full stage grammar (`LIST`, `GET`, `PUT`, `REMOVE`,
`COPY INTO`, external stages) is in
[the stage grammar](architecture/native-engine/grammar/pipelines.md).

---

## Supported Statements

LakeSpace SQL Worksheet runs LakeSpace SQL on the gateway
([grammar](architecture/native-engine/grammar/README.md)):

- **DDL:** CREATE/ALTER/DROP (DATABASE, SCHEMA, TABLE, VIEW, DYNAMIC TABLE, FUNCTION, STAGE, PIPE, STREAM, TASK, CONNECTION, MODEL, etc.)
- **DML:** SELECT, INSERT (and `INSERT OVERWRITE`), UPDATE, DELETE and `MERGE INTO`
  (see [MERGE INTO](#merge-into))
- **Load and unload:** `COPY INTO` a table from a stage, `COPY INTO @stage FROM (query)`, `INSERT ... SELECT FROM @stage`
- **Session and discovery:** SHOW, DESCRIBE, EXPLAIN, USE, `ALTER SESSION SET`, `CANCEL QUERY`
- **Stage files:** `@stage` reads, `LIST`, `GET`, `PUT`, `REMOVE`

## MERGE INTO

`MERGE` is native LakeSpace SQL, planned and run by the gateway on Iceberg
tables ([grammar](architecture/native-engine/grammar/dml.md)):

```sql
MERGE INTO sales.orders AS t
USING staging.orders_in AS s                -- a table (optionally AT a snapshot) or (subquery) AS s
ON t.order_id = s.order_id
WHEN MATCHED AND s.is_paid THEN UPDATE SET status = 'paid', amount = s.amount
WHEN MATCHED AND s.cancelled THEN DELETE
WHEN NOT MATCHED THEN INSERT (order_id, region, amount) VALUES (s.order_id, s.region, s.amount)
```

- **Clauses.** `WHEN` branches are tried in order; the first whose condition
  holds applies. `UPDATE SET`, `UPDATE ALL BY NAME`, `DELETE`, `INSERT (...)
  VALUES (...)` and `INSERT ALL BY NAME` are supported; `DEFAULT` gives a
  column its default.
- **One match per row.** A target row that matches more than one source row
  fails the statement with `LAKESPACE_DML_NONDETERMINISTIC`, as for `UPDATE`.
- **Transactions.** Inside `BEGIN`, `MERGE` sees the transaction's own rows
  and `COMMIT` publishes it with the rest of the transaction as one snapshot.
- **Confirmation.** A MERGE that can update or delete rows asks for
  confirmation like `UPDATE`; the gateway's statement analysis decides which
  statements are destructive.
