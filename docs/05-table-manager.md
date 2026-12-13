# Module 05: Table Manager

> Create, alter, and manage LakeSpace tables — Iceberg tables in the Polaris catalog, served by the LakeSpace engine.

The table grammar is normative in
[DDL, discovery and session grammar](architecture/native-engine/grammar/ddl.md),
section 3; maintenance actions are in the
[maintenance grammar](architecture/native-engine/grammar/maintenance.md).
Users can write the statements below in the SQL Worksheet.

---

## Table kind

`CREATE TABLE` always creates a managed Iceberg v3 table. There is one table
kind: no key models, `ENGINE`, `USING`, `DISTRIBUTED BY`, buckets, replicas or
free-form `PROPERTIES (...)`. `TRANSIENT`, `TEMPORARY` and `ICEBERG` table kinds
are not accepted.

External data is reached through [external catalogs](10-external-catalogs.md),
not through external tables.

---

## Create Table

```sql
CREATE TABLE sales.public.payments (
  id      BIGINT NOT NULL,
  amount  DECIMAL(12,2),
  status  VARCHAR(20) DEFAULT 'new',
  dt      DATE,
  PRIMARY KEY (id)
)
PARTITION BY (MONTH(dt))
COMMENT = 'Payment transactions';
```

| Part | What it does |
|------|--------------|
| Column options | `NOT NULL`, `DEFAULT <constant>`, `COMMENT = '...'` |
| `PRIMARY KEY (...)` | Informational only: not enforced; not accepted with `AS <query>` |
| `PARTITION BY (...)` | Iceberg partition transforms: a column, `YEAR`/`MONTH`/`DAY`/`HOUR(col)`, `BUCKET(n, col)`, `TRUNCATE(n, col)` |
| Properties | `COMMENT` and `RETENTION` (whole days; time travel and undrop window) |

Other forms: `CREATE OR REPLACE TABLE`, `CREATE TABLE ... AS <query>` and
`CREATE TABLE t CLONE s [AT | BEFORE (...)]` (a zero-copy clone).

---

## Alter Table

| Operation | SQL |
|-----------|-----|
| Add column | `ALTER TABLE t ADD COLUMN <column definition>` (`NOT NULL` needs a `DEFAULT`) |
| Drop column | `ALTER TABLE t DROP COLUMN c` |
| Rename column | `ALTER TABLE t RENAME COLUMN c TO d` |
| Widen a column type | `ALTER TABLE t ALTER COLUMN c SET DATA TYPE ...` |
| Make a column nullable | `ALTER TABLE t ALTER COLUMN c DROP NOT NULL` |
| Masking policy | `ALTER TABLE t ALTER COLUMN c SET MASKING POLICY p`, `UNSET MASKING POLICY` |
| Row access policy | `ALTER TABLE t ADD ROW ACCESS POLICY p ON (cols)`, `DROP ROW ACCESS POLICY p` |
| Properties | `ALTER TABLE t SET COMMENT = '...'`, `SET RETENTION = ...`, `UNSET COMMENT`, `UNSET RETENTION` |
| Rename table | `ALTER TABLE t RENAME TO u` (same schema) |
| Maintenance | `ALTER TABLE t OPTIMIZE`, `EXPIRE SNAPSHOTS`, `REMOVE ORPHAN FILES`, `REWRITE MANIFESTS` ([compaction manager](26-compaction-manager.md)) |

`SET DATA TYPE` accepts only the promotions Iceberg v3 allows without a
rewrite (for example `INT` to `BIGINT`); anything else is
`LAKESPACE_TYPE_MISMATCH` with a hint to use `CREATE TABLE ... AS SELECT`.

The grammar also names forms the engine refuses today with
`LAKESPACE_FEATURE_UNSUPPORTED` (`engine/crates/lakespace-sql/src/plan/ddl.rs`):
`CLUSTER BY` and `DROP CLUSTER BY`, partition evolution
(`ALTER TABLE t PARTITION BY`), `ADD COLUMN IF NOT EXISTS`,
`DROP COLUMN IF EXISTS`, `SET NOT NULL`, and the other column changes such as
`SET DEFAULT`. `SWAP WITH` is reserved for a later phase.

---

## Drop and restore

`DROP TABLE [IF EXISTS] t [CASCADE | RESTRICT]` drops a table; `RESTRICT` is the
default, so a drop fails while a view depends on it. `UNDROP TABLE t
[RENAME TO u]` restores it within its `RETENTION` (1 day when unset). See
[backup and recovery](21-backup-recovery.md).

---

## Indexes

LakeSpace tables have no secondary indexes. See
[advanced indexes](24-advanced-indexes.md).
