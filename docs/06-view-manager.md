# Module 06: View Manager

> Manage views and dynamic tables.

The grammar for both is normative in
[DDL, discovery and session grammar](architecture/native-engine/grammar/ddl.md)
(section 4, views) and the
[pipeline grammar](architecture/native-engine/grammar/pipelines.md)
(section 6, dynamic tables).

---

## Views

### Operations

| Action | SQL |
|--------|-----|
| Create | `CREATE [OR REPLACE] VIEW [IF NOT EXISTS] <name> [(<columns>)] AS <query>` |
| List | `SHOW VIEWS` |
| Describe | `DESCRIBE VIEW <name>` |
| Drop | `DROP VIEW [IF EXISTS] <name> [CASCADE \| RESTRICT]` |

### Behavior

- A view has invoker rights: the reader needs a grant on the view and on every
  object it reads, and the row filters and masks of those objects apply to the
  reader's role. A view never widens access.
- Column types are fixed at `CREATE`. A source change that breaks the view
  marks it invalid; reading it fails with `LAKESPACE_TYPE_MISMATCH`.
- Sources are bound by object ID, so renaming a source keeps the view.
- `CREATE OR REPLACE VIEW` keeps the view's object ID, grants and owner.
- `SECURE` views are phase 2 and refused today.

---

## Dynamic tables

LakeSpace has no materialized views. `CREATE MATERIALIZED VIEW` is refused
with a hint to use a dynamic table, which keeps a query's result as a table
refreshed on a target lag.

### Operations

| Action | SQL |
|--------|-----|
| Create | `CREATE [OR REPLACE] DYNAMIC TABLE <name> TARGET_LAG = <duration> \| DOWNSTREAM [REFRESH_MODE = AUTO \| FULL \| INCREMENTAL] [INITIALIZE = ON_CREATE \| ON_SCHEDULE] AS <query>` |
| List | `SHOW DYNAMIC TABLES` |
| Describe | `DESCRIBE DYNAMIC TABLE <name>` |
| Refresh now | `ALTER DYNAMIC TABLE <name> REFRESH` |
| Pause and resume the schedule | `ALTER DYNAMIC TABLE <name> SUSPEND`, `... RESUME` |
| Change properties | `ALTER DYNAMIC TABLE <name> SET <property> = <value>` |
| Drop | `DROP DYNAMIC TABLE [IF EXISTS] <name>` |

### Behavior

- `TARGET_LAG` is the maximum staleness LakeSpace tries to keep. `DOWNSTREAM`
  refreshes only when a dependent dynamic table needs it.
- Each refresh commits one snapshot and records the source snapshots it read.
- `REFRESH_MODE = INCREMENTAL` is refused at `CREATE` when the query cannot be
  maintained incrementally. `AUTO` chooses and records the choice, shown by
  `DESCRIBE DYNAMIC TABLE`.
- A dynamic table is read-only for DML.
- Reads fail closed until the first refresh has published a result. Reading
  needs `SELECT` on the dynamic table and the same effective access to every
  source, so a dynamic table never widens access.
- The LakeSpace engine does not rewrite queries to read a dynamic table in place
  of its sources.
