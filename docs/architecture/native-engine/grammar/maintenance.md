# Table maintenance grammar

Target grammar from [ADR-002](../ADR-002-lakespace-sql-dialect.md). Decision Q8:
maintenance is an action on `ALTER TABLE`, following the common object form,
not a separate top-level verb. The illustrative `OPTIMIZE TABLE t` form in
the source spec (Master spec §3.4) is replaced by this grammar.

## 1. Actions `[v1]`

```ebnf
maintenance_action ::= OPTIMIZE [ WHERE expr ] [ maintenance_option* ]
                     | EXPIRE SNAPSHOTS ( OLDER THAN duration | RETAIN LAST integer_literal )
                       [ DRY RUN ]
                     | REMOVE ORPHAN FILES [ OLDER THAN duration ] [ DRY RUN ]
                     | REWRITE MANIFESTS
                     | REFRESH STATISTICS
maintenance_option ::= STRATEGY '=' ( BINPACK | SORT )
                     | TARGET_FILE_SIZE '=' integer_literal          -- bytes

-- used as:  ALTER TABLE object_name maintenance_action
```

Examples:

```sql
ALTER TABLE orders OPTIMIZE;
ALTER TABLE orders OPTIMIZE WHERE ordered_at >= TIMESTAMPTZ '2026-11-01 00:00:00+00:00';
ALTER TABLE orders EXPIRE SNAPSHOTS OLDER THAN 30 DAYS DRY RUN;
ALTER TABLE orders REMOVE ORPHAN FILES OLDER THAN 7 DAYS;
SHOW TABLE HEALTH IN SCHEMA sales.public;
```

Semantics:

- `OPTIMIZE` compacts small files, applies deletion vectors into rewritten
  data files and, with `STRATEGY = SORT` or a table `CLUSTER BY`, sorts the
  rewritten files. It commits a `replace` snapshot; the table's rows do not
  change. `WHERE` limits the rewrite to matching partitions; a predicate that
  is not on partition columns is `LAKESPACE_INVALID_PROPERTY`.
- `EXPIRE SNAPSHOTS` removes snapshot metadata outside the retention
  window; the files only those snapshots referenced are reclaimed by
  `REMOVE ORPHAN FILES`. It never removes a snapshot committed inside the
  table's `RETENTION` (else its schema's, else one day), the snapshot of
  `main` current at the window's start, the current snapshot, a ref's
  snapshot, a snapshot a stream offset or a live dynamic table's or stream
  pipeline's last refresh points to (with every later snapshot of `main`),
  or one a running query has pinned. A request that would do so is narrowed
  and the result lists what was kept and why.
- The gateway's hourly maintenance sweep queues the health recommendation's
  `OPTIMIZE`, `REWRITE DELETE FILES`, `REWRITE MANIFESTS`,
  `REFRESH STATISTICS` and `EXPIRE SNAPSHOTS` for every table but dynamic
  tables, under the table's maintenance policy. Expiry is queued only when
  the guarded candidate set above is not empty, and never when the object
  catalog cannot be read. `REMOVE ORPHAN FILES` and row TTL are never
  automatic.
- `REMOVE ORPHAN FILES` deletes files in the table location that no snapshot
  references. The minimum age is never below the storage safety floor.
- `REFRESH STATISTICS` computes a Theta sketch per column of the current
  snapshot and registers them as the table's Iceberg statistics file (Puffin,
  `apache-datasketches-theta-v1` blobs with an `ndv` property), as Iceberg
  Java and Spark write them. The planner reads the `ndv` of the scanned
  snapshot, or of its nearest ancestor with a statistics file, as an inexact
  distinct count. It has no dry run.
- `DRY RUN` returns what would be removed and changes nothing.
- Destructive maintenance (`EXPIRE SNAPSHOTS`, `REMOVE ORPHAN FILES` without
  `DRY RUN`) needs the destructive-action confirmation and the `OPERATE`
  privilege on the table. Every other action, and any `DRY RUN`, is an
  `ALTER TABLE` action and needs `ALTER`. `OWNERSHIP` covers both; `OPERATE`
  is not grantable on a table ([governance.md](governance.md)), so
  destructive maintenance is the owner's.
- Maintenance runs as a LakeSpace maintenance job. The statement returns one row:
  `status` (`QUEUED`, `ALREADY_QUEUED` when an open job of the same kind
  already covers the table, `DRY_RUN` or `SKIPPED` when the table's
  maintenance policy disables the action), `job_id`, and `detail` (the dry-run
  report or the reason for a skip). `SHOW TABLE HEALTH` and `DESCRIBE TABLE`
  show its state.
- Values a statement gives never go below LakeSpace's safety floors (snapshot age,
  snapshots kept, orphan age, file size bounds).
- `OPTIMIZE WHERE` is checked against the table's partition columns first: a
  predicate that reads no column, or any column that is not a partition
  column, is `LAKESPACE_INVALID_PROPERTY` and its hint names the partition columns.
  A predicate on partition columns only is `LAKESPACE_FEATURE_UNSUPPORTED` until
  partition filters reach the rewrite. `OPTIMIZE` without `WHERE` rewrites
  only the files that need it.
- Maintenance actions are DDL for transaction purposes: inside `BEGIN` they
  fail with `LAKESPACE_DDL_IN_TRANSACTION`.

## 2. Table health `[v1]`

`SHOW TABLE HEALTH [ IN scope ]` (grammar in [ddl.md](ddl.md)) returns one row
per table with `name`, `database_name`, `schema_name`, `snapshot_count`,
`data_file_count`, `small_file_ratio`, `delete_vector_ratio`,
`oldest_snapshot_at`, `last_optimize_at`, `recommended_action`, `cluster_by`
(the clustering keys, comma-separated; `NULL` when none) and
`clustering_depth` (the mean number of files of a partition whose key ranges
contain a file's, itself included; `NULL` when the table has no keys).
