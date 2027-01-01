# LakeSpace engine

The Rust workspace for LakeSpace's own analytical engine and SQL layer
([ADR-001](../docs/architecture/native-engine/ADR-001-engine-strategy.md) Q1,
Q12, Q13) and the LakeSpace SQL dialect
([ADR-002](../docs/architecture/native-engine/ADR-002-lakespace-sql-dialect.md)).

This is the product engine. The `lakespace-gateway` image serves it, and the
backend reaches it over Flight SQL through `backend/app/sql_frontend/engine/`.

## Crates

| Crate | Owns |
|---|---|
| `lakespace-sql` | The LakeSpace SQL frontend: error catalog, `LakeSpaceDialect`, `LakeSpaceParser` and the LakeSpace AST, the admission validator, the feature registry, the canonical function registry and `LakeSpaceSession`, which plans validated queries with DataFusion through the LakeSpace planner hooks |
| `lakespace-iceberg` | Iceberg scan: pins a snapshot, plans row-group-aligned ranges with filter pruning, the distributed scan exec (deletion vectors, position/equality deletes, row lineage), Ballista codecs, per-process storage profiles (plans carry profile names, never credentials) and REST catalog resolution |
| `lakespace-iceberg-write` | LakeSpace-internal Iceberg writes on iceberg-rust core types: snapshot producer, REST commit with outcome classification, durable intents, transaction coordinator (UNKNOWN_COMMIT reconciliation, recovery, orphan cleanup), distributed INSERT through Ballista, INSERT OVERWRITE, copy-on-write and merge-on-read DELETE/UPDATE (v3 deletion vectors, v2 position deletes), row lineage, binpack and sort (clustering) compaction (in process or on Ballista executors), manifest rewrite, delete-file compaction, row TTL, NDV statistics refresh (theta sketches in Puffin), table health (file sizes, deletes, manifests, planning time, snapshots, stream lag, recommended maintenance), the effective maintenance policy (Polaris policies within LakeSpace safety floors), a durable maintenance scheduler (fenced leases, deduplication, compute-pool quotas, bounded lock waits so a stalled process blocks no other), the maintenance service behind the maintenance statements (actions as jobs, dry runs, a policy-bound job runner, health rows, history), change publication for change-tracked tables (event files and appended-file records behind a digest in the snapshot summary, refused commits without a record, a fail-closed change reader with stale and broken-source detection; M5-001/002; snapshot expiry keeps every stream's offset and later history), with a chaos gate that runs all of it at once beside LakeSpace and external writers and pinned long queries, under lost responses, dropped requests, races and hung committers (M4-010). Partitioned tables with any single-column transform (identity, bucket, truncate, year, month, day, hour), written into the default spec |
| `lakespace-gateway` | Client protocols over `LakeSpaceSession` (ADR-003 D2): the Flight SQL endpoint and the `lakespace-gateway` process. Sign-in through an `Authenticator`, opaque expiring bearer tokens, one session per sign-in with one active role, prepared statements, streamed results read once by their own session, catalog listings scoped to the active role, Iceberg catalogs as databases with table DDL behind a privilege check, each table recorded in the engine object catalog (owner, comment, retention, dropped tables' metadata files) that `SHOW` reads, views with invoker rights recorded there and bound to their sources by object ID, `CREATE SCHEMA` and `DROP SCHEMA [RESTRICT | CASCADE]` with the schema's owner, comment and retention recorded, streams on change-tracked tables (bound to the source by object ID and table UUID, read under the source's policy without moving the offset, kept from snapshot expiry, `SHOW STREAMS` with state and lag; migration 0016; an `INSERT` that reads a stream consumes it, moving the offset once after a verified commit through fenced batches that a later statement resolves after a crash or an unknown outcome; migration 0017), `INSERT [OVERWRITE] INTO` with `VALUES` or a query through the transaction coordinator, under the `insert` and `delete` privileges and the inserting role's read policy (one snapshot, a `rows_inserted` count), and LakeSpace errors as gRPC statuses with `lakespace-*` metadata. Spark Connect for internal notebooks (M7-S0, see below) is served on the same address. MySQL wire stays in the 4406 proxy, which reaches the gateway over Flight SQL (ADR-003 addendum). See "Run the gateway" below. Autocommit `UPDATE` and `DELETE` on one table, without subqueries or with `UPDATE ... FROM` / `DELETE ... USING` joins read once and applied by whole-row value, under the `update`/`delete` privilege and unfiltered, unmasked read access, pinned to the bound table version and verified by query ID like `MERGE`. Explicit Flight SQL transactions support `INSERT` with `VALUES` or a query, `UPDATE`, `DELETE` and equality-key `MERGE` on one managed target (each statement sees the earlier ones; `COMMIT` publishes one snapshot of the pinned version), or one direct stream-consuming INSERT. Not yet: `INSERT OVERWRITE` that reads a stream, conditional `MERGE` actions, the PostgreSQL policy and user stores |
| `lakespace-spark-connect` | Spark Connect for LakeSpace (M7-S0): the Spark 4.3.0 protocol, vendored and pinned (`proto/PINNED.tsv`, generated at build time without `protoc`), and what needs no session: a plan as a typed LakeSpace statement with bound values (`spark.table`, `select`, `filter`, `limit`, comparisons, `and`/`or`/`not`, null tests, `isin`, aliases, typed literals), Spark multipart names as LakeSpace names, LakeSpace result types as Spark types and Arrow batches, the settings the client reads, and LakeSpace errors as the client's exceptions. Everything else is `LAKESPACE_FEATURE_UNSUPPORTED`. `lakespace-gateway` serves it. Not yet: `spark.sql()` in the LakeSpace dialect, joins, aggregates, sorts, the Catalog API, writes, reattach (M7a/M7b) |
| `lakespace-policy` | The LakeSpace policy engine (ADR-003 D1) as the planner's `PolicyProvider`: loads roles, role grants, privileges, and row access and masking policies from LakeSpace governance statements or from the PostgreSQL policy store as `lakespace-gateway` reads it (`Governance::from_store`), compiles each policy branch through the LakeSpace planner, and answers table policies, role activation and the store revision. It also answers DDL privileges (`may`) from grants and object ownership, and serves `lakespace-gateway` when its configuration names a `governance` script |
| `lakespace-dr` | Recovery drills on the single-host catalog stack (M6-005): the `lakespace-dr` operator tool takes a quiesced, snapshot-consistent checkpoint (engine and catalog database dumps, table file inventory checked against storage, unfinished writes and stream offsets), restores it into scratch databases only and verifies it, or holds it in `SAFE_HOLD` with reasons. See "Run a recovery drill" below |
| `lakespace-testkit` | Dev-only test support: Iceberg Java fixture manifests, the canonical row form shared with the Java reference reader, in-process Ballista clusters, distribution and secret-leak checks, Polaris + object store test stack access |

The workspace keeps a few modular crates and adds one only when it owns a
distinct contract.

## Run the gateway

From `engine/`, `cargo build --locked` selects only `lakespace-gateway`.
Select `-p lakespace-server` for the HTTP front door or `-p lakespace-dr`
for the recovery tool. Use `--workspace` for checks across all crates.
The same executable runs exactly one role per process. The optional
[distributed workers](../docs/architecture/native-engine/DISTRIBUTED_WORKERS.md)
use `lakespace-gateway scheduler --config <file>` or
`lakespace-gateway executor --config <file>`. The image retains
`lakespace-worker` as a symlink for existing worker commands. The
`lakespace-worker` crate supplies the Rust library for these roles.

`lakespace-gateway --config <file>` serves Flight SQL with the tables and policy
in one JSON file, kept outside Git with the deployment's other files.
Warnings from the engine go to standard error, one line each;
`LAKESPACE_GATEWAY_LOG` sets the level (`error`, `warn`, `info`, `debug`,
`off`; default `warn`, since `info` adds a line for every planned scan):

```json
{
  "listen": "127.0.0.1:32010",
  "tls": {"cert": "/run/lakespace/gateway.crt", "key": "/run/lakespace/gateway.key"},
  "session_ttl_secs": 3600,
  "data_cache_bytes": 536870912,
  "metrics_listen": "127.0.0.1:9464",
  "tables": [{"name": "lakespace.public.emp", "parquet": "/data/emp"}],
  "databases": [{"name": "lake", "iceberg": {
      "uri": "https://polaris:8181/api/catalog", "warehouse": "lake",
      "credential": "<client_id>:<client_secret>", "lake_root": "s3://lake/warehouse",
      "storage": {"s3.region": "us-east-1"},
      "ddl_credential": "<client_id>:<client_secret>",
      "maintenance_credential": "<client_id>:<client_secret>",
      "engine_db": "host=pg dbname=lakespace_engine user=lakespace_engine password=<secret>",
      "stage_vendor": {"sts_endpoint": "https://sts.example", "access_key_id": "lakespace_stage_vendor",
                       "secret_key": {"file": "/run/lakespace/stage-vendor.secret"}}}}],
  "assertion_keys": {"app-2026-12": "<standard base64 Ed25519 public key>"},
  "policy_store": {"db": "host=meta dbname=lakespace_control user=lakespace_meta_engine password=<secret> sslmode=verify-full sslrootcert=/run/lakespace/meta-ca.crt",
                   "epoch": "<metadata epoch>", "reconcile_secs": 60},
  "pools": [{"name": "default", "max_concurrent": 16, "queue_len": 64, "queue_timeout_ms": 30000,
             "memory_bytes": 2147483648, "spill_bytes": 17179869184},
            {"name": "etl", "max_concurrent": 2, "memory_bytes": 8589934592,
             "spill_bytes": 68719476736, "statement_timeout_ms": 3600000}],
  "coordinator": {"db": "host=pg dbname=lakespace_engine user=lakespace_engine_app password=<secret>",
                  "name": "gw-1", "heartbeat_secs": 5, "retain_days": 7},
  "drain_secs": 30,
  "users": [{"name": "alice", "roles": ["analyst"]},
            {"name": "refresher", "kind": "service", "purposes": ["refresh"], "roles": ["analyst"],
             "pool": "etl"}],
  "roles": [{"name": "analyst", "grants": [{"table": "lakespace.public.emp",
             "row_filter": "dept = 'eng'", "masks": {"salary": "NULL"}}]},
            {"name": "builder", "grants": [{"table": "lake.sales.orders"}],
             "privileges": [{"privilege": "create", "on": "lake.sales"},
                            {"privilege": "ownership", "on": "lake.sales.orders"}]},
            {"name": "operator", "grants": [{"table": "lake.sales.orders"}],
             "privileges": [{"privilege": "alter", "on": "lake.sales.orders"}]}]
}
```

- `tls` is required unless `listen` is a loopback address.
- A table is read only through a grant. A role with no grant on a table is
  refused (`LAKESPACE_PERMISSION_DENIED`), and a table name is resolved to
  `database.schema.table` before its policy is looked up. Row filters and
  masks are SQL over the table's columns. One that does not compile stops
  the process before it listens, as does any unknown setting: there is no
  setting that turns policy off.
- `governance` names a LakeSpace governance script instead: roles, role and
  privilege grants, and row access and masking policies.
  It is refused beside `policy_store`, which is then the only source of
  grants: roles keep only names, for service principals, and users have no
  roles in the file (`docs/architecture/native-engine/POLICY_STORE.md`).
  The `lakespace-policy` engine then answers every read, role activation and DDL
  check, `roles` and each user's `roles` stay empty, and a user's
  `default_role` must be granted to it in the script. A script that does not
  load or whose policies do not compile stops the process before it listens.
- Clients sign in with an identity assertion
  (`docs/architecture/native-engine/IDENTITY_ASSERTION.md`) in the
  handshake's `authorization: LakeSpace-Assertion <jws>` header, verified with
  the key its `kid` names in `assertion_keys`. The session's role is the
  asserted one and `USE ROLE` is refused. A refusal is always
  `Unauthenticated` "invalid identity assertion"; the reason goes to the
  audit record.
- Spark Connect (M7-S0, for internal notebooks only) is served on the same
  address, TLS and drain as Flight SQL. The official PySpark client
  (`pyspark-client==4.3.0`) connects with
  `sc://<host>:<port>/;token=<assertion jws>;user_id=<principal>`; on a
  loopback address without TLS the host must be `localhost`. The first call
  of a Spark session verifies the assertion once and opens a gateway session
  with its role; later calls of that Spark session carry the same token and
  are bound to it by its digest. Another token, a missing one, a `user_id`
  other than the principal, or a client of another Spark line is refused.
  Without `assertion_keys` every Spark Connect call is refused. What is
  served and refused: `docs/architecture/native-engine/SPARK_CONNECT_S0.md`.
- Audit: one JSON object per line on stderr after `lakespace-gateway audit: `,
  for each sign-in, statement and session close. Fields: `ts_ms`, `event`
  (`sign_in`, `statement`, `session_closed`, and `spark_operation` for a
  Spark Connect operation), `outcome` (a statement stopped
  before its rows were read is `cancelled`, with its `reason`), and where they
  apply `principal`, `role`, `session` (a random session ID, not the
  token), `lakespace_session`, `scv` and `purpose` (from the assertion),
  `method` (`basic` or `assertion`), `query_id`, `code` and `sqlstate` of a
  failed statement, `duration_ms`, `pool` (the session's workload pool),
  `reason`, `kid` and `jti` of a
  refused assertion, and for Spark Connect `protocol` (`spark_connect`),
  `operation_id` (the client's operation ID) and `plan_digest` (SHA-256 of
  the plan as sent), and `statement_text`, a statement's literal-free text
  (every value `?`; absent when the audit does not show the statement). A
  record never holds a password, a token, an assertion, a statement's text as
  written or a value it reads or writes.
- `data_cache_bytes` is the memory for 256 KiB Parquet data blocks
  (default: the larger of the smaller of 512 MiB and a tenth of the
  `default` pool's memory, and half of that memory beyond 2 GiB; 0
  turns it off). A 2 GiB pool keeps about 205 MiB, an 8 GiB pool 3 GiB. It and the metadata caches (each the smaller of its size and an
  eighth of that memory) are taken from the `default` pool's memory; the
  gateway refuses to start when they would take more than half of it. Only
  blocks of files a query's scan planned, at the size their manifest
  records, under the location the reading credential covers, are served; a
  statement that writes reads through without adding blocks. Blocks carry no
  ETag check: a file rewritten in place at the same size outside LakeSpace
  can be served stale until `cache_max_age_secs`.
- `decoded_cache_bytes` (default: three quarters of `data_cache_bytes`; 0
  keeps all of it for blocks) is the part of the data cache that keeps
  decoded Arrow column chunks instead of Parquet blocks, so the total does
  not change. With it on, a delete-free range is read a whole row group at a
  time: each projected column chunk comes from this cache or is decoded and
  kept, row groups are still skipped by statistics, and the scan's filters
  run above it. Decimals of at most 18 digits are kept as 64-bit integers.
  It follows the data block rules above: the manifest size, the
  credential's location, no filling by statements that write, the maximum
  age and the drops.
- `cache_max_age_secs` (default a day) is the longest any cached file is
  served, in memory and on disk. DROP TABLE, snapshot expiry and every file
  delete drop the files under the table's location from every cache at
  once. The metadata disk tier (`LAKESPACE_METADATA_CACHE_DIR`) seals each
  entry with AES-256-GCM under the key in `LAKESPACE_CACHE_KEY_FILE`
  (64 hexadecimal digits); without it, a random key per process and an
  emptied directory at start.
- `data_disk_cache_bytes` (default 0: off; at least 64 MiB when on) and
  `data_disk_cache_dir` (default `lakespace-iceberg-data` in the system's
  temporary directory) add a disk tier for data blocks: a block the memory
  tier evicts for room is sealed by up to four threads and written by up to
  four foyer flushers (8 MiB of blocks waiting per flusher; past that a
  block is not kept, counted as `data_disk_cache_skipped`), and the blocks
  of a read missing from memory are looked for there together before the
  store. Sealed like the metadata disk tier, with the same key, age limit
  and evictions. Its queue and write buffers are taken from the `default`
  pool: 48 MiB for 64 MiB of disk, 72 MiB at 1 GiB, 120 MiB from 4 GiB.
  Put the directory on a volume of that size: on a tmpfs it is memory. A
  worker takes the same two settings. The engine image's bootstrap turns it
  on at 16 GiB in `/var/cache/lakespace-data` for the gateway
  (`LAKESPACE_GATEWAY_DATA_DISK_CACHE_BYTES`) and for executors
  (`LAKESPACE_EXECUTOR_DATA_DISK_CACHE_BYTES`); 0 turns it off. After a
  compaction (`OPTIMIZE`, the binpack rewrite) commits, when at least half
  of the files it replaced had blocks in this process's caches, the files it
  wrote are read from the store in 16 MiB runs in the background and put on
  this disk tier only, never in memory, as RisingWave refills its file cache
  after compaction (`data_disk_cache_refilled`, in blocks). Only the process
  that ran the compaction is refilled; executors fill as they scan.
- `metrics_listen` serves Prometheus metrics at `GET /metrics` (text format
  0.0.4): `lakespace_gateway_statements_total{role,outcome}`,
  `lakespace_gateway_statement_errors_total{role,code}`, the latency histogram
  `lakespace_gateway_statement_seconds{role}` (until the result is ready to
  read), `lakespace_gateway_sign_ins_total{method,outcome}` and
  `lakespace_gateway_sessions_active`,
  `lakespace_gateway_statements_cancelled_total{reason}`, and per workload pool
  `lakespace_gateway_pool_running{pool}`, `lakespace_gateway_pool_queued{pool}`,
  `lakespace_gateway_pool_rejected_total{pool,reason}` (`queue_full`,
  `queue_timeout`), `lakespace_gateway_pool_timeouts_total{pool}`,
  `lakespace_gateway_pool_memory_bytes{pool}` and
  `lakespace_gateway_pool_spill_bytes{pool}`, and the scan reads this process
  made, `lakespace_gateway_scan_io_total{kind}` (`catalog_loads`,
  `metadata_reads`, `manifest_list_reads`, `manifest_reads`,
  `parquet_opens`, `footer_reads`, `footer_bytes`, `parquet_reads`,
  `parquet_bytes`, `puffin_reads`, `metadata_cache_hits` and
  `footer_cache_hits` for reads the scan cache answered,
  `metadata_disk_cache_hits` for metadata read from the disk tier,
  `data_cache_hits` and `data_cache_misses` for 256 KiB Parquet data blocks,
  `decoded_cache_hits` and `decoded_cache_misses` for decoded column chunks,
  `dynamic_rows_pruned` for rows of decoded chunks a join's keys dropped in
  the scan, `dynamic_filter_rows` and `dynamic_filter_micros` for the rows
  those filters were evaluated on and the time it took,
  `cache_integrity_misses` for disk entries that failed their seal check,
  `cache_evicted_files` for files dropped from every cache,
  `plain_ranges` for delete-free ranges read with DataFusion's Parquet
  reader, `catalog_micros` for time spent waiting on catalog table loads,
  `row_groups_planned`, and for the delete-free ranges `row_groups_pruned`
  (statistics, bloom filters, a limit), `row_groups_pruned_dynamic`,
  `page_rows_pruned`, `filter_rows_pruned`, `pages_pruned`, `rows_decoded`,
  `rows_out` and `decompressed_bytes`, fetched data counted at its column
  chunk's uncompressed ratio, and `mutation_files_read` and
  `mutation_files_pruned` for the live data files an UPDATE, DELETE or MERGE
  read or skipped by their statistics), and where statements that
  return rows spent their time,
  `lakespace_gateway_statement_stage_micros_total{stage}` (`statements`
  counts them; `prepare`, `handoff`, `first_batch`, `execute` and
  `transfer` are microseconds, see `stages.rs`; `prepare_session`,
  `prepare_parse`, `prepare_logical`, `prepare_govern` and
  `prepare_physical` split `prepare`). Labels are roles, error codes,
  methods, outcomes, pools and read kinds only. The endpoint has no authentication, so only a loopback
  address is accepted; scrape it through the host. Without the setting, no
  metrics endpoint listens.
- `users` are the principals: `kind` is `user` (default) or `service`,
  `enabled` defaults to true, and a service names the `purposes` its
  assertions may carry. For tests a user may also have `salt`,
  `password_sha256` (hex `SHA-256(salt || password)`) and `default_role`
  for Basic sign-in. A disabled principal signs in neither way.
- `tables` are Parquet files or directories (`parquet`) under their full
  name. A database in `databases` is one Iceberg catalog: its top-level
  namespaces are its schemas and their tables are its tables, found in the
  catalog when a query names them, so a table created anywhere is readable
  once a role is granted it. A listing shows only granted tables. The
  gateway reads them as one read-only catalog principal with vended,
  table-scoped storage credentials: the file holds the catalog credential
  and no storage key (`storage` takes only `s3.region`, `s3.endpoint` and
  `s3.path-style-access`). Each query binds the table's current snapshot
  and current columns. A row filter or mask is compiled at gateway start
  or when first used, and bound to the columns it reads by name and
  Iceberg field ID. Other column changes do not affect it. A scan where a
  bound column was renamed, dropped or re-added is refused
  (`LAKESPACE_PERMISSION_DENIED`), so a policy never moves onto another column,
  and LakeSpace's `ALTER TABLE` refuses to rename, drop or retype a bound
  column (`LAKESPACE_DEPENDENT_OBJECTS`). `AT` and `BEFORE` read earlier
  snapshots under the same policy; a point the table no longer holds is
  `LAKESPACE_SNAPSHOT_EXPIRED`. With gateway query records, `QUERY => 'id'`
  selects the snapshot of that table in a completed query. A query can
  see its caller's own records, or all records under `accountadmin`.
  [Native query grammar](../docs/architecture/native-engine/grammar/query.md).
- Table DDL (`CREATE`/`ALTER`/`DROP TABLE` in a catalog database) needs
  `ddl_credential`, the catalog principal it is sent as, and `engine_db`,
  the engine database whose commit gate `ALTER TABLE` takes so a schema
  change never races a data commit, and whose object catalog records each
  table's owner (the creating role), `COMMENT`, `RETENTION` and, after
  `DROP`, its last metadata file, which `UNDROP TABLE [RENAME TO]`
  registers again while its `RETENTION` lasts (1 day without one); they come
  together. Each table is created at its own location under `lake_root`. A table created
  outside LakeSpace is recorded on its first DDL statement, with no owner. A role's
  `privileges` grant `create` on a database (`CREATE SCHEMA`) or on
  `database.schema`, `drop` or `ownership` on a schema or a table, and
  `alter`, `insert`, `update` or `delete` on a table; the schema or table may not
  exist yet. `INSERT` needs `insert` on the table (or `ownership`), and
  `INSERT OVERWRITE` also needs `delete`. Everything else is
  refused (`LAKESPACE_PERMISSION_DENIED`) before the catalog is contacted. A
  database without `ddl_credential` takes no DDL.
- `internal_catalog` lets `CREATE DATABASE d` make internal databases
  ([DDL grammar §2](../docs/architecture/native-engine/grammar/ddl.md)):
  `template` names a configured database whose catalog address, storage
  settings and principals each new database uses; `management_uri` and
  `admin_credential` (`id:secret` of a Polaris principal with
  `service_admin`) make its Polaris catalog, `<catalog_prefix>d` (default
  `lakespace_`), at `<lake_root>/d` with `storage_config` (without
  `allowedLocations`); `catalog_roles` gives each principal role its catalog
  role and privileges there. `lake_root` may not overlap a configured
  database's. The databases are recorded in `lakespace_engine.internal_databases`
  (migration `0037_internal_databases.sql`) and served by every gateway.
- Native `MERGE INTO` supports equality keys joined by `AND`, one unconditional
  matched update or delete, and one unconditional unmatched insert. The caller
  needs unfiltered, unmasked read access to the target and the privilege for
  each action. The source table or query uses the caller's filters and masks.
  Qualify source and target key columns. Each updated or inserted value must
  name a source column of the target type. Explicit inserts supply every
  target column. `UPDATE ALL BY NAME` and `INSERT ALL BY NAME` bind source
  columns to target columns by name; the insert gives the columns the source
  does not name their write default or NULL (NSQL-DML-010).
  A target column must map to the same source column across the statement.
  The writer matches against the bound snapshot and commits the actions together.
  The Flight update count includes updated, deleted and inserted rows. A
  duplicate match fails with `LAKESPACE_DML_NONDETERMINISTIC`. A projected source
  larger than 64 MiB fails before the write. A writable Flight MERGE requires
  gateway query records. A stale target returns SQLSTATE `40001`. A deadline
  before dispatch returns `57014`; an uncertain commit returns `08007` with
  the original query ID. Use `DESCRIBE QUERY '<query-id>'` to check that
  intent after a lost reply or a restart.
  A verified commit appears as `succeeded`. An unresolved write remains
  `interrupted`. Query-ID time travel also checks interrupted writes. When a
  commit is verified, its original source snapshots and committed target snapshot
  become visible together under the original query ID.
- The writable gateway runs SQL tasks from migration 0019. A root task can
  run a query or an `INSERT`, including a consuming insert from a stream.
  Each statement in a `BEGIN ... END` body commits separately. The gateway
  checks the owner's principal and recorded role each time it runs the task.
  `EXECUTE TASK` queues one run and returns its ID. Use `DESCRIBE TASK`
  for the last run state and the next scheduled time.
  A static role needs `create task` on the schema. A privilege entry with
  `"kind": "task"` grants `ownership`, `operate`, or `monitor` on a named
  task. A governance script uses `GRANT CREATE TASK ON SCHEMA` and
  `GRANT OPERATE ON TASK`. Migration 0020 adds `AFTER` and `FINALIZER_OF`.
  Start a graph through its root. Child tasks wait for their predecessors,
  and the finalizer runs after successful completion. Predecessors and the
  finalizer root appear in `DESCRIBE TASK`. See the [task grammar](../docs/architecture/native-engine/grammar/pipelines.md#5-task-v1-python-v1x).
- Table maintenance (`ALTER TABLE t OPTIMIZE | EXPIRE SNAPSHOTS | REMOVE
  ORPHAN FILES | REWRITE MANIFESTS [DRY RUN]` and `SHOW TABLE HEALTH`) needs
  `maintenance_credential`, the catalog principal maintenance commits as,
  and `engine_db`, which holds the durable job queue. A role needs `alter`
  on the table for `OPTIMIZE`, `REWRITE MANIFESTS` and any `DRY RUN`, and
  `ownership` for `EXPIRE SNAPSHOTS` and `REMOVE ORPHAN FILES` (destructive
  actions need `OPERATE`, which is not grantable on a table). An action returns one row: a
  queued job's ID (`QUEUED`, or `ALREADY_QUEUED` for an open job of the
  same action), or a `DRY_RUN` report that changes nothing.
  `maintenance_workers` (default 1) runs that many workers per database in
  the gateway process; each applies the table's maintenance policy and the
  safety floors. A database without `maintenance_credential` takes no
  maintenance.
- Stage files (`LIST`, `REMOVE`, `COPY INTO` a table) need `stage_vendor`
  on the database: a storage user whose own policy covers only
  `<lake_root>/_stages/`. After a statement's `READ` or `WRITE` check on a
  stage, the gateway calls STS `AssumeRole` at `sts_endpoint` as that user,
  with a session policy limited to the stage's folder and that access, and
  uses the key at `s3_endpoint` (default: the database's `s3.endpoint`).
  `secret_key` is `{"env": NAME}` or `{"file": "/absolute/path"}`; the
  secret is never written in this file, and an inline value is refused
  without being repeated. `role_arn` is required by AWS STS and unused by
  the bundled object store (RustFS). Keys live `duration_secs` (default 900, 900 to 3600). See the
  [stage grammar](../docs/architecture/native-engine/grammar/pipelines.md#1-stage-and-files).
- `policy_store` (optional) is the LakeSpace policy store's object ownership
  ([POLICY_STORE.md](../docs/architecture/native-engine/POLICY_STORE.md)):
  `db` reaches the metadata database as the ownership service on the
  gateway's own `lakespace_meta_engine` login (metadata 0080), with `sslmode=verify-full` and
  `sslrootcert`, and `epoch` is the deployment's active metadata epoch;
  the store refuses any other epoch, and ownership changes wait while it is
  in maintenance. With it, the gateway runs the ownership reconciler over
  the object catalog at start and every `reconcile_secs` (default 60, 5 to
  86400). Every database's `engine_db` must then be the same object
  catalog. The owner the store records for a table or schema then holds
  `ownership` on it (`alter`, `drop` and maintenance) alongside the
  configured `privileges`; DDL fails with `LAKESPACE_STORAGE_UNAVAILABLE` when
  the store cannot answer.
- A small, fully read SELECT is reused for 60 seconds by the sessions of the
  same user under the same active role, never by another user or role.
  Every lookup binds the query and applies its current row filters and masks.
  The cache key covers the user, active role, policy revision, statement,
  bound values, database, schema, session settings and each Iceberg input
  snapshot.
  An append changes the binding for a current read. A role change invalidates
  outstanding cached rows. Each fetch checks the active role and policy revision.
  Reuse covers deterministic projections, filters, sorts and count/min/max
  aggregates on pinned Iceberg scans or constants. Transactions, mutable file
  sources, volatile or statement-stable functions and other plans execute normally.
  A gateway retains at most 32 completed results, with up to eight captures in
  progress. Each capture stops at 1 MiB or 64 batches. Results stay in memory
  and each request still takes a workload-pool place. The metrics endpoint reports
  completed results selected for reuse in `lakespace_gateway_result_cache_hits_total`.
- `pools` (optional) are workload pools; a user's `pool` names one, and a
  user without one, or a principal signed in by assertion and not listed,
  is in `default`. Without `pools`, everyone shares a built-in `default`
  (16 at once, 64 queued for up to 30 s, half of the memory the process may
  use (its cgroup's limit, else the machine's) and at least 2 GiB, 16 GiB
  spill, no statement timeout); with them, one must be named `default`. A pool runs
  at most `max_concurrent` statements (1 to 1024). A statement holds its
  place from planning until its rows are read to the end, the client stops
  reading or the session drops them; a session keeps at most 8 unread
  results and drops the oldest first. Beyond that, a statement waits in a
  queue of `queue_len` (default 0) for up to `queue_timeout_ms` (default
  30000, at most an hour); a full queue or a wait that runs out is refused
  with `LAKESPACE_RESOURCE_EXHAUSTED`, which is retryable (gRPC `UNAVAILABLE`).
  The pool's statements share `memory_bytes` (at least 16 MiB) and spill to
  temporary files up to `spill_bytes` in total (0: no spilling); a
  statement past either fails with `LAKESPACE_RESOURCE_EXHAUSTED` and the
  process keeps serving. A sort keeps a quarter of the pool's memory,
  split over its partitions, to merge what it spilled. DataFusion's final
  merge of a sort's partitions does not spill, so a pool needs headroom
  for it: in tests a 16 MiB pool sorted 25 MiB by spilling with two
  partitions, while with eight partitions 64 MiB was not enough. With
  `statement_timeout_ms`, a statement still planning or with rows unread
  that long after admission is stopped with `LAKESPACE_QUERY_CANCELLED`. A
  statement of one session waits for that session's previous one, so a
  session whose unread result holds the pool's only place cannot run
  another until it reads or drops it.
- Optional pool scheduling. Omit `class_slots` for FIFO. For example, a pool
  with `max_concurrent` 8 can set `"class_slots": [3, 3, 2]`. The three
  positive shares must sum to the limit. Interactive, analytical and heavy
  requests share the same memory budget and waiting limit. Each class keeps
  one protected slot. A busy class can borrow unused places, up to one
  extra for analytical or heavy. Queues are FIFO per class. Unmet shares
  take priority, then waiters aged two seconds, then a 3:2:1 rotation.
  Flight SQL reads use query shape, including table count, nesting and
  simple aggregates. An interactive read holding its slot at least two
  seconds loses priority for the same principal, role and SQL. The pool
  retains up to 256 process-local hashes. Unclassified work enters the
  analytical queue. Inspector statements retain their separate admission.
  This experimental option changes no grants. On uneven loads, dashboards
  can meet their latency target while longer queries time out. Keep FIFO
  until completion rates and latency meet the deployment's requirements
  for every class under sustained load.
- `adaptive_admission` is an experimental, default-off option requiring
  `class_slots`. It holds the interactive share for short work. Analytical
  and heavy work may lend each other unused places, always keeping one
  place each. The oldest background waiter aged at least two seconds takes
  precedence over further lending. A running statement keeps its slot.
  - At acquisition and release the scheduler samples this pool's reserved
    and spilled bytes. It targets 75% of background places at two-thirds
    memory usage or spill reaching the smaller of 10% of memory and half
    the disk quota. At 80% memory or spill reaching the smaller of one
    sixth of memory and 75% of disk, it targets half. Targets round down
    with a minimum of two. These are local signals, independent of RSS.
  - Interactive slot holds of at least one second add a point, shorter
    holds subtract one (range 0 to 4, reset on idle). Two points apply
    at least the first reduction. Only two holds of two seconds or more
    for a given hash, ending at low pressure with no other active slots
    and no intervening fast observation under those conditions, demote
    a read. The two hash histories are bounded to 256 entries each.
    The same queue limit and deadline apply. Observe the sampled target
    with `lakespace_gateway_pool_background_limit`.
- Local pools can set `local_query_partitions` (1 to 1024) to cap the
  initial per-session DataFusion target partition count. The default
  leaves it unchanged. Fewer partitions may slow a single active query.
  With `local_join_reduction` enabled, the optimizer tries a filtered
  dimension earlier in a chain of inner equijoins and allows dynamic
  filters of up to 2,048 keys and 512 KiB. The original join, duplicate
  multiplicity and qualified column order must be preserved. This is
  experimental. An equality predicate need not be selective on all data.
  Both options leave distributed sessions unchanged.
- The following experimental pool settings are disabled by default.
  - `early_admission` requires `adaptive_admission`. A full interactive
    share or an interactive waiter reduces the background target. A waiter
    aged 500 ms triggers the stronger reduction on the next scheduler
    update. While interactive work borrows places above its share, new
    background grants target one slot per background class. A background
    waiter aged at least two seconds restores the usual pressure target on
    the next update. The underlying pressure level falls at most one step
    per release until idle. This never interrupts admitted work.
  - `pressure_partitions` requires `class_slots`. On admission, when
    the number of active grants reaches the available CPU count or there
    are waiters, local analytical and heavy reads outside transactions
    target at most two partitions. A single interactive read with active
    background work uses the same ceiling under pressure. With multiple
    active interactive grants, each newly admitted interactive read targets
    the available CPU count divided by the number of such grants, rounded
    down to at least one. A lone read keeps the initial target. These
    budgets can only decrease the session target and apply to a single
    local read outside a transaction, including physical plan cache lookup.
    This setting does not enforce an operating system CPU quota.
  - `max_interactive` is optional and requires `adaptive_admission`.
    Set it between 1 and `max_concurrent` minus two to cap simultaneous
    interactive grants, including notified waiters. All users of a pool
    share the same limit. Excess statements wait in the existing queue
    with the same deadline and refusal reasons. A cap below the configured
    interactive share makes the unused difference available to background
    work. A higher cap still permits borrowing. With `early_admission`,
    a queued interactive read in a capped pool also triggers the temporary
    two-place background target until the queue clears or the background
    age rule applies. Neither condition revokes an active grant.
  - `single_partition_background` requires `pressure_partitions`. If the
    number of active analytical and heavy grants reaches the available
    CPU count (at least two grants), a newly admitted local background
    read outside a transaction targets one partition. Interactive plans
    and plans already in progress are unaffected by this option. A single
    target partition may change the join strategy and increase latency.
  - `early_dimension` and `large_join_filters` select the two parts of
    `local_join_reduction` separately. Early dimension selection also
    recognizes a right-hand alias and two literal equality alternatives
    on the same qualified column. It can reverse a partitioned hash
    anti-join between a filtered scan and a semi-join over an inner join
    when both existence checks have a residual inequality. This uses the
    semi-join as the build side. It preserves the residual and output
    schema, skips null-aware joins and can cost more on unselective data.
  - `grouped_join_filter` can apply a hash join's existing dynamic filter
    to rows before a grouped decimal average. Only a direct integer
    equijoin, a proven row bound and a matching scan predicate qualify.
    The final join still checks the result. Iceberg scans with deletes,
    additional predicates or decoded caching are excluded.
  - `local_shared_build` lets two to four local probe partitions share
    one DataFusion hash table for eligible inner, left semi and left anti
    joins. The build must project at most four columns from an earlier
    join, with a direct integer equality key. Eligible probes read a
    scan, optionally through a filter. Inner joins require that filter.
    Semi and anti joins retain their residual inequality. The rule runs
    after join selection and before distribution. It skips null-aware
    joins and respects disabled join reordering. It can save a large
    probe shuffle but can also serialize a large build. Check reservations,
    CPU and stream time under mixed load before choosing it.
  - `local_run_sum` replaces an eligible local partial hash aggregate
    above a bounded scan. Each contiguous group in a batch emits a partial
    decimal sum. The ordinary final aggregate merges repeated groups
    within and across batches and partitions. The group must be one
    direct Int64 key. The only aggregate must be a plain SUM on a direct
    Decimal128 column with precision at most 28 and nonnegative scale.
    Ordered and distinct aggregates, filtered aggregates and grouping
    sets retain their existing plans. A pass over the keys counts runs
    before reserving temporary buffers against the pool. If every row
    starts a new run or the reservation fails for lack of memory, each
    row supplies a widened state without copying either column buffer.
    No sort order is required. Keys scattered across many runs can
    increase the number of states sent to the final aggregate.
  - Both `local_shared_build` and `local_run_sum` recognize DataFusion
    data sources and local LakeSpace Iceberg reads. Iceberg still applies
    the snapshot, deletes and scan filters. Iceberg scans marked for
    writes are excluded. These rules are disabled by default and are
    never installed for distributed sessions.
  - `aggregate_reuse` can carry a qualifying decimal sum through inner
    joins and merge it once per matching row. Both fact reads must have
    the same Iceberg binding and projection. There is no shared result
    between queries. For immutable benchmark files only, a static gateway
    may also set `immutable_parquet_reuse` with this option. The operator
    must ensure all files stay unchanged for the full run. A shared
    Parquet provider alone cannot guarantee snapshot identity.
- A `statement` event for a streaming read describes preparation. Correlate
  its query ID with `statement_stream` for the terminal row-stream outcome.
  Stream duration starts when rows are held. Admission and post-admission
  preparation are separate microsecond measurements. Memory and spill bytes
  sample the whole pool, after the stream is released. First poll, first
  batch and maximum poll duration describe the root stream. They do not
  measure CPU across child tasks. A refused admission emits a separate
  `statement_admission` event with the query ID and queue reason.
- Set `memory_diagnostics` to `true` on an individual pool for a bounded
  investigation. It defaults to `false`. The Flight audit then adds `memory`
  on a stream's terminal event or a failed preparation. These counters cover
  local observed plans. They exclude remote workers, process RSS, the data
  cache and the operating system's page cache. A statement without an observed
  plan has no operator counters.
  - `peak_bytes` is the high-water mark across the query. Individual group
    peaks can occur at different times. `held_bytes` is sampled at the stream
    boundary, while cancelled tasks can still be releasing reservations.
  - Operator families count growth attempts, requested bytes, refusals and
    refused bytes. Spill counters cover metric handles registered when the
    local plan starts executing. Operators created later may be missing.
    A successful query can have many refusals followed by successful spill.
  - Only a memory error escaping the plan sets `failure`. The stage identifies
    a reservation, spill sort, merge batch or unknown error. Reservation details
    are present when the error matches a unique entry among the 32 most recent
    refusals. A pool sample can change concurrently. It cannot establish the
    exact share available to a consumer at the time of its request.
  - Diagnostic output uses fixed categories and counters. Keep gateway audit
    logs private and turn the option off for performance measurements.
- `compact_sort_views` defaults to `false` per pool. On a local gateway it
  inserts a copy step only where a full sort directly consumes a hash join.
  It considers top-level Utf8View columns retaining at least 1 MiB of data
  buffers and copies when the estimated new views and payload fit in one
  quarter of those bytes. A refused temporary reservation leaves that column
  unchanged. The sort retains its normal memory and spill limits. This trades
  CPU for a smaller reservation on sparse results. Verify the trade-off on
  the intended mix before enabling it. Cluster sessions skip this rule.
- Cancelling: Flight SQL `CancelFlightInfo` (and the older `CancelQuery`
  action) with a statement's `FlightInfo` cancels it from any session of
  the same principal while its rows are kept or being read. Kept rows are
  dropped at once; rows being read end at the next read with
  `LAKESPACE_QUERY_CANCELLED`; either way the statement's pool place is freed.
  A statement of another principal, or one whose rows are all read, is
  `NOT_FOUND`, so a handle reveals nothing. Closing a session or drain
  cancels its statements wherever they are, including one still waiting
  in the queue or planning, and a client that goes away while its
  statement waits, plans or streams stops it too. Each is audited as `statement` /
  `cancelled` and counted, with the reason `client`, `session_closed`,
  `timeout`, `evicted` (a session keeping more than 8 unread results),
  `disconnected`, `shutdown` (drain) or `accountadmin` (`CANCEL QUERY` by
  `accountadmin` of another user's statement).
- `coordinator` is required for a native catalog with `ddl_credential` or
  `maintenance_credential`. Read-only configurations may omit it. It records each statement in the engine database
  (`lakespace_engine.gateway_queries`, migration 0018) as the application login
  `db`: its query ID (the one clients see), session, principal, role, pool,
  whether it is a `read` or a `write` (anything not parsed as a read), and
  how it ended: `succeeded`, `failed` with its code, `cancelled` with its
  reason, or `interrupted`. A statement is recorded `running` once its pool
  admits it; a statement that cannot be recorded is refused with
  `LAKESPACE_STORAGE_UNAVAILABLE`. `name` is this gateway's instance slot
  (lowercase letters, digits, `_`, `-`). A start fences every live
  instance of that name and gives this one the next epoch; what they left
  open is closed and audited with reason `gateway_restarted`: reads as
  `failed`, writes as `interrupted`, never replayed (a write's outcome
  belongs to its own recovery). A fenced instance records nothing more,
  and its late ends do not overwrite those outcomes. Every
  `heartbeat_secs` (1 to 60) the instance renews itself and checks it still
  holds its name; a fenced one cancels its statements and exits with an
  error. Finished records and stopped instances older than `retain_days`
  (1 to 3650) are removed. A dropped connection to the records is made
  again on the next use. This is one host's instance slot, not
  replication or failover between hosts.
- Query inspector: `SHOW QUERIES`, `DESCRIBE QUERY '<id>'` and `CANCEL
  QUERY '<id>'` (grammar in `docs/architecture/native-engine/grammar/ddl.md`
  section 7). The first two read the query records, so they need
  `coordinator`. Each record also keeps the query's counts (rows scanned,
  bytes read, the scans' row estimate and peak memory; migration
  `0026_query_statistics.sql`), live while the query runs here, and the
  rows each user function evaluated (`DESCRIBE QUERY`'s `function_calls`;
  migration `0028_query_function_calls.sql`), and its CPU time
  (`cpu_time_ms`; migration `0034_query_cpu_time.sql`) and the rows it
  returned (`rows_produced`; migration `0036_query_rows_produced.sql`).
  `CANCEL QUERY` stops a statement wherever it is: still waiting for its pool, planning, running without rows (DML, DDL), or with
  rows kept or being read. It ends with `LAKESPACE_QUERY_CANCELLED` and frees its
  place; rows go through the same path as `CancelFlightInfo`. A user's own
  from any of their sessions (reason `client`), any statement under the
  active role `accountadmin` (reason `accountadmin`). `SHOW QUERIES` lists a
  statement once its pool admits it, so a statement still queued is found
  by its ID only by whoever already has it; closing its session, its client
  going away and drain stop it too. Each pool gives these
  statements 4 places of their own, never queued, so they run while the
  pool is full.
- The Flight action `Metrics` answers the same exposition as `/metrics` to
  a session whose active role is `accountadmin`, and `PermissionDenied` to
  any other; `metrics_listen` stays on loopback. LakeSpace's
  monitoring reads it, `SHOW QUERIES` and `CANCEL QUERY` in the
  caller's own session.
- `GET /ready` on `metrics_listen` answers `200 ready` once the gateway
  listens, or `503 not ready: <why>` while it is draining or fenced, when
  the last heartbeat could not reach the query records, or when the last
  policy store pass failed.
- The Flight action `Ready` gives the same answer to Flight clients without
  a session, since `metrics_listen` stays on loopback: `Unavailable` with
  the reason while not ready. Given a time zone name as its body, it
  answers the canonical name a session takes with
  `ALTER SESSION SET TIMEZONE`, or `InvalidArgument` for an unknown zone.
  LakeSpace's API, proxy, worker and scheduler wait up
  to 60 seconds at start for it and do not start while the gateway is not
  ready or refuses `LAKESPACE_TIMEZONE`; the API's readiness probe asks it too.
  Each LakeSpace session then takes `LAKESPACE_TIMEZONE` when it opens.
- This static policy and principal list stand in for the LakeSpace policy store
  and user store (W3).
- `GET @stage/path` returns one stage file to a role with `READ` on the
  stage, up to `stage_get_max_bytes` (default 2 MiB, the app's attachment
  limit; 1 byte to 64 MiB). The `Capabilities` Flight action answers, for the
  caller's session, `{"format": "lakespace-capabilities/1", "stage_get":
  true|false, "stage_get_max_bytes": <bytes>|null, "stage_put": true|false,
  "stage_put_max_bytes": <bytes>|null}`.
- `PUT 'file://<name>' @stage[/folder] [OVERWRITE = TRUE|FALSE]` stores the
  file a client sends with the statement in an internal stage, for a role
  with `WRITE` on it, up to the same `stage_get_max_bytes`. The client sends
  the statement as a Flight SQL update whose `DoPut` stream is the file: Arrow
  batches of one `binary` column `content`, chunks of 1 MiB or less. Any
  other statement sent with a file is refused. See
  [pipelines grammar](../docs/architecture/native-engine/grammar/pipelines.md).
- The process prints `lakespace-gateway listening on <address>` once it accepts
  connections and stops on SIGINT or SIGTERM. Stopping first drains:
  `/ready` turns `503`, new statements are refused with the retryable
  `LAKESPACE_RESOURCE_EXHAUSTED`, and running statements (kept results
  included) get up to `drain_secs` (default 30, at most 3600) to finish.
  The rest are then cancelled with reason `shutdown`; calls still open get
  10 more seconds, and records still open are closed with reason
  `gateway_stopped`. A configuration it cannot
  apply exits with status 2, and the message never echoes values from the
  file.

Before starting, the gateway reads `lakespace_engine.schema_migrations` through
each configured engine database login. A missing or unreadable ledger or a
migration absent from the binary stops startup before it claims an instance
or opens a listener. For an existing installation, the schema owner grants
`SELECT` on that ledger to `lakespace_engine_app` before deploying the binary.
The catalog bootstrap includes this grant.

When the engine database closes the gateway's connections (it restarted,
or it reset every connection after a crashed backend), the gateway does not
need a restart. The next statement that needs a closed connection dials
again: the object catalog, the connection catalog, the write intents and
snapshot pins, the maintenance scheduler and the query records. A dial that
fails waits 100 ms before the next try, doubling to 10 s, and a statement
inside that wait fails at once with `LAKESPACE_STORAGE_UNAVAILABLE`. A
statement that was running when its connection closed still fails; it is
never sent again, because its outcome is unknown. Each close and reopen is
logged on stderr.

## Trace a FastAPI query

The Python API samples 1% of HTTP requests by default. Set
`LAKESPACE_TRACE_SAMPLE_PERCENT` to an integer from 1 to 100 in the API
process. For a controlled check use 100, then restore the normal rate.
The API generates fresh identifiers even if a client supplies a trace header.
It emits one OTLP JSON request per span on stdout. Route lines with
`resourceSpans` to the collector separately from ordinary application logs.

Match the HTTP span to `lakespace.sql.execute` by `traceId` and
`parentSpanId`. A sampled Flight SQL statement carries the SQL span in
`traceparent`. Match the gateway's statement audit fields `trace_id` and
`parent_span_id` to the SQL span's `traceId` and `spanId`. Its
`lakespace.query_ids` attribute can include up to 16 gateway query UUIDs.
A trace header provides correlation only. It grants no access and never
becomes session state.

Spans contain route templates, method, status and identifiers. They omit
SQL, parameters, principals and raw paths. Each API process queues up to
256 lines of at most 4096 bytes. Watch `lakespace_trace_spans_dropped_total`
for queue overflow and export errors. Abrupt shutdown can lose queued spans.
The gateway writes audit events to stderr. Check collection and access
controls on both streams in the deployed environment.

## Run a recovery drill

`lakespace-dr` works against a running catalog stack (`catalog-stack/`); it never
starts, stops or recreates a container. It reads the stack's `.env` and
`principals.env` and reaches PostgreSQL through `docker exec` on the
`catalog-db` container (found by its compose labels, or `--container`).

```sh
# Stop the gateways and let scoped maintenance jobs finish first.
lakespace-dr checkpoint --stack-dir catalog-stack --out /backups/cp-1 \
  [--namespace NS]... [--table NS.NAME]...
lakespace-dr restore --stack-dir catalog-stack --checkpoint /backups/cp-1 --name d1
lakespace-dr discard --stack-dir catalog-stack --name d1
```

- `checkpoint` refuses while a gateway instance is `running` or `draining`, or
  a maintenance job in scope is `LEASED`. It dumps both databases whole under
  exported snapshots and walks the scoped tables (every table when no scope
  is given) as of the dumped catalog. It records the SHA-256 of every reachable
  file in `inventory.tsv`. The key inventory lists credential references and
  storage access mode. The local catalog stack uses no KMS key versions. The output directory holds
  `engine.dump`, `polaris.dump`, `inventory.tsv`, `manifest.json` and
  `manifest.sha256`. Status: `VERIFIED`, `UNRESOLVED` (an unfinished write in
  scope) or `BROKEN` (a missing or wrong-size file, or a stream offset that
  is absent from its source’s retained main branch, or a stream range and
  its sink commit disagree).
- After hashing the dumps, the tool checks again for live gateways, scoped
  maintenance leases, write intent changes and a different set of scoped
  catalog heads. A mismatch, read failure or timeout stops publication.
  A partial directory without a matching manifest and digest is unusable.
  Preserve it for diagnosis and retry in a fresh directory after resolving
  the cause. Keep external writers frozen throughout checkpoint and copy.
  These two observations cannot detect every transient change or prevent
  a later write.
- `restore` loads into new databases `lakespace_dr_<name>_engine` and
  `lakespace_dr_<name>_polaris` (names are 1 to 32 of `a-z0-9_`). It refuses a
  live database name or an existing target and checks every digest first. It
  reports `VERIFIED` or `SAFE_HOLD` with the failed checks, the tables an
  unfinished write blocks and the elapsed restore time (`rto_ms`), and writes `restore-<name>.json` next
  to the manifest. The scratch databases are kept for inspection.
- For a consuming stream, include its source and sinks in the checkpoint scope.
  The verifier compares the saved cursor revision and offset with completed
  batch ranges, then verifies their batch and transaction markers on the sink's
  retained main branch. A zero-row consumption can end with an undispatched,
  aborted write intent. A missing marker, unclaimed sink effect or interrupted
  claim leaves the scratch restore in `SAFE_HOLD`. Inspect the stream and batch
  IDs in the `stream offsets` check. Preserve both sides and use the gateway's
  existing recovery path on a coherent copy, or select an earlier verified
  checkpoint. The verifier never advances a cursor or replays an INSERT.
  Older checkpoints with live streams lack the receipt inventory and stay held.
- The restore report lists the confirmed current snapshot and commit time for
  each verified table. `rpo_ms` measures the window from the start of the
  checkpoint snapshots to the incident. A drill uses restore start as the
  incident by default. Pass `--incident-at-ms <Unix milliseconds>` for a
  recorded incident. Version 2 requires a positive recovery point no later
  than checkpoint creation. Choose a checkpoint completed by the incident
  time. A future incident is refused before any scratch database is created.
  A held restore reports null `rpo_ms` and
  `rpo_met`. A verified restore can miss the 24-hour target.
- A changed file digest, lost storage access, a retired reader credential or a
  newer database migration leaves the restore in `SAFE_HOLD`. Version 1
  checkpoints can be inspected in scratch databases and stay held because
  they lack file content digests. For rollback, select an earlier compatible
  checkpoint, restore it under a fresh drill name, and check for `VERIFIED`
  before admitting writes. Preserve migration history.
- `discard` drops a drill's scratch databases and nothing else.

Exit status: 0 for `VERIFIED`, 2 for any other result, 1 for a refusal or
error. The manifest and report hold no credentials. The operator tool verifies objects in place.

### Measure recovery objectives

Record the incident and actual resumption of writes as Unix milliseconds
from the same clock. Use a new drill name and preserve the original report.
For example, with `INCIDENT_MS` set to the observed incident time, run

```sh
lakespace-dr restore --stack-dir catalog-stack --checkpoint /recovery/cp-1 \
  --name incident1 --incident-at-ms "$INCIDENT_MS"
```

Verify the restored data, resolve holds and follow the deployment's
approval procedure. Once writes have resumed, set `RESUMED_MS` from the
incident log. Run the offline calculation without stack credentials.

```sh
lakespace-dr objectives --checkpoint /recovery/cp-1 --name incident1 \
  --loss host --writes-resumed-at-ms "$RESUMED_MS"
```

Use `host` for a lost host (4 hours) or `service` for a database or store
loss when the host survives (1 hour). The RPO target is 24 hours in both
cases. The objectives report measures `rto_ms` from incident to write
resumption, including provisioning, transfer and verification. Its
`scratch_restore_ms` is the restore command's original `rto_ms`.

A matching verified checkpoint and restore, a recorded incident and
consistent timestamps are required. A drill using the default restore
start cannot establish the full outage. Exit 0 means both targets were
met, 2 means at least one was missed, and 1 indicates unusable evidence
or an error. This command never changes the restore, admits writes or
certifies production readiness. Retain the source timestamps and the
report alongside the deployment and workload evidence.

### Keep a copy off the host

A checkpoint beside the stack is lost with the host. `copy` sends a
`VERIFIED` checkpoint and every warehouse object its inventory names to an
S3-compatible store on another host. `fetch` brings a complete copy back.

```sh
export LAKESPACE_DR_COPY_ACCESS_KEY_ID=... LAKESPACE_DR_COPY_SECRET_ACCESS_KEY=...
export LAKESPACE_DR_COPY_ENDPOINT=https://backup-store.example:9000   # omit for AWS S3
lakespace-dr copy --stack-dir catalog-stack --checkpoint /backups/cp-1 \
  --to s3://lakespace-dr-copies/site-a
lakespace-dr retention --checkpoint /backups/cp-1 --from s3://lakespace-dr-copies/site-a
# After losing the host:
lakespace-dr fetch --from s3://lakespace-dr-copies/site-a --checkpoint-id <ID> \
  --out /recovery/cp-1 --objects /recovery/objects
```

- `copy` refuses a checkpoint that is not `VERIFIED`, or whose files no
  longer match the manifest. It reads each object with the catalog's
  read-only vended credentials and refuses one that changed since the
  checkpoint. It writes the copy under `<ID>/` (objects as
  `<ID>/objects/<sha256>`, so identical content is stored once), then reads
  every piece back from the target and checks its SHA-256. It writes
  `<ID>/manifest.sha256` last, as the mark of a complete copy, and never
  writes over a complete copy. The report (`copy-<ID>.json` beside the
  checkpoint) gives the objects, bytes and `elapsed_ms`.
- `retention` checks the current versions against a trusted local v2 manifest,
  completion marker and inventory. It matches the version ID on HEAD and GET
  and streams the bytes through SHA-256, including the final marker. Grant
  the checking identity read access to objects and their retention metadata.
  Missing headers, a concurrent version change, a digest mismatch or an
  expired lock fails the check. An unlocked copy remains available to `fetch`.
- The retention report gives the latest write, earliest expiry and counts by
  lock mode. Every version must share at least 90 days of coverage from the
  last write. The check allows one extra second for the precision of
  `Last-Modified`. Allow time for uploads when configuring the bucket. For example,
  a 91-day default covers a copy that finishes within one day. Check who can
  bypass GOVERNANCE, verify the store is independent of the host, and retain
  the report with the access review. The command cannot establish those facts.
- `fetch` needs only the copy: it does not read the stack. It refuses a copy
  without the completion mark, then writes the checkpoint files to `--out`
  and the objects to `--objects` as `<bucket>/<key>`, checking every digest
  against the manifest and the inventory. Load the objects into the
  replacement store (for example `mc mirror /recovery/objects/<bucket>/
  <alias>/<bucket>/`), then run `restore --checkpoint /recovery/cp-1`, which
  checks every object again.
- The target's credentials come only from the environment and never reach a
  report or an error. Give them write access to the copy bucket only, and
  set retention and object lock on that bucket in the store itself.

Recovery targets, decided by the owner on 6 December 2026
([W5 R13](../docs/architecture/native-engine/W5_CUTOVER_PLAN.md#recovery-drills-r13)):

- **RPO 24 hours.** Take a checkpoint and its off-host copy every night in
  the maintenance window, with the gateways stopped, and once more before
  every migration or cutover step.
- **RTO 4 hours** after the host is lost (provision the host and the stack,
  `fetch`, reload the objects, `restore`, check for `VERIFIED`, then admit
  writes), and **1 hour** when the host survives and only a database or the
  store is lost.
- **Retention 90 days.** Keep every off-host copy 90 days under object lock
  on the copy bucket.

Confirm both RTO targets with a timed production-size restore through
write resumption.

The CI step **Recover a checkpoint from an off-host copy (W5 R13)** starts
a separate object store server (RustFS) with its own generated credentials as the copy
store. The drill requires rejection of an unlocked control and checks
91-day COMPLIANCE locks on a second copy. It deletes the local
checkpoint and the table's objects, fetches the locked copy, reloads the objects,
restores to `VERIFIED` and reads all 80 orders natively. A damaged object in
the copy store must refuse the fetch, and no output may contain the copy
store's credentials. The job summary records the recovery point gap at
simulated loss and elapsed time through the native read. Writes remain
closed during the drill, so the measurement stops short of full RTO.

The Linux catalog-stack test `independent_copy::restores_checkpoint_and_warehouse_objects_from_an_independent_copy`
copies both dumps, the manifest and its digest, the inventory, and every
inventoried object for one table. It removes the original checkpoint from
tmpfs and deletes those objects from the object store. A fresh restore process checks
the copy on a separate runner filesystem. A damaged Parquet transfer must
produce `SAFE_HOLD`. After repair from the copy, restore must return
`VERIFIED` and a native SQL scan must return all 80 expected orders.

This exercises loss of the checkpoint directory and the fixture table’s
objects on one runner. PostgreSQL, Polaris, the object store and the reader credentials
remain available.

The CI step **Recover native metadata after PostgreSQL service loss** stops
the source PostgreSQL and Polaris containers after a verified checkpoint.
It initializes a PG18 cluster on tmpfs and checks that the cluster identifier
changed and the application tables are absent. After provisioning the existing
logins, it restores both dumps. PostgreSQL must reject an incorrect app
password over TCP, then authenticate the engine app with SCRAM and return
both committed writes.
Restore stays in `SAFE_HOLD` while Polaris is offline.

A new Polaris process connects to the restored catalog database. With the
source containers still stopped, a second scratch restore must return
`VERIFIED`. A fresh native reader resolves the table by name through the
replacement server, checks its UUID, metadata location and snapshot, and
reads all 80 expected orders. The engine writer then appends one order
through the restored catalog and intent store. Fresh reads must return 81
orders at the new head and 80 at the original snapshot. The restored
database must show a third completed write for the fixture.

The drill measures the checkpoint gap and the time from stopping the
sources through these write and read checks. It fails if the gap exceeds
24 hours or the outage exceeds one hour. This measures one table on the
same runner with the original object store, configuration and credentials.
Production traffic stays outside this drill.

The CI step **Recover the Iceberg warehouse after object store loss** takes
an unscoped checkpoint of the two-table fixture and copies the entire warehouse
prefix to the runner. It checks the inventoried files against the checkpoint
digests before stopping the source object store. A different object store process starts
on empty tmpfs at the same endpoint. The drill confirms it has no buckets,
provisions its bucket and storage identity, and requires `SAFE_HOLD` before
uploading any objects.

Recovery uploads the read-only backup and compares every downloaded file on
the replacement with the copy. A verified scratch restore must confirm both
table heads. For each table, LakeSpace’s Iceberg provider resolves its name through
Polaris and binds the requested snapshot. The test checks the binding’s table
UUID, metadata location and snapshot ID, then registers it as `recovered_orders`
in DataFusion. A `SELECT * FROM recovered_orders` must return all 40 expected
historical rows or all 80 expected current rows for that table.
The source object store stays stopped through those reads. PostgreSQL,
the checkpoint, runner disk, images, configuration and credentials survive.
Polaris restarts against its existing catalog. A timed host-loss restore at
production size and historical key recovery remain open.

## Build and check

The toolchain is pinned in `rust-toolchain.toml`; rustup installs it on the
first `cargo` call.

```sh
cd engine
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo deny check            # licenses, sources, bans and RustSec advisories
```

Tests that need the Iceberg Java fixtures or the Polaris + object store test stack
are `#[ignore]`d, so CI runs the rest. `engine/fixtures/` holds the Iceberg
Java 1.12 programs that write the test tables and act as the reference reader
(test-only, never used at runtime). They need a JDK 17:

```sh
fixtures/generate.sh                     # test tables + reference rows in target/fixtures
cargo test --workspace --locked -- --ignored --skip postgres_service_loss:: --skip warehouse_service_loss::
```

The stack tests (`write_append`, `write_distributed`, `write_gate`,
`write_partitioned`) run
against `engine/test-stack/`: Polaris and the RustFS object store as their own Compose project
(`lakespace-engine-test`, ports 29110 and 28191/28192 on 127.0.0.1). It never
touches the LakeSpace `docker` project:

```sh
cd engine/test-stack
./init-env.sh                    # .env: generated secrets + connection settings (mode 600)
docker compose up -d
./bootstrap.sh                   # waits for Polaris, creates the catalog and namespaces
cd .. && cargo test --workspace --locked -- --ignored --test-threads=1 --skip postgres_service_loss:: --skip warehouse_service_loss::
docker compose -f test-stack/compose.yaml down -v   # by project, never the LakeSpace stack
```

Tests read the env file named by `LAKESPACE_ENGINE_TEST_STACK_ENV` (default
`engine/test-stack/.env`). It holds secrets: keep it out of Git and never
print it. CI runs these gates in the `engine-stack` job. The stack is
test-only: Polaris keeps metadata in memory and runs as its bootstrap
principal.

`engine/catalog-stack/` is the production-shaped catalog (M1): Polaris with
PostgreSQL 18 persistence, one Polaris principal per engine function and
credential vending through the object store's STS (RustFS), with its own acceptance script. See
its [README](catalog-stack/README.md). Engine processes use it through
vended storage profiles and hold no storage key; its gate is
`cargo test -p lakespace-iceberg-write --test it -- --ignored vended::` (directory
`LAKESPACE_ENGINE_CATALOG_STACK_DIR`, default `engine/catalog-stack/`).
`LAKESPACE_ENGINE_FIXTURES` and
`LAKESPACE_ENGINE_POLARIS_FIXTURES` point at fixtures in another directory.

CI runs the same commands in the `engine` job of `.github/workflows/ci.yml`
and uploads a CycloneDX SBOM per crate.

## Keep target/ small

Cargo never removes old build units, so `target/` grows with every branch
and dependency change. [cargo-gc](https://github.com/leostera/cargo-gc)
(MIT) runs a Cargo command and then removes the build units, incremental
caches and superseded object files that recent builds no longer use. It
never removes binaries or `target/doc`, and removal only ever costs a
rebuild. Install the pinned commit (Rust 1.89 or newer):

```sh
cargo install --git https://github.com/leostera/cargo-gc \
  --rev 44c187148a2137320196a33d8504b9b00f2fb7af --locked
```

Then put `gc` in front of Cargo commands, or use `scripts/cargo.sh`, which
runs plain Cargo when cargo-gc is missing:

```sh
cargo gc test --workspace --locked
cargo gc clippy --workspace --all-targets --locked -- -D warnings
scripts/cargo.sh test -p lakespace-sql
```

`engine/.cargo/config.toml` sets `[gc]`: `keep = 4` keeps what the last four
builds used (about one fmt, clippy, test and deny cycle), and
`max-size = "6G"` also drops the oldest generations once `target/debug`
passes 6 GiB, never the newest. To reclaim a `target/` that grew before
cargo-gc, run your usual commands through it once, then:

```sh
cargo gc --unused --dry-run   # list what would go
cargo gc --unused             # remove what no cargo gc command used
```

cargo-gc never removes binaries, and every code change links each test
target and binary again under a new hash in `target/debug/deps`; old
copies were most of a grown `target/`. `scripts/cargo.sh` therefore also
keeps only the newest executable of each name there (with its `.dSYM` and
`.d`) after every command, which costs at most a relink. `[profile.dev]` in
`Cargo.toml` keeps line tables only for workspace crates and no debug info
for dependencies, so backtraces keep line numbers and each executable stays
small. Each crate links one integration-test binary (`tests/it/`), not
one per test file. For local builds also set `CARGO_INCREMENTAL=0`, as CI does: the
incremental cache is the next largest directory and speeds up only repeated
edits of one crate.

Good to know:

- Switching to a branch with a different `Cargo.lock` removes what only the
  other lock can use, so switching back rebuilds it. Give a long-lived
  branch its own worktree.
- Building one `target/` with two toolchains removes what the other built on
  each switch; give the second toolchain its own `--target-dir`.
- rust-analyzer's checks run outside cargo-gc, so what only they use ages
  out and is rebuilt when next needed. Set
  `"rust-analyzer.cargo.targetDir": true` to give it its own directory.
- CI does not use cargo-gc: `Swatinem/rust-cache` already prunes the
  workspace's own artifacts before it saves the cache.

## Conformance

`crates/lakespace-sql/conformance/registry.tsv` lists every ADR-002 conformance ID
with its status (`pass`, `frontend` or `pending`), the test file that
proves it and, for an ID that is not `pass`, the lane and wave that closes it
(`A-W1` is Lane A, wave 1; `A-P2` is a phase-2 item). A test keeps the list identical to
[grammar/conformance.md](../docs/architecture/native-engine/grammar/conformance.md).
Print coverage per family with:

```sh
cargo test -p lakespace-sql --test it conformance_registry::coverage_report -- --nocapture
```

The registry has no reason column, so these IDs record why they stay open
here:

- NSQL-VAL-007 (`frontend`, `A-W4`): the `AT`/`BEFORE` and `SAMPLE` halves
  are checked on the plan; the `CHANGES` half waits for streams.
- The grant and policy cases (NSQL-GOV-001..005, NSQL-POL-001..003,
  -007..010) pass in lakespace-gateway's `tests/it/policy_store.rs`, which
  needs PostgreSQL 18 (`engine/scripts/policy-store-pg18.py`, CI's "Engine
  policy store (PostgreSQL 18)" job).

### Distributed build compatibility

The scan envelope identifies the locked Iceberg revision together with the
DataFusion and Ballista versions. When changing that identity, drain running
jobs and replace gateway, scheduler and executors together. Older processes
reject the corrected identity. Roll back the whole group together and
reconcile any pending writes before resubmitting work.
