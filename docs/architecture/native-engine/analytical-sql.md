# Analytical SQL decisions for the native engine

Item 45, reviewed December 2, 2026 against [origin/main at f8b2c3e5](https://github.com/dwickyfp/lakespace/tree/f8b2c3e58e9fdb47e5e761a85e587de08f3eee04).
The [delivery backlog](../production-refactor/DELIVERY_STATUS_AND_QA_BACKLOG.md#native-sql-dialect-delivery-order) owns priority and sequencing.
“Implemented” below means the Rust workspace contains the code and cited test.
The examples are proposed acceptance cases based on code and test inspection. This review ran no SQL.
Product cutover and public dialect documentation have separate gates.

## What the vendor references imply for LakeSpace

These workload and design-goal interpretations are inferences. Each vendor's
reference defines the behavior in its own SQL dialect.

| Dialect | Documented choices | Inferred workload and design goal |
|---|---|---|
| Snowflake SQL | `QUALIFY` can refer to a projected window alias and permits aggregates under its HAVING rules. `FLATTEN` returns keys, paths and array indices, and its outer form preserves a parent with no elements. Dynamic tables take a query and a freshness target. [QUALIFY](https://docs.snowflake.com/en/sql-reference/constructs/qualify), [FLATTEN](https://docs.snowflake.com/en/sql-reference/functions/flatten), [dynamic tables](https://docs.snowflake.com/en/user-guide/dynamic-tables/overview) | An analyst can turn nested events into the latest record per account and keep that result fresh using familiar SELECT expressions. |
| Databricks SQL | `QUALIFY` disallows aggregate functions in its predicate. `posexplode` attaches positions to expanded collection elements. Delta `MERGE` evaluates matched clauses in order and permits multiple matches for unconditional deletion. [QUALIFY](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-qry-select-qualify), [posexplode](https://docs.databricks.com/aws/en/sql/language-manual/functions/posexplode), [MERGE](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into) | An engineer maintaining a lakehouse table can transform incoming collections, resolve change records and apply ordered actions to a transactional target. |
| BigQuery GoogleSQL | A repeated field can hold a parent's children. `UNNEST ... WITH OFFSET` exposes their zero-based positions. `SELECT * EXCEPT` and `REPLACE` project wide records. Bare `BY NAME` requires matching names on both sides. [Nested data](https://docs.cloud.google.com/bigquery/docs/best-practices-performance-nested), [query syntax](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax) | For event analytics, parent-child data can stay together at rest. An analyst can choose when to expand rows and catch accidental schema drift at a set operation. |

## Read decisions and regression cases

Keep ADR-002's Snowflake-inspired grammar, lowercase folding of unquoted
identifiers, exact quoted names and one canonical spelling. The
[grammar](grammar/query.md), [registry at the reviewed SHA](https://github.com/dwickyfp/lakespace/blob/f8b2c3e58e9fdb47e5e761a85e587de08f3eee04/engine/crates/lakespace-sql/conformance/registry.tsv)
and [planner tests](../../../engine/crates/lakespace-sql/tests/it/planner.rs) distinguish the accepted contract from each vendor's defaults.

| Decision | LakeSpace acceptance |
|---|---|
| Adopt window filtering. NSQL-QRY-001 passes for a window in the predicate and for a projected alias. | Given `rev(id,n)` with rows (4,1), (4,3), (6,2), `SELECT id,n FROM rev QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY n DESC)=1 ORDER BY id` yields (4,3), (6,2). A role that can see only n≤2 gets (4,1), (6,2). The filter and mask feed the window. [PR #450](https://github.com/dwickyfp/lakespace/pull/450) covers ranking masked values after a role switch. |
| Adapt tolerant casts. Snowflake restricts the input to strings and limits targets. Databricks distinguishes invalid type pairs from bad values. Google's `SAFE_CAST` still rejects statically impossible casts. [Snowflake](https://docs.snowflake.com/en/sql-reference/functions/try_cast), [Databricks](https://docs.databricks.com/aws/en/sql/language-manual/functions/try_cast), [BigQuery](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/conversion_functions#safe_cast) | NSQL-EXPR-002/003 pass. `SELECT TRY_CAST('17' AS INT), TRY_CAST('x' AS INT), TRY_CAST(70000 AS SMALLINT)` yields (17,NULL,NULL). `SELECT TRY_CAST(raw AS INT) FROM feed` must propagate `LAKESPACE_PERMISSION_DENIED` for denied access or `LAKESPACE_STORAGE_UNAVAILABLE` for an unreadable backing file. Preserve type checking and the canonical `TRY_CAST` hint for `SAFE_CAST`. [Policy test](../../../engine/crates/lakespace-sql/tests/it/policy.rs), [storage test](../../../engine/crates/lakespace-sql/tests/it/try_cast_errors.rs) |
| Adapt nested expansion. NSQL-QRY-010/011 cover lateral and table forms. LakeSpace lowers them to projection and unnest. | Give `events(id,v)` the VARIANT arrays (4,[8,9]), (6,[]) and (7,[null]). `SELECT id,f.index,TO_JSON(f.value) FROM events,LATERAL FLATTEN(INPUT=>v,OUTER=>TRUE) f ORDER BY id,f.index` yields (4,0,'8'), (4,1,'9'), (6,NULL,NULL), (7,0,'null'). Keep the parent ID. The outer fixture retains the empty array in `this`. The two-executor test expands a masked input with both spellings. It checks one `SEQ` per parent within the call across all tasks. Siblings share that number. [Lowering](../../../engine/crates/lakespace-sql/src/plan/flatten.rs), [distributed tests](../../../engine/crates/lakespace-sql/tests/it/distributed/governed.rs), [ADR-002 §6](ADR-002-lakespace-sql-dialect.md#6-implementation-design) |
| Retain name alignment and typed NULL padding (NSQL-QRY-005). Snowflake pads missing fields. GoogleSQL's full outer form pads, while its bare form requires equal name sets. Databricks SQL documents positional operators with equal arity. Defer strict schema checking as a separate design question. [Snowflake set operators](https://docs.snowflake.com/en/sql-reference/operators-query), [GoogleSQL set operations](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax#by_name_or_corresponding), [Databricks set operators](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-qry-select-setops) | `SELECT 4 AS id,7 AS qty UNION ALL BY NAME SELECT 9 AS qty,3 AS tax` produces columns (id,qty,tax) and rows (4,7,NULL), (NULL,9,3) in either order. The [governed cases](../../../engine/crates/lakespace-sql/tests/it/distributed/governed.rs) compare column order, types and rows locally and on two executors, including filtered rows, masked values and refusal on a denied branch. As a negative admission case, `SELECT 1 AS a INTERSECT ALL BY NAME SELECT 1 AS a` must fail before planning. The validator admits plain `INTERSECT` and `EXCEPT`. Only `UNION` accepts `ALL`, `BY NAME` or both. [Admission](../../../engine/crates/lakespace-sql/src/validate.rs) |
| Retain star projection. NSQL-QRY-003/004 already cover modifier order and exclusions. | For `rev(id,n)` above, `SELECT * EXCLUDE (n) FROM rev ORDER BY id` yields one column and rows 4,4,6. Keep LakeSpace's `EXCLUDE` spelling. [Lowering](../../../engine/crates/lakespace-sql/src/plan/lower.rs) |

## Governed writes

**Adapt ordered MERGE, already in v1.** Snowflake lets a session setting
control ambiguous updates. Databricks permits duplicate unconditional deletes.
GoogleSQL documents a runtime error for multiple source matches when a
matched update clause is present and the target is updated or deleted.
LakeSpace requires every target row to match at most one source row, uses the
first applicable clause; `WHEN NOT MATCHED BY SOURCE` updates or deletes the target rows no source row matches.
[Snowflake MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge),
[GoogleSQL MERGE](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/dml-syntax#merge_statement),
[LakeSpace DML and transaction rules](grammar/dml.md)

At this revision the parser admits ordinary `MERGE` and `ALL BY NAME`.
Session `MERGE` binds an equality `ON`, ordered `WHEN MATCHED [AND <condition>]`
clauses (update or delete) and one `WHEN NOT MATCHED [AND <condition>] THEN INSERT`.
Each matched row takes the first clause whose condition holds; a NULL condition
does not hold, and a row no clause takes is left as it is. A matched clause after
one without a condition is a syntax error, and a not-matched condition may read
only the source. The writer applies every clause in one Iceberg commit, CoW or MoR.
NSQL-DML-008, NSQL-DML-009 and NSQL-DML-010 (`ALL BY NAME`) pass through the
gateway, and NSQL-DML-014 checks v3 row lineage after each MERGE action in the
write gate. Conditional clauses inside an explicit transaction, several
`WHEN NOT MATCHED` clauses and `DO NOTHING` remain pending.
[Parser](../../../engine/crates/lakespace-sql/src/parser/statements.rs), [session DML](../../../engine/crates/lakespace-sql/src/plan/dml.rs),
[gateway write hook](../../../engine/crates/lakespace-gateway/src/iceberg_source.rs), [writer](../../../engine/crates/lakespace-iceberg-write/src/merge.rs), [writer tests](../../../engine/crates/lakespace-iceberg-write/tests/it/merge.rs), [lineage gate](../../../engine/crates/lakespace-iceberg-write/tests/it/write_gate.rs)

Use two tables with integer columns `(k,v)` for this gateway acceptance query (NSQL-DML-008).

```sql
MERGE INTO balances t USING delta_rows s ON t.k = s.k
WHEN MATCHED AND s.v = 0 THEN DELETE
WHEN MATCHED THEN UPDATE SET v = s.v
WHEN NOT MATCHED THEN INSERT (k,v) VALUES (s.k,s.v);
```

- Start with target (1,10),(2,20),(NULL,5) and source (1,11),(2,0),(3,30),(NULL,6). Expect (1,11),(3,30),(NULL,5),(NULL,6) in one committed snapshot. A second visible source row with k=1 must instead give SQLSTATE 21000 and preserve all original rows and the snapshot. Apply the same rule to a delete-only match.
- For NSQL-DML-010, give the target one additional column `unit` with write default 5. With source columns ordered `(v,k)`, `WHEN MATCHED THEN UPDATE ALL BY NAME` must preserve the existing unit. `WHEN NOT MATCHED THEN INSERT ALL BY NAME` must put 5 in unit. Reject a source column without a target before either action writes. The parser carries the forms as the upstream wildcard actions and refuses a written `UPDATE SET *` or `INSERT *` with the LakeSpace spelling as its hint; the session binds source columns to target columns by name with the explicit form's privilege and type checks. [Gateway test](../../../engine/crates/lakespace-gateway/tests/it/binary.rs), [session tests](../../../engine/crates/lakespace-sql/tests/it/dml/merge_by_name.rs)
- Check every requested action privilege even for an empty source. A caller denied UPDATE gets `LAKESPACE_PERMISSION_DENIED` before dispatch. Source filters and masks apply before computing matches. Lane C must define target write visibility and authorize it before filtered or masked target mutations are admitted. The current privilege hook has INSERT and DELETE. [Policy hook](../../../engine/crates/lakespace-sql/src/plan/policy.rs)
- For two insert-only merges of (7,70) bound to the same empty target, gate the original match snapshot. After the first commit, expect a serialization conflict (40001) for the stale writer, or zero inserts on a newly authorized transaction against the changed snapshot. Exactly one (7,70) survives. The writer tests cover a concurrent update of a matched row and two writers inserting the same absent key. [Matched-row conflicts](../../../engine/crates/lakespace-iceberg-write/tests/it/conflicts.rs), [absent-key race](../../../engine/crates/lakespace-iceberg-write/tests/it/merge/recovery.rs)
- The storage recovery tests interrupt a MERGE before dispatch and after the catalog accepts it. A second writer advances the table. Recovery checks the original intent and its transaction marker in snapshot history before deciding whether the match set is stale. Expect one effective commit, or `LAKESPACE_COMMIT_OUTCOME_UNKNOWN` (08007) until resolution by query ID. Within an explicit one-target transaction, a statement error aborts it, DDL cannot implicitly commit it, and rollback leaves the pre-transaction rows. Session DML currently serves autocommit only. [Coordinator](../../../engine/crates/lakespace-iceberg-write/src/txn.rs), [commit gate](../../../engine/crates/lakespace-iceberg-write/tests/it/commit_gate.rs)

## Historical and incremental reads

Adopt point-in-time reads using Iceberg snapshot identity. Snowflake exposes
`AT/BEFORE`, Databricks lets a reader choose a Delta version, and BigQuery
uses a timestamp expression after `FOR SYSTEM_TIME AS OF`. LakeSpace snapshot,
timestamp and expiry cases already pass (NSQL-TT-001/002/003/005). With
retained snapshots 81 and 82 holding v=10 and v=11, respectively,
`SELECT v FROM prices BEFORE (SNAPSHOT=>82)` should return 10 when 81
is its parent. For an expired point expect `LAKESPACE_SNAPSHOT_EXPIRED` and for
a denied table expect `LAKESPACE_PERMISSION_DENIED` before history lookup. Query-ID
travel uses the recorded Iceberg snapshot of a successful, visible query
(TT-004). The [TT-008 Flight case](../../../engine/crates/lakespace-gateway/tests/it/binary.rs)
pins a `MERGE` source before an update from 10 to 11. The unrestricted
writer reads 10. A second writer uses its earlier query ID with a new
role that permits only rows where the original value is 10 and masks that
value to 77. The test checks the target rows and snapshot ID after each
denied, invisible or expired request.
[Travel implementation](../../../engine/crates/lakespace-sql/src/plan/travel.rs), [travel tests](../../../engine/crates/lakespace-sql/tests/it/travel.rs),
[Snowflake](https://docs.snowflake.com/en/sql-reference/constructs/at-before), [Databricks](https://docs.databricks.com/aws/en/tables/history), [BigQuery](https://docs.cloud.google.com/bigquery/docs/reference/standard-sql/query-syntax#for_system_time_as_of)

Track incremental analytics in the existing M5 pipeline work. Native streams,
consuming INSERT and task graphs have merged. SQL `CHANGES` reads the change
reader's history (TT-006/007). For a tracked
table with one insert of k=4 between retained snapshots 81 and 82,
`SELECT k FROM prices CHANGES (MODE=>APPEND_ONLY) AT (SNAPSHOT=>81) END (SNAPSHOT=>82)`
yields just 4. Repeating the read must preserve that range. For M5-007,
compare refreshed rows to full recomputation at the same source snapshots
before accepting each incremental operator. [Change reader](../../../engine/crates/lakespace-iceberg-write/src/changes.rs), [stream consumption #439](https://github.com/dwickyfp/lakespace/pull/439), [task graphs #447](https://github.com/dwickyfp/lakespace/pull/447)

At the review revision, [#448](https://github.com/dwickyfp/lakespace/pull/448) had
merged quoted CTE binding and [#449](https://github.com/dwickyfp/lakespace/pull/449) had
merged restore checks for stream cursors and sink receipts. Open [#450](https://github.com/dwickyfp/lakespace/pull/450)
adds the role-aware window test, [#437](https://github.com/dwickyfp/lakespace/pull/437)
covers column defaults on ALTER, and [#451](https://github.com/dwickyfp/lakespace/pull/451)
adds a fenced full-refresh writer. That writer still needs SQL admission and
governed gateway publication. A MERGE that inserts
omitted columns still needs its own write-default test. Apply the
[registry gate](../../../engine/crates/lakespace-sql/tests/it/conformance_registry.rs)
per ID and verify results and error codes locally and over Ballista before
advertising support under [ADR-002](ADR-002-lakespace-sql-dialect.md).

## P1 local verification

The 30 December 2026 run used `feat/p1-sql-correctness` based on `15390af`,
Rust 1.100.1 and the locked engine dependencies. The local gateway and
Ballista worker processes shared one isolated host with Polaris and RustFS.
The policy store ran on a disposable PostgreSQL 18 TLS instance. Production
validation and NSQL-QRY-019 were outside that run.

- Engine checks included `cargo fmt --all --check`, `scripts/check-test-layout.sh`,
  `cargo clippy --workspace --all-targets --locked -- -D warnings`,
  `cargo test --workspace --locked` and `cargo deny check`. The standard run
  passed 1,082 tests with zero failures. Its 188 ignored cases are excluded
  from the pass count. The relevant stack runs are reported separately.
- The [three governed query tests](../../../engine/crates/lakespace-sql/tests/it/distributed/governed.rs)
  passed three consecutive runs with two in-process executors. The registry
  remained at 224 pass, nine frontend and one pending.
- The Flight tests in `binary::iceberg_stack` for vended credentials and
  write privileges and `binary::distributed::reads_run_on_a_cluster_of_worker_processes`
  passed three consecutive runs on the local stack. The worker case requires
  scans by both executors across 32 files with eight million rows, checks
  the masked children of 32 visible parents, then tests executor join and
  scheduler replacement.
- `engine/scripts/policy-store-pg18.py` passed 11 tests. Fourteen metadata
  role cases and 11 sign-in, application and privilege tests passed. Six
  gateway tests included the SQL documentation scripts, worksheet and
  function cases. Both documentation test files passed all 15 tests.
- Backend unit and eval suites passed 12,152 and 400 tests respectively
  without the gateway (eight expected unit failures). The gateway subsets
  passed 458 and 44. The 90 expected caller-session failures matched P0
  by test name. Another 23 marked for expected failure passed.
  The agent scorecard passed 190 checks in 54 scenarios. Its offline
  metadata-audit warnings also occurred on P0. Application mypy passed.

The initial planner test exhausted its default thread stack. It now uses
the same 16 MiB stack as the other debug planner tests. Two runs with separate
processes reproduced a Flight failure after the in-process suite passed. Flight
rejected a `UNION ALL BY NAME` batch with a different schema, and the
executor could not decode `make_array`. The worker now uses DataFusion's
default session registry. The cluster client checks column names and types
and reuses the Arrow arrays under the advertised schema, with null checks.
The Flight regression checks worker scan evidence and detects local retry.

For a local cost check, one Arrow batch held 8,192 consecutive INT values
from zero. The same session alternated `SUM(f.index)` and `SUM(f.seq)` over
`LATERAL FLATTEN(input => ARRAY_CONSTRUCT(b.x, b.x + 1)) f`. Each of three
runs discarded one warm-up per query and timed nine calls to `collect` per
query. Median times across 27 samples were 112.4 ms (72,887 parents/s)
and 115.9 ms (70,655 parents/s), respectively. The harness checked the
sums after switching from an incorrect fixed INT64 downcast to Arrow
value formatting. These debug-build timings include planning and execution
on a single host. They do not measure distributed shuffle cost or predict
production throughput.


## Semantic view resolution

NSQL-QRY-019 uses the [SQL grammar](grammar/query.md#34-semantic-view-query)
and the existing publication workflow. Apply metadata migration 0146 before
rolling out the application. Configure the gateway's `semantic_views.endpoint`
with the private web base URL and `semantic_views.token` with an environment
or file reference. The deployment bootstrap supplies the existing internal
application endpoint and token. Managed catalogs need the engine object store
and writer configuration for stable IDs.

1. Publication calls the Flight action `BindSemanticSources` in the publisher's
   session. The gateway checks SELECT for all sources and returns their object
   IDs. PostgreSQL stores the map on the version as it becomes active. The
   import function uses the same transition. A restored bound version must
   retain its source IDs. Legacy versions have no reliable identity evidence.
   Review and publish a new version to enable SQL for them. Rolling back 0146
   removes bindings, so retain a backup and revert the application first.
2. The gateway calls the private FastAPI route
   `POST /api/v1/internal/semantic-views/resolve` with the signed-in user,
   active role and qualified name. The app checks visibility, entity metadata,
   active version, validation fingerprint and binding completeness under the
   caller's metadata scope. An absent, hidden or unbound model has the same
   unavailable result. A timeout or invalid response stops planning.
3. The gateway follows each live ID through renames and checks the IDs of the
   current names again under the reader's policy. A new table at an old name
   cannot take over. Every source needs access, even when its columns do not
   appear in the result. The [Rust planner](../../../engine/crates/lakespace-sql/src/plan/semantic.rs)
   expands the model into a derived relation before ordinary view expansion,
   row filters, masks, optimization and worker dispatch. The resolver receives
   no SQL text or data rows. Each new statement resolves again. Explore and
   agent execution still compile the original source names. They check
   bound versions for changed identities and require review and republication
   when those names now identify other objects.
4. The planner checks the catalog model's own rules: public additive metrics
   of column arithmetic and SUM, COUNT, MIN, MAX and AVG, each metric's
   allowed and non-additive dimensions, and a WHERE of dimensions and
   parameters. It then builds a semantic plan and compiles it with the
   engine's semantic compiler (`lakespace_sql::semantic_compile`, the same
   rules as `CompileSemanticPlan`): a path only follows a relationship to the
   side with one row per key (many-to-one forward, one-to-many backward,
   one-to-one either way), two such paths to one dataset of any length are
   ambiguous, and metrics of several base datasets are aggregated alone and
   joined on the requested dimensions. Without a metric, the query starts at
   the first requested dataset from which one path reaches the others and
   returns distinct rows. The WHERE stays an AST node: it is added to the
   compiled row-level SELECT, so it needs metrics of one base dataset.
   Unknown cardinality cannot establish a safe path. Model owners must
   validate the declared grain against their data.

### P2 local verification

The 30 December 2026 run used `feat/p2-semantic-view-sql` from `b3045d4`,
Rust 1.100.1 and locked dependencies on one isolated host with Polaris,
RustFS, Ballista processes and disposable PostgreSQL 18 over TLS. No
deployment, cross-host benchmark or production validation is implied.

- `cargo test --workspace --locked --offline -- --test-threads=2` passed
  1,090 tests and ignored 188. The [registry](../../../engine/crates/lakespace-sql/conformance/registry.tsv)
  now records 225 pass, nine frontend and zero pending. Formatting, test layout,
  Clippy with warnings denied, dependency checks and Compose validation passed.
  The Compose check used an ephemeral sandbox key after the local environment
  lacked one. Clippy initially flagged a redundant unit expression and validator
  helper placement. Both were fixed before rebuilding the workspace.
- The [two-executor test](../../../engine/crates/lakespace-gateway/tests/it/binary/distributed.rs)
  supplied model metadata over a loopback HTTP fixture. The gateway bound real
  source IDs. Both executors scanned the governed source in the 32-file,
  eight-million-row workload. The role saw only its region and the masked
  quantity total. The test checked the worker trace for local fallback.
- The [Ossie example](../../../backend/tests/integration/test_docs_examples_stack.py)
  ran with the real FastAPI route and the gateway policy store. Flight,
  worksheet and a notebook token on the TLS MySQL proxy returned north 40.00
  and south 40.50. A second role saw one masked group totaling 55.50 after
  the policies took effect. The test also checked schema denial, SELECT
  revocation, rename, old-name replacement and deletion of the original.
- PostgreSQL tests passed 61 intelligence/import cases, nine reference and
  seven workspace/author cases. The reference suite initially refused to
  share an occupied fixture. The serial rerun passed. The gateway also
  passed 11 policy store and 11 role, listing and ownership cases.
- The standalone agent scorecard passed 190 checks in 54 scenarios with
  the existing offline audit warnings. The eval suite passed 400 cases.
  With the gateway, 458 unit and 44 eval cases passed. All 90 expected
  failures matched the P1 list by name and another 23 marked cases passed.
  Changed-file Ruff, application mypy, adapter checks and the generated
  grammar check passed. The first unit run caught a stale assistant grammar.
  It was regenerated from the amended grammar and checked again.
- The 15 documentation tests passed. A local headless Chromium run
  verified both the example and its accompanying text on the Ossie page.

The full backend rerun passed 12,167 tests with eight expected failures
and 73% combined line and branch coverage. It deselected 555 gateway
cases, accounted for separately above. The two additional Iceberg stack
tests passed for vended credentials and single-snapshot writes. The broader
gateway run passed 36 integration cases, including the SQL, stage, Iceberg
and task examples and MySQL transaction cleanup. The one deselected
metadata-dependent Ossie example passed separately on the final build.
The dedicated PostgreSQL fixture and its volume were removed after testing.

The [logical planning measurement](../../../engine/crates/lakespace-sql/tests/it/semantic.rs)
used a debug build, an in-memory resolver and an equivalent explicit
left join with grouping. Each of three runs timed 50 plans per form after
five warm-ups. The median of each run was 2.05–2.13 ms for SEMANTIC_VIEW
and 1.36–1.41 ms for the explicit join. Their p95 ranges were 2.56–2.92 ms
and 1.61–1.77 ms respectively. During a separate run under compiler load,
p95 reached 27.46 ms and 5.68 ms. These timings exclude HTTP, catalog I/O
and query execution. The single-host cluster test verifies work placement.
Its ordinary aggregate took a median 3.34 s on the gateway alone and
3.92 s on two workers under concurrent test load. It provides no evidence
of a throughput gain.
