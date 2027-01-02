# ADR-002: LakeSpace SQL dialect

- Status: accepted. The owner accepted all nine recommendations (Q1 to Q9) on
  2026-11-30. The engine's SQL frontend, `engine/crates/lakespace-sql`,
  implements the dialect.
- Amended by [ADR-003](ADR-003-access-protocol-platform.md) (2026-11-30): the
  LakeSpace policy engine evaluates row access and masking policies in the
  planner. The gateway governs from the PostgreSQL policy store
  ([POLICY_STORE.md](POLICY_STORE.md)): `GRANT`, `REVOKE` and the row access
  and masking policy statements are recorded there.
- Amended 2026-12-01 (M4-009): table maintenance (`ALTER TABLE ... OPTIMIZE`,
  `EXPIRE SNAPSHOTS`, `REMOVE ORPHAN FILES`, `REWRITE MANIFESTS`, `DRY RUN`)
  and `SHOW TABLE HEALTH` move from v1.x to v1. The owner lists `ALTER TABLE
  OPTIMIZE` and `EXPIRE SNAPSHOTS` as part of the LakeSpace dialect, and the engine
  ships its maintenance (M4) with v1; the statements run as maintenance jobs,
  with `OPERATE` for destructive actions and `ALTER` for the others
  ([maintenance.md](grammar/maintenance.md)). Approved by the coordinator.
- Date: 2026-11-30.
- Scope: the public SQL language of the Rust SQL frontend decided in
  [ADR-001](ADR-001-engine-strategy.md) (Q4, Q12, Q13): lexical rules,
  grammar, types, functions, errors, the parser design and conformance tests.
- Inputs: the dialect research, the dialect proposal, the parser coverage
  measurement and its [evidence](sql-dialect-evidence/README.md), and the
  draft SQL language spec [NOVA-SQL-002](source/NOVA_SQL_LANGUAGE_SPEC.md). <!-- rebrand-r8: keep (file name of the verbatim source spec) -->
- Grammar: [grammar/](grammar/README.md).

## Ringkasan (Bahasa Indonesia)

LakeSpace membangun dialek SQL sendiri untuk engine Rust (DataFusion/Ballista,
sqlparser-rs) dengan tabel Iceberg v3. Dialek ini **terinspirasi** Snowflake
SQL (pola statement yang rapi dan seragam), tetapi **tidak mengklaim
kompatibel**.

Keputusan owner (2026-11-30), semuanya sesuai rekomendasi:

| # | Keputusan |
|---|---|
| Q1 | Identifier tanpa kutip di-fold ke **huruf kecil**. |
| Q2 | **Terinspirasi** Snowflake, **tanpa klaim kompatibilitas**. |
| Q3 | **Satu ejaan** per tipe dan fungsi. Sinonim = error dengan hint ejaan yang benar. |
| Q4 | Transaksi **ketat**: DDL di dalam transaksi = error, statement gagal meng-abort transaksi, satu tabel target. |
| Q5 | Row access dan masking policy = `CASE` atas `CURRENT_ROLE()`, ditegakkan oleh policy engine LakeSpace. Bentuk lain ditolak. |
| Q6 | Tag dan tag-based masking di **fase 2**. |
| Q7 | Schema default **`public`**. |
| Q8 | Maintenance memakai `ALTER TABLE t OPTIMIZE` / `EXPIRE SNAPSHOTS`. |
| Q9 | **Tinjauan legal** sebelum materi publik apa pun. |

Isi dokumen:

1. **Keputusan dan alasannya** (§1), plus 13 prinsip desain.
2. **Grammar EBNF lengkap** per family di folder [grammar/](grammar/README.md):
   DDL, query, DML dan transaksi, stage/stream/task/dynamic table, governance,
   maintenance.
3. **Sistem tipe** yang dipetakan ke Iceberg v3 dan Arrow (§3). `VARIANT` =
   tipe variant Iceberg v3; `TIMESTAMP(9)` = `timestamp_ns`.
4. **Daftar nama fungsi kanonik** beserta sinonim yang ditolak (§4).
5. **Gaya pesan error**: kode stabil + SQLSTATE + baris:kolom + hint (§5).
6. **Desain implementasi** (§6): `LakeSpaceParser`/`LakeSpaceDialect` membungkus
   `SnowflakeDialect` milik sqlparser-rs **tanpa fork**, lalu **validator AST
   berbasis allowlist sebelum planning**. Validator ini wajib karena DataFusion
   55.3 terbukti diam-diam membuang `AT/BEFORE`, `CHANGES`, `SAMPLE` dan
   `CONNECT BY` (query time travel mengembalikan data terkini tanpa error).
   Lowering memakai hook DataFusion `ExprPlanner`, `TypePlanner` dan
   `RelationPlanner`.
7. **Daftar ID tes konformansi** per family di
   [grammar/conformance.md](grammar/conformance.md).

Fase: v1 (gate M0–M3) mencakup statement umum, query, DML, transaksi satu
tabel, time travel `AT/BEFORE`, tipe tanpa geo, `GRANT/REVOKE` dan maintenance
(dipindah ke v1 bersama M4-009). SQL task, task graph dan stream dilayani di v1. v1.x (M5) menambah dynamic
table, pipe, `COPY INTO`, `UNDROP` dan policy. `PIVOT/UNPIVOT` dipindah ke v1
pada 2026-12-01. `ASOF JOIN` tersedia di v1 untuk eksekusi satu node. Fase 2: tag, secure view, `CLONE`,
`CREATE OR ALTER`.

Dokumen ini ditulis sendiri. Tidak ada teks dokumentasi Snowflake yang
disalin atau diterjemahkan; sumber hanya dirujuk lewat tautan.

## Context

[ADR-001](ADR-001-engine-strategy.md) decided that LakeSpace owns its engine (Q1),
that the engine and the SQL layer are Rust (Q12), that the SQL frontend lives
inside the engine (Q13), that LakeSpace builds its own dialect modelled on
Snowflake SQL (Q4), and that managed tables use Iceberg format v3 (Q14). It
left the syntax and semantics to a separate proposal.

The research for that proposal found:

- What makes the reference dialect pleasant is a small set of patterns, not
  its keywords: one statement shape for every object kind, symmetric
  `SET`/`UNSET`, atomic `OR REPLACE`, and uniform `SHOW`/`DESCRIBE`/`USE`.
- The reference dialect also has inconsistencies LakeSpace should not copy: object
  names written as strings, durations as free-form strings, two syntaxes for
  one feature, type and function aliases everywhere, `INT` meaning
  `NUMBER(38,0)`, `TIMESTAMP` whose meaning depends on a session parameter,
  `UPDATE` that is nondeterministic by default while `MERGE` errors, and DDL
  that commits an open transaction implicitly.
- `sqlparser` with `SnowflakeDialect` parses 99 of 126 corpus statements on
  0.64.0 (98 on 0.62.0, the version DataFusion 55 pins). Five parsed
  statements lose their meaning, and DataFusion 55.3 drops five clauses
  without an error ([evidence](sql-dialect-evidence/README.md)).
- Row access and masking policies can be stored and ranked per role only if
  their body is restricted to a per-role decision.
- The reference vendor's site terms protect its name and forbid derivative
  works of its site materials, so LakeSpace must not claim compatibility or reuse
  its documentation text.

## 1. Decisions

The owner accepted every recommendation on 2026-11-30:

| # | Question | Decision | Rationale |
|---|---|---|---|
| Q1 | Case folding of unquoted identifiers | **Fold to lowercase.** Quoted identifiers are exact and case-sensitive. | Matches NOVA-SQL-002 §2, DataFusion's default identifier normalization (no extra code) and Iceberg catalogs, which store lowercase names. Uppercase folding would need LakeSpace's own folding in the binder and still conflict with Iceberg catalogs. |
| Q2 | Relation to the reference dialect | **Inspired by it, with no claim of compatibility.** LakeSpace deviates on purpose where the reference is inconsistent. | A compatible subset or a clone would inherit the inconsistencies listed above and carry trademark and documentation risk. LakeSpace's users get a cleaner language; no migration promise is made. |
| Q3 | Spelling of types and functions | **One spelling for each type, function and keyword. A synonym is an error with a hint naming the canonical spelling** (`LAKESPACE_SYNONYM_NOT_ALLOWED`). | One spelling makes queries, documentation, autocomplete and AI-generated SQL consistent. The hint keeps the cost of a habit from another dialect to one edit. |
| Q4 | Transaction rules | **Strict:** DDL inside a transaction is an error, a failed statement aborts the transaction, and a transaction writes one target table. | No implicit commit and no partial commit. Multi-table atomic commit is not in the initial engine scope and must not be faked. |
| Q5 | Form of SQL policies | **Row access and masking policies are a `CASE` on `CURRENT_ROLE()`, enforced by the LakeSpace policy engine. Any other body is rejected.** | The policy store stays the only policy store and decision point (root contract). A per-role `CASE` decomposes exactly into per-role row filters and column masks; a free-form body would need a general policy evaluator. |
| Q6 | Tags and tag-based masking | **Phase 2.** The syntax is reserved and rejected until then. | Needs a tag service and tag synchronization, which are new components. |
| Q7 | Default schema | **`public`.** | `default` is a reserved SQL keyword and must be quoted in many positions. |
| Q8 | Maintenance statements | **`ALTER TABLE t OPTIMIZE` and `ALTER TABLE t EXPIRE SNAPSHOTS`.** | Follows the one-statement-shape principle (P1) instead of adding top-level verbs. |
| Q9 | Legal review | **Required before any public material** about the dialect: its name, documentation, marketing and the degree of grammar similarity. | The research is not legal advice. |

Consequences:

1. The grammar in [grammar/](grammar/README.md) is the normative target for
   the Rust SQL frontend. Where it conflicts with the draft NOVA-SQL-002, this
   ADR wins. NOVA-SQL-002 §3 (types) is replaced by
   §3 below for Iceberg v3, including `VARIANT` in place of the spec's `JSON`
   type.
2. There is no compatibility layer for another dialect: no shim, no rewrite,
   no compatibility report and no conversion tool. NOVA-SQL-002 §4
   `compatibility.json` and gate LANG-006's migration corpus are dropped;
   LANG-006 keeps only error and metadata conformance.
3. The engine's SQL frontend is the only parser in the product path; the app
   has no SQL grammar.
4. Product documentation for the dialect is written independently from the
   grammar and LakeSpace's own behavior, and published only after the Q9 review.
5. A feature is advertised (`/docs`, Studio autocomplete, the assistant's
   capability list) only when its conformance cases pass. A phase-2 form is
   never shown as available.

### Design principles

| # | Principle | Deliberate difference from the reference dialect |
|---|---|---|
| P1 | One shape for every object: `VERB KIND name [structural clauses] [properties] [AS body]`. | None; this is the pattern adopted. |
| P2 | Structural clauses never take `=`; scalar properties always take `KEY = value`. | The reference mixes both forms. |
| P3 | Object names are always identifiers, bound to object IDs at compile time; never strings. | The reference takes some object names as strings. |
| P4 | Typed values: durations (`5 MINUTES`), bare enum keywords, booleans, numbers, strings, lists and nested properties. | The reference writes durations as free-form strings. |
| P5 | `SET` and `UNSET` are symmetric for every property; an unknown property is an error. | None. |
| P6 | One spelling per concept (Q3). | The reference has many aliases. |
| P7 | Explicit over implicit: `WITH RECURSIVE` required, nondeterministic DML is an error, no implicit commit, an unsupported clause is an error and never ignored. | The reference makes `RECURSIVE` optional, allows nondeterministic `UPDATE` and commits on DDL. |
| P8 | Statement meaning never depends on a session parameter. Sessions set only role, database, schema, time zone, query tag, timeout and display formats. | The reference has parameters that change type mapping, identifier matching and determinism checks. |
| P9 | Unquoted identifiers fold to lowercase (Q1). | The reference folds to uppercase. |
| P10 | Everything is discoverable with SQL: `SHOW <kinds>` returns the `information_schema` view with the same snake_case columns, and nothing is truncated silently. | The reference's `SHOW` columns and identifiers use different cases, and output has a fixed row cap. |
| P11 | One active role; the policy engine enforces governance. | No secondary roles. |
| P12 | Iceberg-native: `CREATE TABLE` creates a managed Iceberg v3 table; time travel is snapshot-based. | The reference has a separate Iceberg table kind. |
| P13 | Errors are actionable: stable code, SQLSTATE, line and column, and a hint. | — |

## 2. Grammar

The full EBNF is in [grammar/](grammar/README.md), one file per family. Each
production is tagged with its phase; a later-phase form is parsed and
rejected, never ignored.

| Family | File | v1 | v1.x | Phase 2 and later |
|---|---|---|---|---|
| Lexical, names, values | [README](grammar/README.md) | All | — | — |
| Common forms: `CREATE [OR REPLACE] / IF NOT EXISTS`, `ALTER SET/UNSET/RENAME`, `DROP` | [ddl.md](grammar/ddl.md) §1 | All | `UNDROP` | `CREATE OR ALTER` |
| Database, schema, table, view | [ddl.md](grammar/ddl.md) §2–4 | All except below | Linked database | `CLONE`, `SWAP WITH`, `SECURE VIEW` |
| Connection, model, semantic view | [ddl.md](grammar/ddl.md) §5–6 | — | Connection, model | Semantic view |
| `SHOW`, `DESCRIBE`, `USE`, session, `EXPLAIN` | [ddl.md](grammar/ddl.md) §7–9 | All | — | — |
| Query: `QUALIFY`, `GROUP BY ALL`, `* EXCLUDE/REPLACE/RENAME/ILIKE`, `UNION BY NAME`, `::`, `TRY_CAST`, variant paths, `LATERAL FLATTEN`, `SAMPLE`, `AT/BEFORE`, `CHANGES`, `PIVOT/UNPIVOT`, single-node `ASOF JOIN` | [query.md](grammar/query.md) | All | — | `SEMANTIC_VIEW`; `MATCH_RECOGNIZE` (P3) |
| DML: `INSERT [OVERWRITE]`, `UPDATE ... FROM`, `DELETE ... USING`, `MERGE` | [dml.md](grammar/dml.md) §1–4 | All | — | `INSERT ALL/FIRST`, `NOT MATCHED BY SOURCE` |
| Transactions | [dml.md](grammar/dml.md) §5 | All | Stream offsets in a transaction | Multi-table |
| Stage, `COPY INTO`, pipe | [pipelines.md](grammar/pipelines.md) §1–3 | Stage, file reads | `COPY INTO`, pipe | Named file format |
| Stream, task, dynamic table | [pipelines.md](grammar/pipelines.md) §4–6 | — | All | — |
| Roles, users, grants | [governance.md](grammar/governance.md) §1–2 | All | — | — |
| Row access and masking policies | [governance.md](grammar/governance.md) §3–4 | — | All | — |
| Tags, secure view | [governance.md](grammar/governance.md) §5–6 | — | — | All |
| Maintenance | [maintenance.md](grammar/maintenance.md) | All (moved from v1.x with M4-009) | — | — |

A few examples in the new dialect:

```sql
CREATE TABLE sales.public.orders (
  order_id    BIGINT NOT NULL,
  customer_id BIGINT,
  amount      DECIMAL(18,2),
  payload     VARIANT,
  ordered_at  TIMESTAMPTZ
)
PARTITION BY (DAY(ordered_at))
CLUSTER BY (customer_id)
RETENTION = 7 DAYS
COMMENT = 'One row per order';

SELECT * EXCLUDE (payload)
FROM orders AT (TIMESTAMP => TIMESTAMPTZ '2026-11-30 08:00:00+07:00')
QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY ordered_at DESC) = 1;

CREATE TASK sales.public.load_audit
  WHEN STREAM orders_changes HAS DATA
  SCHEDULE = EVERY 5 MINUTES
  AS INSERT INTO order_audit SELECT * FROM orders_changes;

CREATE MASKING POLICY email_mask
  ON (val VARCHAR)
  AS CASE
       WHEN CURRENT_ROLE() IN (accountadmin, support) THEN val
       ELSE MASK_SHAPE(val)
     END;

ALTER TABLE orders EXPIRE SNAPSHOTS OLDER THAN 30 DAYS DRY RUN;
```

## 3. Type system

One spelling per type. Every type maps to one Arrow type at runtime and one
Iceberg v3 type in managed tables
([Iceberg spec](https://iceberg.apache.org/spec/),
[Arrow canonical extensions](https://arrow.apache.org/docs/format/CanonicalExtensions.html)).

| LakeSpace type | Arrow | Iceberg v3 | Rules |
|---|---|---|---|
| `BOOLEAN` | Boolean | `boolean` | Three-valued logic. |
| `SMALLINT` | Int16 | `int` | Iceberg has no 16-bit type; LakeSpace records the declared type and checks the range on write. |
| `INT` | Int32 | `int` | Fixed width. Overflow is `LAKESPACE_NUMERIC_OUT_OF_RANGE`, never a wrap. |
| `BIGINT` | Int64 | `long` | As `INT`. |
| `DECIMAL(p,s)` | Decimal128(p,s) | `decimal(p,s)`, p ≤ 38 | Precision and scale are required. Casts round half away from zero at the target scale, then check overflow. |
| `REAL` | Float32 | `float` | NaN sorts after every number and equals itself in grouping, joins and `DISTINCT`; documented, not hidden. |
| `DOUBLE` | Float64 | `double` | As `REAL`. |
| `VARCHAR` / `VARCHAR(n)` | Utf8 (Utf8View at runtime) | `string` | UTF-8, binary code point comparison. `n` is stored in LakeSpace metadata and enforced on write. |
| `BINARY` | Binary | `binary` | Byte comparison. External `fixed(L)` columns read as `BINARY`. |
| `DATE` | Date32 | `date` | |
| `TIME` | Time64(µs) | `time` | Microseconds; Iceberg has no nanosecond time. |
| `TIMESTAMP` | Timestamp(µs, none) | `timestamp` | Wall-clock date and time, no time zone. Its meaning never depends on a session parameter. |
| `TIMESTAMP(9)` | Timestamp(ns, none) | `timestamp_ns` | v3 type. |
| `TIMESTAMPTZ` | Timestamp(µs, "UTC") | `timestamptz` | An instant stored in UTC, shown in the session time zone. The source offset is not kept. |
| `TIMESTAMPTZ(9)` | Timestamp(ns, "UTC") | `timestamptz_ns` | v3 type. |
| `UUID` | FixedSizeBinary(16) + `arrow.uuid` | `uuid` | |
| `ARRAY(T)` | List | `list` | Element type is required; element nullability is tracked. |
| `MAP(K, V)` | Map | `map` | Keys are non-null; a duplicate key on write is an error. |
| `STRUCT(name T, ...)` | Struct | `struct` | Fields evolve by field ID, not by name. |
| `VARIANT` | `arrow.parquet.variant` (metadata and value, optionally shredded) | `variant` | v3 type. SQL `NULL` and variant null are different values. Must default to null in Iceberg. LakeSpace writes it unshredded, as a Parquet `VARIANT` group (NSQL-TYPE-009). A value written to a `VARIANT` column becomes a variant, as a cast to `VARIANT` would make it. |
| `GEOGRAPHY` | Binary (WKB) + `lakespace.type` = `GEOGRAPHY` | `binary`, declared in `lakespace.declared-types` | WGS 84 longitude and latitude. Every write checks that the bytes are WKB with longitude in -180..180 and latitude in -90..90 (NSQL-FN-009). Functions: [query.md §3.5](grammar/query.md#35-geography-functions-v1). |
| `GEOMETRY` | WKB | `geometry` | Phase 3; rejected with a hint to use `GEOGRAPHY`. |
| `VECTOR(FLOAT, n)`, `VECTOR(INT, n)` | List(Float32) or List(Int32) + `lakespace.type` | `list<float>`, `list<int>`, declared in `lakespace.declared-types` | Exactly `n` elements (1 to 4096), none `NULL`, checked on every write (NSQL-TYPE-015). Functions: [query.md §3.6](grammar/query.md#36-vectors-v1). |
| `INTERVAL` | Interval | — | Expressions only (durations and date arithmetic); not a column type. |

Iceberg v3 features that surface in the dialect:

- **Default values.** `DEFAULT` on a column is the Iceberg `write-default`;
  `ADD COLUMN ... DEFAULT` also sets `initial-default` for existing rows.
- **Row lineage.** `_row_id` and `_last_updated_sequence_number` back the
  stream and `CHANGES` metadata columns `lakespace$row_id` and
  `lakespace$commit_sequence`.
- **Deletion vectors.** `UPDATE`, `DELETE` and `MERGE` write deletion vectors;
  `ALTER TABLE ... OPTIMIZE` applies them.
- The v3 `unknown` type is not exposed as a column type.

Rules:

- **No implicit conversion from strings** to numbers, dates or timestamps.
  Write a typed literal (`DATE '2026-11-30'`) or a cast.
- **Implicit widening** happens only along `SMALLINT → INT → BIGINT →
  DECIMAL(38,0)`, `DECIMAL` to a wider `DECIMAL`, `REAL → DOUBLE`, and any
  exact numeric to `DOUBLE` when the other operand is `DOUBLE`.
- **Arithmetic result types** for `DECIMAL` follow the operator rule table
  frozen under gate LANG-002. Integer divided by integer returns `DECIMAL`.
  `SUM` widens with an overflow check; `AVG` of an exact type returns
  `DECIMAL`. Partial and final aggregate states use the same type on every
  worker.
- **Time zones.** Conversions use a named IANA zone or an explicit offset. A
  local time that falls in a DST gap or overlap fails unless the statement
  resolves it explicitly. `CURRENT_TIMESTAMP` is fixed once per statement and
  shared by every worker.
- **`TIMESTAMPTZ`** is a UTC instant shown in the session time zone
  (NSQL-TYPE-007). A `TIMESTAMP`, or text without an offset, cast to it
  (including `TO_TIMESTAMPTZ` and the casts type coercion adds) is
  wall-clock time in the session zone; text with an offset keeps it. A
  `TIMESTAMPTZ` cast to `TIMESTAMP`, `DATE`, `TIME` or text is its wall-clock
  time in the session zone. A wall-clock time the zone skips or shows twice
  fails with `LAKESPACE_INVALID_CAST` (`NULL` under `TRY_`). The planner fixes the
  session zone in the plan as a literal, so every worker converts in the zone
  the statement was planned in.
- **`TRY_CAST`** accepts every pair `CAST` accepts and returns NULL only when
  the value cannot be converted. A refused privilege, a missing object or a
  table file the store cannot read still fails the statement with its own
  code (`LAKESPACE_PERMISSION_DENIED`, `LAKESPACE_STORAGE_UNAVAILABLE`), locally and on
  executors (NSQL-EXPR-003). A storage error never quotes a path or store
  detail.
- **`EXPLAIN`** of a query (NSQL-SESS-006) is authorized like the query:
  with the active role's policies, so it fails where the query would. It
  shows the query's own optimized logical plan, without row filters or
  masks, and one `lakespace_policy` row naming each table a policy applies to.
  A policy expression never reaches the output, including after the
  optimizer pushes a filter into a scan. `EXPLAIN PHYSICAL`/`DISTRIBUTED`
  (their plans name storage locations) and `EXPLAIN ANALYZE` of a query
  (its metrics come from the governed plan) are `LAKESPACE_FEATURE_UNSUPPORTED`
  until they redact both.
- **Transaction state** (NSQL-TXN-003, NSQL-TXN-004): the session tracks
  `BEGIN`/`COMMIT`/`ROLLBACK` by the rules of grammar/dml.md §5. A statement
  that fails inside a transaction aborts it: a refused DDL, a planning error,
  or an error while its rows stream. After that every statement except
  `ROLLBACK` is `LAKESPACE_TRANSACTION_ABORTED`, and `COMMIT` ends the
  transaction and reports the rollback with the same code. `COMMIT` and
  `ROLLBACK` outside a transaction do nothing. Writes, and what `COMMIT`
  publishes, come with DML and the transaction coordinator (NSQL-TXN-001,
  NSQL-TXN-002).
- **Time travel** (NSQL-TT-001..005): `t AT | BEFORE (SNAPSHOT => n |
  TIMESTAMP => tz | OFFSET => -1 HOUR)` is lowered to a per-statement table
  that the session's `TimeTravel` hook provides for the resolved point.
  After planning, the scan gets the table's own name back, so policies
  apply to it unchanged, and the grant is checked before any history is
  read. A `TIMESTAMP` point must be `TIMESTAMPTZ` (`LAKESPACE_TYPE_MISMATCH`
  otherwise). `OFFSET` is relative to the statement's start. A point the
  table no longer holds is `LAKESPACE_SNAPSHOT_EXPIRED`, and no newer snapshot
  is read instead. On Iceberg tables the gateway resolves points from the
  table's snapshots and snapshot log (`BEFORE (SNAPSHOT => n)` reads `n`'s
  parent). For `QUERY => id`, the gateway looks up the exact snapshot of
  the table in the caller-visible query record by its Iceberg table UUID.
  The writer binds its intent to that UUID at begin. Append may rebase on a
  later snapshot of the same table. A replacement fences the writer, and
  a dispatched attempt stays unresolved until the original table can prove
  its outcome. A write receipt also verifies the committed transaction marker.
  [Query points and retention](grammar/query.md#21-time-travel-and-change-queries).
- **Discovery** (NSQL-SHOW-001, -002, -003, -005): `information_schema`
  serves `databases`, `schemata`, `tables`, `views` and `columns`, and
  `SHOW DATABASES | SCHEMAS | TABLES | VIEWS | COLUMNS` returns the rows and
  columns of the matching view. Every row comes from the tables the active
  role may read, with the columns a read returns under its policy; a
  database or schema appears only when it holds such a table. Without `IN`,
  `SHOW DATABASES` reads the account, `SHOW SCHEMAS` the current database
  and the other kinds the current schema. `LIKE` is case-insensitive. The
  server limit (10,000 rows) caps every `SHOW`; a result it cuts carries a
  `lakespace.warning` entry in its schema metadata. `DESCRIBE TABLE | VIEW`
  returns one row per column (`name`, `data_type`, `is_nullable`,
  `comment`) and is refused where a read is. `owner_role`, `created_at` and
  `comment` are `NULL` until the LakeSpace object store records them. The other
  `SHOW` and `DESCRIBE` kinds are `LAKESPACE_FEATURE_UNSUPPORTED` until their
  objects exist.
- **Table DDL** (NSQL-DDL-001, -002, -003, -005, -009, -010, -011, -012, -013, -014): `CREATE TABLE`
  with columns, `NOT NULL`, `COMMENT`, `PARTITION BY` (identity, `YEAR`,
  `MONTH`, `DAY`, `HOUR`, `BUCKET`, `TRUNCATE`) and the table properties
  `COMMENT`, `RETENTION` (whole days) and creation-only `PARQUET_COMPRESSION`
  (`SNAPPY`, `ZSTD` or `UNCOMPRESSED`). `ALTER TABLE ... SET | UNSET` of
  `COMMENT` and `RETENTION`, `UNDROP TABLE [RENAME TO]` (served ahead of v1.x, in
  its own schema, with `CREATE` on it), `ADD
  COLUMN` (nullable, with an optional constant `DEFAULT` that sets the
  Iceberg v3 `initial-default` and `write-default`), `DROP COLUMN`, `RENAME COLUMN`, `ALTER COLUMN ... SET
  DATA TYPE` and `DROP NOT NULL`; and `DROP TABLE [IF EXISTS]`. The session
  hands them to its `TableDdl` hook after a privilege check through the
  `PolicyProvider` (`CREATE` on the schema; `ALTER`, `DROP` or `OWNERSHIP`
  on the table), which refuses by default. In the gateway a database is one
  Iceberg catalog, a schema one namespace and a table one Iceberg v3 table,
  so DDL goes straight to the catalog and the change is visible to the
  next statement. The gateway records each table in the engine object
  catalog (`lakespace_engine.engine_objects`): the creating role as owner, the
  comment and retention, and on DROP the last metadata file, which `UNDROP`
  registers again while the table's `RETENTION` lasts (1 day without one).
  Each table gets its own location (`<schema>/<name>_<id>`), so a table
  created under a dropped table's name never shares its files. `SHOW` and
  `information_schema` read the owner, comment and creation time from it.
  With a policy store, the creating role is granted ownership of the new
  table or schema there after it is recorded; a failed grant leaves the
  `lakespace.warning` `ownership pending; reconciler will apply it` and the
  reconciler grants it later (POLICY_STORE.md). That ownership does not
  authorize yet: `PolicyProvider::may` answers from governance grants, so
  the creating role needs a granted `OWNERSHIP` (or `ALTER`/`DROP`) to
  change its own table until `may` reads owners from the store.
  `IF [NOT] EXISTS` on an object that does (not) exist does
  nothing and returns a `lakespace.warning`. `CREATE OR REPLACE TABLE`
  (NSQL-DDL-002) makes a new, empty table with its own object ID and
  location and drops the old one in the same metadata commit, restorable
  with `UNDROP TABLE ... RENAME TO` within its retention; a concurrent
  reader reads the old or the new table. It needs `CREATE` on the schema
  and `OWNERSHIP` of the existing table, the replacing role owns the new
  one, and grants on the old table do not carry over (`COPY GRANTS` is a
  follow-up). A table a view reads, or one whose columns a row access or
  masking policy reads, is `LAKESPACE_DEPENDENT_OBJECTS`. `CREATE TABLE ... AS
  query` (NSQL-DDL-015) commits the table and its rows together: the table
  is filled under a staged name and renamed once it holds every row, and a
  failure drops the staged table (grammar/ddl.md §3). Forms that need more
  of the object store or the grammar (`OR REPLACE ... AS query`, `DEFAULT`
  in `CREATE TABLE`, `PRIMARY KEY` with `AS query`, `CLUSTER BY`, other
  properties, masking policies, `UNDROP` of other kinds, `DATE` to
  `TIMESTAMP`) are `LAKESPACE_FEATURE_UNSUPPORTED`. An informational
  `PRIMARY KEY` on a table with its column list is kept as the table's
  Iceberg identifier fields; its columns become `NOT NULL` and nothing
  enforces uniqueness.
- **Dynamic table reads (M5 invoker contract).** The reader needs current
  `SELECT` on the dynamic table and access to each transitive source.
  Target row filters and masks apply to the result. Each published snapshot
  carries the effective source filters and masks from its refresh, bound to
  source identities, Iceberg field IDs and relevant session inputs. A reader
  can consume it only when LakeSpace verifies equivalent source access for the
  current role. This includes aggregates and sources materialized by earlier
  refreshes. The proof includes the session time zone for temporal policy
  expressions and functions whose zone independence is unknown. Deferred reads
  recheck the active role and policy revision before delivering batches.
  Missing provenance, revoked access or an unproved policy change
  denies the read until a valid proof or a new verified refresh restores it.
- **Views** (NSQL-DDL-007, -008, -019, NSQL-NAME-004): `CREATE VIEW [IF NOT
  EXISTS] v [(columns)] [COMMENT = '...'] AS query`, reading a view,
  `DESCRIBE VIEW`, `SHOW VIEWS` and `DROP VIEW [IF EXISTS]`. A plain view has
  **invoker rights**: reading it needs a grant on the view and on every
  object it reads, and those objects' row filters and masks apply to the
  reader's role exactly as in a direct query, so a view never widens
  access. A row filter or mask on the view itself is
  `LAKESPACE_FEATURE_UNSUPPORTED` (put it on the objects the view reads).
  Owner-rights sharing is `SECURE VIEW`, a phase-2 feature; until then
  `CREATE SECURE VIEW` is refused. `CREATE VIEW` needs `CREATE` on the
  schema and is planned as the creating role, so a role that cannot read a
  source cannot create a view of it. The gateway records a view only in the
  engine object catalog, with its query stored with each source written as
  its object ID (`"lakespace$object"."<id>"."s"`): a renamed source keeps the
  view working and a table re-created under a dropped source's name is
  never read. The view's column names and types are fixed at `CREATE`.
  When its query no longer returns those types, or a column it reads is
  gone, reading or describing it fails with `LAKESPACE_TYPE_MISMATCH` (a dropped
  source: `LAKESPACE_OBJECT_NOT_FOUND`) and the view is marked invalid; it is
  never retyped. There is no dedicated invalid-view error code yet. `DROP
  TABLE` and `DROP VIEW` are `RESTRICT` by default and fail with
  `LAKESPACE_DEPENDENT_OBJECTS` while a view reads the object; `CASCADE` drops
  the views that read it, directly or through other views, in the same
  metadata commit. `UNDROP TABLE` does not bring back views dropped by
  `CASCADE`. `CREATE OR REPLACE VIEW` (NSQL-DDL-002) replaces the view in
  place, in one metadata commit, and keeps its object ID, so grants, owner
  and dependent views stay bound (unlike Snowflake, by design); it needs
  `OWNERSHIP` of the view. Column comments, other properties, views of
  another database or of `information_schema`, and `AT`/`BEFORE` in a view
  are `LAKESPACE_FEATURE_UNSUPPORTED`; views read views at most 16 deep.
- **Schemas**: `CREATE SCHEMA [IF NOT EXISTS] [database.]schema [COMMENT =
  '...'] [RETENTION = n DAYS]` needs `CREATE` on the database, and the
  creating role becomes its recorded owner. The gateway creates the Iceberg
  namespace and records the schema in the engine object catalog; if the
  record fails, the namespace is removed again. `DROP SCHEMA [IF EXISTS]
  ... [RESTRICT | CASCADE]` needs `DROP` or `OWNERSHIP` on the schema. It is
  `RESTRICT` by default (`LAKESPACE_DEPENDENT_OBJECTS` while the schema holds a
  table or view); `CASCADE` drops the schema's tables and views, and the
  views elsewhere that read them, in one metadata commit, keeping each
  table's metadata file so `UNDROP TABLE` restores it within its retention
  once the schema exists again. A table without its own `RETENTION` uses
  its schema's. Schema `public` is dropped only with its database.
  `UNDROP SCHEMA` is a follow-up. `CREATE DATABASE d` makes an internal
  database (a Polaris catalog of its own) when the gateway configures
  `internal_catalog`, and is `LAKESPACE_FEATURE_UNSUPPORTED` otherwise
  (grammar/ddl.md §2). `DROP DATABASE` of a configured or internal database
  is `LAKESPACE_FEATURE_UNSUPPORTED`. NSQL-NAME-003 (`public` in every new
  database, owned by the creating role) passes.
- **Unsigned integers** are not LakeSpace types. External unsigned columns read as
  the next wider signed type, or `DECIMAL(20,0)` for 64-bit.

Rejected type spellings (`LAKESPACE_SYNONYM_NOT_ALLOWED`, hint in the last column):

| Written | Use |
|---|---|
| `INTEGER`, `INT4`, `INT32`, `MEDIUMINT` | `INT` |
| `INT8`, `INT64`, `LONG` | `BIGINT` |
| `INT2`, `TINYINT`, `BYTEINT` | `SMALLINT` |
| `NUMBER`, `NUMERIC`, `DEC`, `DECIMAL` without `(p,s)` | `DECIMAL(p,s)` |
| `FLOAT`, `FLOAT4`, `FLOAT8`, `DOUBLE PRECISION` | `REAL` or `DOUBLE` |
| `STRING`, `TEXT`, `CHAR`, `CHARACTER`, `NVARCHAR`, `CHAR VARYING` | `VARCHAR` |
| `VARBINARY`, `BYTES`, `BLOB` | `BINARY` |
| `DATETIME`, `TIMESTAMP_NTZ` | `TIMESTAMP` |
| `TIMESTAMP_LTZ`, `TIMESTAMP WITH TIME ZONE` | `TIMESTAMPTZ` |
| `TIMESTAMP_TZ` | `TIMESTAMPTZ` (the per-row offset cannot be stored losslessly in Iceberg) |
| `JSON`, `OBJECT`, untyped `ARRAY` | `VARIANT`, or `STRUCT(...)` / `ARRAY(T)` |
| `BOOL` | `BOOLEAN` |

## 4. Functions

Registry rules (they extend NOVA-SQL-002 §4):

1. One canonical name per function, plus Snowflake-compatible spellings
   (decision of 14 December 2026, below). Names are `UPPER_SNAKE` in
   documentation and match case-insensitively like other identifiers.
2. Families share a prefix and argument order: `TRY_*`, `DATE_*`, `ARRAY_*`,
   `OBJECT_*`, `VARIANT_*`, `MASK_*`, `AI_*`. The subject comes first
   (`ARRAY_CONTAINS(array, value)`).
3. Date and time units are bare keywords and always the first argument:
   `DATE_TRUNC(MONTH, ts)`, `DATE_ADD(DAY, 7, ts)`. A unit written as a string
   is an error with a hint.
4. Each overload records its signature, result type, NULL behavior,
   volatility (`IMMUTABLE`, `STABLE`, `VOLATILE`), required privilege and
   whether it may be pushed down. An ambiguous overload is an error.
5. A spelling from another dialect returns `LAKESPACE_SYNONYM_NOT_ALLOWED` with
   the canonical call in the hint (`use LOWER(s) instead of LCASE(s)`).
6. The policy function allowlist (for policy branches) is the subset marked
   ✓ below that is deterministic and reads no context other than its
   arguments.

The v1 canonical list. AI functions (`AI_*`) keep today's names under the
same rules and are listed in their own ADR.

| Group | Canonical name | Policy | Rejected spellings (hint → canonical) |
|---|---|---|---|
| Conditional | `COALESCE` | ✓ | `ISNULL` |
| | `IFF(cond, a, b)` | ✓ | `IF` |
| | `NULLIF` | ✓ | — |
| | `CASE ... END` | ✓ | — |
| | `GREATEST`, `LEAST` (NULL if any argument is NULL) | ✓ | — |
| | `EQUAL_NULL(a, b)` (also `IS NOT DISTINCT FROM`) | ✓ | `<=>` |
| String | `LENGTH` | ✓ | `CHAR_LENGTH`, `CHARACTER_LENGTH` |
| | `UPPER`, `LOWER`, `INITCAP` | ✓ | `UCASE`, `LCASE` |
| | `SUBSTRING(s, start [, len])` | ✓ | `MID` |
| | `CONCAT(a, b, ...)` and operator `\|\|` | ✓ | — |
| | `TRIM`, `LTRIM`, `RTRIM` | ✓ | `BTRIM` |
| | `POSITION(sub IN s)` | ✓ | `INSTR`, `STRPOS`, `LOCATE` |
| | `REPLACE`, `REVERSE`, `REPEAT`, `LPAD`, `RPAD`, `LEFT`, `RIGHT` | ✓ | `REPLICATE` |
| | `SPLIT(s, sep)` → `ARRAY(VARCHAR)`, `SPLIT_PART(s, sep, n)` | ✓ | `STRING_SPLIT`, `STRTOK` |
| | `STARTS_WITH`, `ENDS_WITH`, `CONTAINS` | ✓ | — |
| | `REGEXP_LIKE`, `REGEXP_REPLACE`, `REGEXP_SUBSTR`, `REGEXP_COUNT` | ✓ | `REGEXP_EXTRACT`, `REGEXP_MATCHES` |
| | `REGEXP_INSTR`, `REGEXP_SUBSTR_ALL` (Snowflake's arguments) | ✓ | — |
| | `ASCII`, `UNICODE`, `CHR`, `OCTET_LENGTH`, `BIT_LENGTH`, `SPACE`, `TRANSLATE`, `RTRIMMED_LENGTH`, `INSERT(s, pos, len, t)`, `EDITDISTANCE`, `SOUNDEX`, `SOUNDEX_P123`, `STRTOK_TO_ARRAY`, `PARSE_URL` | ✓ | — |
| Binary and hash | `BASE64_ENCODE`, `BASE64_DECODE_STRING`, `BASE64_DECODE_BINARY`, `HEX_ENCODE`, `HEX_DECODE_STRING`, `HEX_DECODE_BINARY` and the `TRY_` decode forms; `MD5_NUMBER_LOWER64`, `MD5_NUMBER_UPPER64` | ✓ | — |
| Numeric | `ABS`, `SIGN`, `ROUND`, `TRUNC`, `CEIL`, `FLOOR`, `MOD`, `POWER`, `SQRT`, `EXP`, `LN`, `LOG(base, x)` | ✓ | `CEILING`, `LOG10`, `LOG2` (→ `LOG(10, x)`) |
| | `RANDOM()` | — (volatile) | `RAND` |
| | `ACOS`, `ACOSH`, `ASIN`, `ASINH`, `ATAN`, `ATAN2(y, x)`, `ATANH`, `COS`, `COSH`, `COT`, `SIN`, `SINH`, `TAN`, `TANH`, `CBRT`, `DEGREES`, `RADIANS`, `PI()`, `SQUARE`, `FACTORIAL`, `WIDTH_BUCKET` | ✓ | — |
| | `GREATEST_IGNORE_NULLS`, `LEAST_IGNORE_NULLS`, `REGR_VALX`, `REGR_VALY`, `BOOLAND`, `BOOLOR`, `BOOLXOR`, `BOOLNOT` | ✓ | — |
| Aggregate (Snowflake) | `CORR`, `COVAR_POP`, `COVAR_SAMP`, `REGR_AVGX`, `REGR_AVGY`, `REGR_COUNT`, `REGR_INTERCEPT`, `REGR_R2`, `REGR_SLOPE`, `REGR_SXX`, `REGR_SXY`, `REGR_SYY`, `MODE`, `SKEW`, `KURTOSIS`, `APPROX_TOP_K`, `ARRAY_UNIQUE_AGG`, `ARRAY_UNION_AGG`, `BITAND_AGG`, `BITOR_AGG`, `BITXOR_AGG`, `BOOLXOR_AGG` | — | — |
| Array (Snowflake) | `ARRAY_COMPACT`, `ARRAY_CONSTRUCT_COMPACT`, `ARRAY_EXCEPT`, `ARRAY_INTERSECTION`, `ARRAYS_OVERLAP`, `ARRAY_FLATTEN`, `ARRAY_GENERATE_RANGE`, `ARRAY_INSERT`, `ARRAY_MAX`, `ARRAY_MIN`, `ARRAY_POSITION`, `ARRAY_PREPEND`, `ARRAY_REMOVE`, `ARRAY_REMOVE_AT`, `ARRAY_REPEAT`, `ARRAY_REVERSE`, `ARRAYS_ZIP`, `ARRAYS_TO_OBJECT`, `ARRAY_SUM` | — | — |
| Vector (Snowflake) | `VECTOR_INNER_PRODUCT`, `VECTOR_L1_DISTANCE`, `VECTOR_NORMALIZE`, `VECTOR_TRUNCATE`, `VECTOR_SUM`, `VECTOR_MIN`, `VECTOR_MAX`, `VECTOR_AVG` | — | — |
| Semi-structured (Snowflake) | `AS_ARRAY`, `AS_OBJECT`, `AS_BINARY`, `AS_BOOLEAN`, `AS_VARCHAR`, `AS_DATE`, `AS_DECIMAL`, `AS_DOUBLE`, `AS_INTEGER`, `AS_TIME`, `AS_TIMESTAMP_NTZ`, `AS_TIMESTAMP_TZ`, `CHECK_JSON`, `GET_IGNORE_CASE`, `OBJECT_PICK`, `STRIP_NULL_VALUE` | — | — |
| Table (Snowflake) | `SPLIT_TO_TABLE(text, delimiter)`, `STRTOK_SPLIT_TO_TABLE(text [, delimiters])` | — | — |
| Window (Snowflake) | `CONDITIONAL_CHANGE_EVENT`, `CONDITIONAL_TRUE_EVENT`, `INTERPOLATE_FFILL`, `INTERPOLATE_BFILL`, `INTERPOLATE_LINEAR`, `RATIO_TO_REPORT` | — | — |
| Bitwise | `BITAND`, `BITOR`, `BITXOR`, `BITNOT`, `BITSHIFTLEFT`, `BITSHIFTRIGHT`, `GETBIT` (integers) | ✓ | — |
| Data generation | `UNIFORM`, `NORMAL`, `ZIPF`, `RANDSTR` (`gen` decides the value) | ✓ | — |
| Date and time | `CURRENT_DATE`, `CURRENT_TIMESTAMP`, `CURRENT_TIME` | — (stable) | `NOW`, `TODAY` |
| | `DATE_TRUNC(unit, t)` | ✓ | `TRUNC` on a date or timestamp |
| | `DATE_ADD(unit, n, t)` | ✓ | — |
| | `DATE_DIFF(unit, a, b)` | ✓ | — |
| | `DATE_PART(unit, t)` | ✓ | — |
| | `MONTHNAME(t)`, `DAYNAME(t)` | ✓ | — |
| | `NEXT_DAY(t, day)`, `PREVIOUS_DAY(t, day)` | ✓ | — |
| | `LAST_DAY(t [, unit])` | ✓ | `EOMONTH` |
| | `DATE_FROM_PARTS`, `TIMESTAMP_FROM_PARTS`, `TIME_FROM_PARTS` | ✓ | `MAKE_DATE`, `DATEFROMPARTS` |
| | `CONVERT_TIMEZONE(zone, t)` | ✓ | `AT TIME ZONE`, `FROM_UTC_TIMESTAMP` |
| Conversion | `CAST`, `TRY_CAST`, operator `::` | ✓ | `CONVERT` |
| | `TO_VARCHAR(x [, fmt])` | ✓ | `DATE_FORMAT`, `STRFTIME` |
| | `TO_DATE`, `TO_TIMESTAMP`, `TO_TIMESTAMPTZ`, `TO_TIME` (`s, fmt`) and `TRY_` forms | ✓ | `STR_TO_DATE`, `PARSE_DATE` |
| | `TO_BOOLEAN`, `TO_DOUBLE`, `TO_UUID`, `TO_BINARY(s [, fmt])` and `TRY_` forms; `TO_VARIANT`, `TO_ARRAY`, `TO_OBJECT` | ✓ | — |
| Variant and nested | `PARSE_JSON`, `TRY_PARSE_JSON` → `VARIANT`; `TO_JSON` → `VARCHAR` | ✓ | `JSON_PARSE`, `JSON_FORMAT` |
| | `GET_PATH(v, 'a.b[0]')` and path syntax | ✓ | `GET`, `JSON_EXTRACT`, `JSON_EXTRACT_PATH_TEXT`, `GET_JSON_OBJECT`, `JSON_VALUE`, `JSON_QUERY` |
| | `OBJECT_CONSTRUCT` → `VARIANT`; `OBJECT_KEYS`, `OBJECT_INSERT`, `OBJECT_DELETE` | ✓ | `{...}` literal |
| | `STRUCT_CONSTRUCT(name => v, ...)` → `STRUCT` | ✓ | `ROW`, `NAMED_STRUCT` |
| | `ARRAY_CONSTRUCT` → `ARRAY(T)`; `ARRAY_SIZE`, `ARRAY_CONTAINS(arr, v)`, `ARRAY_APPEND`, `ARRAY_CONCAT`, `ARRAY_SLICE`, `ARRAY_DISTINCT`, `ARRAY_SORT`, `ARRAY_TO_STRING` | ✓ | `[...]` literal, `ARRAY[...]`, `CARDINALITY`, `ARRAY_LENGTH`, `ARRAY_JOIN` |
| | `VECTOR_COSINE_SIMILARITY(a, b)`, `VECTOR_L2_DISTANCE(a, b)` over numeric arrays of one length → `DOUBLE` (W5 R1, AI Search ranking) | ✓ | — |
| | `VARIANT_TYPE`, `IS_ARRAY`, `IS_OBJECT`, `IS_VARIANT_NULL` | ✓ | — |
| | `FLATTEN` (table function) | — | `UNNEST`, `EXPLODE` |
| Aggregate | `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, `COUNT_IF` | — | `MEAN`, `COUNTIF` |
| | `ARRAY_AGG`, `OBJECT_AGG`, `LISTAGG(x, sep) [WITHIN GROUP (ORDER BY ...)]` | — | `ARRAYAGG`, `LIST`, `COLLECT_LIST`, `STRING_AGG`, `GROUP_CONCAT` |
| | `STDDEV_SAMP`, `STDDEV_POP`, `VAR_SAMP`, `VAR_POP` | — | — |
| | `MEDIAN`, `PERCENTILE_CONT`, `PERCENTILE_DISC` | — | `PERCENTILE`, `QUANTILE` |
| | `APPROX_COUNT_DISTINCT`, `APPROX_PERCENTILE` | — | `APPROX_DISTINCT`, `NDV` |
| | `ANY_VALUE`, `BOOL_AND`, `BOOL_OR`, `MIN_BY`, `MAX_BY`, `GROUPING` | — | `ARBITRARY`, `EVERY`, `ARG_MIN`, `ARG_MAX` |
| Window | `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `PERCENT_RANK`, `CUME_DIST`, `NTILE`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` | — | — |
| Hash and mask | `MD5`, `SHA2(x, bits)` | ✓ | `SHA256`, `SHA1` |
| | `MASK_SHAPE`, `MASK_HASH`, `MASK_YEAR` | ✓ | — |
| Context | `CURRENT_ROLE`, `CURRENT_USER`, `CURRENT_DATABASE`, `CURRENT_SCHEMA`, `CURRENT_QUERY_ID` | `CURRENT_ROLE` only in role tests | `IS_ROLE_IN_SESSION`, `CURRENT_SECONDARY_ROLES`, `USER`, `SESSION_USER`, `LAST_QUERY_ID` |
| Generation | `UUID_RANDOM()` → `UUID` | — (volatile) | `UUID`, `UUID_STRING`, `GEN_RANDOM_UUID`, `NEWID` |

Some canonical names also exist in other dialects. The table is LakeSpace's own
choice for consistency; it is not a mapping to any vendor.

**Snowflake spellings (decision of 14 December 2026).** Rule 1 accepts
Snowflake's spellings of canonical functions so Snowflake SQL runs unchanged;
spellings from other dialects stay refused. A spelling with the canonical
function's arguments is renamed before parsing, so a statement's canonical
form (`to_sql`, query history) shows the canonical name. A spelling whose
arguments or NULL rules differ is a function of its own with Snowflake's
meaning. Six Snowflake spellings stay refused because their Snowflake meaning
differs from the function the hint names: `SHA1`, `STRTOK`, `GET`,
`IS_ROLE_IN_SESSION`, `CURRENT_SECONDARY_ROLES` and `UUID_STRING`.
`LAST_QUERY_ID` stays refused as well: it returns the previous statement's
id, which `CURRENT_QUERY_ID` is not. The function-by-function status lives in
[snowflake-functions.md](grammar/snowflake-functions.md).

| Spelling | Canonical form | Meaning |
|---|---|---|
| `NVL`, `IFNULL` | `COALESCE` | renamed |
| `LEN` | `LENGTH` | renamed |
| `CHAR(n)` | `CHR(n)` | renamed |
| `GROUPING_ID(...)` | `GROUPING(...)` | renamed |
| `AS_CHAR(v)` | `AS_VARCHAR(v)` | renamed |
| `AS_NUMBER(v, ...)` | `AS_DECIMAL(v, ...)` | renamed |
| `AS_REAL(v)` | `AS_DOUBLE(v)` | renamed |
| `SUBSTR` | `SUBSTRING` | renamed |
| `STARTSWITH`, `ENDSWITH` | `STARTS_WITH`, `ENDS_WITH` | renamed |
| `RLIKE`, `REGEXP` (operators and `RLIKE` call) | `REGEXP_LIKE` | renamed |
| `TRUNCATE` | `TRUNC` | renamed |
| `POW` | `POWER` | renamed |
| `GETDATE`, `SYSDATE`, `SYSTIMESTAMP`, `LOCALTIMESTAMP` | `CURRENT_TIMESTAMP` | renamed |
| `LOCALTIME` | `CURRENT_TIME` | renamed |
| `TIME(x)` where a value starts (not a type) | `TO_TIME(x)` | renamed |
| `DATEADD`, `TIMEADD`, `TIMESTAMPADD` | `DATE_ADD` | renamed |
| `DATEDIFF`, `TIMEDIFF`, `TIMESTAMPDIFF` | `DATE_DIFF` | renamed |
| `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `WEEKOFYEAR`, `DAY`, `DAYOFMONTH`, `HOUR`, `MINUTE`, `SECOND`, `DAYOFWEEK`, `DAYOFWEEKISO`, `DAYOFYEAR`, `WEEKISO`, `YEAROFWEEK`, `YEAROFWEEKISO` `(t)` | `DATE_PART(unit, t)` | renamed |
| `EXTRACT(unit FROM t)` | `DATE_PART(unit, t)` | renamed |
| `TO_CHAR` | `TO_VARCHAR` | renamed |
| `TO_TIMESTAMP_NTZ`, `TO_TIMESTAMP_LTZ` | `TO_TIMESTAMP`, `TO_TIMESTAMPTZ` | renamed |
| `ARRAY_CAT` | `ARRAY_CONCAT` | renamed |
| `TYPEOF`, `IS_NULL_VALUE`, `IS_REAL`, `IS_CHAR`, `IS_DATE_VALUE` | `VARIANT_TYPE`, `IS_VARIANT_NULL`, `IS_DOUBLE`, `IS_VARCHAR`, `IS_DATE` | renamed |
| `STDDEV`, `VARIANCE` | `STDDEV_SAMP`, `VAR_SAMP` | renamed |
| `HLL` | `APPROX_COUNT_DISTINCT` | renamed |
| `BOOLAND_AGG`, `BOOLOR_AGG` | `BOOL_AND`, `BOOL_OR` | renamed |
| `ZEROIFNULL(x)` | `COALESCE(x, 0)` | own function |
| `NULLIFZERO(x)` | `NULLIF(x, 0)` | own function |
| `NVL2(e, a, b)` | `IFF(e IS NOT NULL, a, b)` | own function |
| `DECODE(e, s1, r1, ... [, default])` | `CASE`; a `NULL` search value matches a `NULL` `e` | own function |
| `DIV0(n, d)`, `DIV0NULL(n, d)` | `0` when `d` is `0` (`DIV0NULL`: or `NULL`), else `n / d` | own function |
| `CHARINDEX(sub, s [, start])` | the 1-based position of `sub` from `start`, `0` when absent | own function |
| `CONCAT_WS(sep, a, ...)` | `NULL` when any argument is `NULL`, else the values joined by `sep` | own function |
| `ADD_MONTHS(t, n)` | `DATE_ADD(MONTH, n, t)`; a month end stays a month end | own function |
| `MONTHS_BETWEEN(a, b)` | `DOUBLE`; whole months, or a fraction of a 31-day month | own function |
| `TO_NUMBER`, `TO_DECIMAL`, `TO_NUMERIC`, `TRY_TO_NUMBER`, `TRY_TO_DECIMAL`, `TRY_TO_NUMERIC` `(x [, p [, s]])` | `CAST` or `TRY_CAST` to `DECIMAL(p, s)`, `(38, 0)` by default | own function |
| `OBJECT_CONSTRUCT_KEEP_NULL` | `OBJECT_CONSTRUCT` that keeps a `NULL` value as JSON `null` | own function |

## 5. Errors

Error codes carry the `LAKESPACE_` prefix. They were renamed from `NOVA_*` <!-- rebrand-r8: keep (records the rename) -->
before any client used them, without aliases (rebrand R1, 4 December 2026);
SQLSTATEs and MySQL errnos did not change. Registry and test IDs keep the
`NSQL-` prefix as stable IDs (read "Native SQL"); new IDs use it too, so the
registry stays one namespace.

Every error has one main line and optional context lines:

```text
LAKESPACE_COLUMN_NOT_FOUND (42703) at line 3, column 8: column amout does not exist in sales.public.orders
  hint: did you mean amount?
  query_id: 01b2c3d4-...
```

Structured fields on every protocol: `code`, `sqlstate`, `message`,
`line`, `column`, `statement_index`, `query_id`, `retryable`,
`commit_outcome` (`none`, `committed`, `unknown`), `feature_id` (for
unsupported features) and `hint`.

Message rules:

- Plain English, one sentence, lowercase after the code, no trailing period.
- Name objects as the user wrote them; add the resolved name only when it
  helps (`orders` resolved to `sales.public.orders`).
- Never include data values, parameter values, secrets, connection details or
  policy bodies. Policy refusals say which object was refused, not why a
  policy matched.
- A hint names the exact fix: the canonical spelling, the missing keyword, the
  supported alternative or the closest existing name.
- No internal component names (DataFusion, Ballista, catalog endpoints, file
  paths) in user-facing messages; they go to the trace correlated by
  `query_id`.

Codes. The first group comes from the draft engine spec; the second is added
by this ADR.

| Code | SQLSTATE | Retryable | Raised when |
|---|---|---|---|
| `LAKESPACE_SYNTAX_ERROR` | `42601` | no | Input does not match the grammar |
| `LAKESPACE_FEATURE_UNSUPPORTED` | `0A000` | no | Grammar is reserved for a later phase, a clause is not implemented, or a policy body has an unsupported form |
| `LAKESPACE_COLUMN_NOT_FOUND` | `42703` | no | Column does not resolve |
| `LAKESPACE_TYPE_MISMATCH` | `42804` | no | Operand or assignment types do not fit, or an unsafe type change |
| `LAKESPACE_PERMISSION_DENIED` | `42501` | no | The policy store denies the action, or a protected role is targeted |
| `LAKESPACE_RESOURCE_EXHAUSTED` | `53000` | yes | Memory, spill or admission limit reached |
| `LAKESPACE_QUERY_CANCELLED` | `57014` | no | Cancelled by the user or a timeout |
| `LAKESPACE_STORAGE_UNAVAILABLE` | `58030` | yes | Object storage or catalog cannot be reached |
| `LAKESPACE_CATALOG_CONFLICT` | `40001` | yes | Concurrent metadata change |
| `LAKESPACE_COMMIT_OUTCOME_UNKNOWN` | `08007` | **never automatically** | The commit result cannot be confirmed |
| `LAKESPACE_STREAM_STALE` | `55000` | no | Stream offset is outside source retention |
| `LAKESPACE_SNAPSHOT_EXPIRED` | `22023` | no | Time travel point is outside retention |
| `LAKESPACE_UNSUPPORTED_ICEBERG_VERSION` | `0A000` | no | Table is not Iceberg v3 for a managed write |
| `LAKESPACE_OBJECT_NOT_FOUND` | `42P01` | no | Object or role does not resolve |
| `LAKESPACE_OBJECT_EXISTS` | `42P07` | no | Create without `OR REPLACE` or `IF NOT EXISTS` on an existing name |
| `LAKESPACE_AMBIGUOUS_NAME` | `42702` | no | A name resolves to more than one column or overload |
| `LAKESPACE_DEPENDENT_OBJECTS` | `2BP01` | no | `DROP ... RESTRICT` with dependents |
| `LAKESPACE_SYNONYM_NOT_ALLOWED` | `42601` | no | A non-canonical spelling of a type, function or keyword |
| `LAKESPACE_INVALID_PROPERTY` | `22023` | no | Unknown property, wrong value type, or a privilege that does not apply |
| `LAKESPACE_PROPERTY_CONFLICT` | `42601` | no | Repeated property, or mutually exclusive options such as `OR REPLACE` with `IF NOT EXISTS` |
| `LAKESPACE_DML_NONDETERMINISTIC` | `21000` | no | One target row matches more than one source row |
| `LAKESPACE_DDL_IN_TRANSACTION` | `25001` | no | A non-DML statement inside `BEGIN` |
| `LAKESPACE_TRANSACTION_ABORTED` | `25P02` | no | Any statement except `ROLLBACK` after a failure in the transaction |
| `LAKESPACE_SERIALIZATION_CONFLICT` | `40001` | yes (whole transaction) | Write conflict at commit |
| `LAKESPACE_NUMERIC_OUT_OF_RANGE` | `22003` | no | Overflow |
| `LAKESPACE_DIVISION_BY_ZERO` | `22012` | no | Division by zero |
| `LAKESPACE_INVALID_CAST` | `22018` | no | A `CAST` value cannot be converted |
| `LAKESPACE_CONSTRAINT_VIOLATION` | `23502` | no | `NOT NULL` violated on write |
| `LAKESPACE_VALUE_TOO_LONG` | `22001` | no | A value is longer than its `VARCHAR(n)` on write |
| `LAKESPACE_INTERNAL_ERROR` | `XX000` | no | An engine fault no other code covers; the detail goes to the trace |

Results of `SHOW` and `DESCRIBE` use the same snake_case columns as
`information_schema`, and warnings (for example truncation) travel in result
metadata, not in the rows.

## 6. Implementation design

The frontend follows the extension order of NOVA-SQL-002 §2: command dispatch,
standard lowering, DataFusion planner hooks, custom logical and physical
nodes, Ballista codecs, and an upstream patch only as a last resort. There is
no fork of `sqlparser` or DataFusion.

```mermaid
flowchart TD
  A[SQL text and typed parameters] --> B[LakeSpaceParser: tokenize with LakeSpaceDialect]
  B --> C{First tokens are a LakeSpace statement?}
  C -->|yes| D[LakeSpace recursive-descent parser]
  C -->|no| E[sqlparser Parser::parse_statement]
  D --> F[Statement]
  E --> F
  F --> G[Admission validator: allowlist and canonical spelling]
  G -->|rejected| X[LAKESPACE_* error with span and hint]
  G --> H[Bind names to IDs and types]
  H --> I[Authorize and attach policies from the policy store]
  I --> J{Command or relation}
  J -->|platform command| K[LakeSpace command service]
  J -->|query or DML| L[SqlToRel with ExprPlanner, TypePlanner, RelationPlanner]
  L --> M[DataFusion optimizer, LakeSpace rules, physical plan, Ballista]
```

### 6.1 LakeSpaceDialect

`LakeSpaceDialect` wraps `sqlparser::dialect::SnowflakeDialect` and overrides
`Dialect::dialect()` to return the `SnowflakeDialect` type ID. The trait
documents this override for wrapping dialects, and the `dialect_of!` checks
in the tokenizer and parser use it, so LakeSpace inherits the stage reference
(`@stage`), `$$` strings and the `:` variant path tokenization. LakeSpace turns off
behavior it does not want through the `supports_*` flags (for example
unquoted `$` at the start of an identifier, `TOP`, and `MINUS`), and anything
the flags cannot turn off is rejected by the validator.

Pin: `sqlparser` follows the DataFusion version (DataFusion 55.x pins 0.62.0,
56.0 pins 0.63.0). Every upgrade re-runs the parser corpus and the validator
inventory as a blocking gate (NSQL-PARSE-004).

### 6.2 LakeSpaceParser

`LakeSpaceParser` follows the same pattern as DataFusion's own `DFParser`, which
wraps `sqlparser::ast::Statement` in its own enum:

```rust
// Illustrative, not compiled.
enum Statement {
    Sql(Box<sqlparser::ast::Statement>),
    CreateStream(CreateStream), CreateTask(CreateTask), AlterTask(AlterTask),
    ExecuteTask(ObjectName), CreatePolicy(CreatePolicy), Undrop(Undrop),
    AlterProperties(AlterProperties),   // ALTER <kind> SET / UNSET for every kind
    Show(Show), Describe(Describe),
    CreateConnection(CreateConnection), CreateModel(CreateModel),
    CreateSemanticView(CreateSemanticView), Maintenance(Maintenance),
    CreateOrAlter(CreateOrAlter),       // reserved, always rejected in v1
}
```

- It tokenizes with `LakeSpaceDialect` and the upstream `Parser`, looks at the
  leading tokens, and parses LakeSpace statements with the public parser API
  (`parse_object_name`, `parse_identifier`, `expect_keyword`, `parse_query`,
  `parse_expr`, `parse_data_type`). Everything else goes to
  `Parser::parse_statement`.
- LakeSpace-parsed statements: stream, task (including `EXECUTE TASK`), row access
  and masking policies, tag, `UNDROP`, generic `ALTER <kind> SET/UNSET`, all
  `SHOW`/`DESCRIBE`, connection, linked database, model, semantic view,
  dynamic table properties with typed durations, and maintenance actions.
- The measured lossy upstream cases are intercepted here and never reach the
  upstream parser: `CREATE OR ALTER` (upstream drops the `OR ALTER` flag),
  `EXECUTE TASK` (upstream reads a prepared statement named `TASK`) and
  `SHOW GRANTS/STREAMS/PARAMETERS` (upstream returns raw tokens).
- Upstream (after validation): `SELECT` with its extensions, `INSERT`,
  `UPDATE`, `DELETE`, `MERGE`, `CREATE TABLE/VIEW/SCHEMA/DATABASE`, `DROP`,
  `GRANT/REVOKE`, `USE`, `ALTER SESSION`, `CREATE STAGE`, `COPY INTO`,
  `LIST/REMOVE`, `BEGIN/COMMIT/ROLLBACK` and `EXPLAIN`.
- Gaps in standard grammar are contributed upstream (Apache-2.0):
  `CREATE OR ALTER`, `EXECUTE TASK`, `ALTER TABLE ... SET/UNSET`,
  `MERGE ... ALL BY NAME`, `UNDROP`. Until a release contains them, LakeSpace
  intercepts them. No local patch is carried. `MERGE ... ALL BY NAME` reaches
  the pinned upstream AST as its wildcard actions (`UPDATE SET *`,
  `INSERT *`), which the LakeSpace parser refuses when written.

Every node keeps its source span so errors report line and column.

**Implementation note (M0, 2026-11-30).** The pinned `sqlparser` 0.63.0
cannot read the normative grammar losslessly: typed durations
(`RETENTION = 7 DAYS`), `PARTITION BY (DAY(c))`, symmetric `SET`/`UNSET`,
`INSERT ... BY NAME` and `ARRAY(T)` fail, and `STRUCT(...)`/`MAP(...)` become
raw strings. `LakeSpaceParser` in `engine/crates/lakespace-sql` therefore parses every
statement except queries and `INSERT`/`UPDATE`/`DELETE`/`MERGE` into the LakeSpace
AST, including `CREATE TABLE/VIEW/SCHEMA/DATABASE`, `DROP`, `GRANT/REVOKE`,
`USE`, `ALTER SESSION`, stages, `COPY`, transactions and `EXPLAIN`. Complex
types in casts are parsed with the LakeSpace type grammar and passed to the upstream
parser as opaque references. No upstream contribution is needed for parsing,
and no fork or local patch is carried.


### 6.3 Admission validator (mandatory)

The validator runs after parsing and **before** `SqlToRel` or any command
service. It is required because DataFusion 55.3 plans these clauses as a plain
scan and drops them without an error:

| Clause | DataFusion 55.3 result | Consequence without a validator |
|---|---|---|
| `AT (...)`, `BEFORE (...)` | `TableScan` of current data | Time travel returns current data |
| `CHANGES (...)` | `TableScan` | A change query returns the whole table |
| `SAMPLE`, `TABLESAMPLE` | `TableScan` | A sample returns every row |
| `START WITH ... CONNECT BY` | `TableScan` | A hierarchy query returns the unfiltered table |

Design:

- **Allowlist per AST variant and field.** The validator walks the AST with an
  exhaustive `match` (not a wildcard arm) over every `Statement`, `Query`,
  `SetExpr`, `TableFactor`, `Expr`, `DataType`, `SelectItem` and
  `FunctionArg` variant, and every optional field inside them. Each field is
  one of: **handled** (LakeSpace lowers it), **rewritten** (turned into a LakeSpace node,
  for example `AT` into a snapshot scan), or **rejected**
  (`LAKESPACE_FEATURE_UNSUPPORTED` or `LAKESPACE_SYNONYM_NOT_ALLOWED`). A field that is
  set and not on the allowlist rejects the statement.
- **Upgrade safety.** Because the match is exhaustive and non-wildcard, a new
  variant from an `sqlparser` upgrade fails to compile until someone
  classifies it; a new optional field is caught by the inventory test
  (NSQL-VAL-001, NSQL-VAL-002). A denylist is not acceptable.
- **Canonical spelling (Q3).** Upstream accepts many synonyms (`INTEGER`,
  `NUMBER`, `MINUS`, `TOP`, `DESC` for `DESCRIBE`, `NVL`). The validator
  rejects them with the canonical spelling in the hint, using the tables in
  §3 and §4.
- **Phase gating.** A form tagged for a later phase is rejected with
  `LAKESPACE_FEATURE_UNSUPPORTED` and its `feature_id`, checked against the
  feature registry.
- **Transaction state (Q4).** The validator knows the session transaction
  state and rejects non-DML statements inside `BEGIN` before binding.
- **Order.** The validator runs before name binding and authorization, so a
  rejected form reveals nothing about which objects exist.
- The same validator runs on the local and the distributed path.

**Implementation note (M0, 2026-11-30).** Allowed upstream structs are
destructured without `..`, so a new field fails to compile (NSQL-VAL-002), and
the `Query`, `SetExpr`, `Select`, `TableFactor`, `JoinOperator`, `Expr` and
`FunctionArgumentClause` matches list every variant. Four large or open enums
(`Statement` outside the DML forms, operators and literal kinds) use one
rejecting arm instead, so a new upstream variant there is refused at run time
rather than at compile time. `AT`/`BEFORE`, `CHANGES` and `SAMPLE` are rejected
until their rewrites exist; they never reach the planner.

### 6.4 Lowering to DataFusion

DataFusion 55 provides planner extension points in `datafusion-expr`
(`planner.rs`) registered on the session state
([extending SQL](https://datafusion.apache.org/library-user-guide/extending-sql.html)).
LakeSpace uses them as follows:

| Hook | LakeSpace uses it for |
|---|---|
| `ExprPlanner` | Variant paths (`v:a.b[0]`, `v['a']`) to a `variant_get` function; `::` on LakeSpace types; `ARRAY_CONSTRUCT` and `STRUCT_CONSTRUCT`; `LIKE ANY/ALL`; `EQUAL_NULL`. |
| `TypePlanner` | LakeSpace types to Arrow: `VARIANT` to the variant extension type, `TIMESTAMP(9)` and `TIMESTAMPTZ(9)` to nanosecond timestamps, `VARCHAR(n)` with its length kept in LakeSpace metadata, `ARRAY(T)`, `MAP(K, V)`, `STRUCT(...)`. Synonyms never reach it; the validator already rejected them. |
| `RelationPlanner` | `AT/BEFORE` to an Iceberg snapshot scan; `CHANGES` to a change scan over row lineage; `SAMPLE` to a sample operator; `FLATTEN` and `TABLE(fn(...))` named-argument table functions; `PIVOT/UNPIVOT`, lowered to an aggregate with `FILTER` and to `UNNEST` (`plan/pivot.rs`); `SEMANTIC_VIEW(...)` (P2). |
| UDF, UDAF, UDTF registry | The canonical function list in §4, each with its volatility and signature, registered identically on scheduler and executors. |
| Custom logical and physical nodes, Ballista codecs | The single-node `ASOF JOIN` operator uses the DataFusion 56 sorted merge kernel and the session memory pool. Distributed execution requires a versioned Ballista codec and currently fails admission. |

**Implementation note (M0, 2026-11-30).** The pinned DataFusion is 56.0.0
(`engine/crates/lakespace-sql/src/plan/`). `LakeSpaceSession` plans a validated query in
three steps:

- An AST lowering pass rewrites what DataFusion does not plan the LakeSpace way.
  A complex type in a cast becomes a resolved type that carries its canonical
  LakeSpace text. A colon path (`v:a.b[0]`) becomes an internal
  `lakespace$variant_get` call; the validator rejects user calls to any `lakespace$`
  name. `* ILIKE` and `* RENAME` become explicit select lists: DataFusion 56
  ignores `ILIKE` on a wildcard and rejects `RENAME`, so the session first
  plans a probe of the select's `FROM` to learn the wildcard's columns.
- The `TypePlanner` returns an Arrow field for every SQL type, so
  `SMALLINT`, `TIMESTAMP` (µs), `TIMESTAMP(9)` (ns), `TIMESTAMPTZ` (UTC),
  `UUID` and `VARIANT` keep their LakeSpace mapping and extension metadata.
- An `ExprPlanner` plans dot and bracket access on a `VARIANT` value as a
  variant path, and an analyzer rule ahead of type coercion turns casts from
  and to `VARIANT` into variant reads (`TRY_CAST` returns `NULL`) and
  conversions. `PARSE_JSON` and `IS_VARIANT_NULL` are registered UDFs.

DataFusion 56 plans `QUALIFY`, `GROUP BY ALL`, `* EXCLUDE`, `* REPLACE`,
`UNION [ALL] BY NAME`, `ROLLUP`, `CUBE`, `GROUPING SETS` and `TRY_CAST`
natively, and its default null order matches LakeSpace's. Engine errors map to the
§5 catalog without engine text; a fault no code covers is
`LAKESPACE_INTERNAL_ERROR`. Not yet lowered: the `RelationPlanner` forms
(`AT/BEFORE`, `CHANGES`, `SAMPLE`, `FLATTEN`) and the `ExprPlanner` rows other
than variant paths. The registry lists them as pending.

Canonical functions (`plan/functions.rs`). The lowering pass checks every
call against the §4 list, so only LakeSpace names reach DataFusion. A function
DataFusion implements under the same name is left as written; one it
implements under another name is renamed (`ARRAY_SIZE` to `cardinality`,
`APPROX_COUNT_DISTINCT` to `approx_distinct`); one with another shape is
lowered to the expression it means (`IFF` to `CASE`, `COUNT_IF` to a filtered
`COUNT`, `LISTAGG` to `string_agg`, `GET_PATH` to a variant path, `SIGN` to an
`INT`). LakeSpace registers `TRY_PARSE_JSON`, `TO_JSON`, `VARIANT_TYPE`,
`IS_ARRAY`, `IS_OBJECT`, the context functions and `UUID_RANDOM` itself.
`VARIANT_TYPE` returns the LakeSpace type name of the value; a JSON number with a
fraction is a `DOUBLE`. `CURRENT_USER()` fails when the session has no
signed-in user, as `CURRENT_ROLE()` does without an active role. `AVG` over
an integer is `DECIMAL(38,4)`. A name outside the list is
`LAKESPACE_OBJECT_NOT_FOUND` with a `did you mean` hint, a synonym is
`LAKESPACE_SYNONYM_NOT_ALLOWED`. Every §4 function is planned (NSQL-FN-001).
Each statement a session runs gets a time-ordered (version 7) UUID query ID:
`CURRENT_QUERY_ID()` returns it while the statement runs, and every error
the statement raises carries it with a position (NSQL-ERR-001). `FLATTEN`
called in an expression is
`LAKESPACE_SYNTAX_ERROR`, since it is a table function. A call that would match
its signature only by casting an argument from one type family to another
(string, number, date and time, boolean, binary) is `LAKESPACE_TYPE_MISMATCH`, so
`ROUND('1.5')` and `LPAD(n, 5, '0')` need an explicit cast. Widening inside a
family stays implicit (`LakeSpaceStrictTypes`, NSQL-FN-007). `PERCENTILE_DISC(p)` returns the
`ceil(p × n)`-th non-`NULL` value in the `WITHIN GROUP` order (at least the
first). `p` must be a literal from 0 to 1, and the function is not yet
available with `OVER`. `OBJECT_AGG(k, v)` builds one object per group from
its non-`NULL` pairs; a key repeated in a group is
`LAKESPACE_CONSTRAINT_VIOLATION`.

Object functions (`plan/object.rs`) leave out a pair whose key or value is
SQL `NULL` and keep a JSON `null`. A key given twice, or an `OBJECT_INSERT`
of an existing key without `TRUE` as the fourth argument, is
`LAKESPACE_CONSTRAINT_VIOLATION`. `OBJECT_KEYS` returns `ARRAY(VARCHAR)` in the
variant's key order, and `NULL` for a variant that is not an object.
`OBJECT_INSERT` and `OBJECT_DELETE` on such a variant are
`LAKESPACE_TYPE_MISMATCH`. The masks:

- `MASK_SHAPE` keeps its argument's type. In the value's text, ASCII
  upper-case letters become `X`, lower-case letters `x` and digits `0`;
  other characters stay. The text is cast back to the argument's type, and
  text the type cannot read is `NULL`. A number masks to zero, and a date to
  `NULL`.
- `MASK_HASH` is the hex SHA-256 of the value's text: 64 lower-case hex
  characters.
- `MASK_YEAR` keeps only the year: the first instant of that year, in the
  argument's type.

Semi-structured, array and vector functions from Snowflake
(`plan/arrays.rs`, `plan/semistructured.rs` and the element-wise aggregates
in `plan/aggregates.rs`, batch 6 of the Snowflake function backlog).
- The array functions take typed `ARRAY(T)` values and `VARIANT`s holding
  arrays, as Snowflake does. A `VARIANT` array is read as an array of
  `VARIANT` elements that compare as `=` compares variants (`1` equals
  `1.0`), a JSON `null` element is a `NULL` element, and an array result is
  a `VARIANT`; a `VARIANT` that is not an array is
  `LAKESPACE_TYPE_MISMATCH`. Positions are 0-based and a negative one
  counts from the end. Elements compare `NULL`-safe. `ARRAY_EXCEPT` and
  `ARRAY_INTERSECTION` are multiset operations in the first array's order.
  `ARRAY_MAX` and `ARRAY_MIN` return a `VARIANT`, as Snowflake does; among
  `VARIANT` elements of different kinds they follow `ORDER BY`'s order
  (booleans, numbers, text, dates and times). `ARRAY_INSERT` before the start of the array is
  `LAKESPACE_INVALID_PROPERTY`. `ARRAY_GENERATE_RANGE` (step not 0) and
  `ARRAY_REPEAT` make at most 10,000,000 elements, a deliberate difference
  from Snowflake that bounds one row's memory: more is
  `LAKESPACE_INVALID_PROPERTY` ("array_generate_range makes at most
  10000000 elements", "array_repeat makes at most 10000000 elements"). The
  vector functions take typed arrays only. They are registered under
  `lakespace$` names, because DataFusion has functions of the same names with
  other semantics.
- `ARRAYS_ZIP` and `ARRAYS_TO_OBJECT` return `VARIANT`s, as Snowflake does;
  a key given twice to `ARRAYS_TO_OBJECT` is `LAKESPACE_CONSTRAINT_VIOLATION`.
- The vector functions take arrays of numbers of the same length
  (`LAKESPACE_INVALID_PROPERTY` otherwise); `VECTOR_NORMALIZE` of a zero
  vector is `NULL`. `ARRAY_SUM` and `VECTOR_SUM`, `_MIN`, `_MAX` and `_AVG`
  aggregate element by element; `ARRAY_SUM` skips `NULL` elements, takes any
  numbers (Snowflake: floats) and is computed in `DOUBLE`; arrays of
  different lengths in a group are `LAKESPACE_INVALID_PROPERTY`.
- `AS_<type>(v)` returns the value when the variant holds that type and
  `NULL` otherwise. `AS_DECIMAL(v [, p [, s]])` takes whole and decimal
  numbers, rounding to the scale; a value that does not fit is
  `LAKESPACE_NUMERIC_OUT_OF_RANGE`. `CHECK_JSON` returns `<problem>, pos <n>`
  with the 1-based character position, as Snowflake does; a closing bracket
  where a value belongs is `misplaced }` (or `]`), Snowflake's documented
  wording, and other problems keep the JSON parser's wording.
  `GET_IGNORE_CASE` matches exactly first, then the first key in key order
  that matches ignoring case.
- `SPLIT_TO_TABLE` and `STRTOK_SPLIT_TO_TABLE` take positional arguments and
  plan as `FLATTEN` over `SPLIT` and `STRTOK_TO_ARRAY`: columns `seq`,
  `index` (from 1) and `value` (`VARCHAR`). `SPLIT` of an empty string is one
  empty part, and a `NULL` delimiter gives `NULL`, as in Snowflake.

Aggregate and window functions from Snowflake (`plan/aggregates.rs`
and lowerings, batch 5 of the Snowflake function backlog). LakeSpace's own
aggregates and window functions travel to executors by name: the plan
codecs rebuild them.
- `CORR`, `COVAR_*` and `REGR_*` are DataFusion's, `y` before `x`.
  `BITAND_AGG`, `BITOR_AGG` and `BITXOR_AGG` round numbers to `BIGINT`
  first; text is not accepted. `BOOLXOR_AGG` is true when exactly one
  value is true (numbers: not 0), `NULL` when every value is `NULL`.
- `MODE` returns the most frequent non-`NULL` value, the smallest of tied
  values (Snowflake returns any one). `SKEW` and `KURTOSIS` use Snowflake's
  sample formulas over central moments that merge without cancellation;
  `NULL` below 3 (4) values or with no spread; both return `DOUBLE`.
- `APPROX_TOP_K(x [, k [, counters]])` returns a `VARIANT` array of
  `[value, count]`, most frequent first, ties by value; `k` defaults to 1,
  `counters` to `10 * k` within 1000 to 100000. Counts are exact while the
  distinct values fit in twice `counters`; then the rarest are dropped, so
  the result is an estimate.
- `ARRAY_UNIQUE_AGG(x)` returns the distinct non-`NULL` values and
  `ARRAY_UNION_AGG(array)` each value as often as the one array holding it
  most often; both sorted (Snowflake's order is unspecified), an empty
  array when there is nothing.
- `CONDITIONAL_TRUE_EVENT(c)` and `CONDITIONAL_CHANGE_EVENT(x)` need
  `OVER (... ORDER BY ...)`: a running count of true rows, and a count from
  0 that rises when `x` differs from the row before (a `NULL` on either side
  is no change). `INTERPOLATE_FFILL` and `INTERPOLATE_BFILL` fill a `NULL`
  from the previous (next) value; `INTERPOLATE_LINEAR` interpolates in its
  single `ORDER BY` key (a number, date or timestamp) and returns `DOUBLE`.
  None of them takes a window frame. `RATIO_TO_REPORT(x)` is `x` over the
  partition's sum, `NULL` when the sum is 0; its `ORDER BY` is ignored.

Numeric, bitwise, conditional and data generation functions from
Snowflake (`plan/numeric.rs` and lowerings, batch 4 of the Snowflake
function backlog):
- `BOOLAND`, `BOOLOR`, `BOOLXOR` and `BOOLNOT` take numbers, true when they
  round to anything but 0 (`BOOLAND(2, 0.3)` is false), with SQL's
  three-valued logic: `BOOLAND(0, NULL)` is false, `BOOLOR(3, NULL)` true,
  `BOOLXOR` with a `NULL` is `NULL`.
- `GREATEST_IGNORE_NULLS` and `LEAST_IGNORE_NULLS` skip `NULL`s and are
  `NULL` only when every argument is. `REGR_VALX(y, x)` is `x` and
  `REGR_VALY(y, x)` is `y`, as `DOUBLE`, `NULL` when either is `NULL`.
- The trigonometric functions, `CBRT`, `DEGREES`, `RADIANS` and `SQUARE`
  return `DOUBLE`; a value outside a function's domain (`ACOS(2)`) gives
  NaN. `FACTORIAL` takes an integer from 0 to 33 and returns
  `DECIMAL(38, 0)`. `WIDTH_BUCKET(x, min, max, n)` is 0 below `min` and
  `n + 1` at or above `max`; `n` must be positive and the bounds different.
- The bit functions take integers, round other numbers, and return
  `BIGINT`. Snowflake's shifts return 128-bit integers; LakeSpace's are
  64-bit (a left shift of 64 or more is 0, a right shift keeps the sign).
  `GETBIT` takes positions 0 to 127, a position past 63 reading the sign.
  `BINARY` arguments and `padside` fail as not supported yet; a negative
  shift fails.
- `UNIFORM(min, max, gen)` (an integer when both bounds are, inclusive),
  `NORMAL(mean, stddev, gen)`, `ZIPF(s, n, gen)` (`n` from 1 to 16777215,
  `s` positive) and `RANDSTR(length, gen)` (0-9, a-z, A-Z) are a function
  of `gen`: a constant gives one value on every row, `RANDOM()` a new one.
  The value for a given `gen` is LakeSpace's own, not Snowflake's.

Conversion functions from Snowflake (`plan/conversion.rs` and casts,
batch 3 of the Snowflake function backlog):
- `TO_BOOLEAN` reads text, numbers, booleans and variants: `true`, `t`,
  `yes`, `y`, `on`, `1` and `false`, `f`, `no`, `n`, `off`, `0` in any case
  (no blanks around them), and any number but 0 as true; other text and a
  NaN or infinite float fail. `TRY_TO_BOOLEAN` takes text only and returns
  `NULL` for other words.
- `TO_DOUBLE` and `TO_UUID` are casts, `TRY_` forms `TRY_CAST`s. A format
  argument of `TO_DOUBLE` fails as not supported yet, as for `TO_NUMBER`.
  `TO_VARIANT` is the cast to `VARIANT`.
- `TO_BINARY(s [, fmt])` decodes `HEX` (the default; there is no
  `BINARY_INPUT_FORMAT` parameter), `BASE64` or `UTF-8`; the format is a
  literal. `TRY_TO_BINARY` returns `NULL` for undecodable text and for an
  unknown format.
- `TO_ARRAY` returns an `ARRAY` as it is and wraps any other value in a
  one-element array; on a `VARIANT` the result is a variant holding an array,
  and a JSON `null` is `NULL`. `TO_OBJECT` takes a variant holding an object
  (LakeSpace has no separate `OBJECT` type); a JSON `null` is `NULL`, any
  other value fails.

String, binary and regular-expression functions from Snowflake
(`plan/strings.rs`, batch 2 of the Snowflake function backlog) follow
Snowflake's reference and its examples, which the planner tests run:
- `CHR(0)` is the NUL character; a negative or invalid code point fails.
  `OCTET_LENGTH` and `BIT_LENGTH` count a string's UTF-8 bytes.
- `TRANSLATE` removes source characters without a target and fails when the
  target alphabet is longer. `INSERT` is `OVERLAY`, `NULL` when any
  argument is. `EDITDISTANCE` counts characters; its bound is at least 0.
- Base64 is the standard alphabet with `=` padding, which decoding
  requires; `alphabet` replaces `+`, `/` and `=`; a line length inserts a
  line feed. Hex encodes upper case unless `case` is 0. A decoded string
  must be UTF-8. The `TRY_` forms return `NULL` for input they cannot
  decode, but still fail on an invalid alphabet.
- `SOUNDEX` skips everything but ASCII letters; `SOUNDEX_P123` keeps a
  second letter coded like the first.
- `REGEXP_INSTR` and `REGEXP_SUBSTR_ALL` take Snowflake's position,
  occurrence, option, parameters (`c`, `i`, `m`, `e`, `s`) and group, with
  Rust `regex` syntax (POSIX classes such as `[[:digit:]]` included).
  Positions count characters. A group the pattern does not have gives
  `NULL`.
- `STRTOK_TO_ARRAY` returns `ARRAY(VARCHAR)`, as `SPLIT` does.
- `PARSE_URL` returns a `VARIANT` object built by its own parser: the host
  keeps any user info, the path has no leading slash, `port` is text.

Date and time functions (`plan/datetime.rs`) follow these rules:

- `DATE_ADD` is calendar arithmetic. Adding months clamps to the end of the
  month, so `2024-01-31` plus one month is `2024-02-29`. A sub-day unit on a
  `DATE` gives a `TIMESTAMP`.
- `DATE_DIFF` counts the unit boundaries crossed from the second argument to
  the third, as a `BIGINT`. Weeks start on Monday.
- `LAST_DAY` takes `YEAR`, `QUARTER`, `MONTH` (the default) or `WEEK`.
- `TIMESTAMP_FROM_PARTS` fails on parts out of range instead of carrying
  them over, and truncates nanoseconds to the microseconds a `TIMESTAMP`
  holds. `TIME_FROM_PARTS(h, m, s [, ns])` carries minutes, seconds and
  nanoseconds into the next part, as Snowflake does
  (`TIME_FROM_PARTS(0, 100, 0)` is `01:40:00`), and fails on a time outside
  one day.
- `DATE_PART` also takes units no other function takes, with Snowflake's
  numbering: `DAYOFWEEK` (Sunday is 0), `DAYOFWEEKISO` (Monday is 1, Sunday
  7), `DAYOFYEAR`, `WEEKISO`, `YEAROFWEEK` and `YEAROFWEEKISO` (the year of
  the ISO week; `WEEK` is the ISO week too), and `EPOCH_SECOND`,
  `EPOCH_MILLISECOND`, `EPOCH_MICROSECOND`, `EPOCH_NANOSECOND`: whole units
  since 1970-01-01 00:00:00 as a `BIGINT`, rounded down.
- `MONTHNAME` and `DAYNAME` return the three-letter English name (`Mar`,
  `Tue`). `NEXT_DAY(t, day)` and `PREVIOUS_DAY(t, day)` return the first
  `DATE` after, or the last before, `t` on `day`, written as its English
  name or at least its first two letters (`'mo'`).
- `CURRENT_TIME` is the statement's `CURRENT_TIMESTAMP` as a time of day in
  the session time zone.
- `CONVERT_TIMEZONE(zone, t)` returns the wall-clock `TIMESTAMP` in an IANA
  zone. It reads a `TIMESTAMPTZ` as an instant and a `TIMESTAMP` in the
  session time zone (UTC by default). A `TIMESTAMP` that the session zone
  skips or shows twice at a daylight-saving change fails with
  `LAKESPACE_INVALID_CAST`; writing the instant as a `TIMESTAMPTZ` with its offset
  resolves it (NSQL-TYPE-008).
- With a format, `TO_DATE`, `TO_TIMESTAMP`, `TO_TIMESTAMPTZ` and `TO_TIME` read strftime
  fields, as `TO_VARCHAR` writes them. Without one, the call is a cast. The
  `TRY_` forms return `NULL` where the plain forms fail with
  `LAKESPACE_INVALID_CAST`, and the message never contains the text that failed.

Expression semantics (`plan/semantics.rs`) are analyzer rules around
DataFusion's type coercion. Before coercion, a comparison or arithmetic
operator with a string on one side and a number, date, time or boolean on the
other is `LAKESPACE_TYPE_MISMATCH`; integer `/` integer divides as `DECIMAL`; and
`SUM` over an integer widens to `DECIMAL(38,0)`. After coercion, integer `+`,
`-`, `*` and negation use checked kernels, so overflow is
`LAKESPACE_NUMERIC_OUT_OF_RANGE` instead of wrapping. A numeric literal with a
decimal point is an exact `DECIMAL`. `GREATEST` and `LEAST` return `NULL` when
any argument is `NULL`, and `EQUAL_NULL(a, b)` lowers to
`a IS NOT DISTINCT FROM b`. A missing column gets a `did you mean` hint from
the columns in scope. Until LANG-002 freezes the decimal rule table, decimal
result scales are DataFusion 56's.

Policy enforcement (`plan/policy.rs`; owner decision 2026-11-30). `LakeSpaceSession` takes a
`PolicyProvider`, which the LakeSpace policy engine implements against the LakeSpace
policy store. For each table a query reads, the provider returns the active
role's row filter and column masks. The planner wraps each table scan before
optimization: a `Filter` for the row filter, and a `Projection` that
replaces each masked column with its mask, cast to the column's type. The
hook fails closed. A provider error, a missing active role or a mask for an
unknown column fails the query. `CURRENT_ROLE()` returns the session's
active role.

Flatten (`plan/flatten.rs`). DataFusion 56 plans a lateral subquery but
cannot execute one, so `, LATERAL FLATTEN(...)` and `TABLE(FLATTEN(...))` are
lowered to a lateral marker subquery. In it, `lakespace$flatten_row(input, ...)`
binds the input against the relations to its left and gives the alias the
six output columns. After planning, an unpartitioned `ROW_NUMBER() OVER ()`
numbers parents before `lakespace$flatten_v2(input, ...)` expands each into a
list of elements. Unnest repeats the parent number alongside the five
element fields. Projection pruning removes the window when no expression
uses `SEQ`. A constant input uses the same pipeline over one row.
The input is a `VARIANT`,
`ARRAY` or `MAP`; a scalar has no elements. `PATH` takes keys and `[n]`
indexes, output paths are written in that form from the input, and object
keys come in key order. Within one call each input row has a distinct `SEQ`
across all tasks. Its value conveys no ordering and can change between runs.
`FLATTEN` without `LATERAL` or `TABLE()` is `LAKESPACE_SYNTAX_ERROR` (NSQL-QRY-010, NSQL-QRY-011).

Sampling (`plan/sample.rs`). The validator admits only the dialect's
form on a named table: `SAMPLE (n ROWS)` or `SAMPLE (p PERCENT)` with
`0 ≤ p ≤ 100`, an optional `SEED (s)`, and the alias after the clause. A
sample on a subquery or table function stays held (NSQL-VAL-005).
`TABLESAMPLE` and `REPEATABLE` are rejected synonyms, and method keywords are
syntax errors. The lowering pass wraps the table in an internal derived table.
After planning, the operator goes under it: `n ROWS` sorts on a sample key
and keeps `n` rows, and `p PERCENT` keeps each row whose key is below
`p/100`. Without a seed the key is `RANDOM()`. With `SEED (s)` it is a hash
of `s` and the row's values: Arrow row encoding, FNV-1a and a splitmix64
finish, all portable. The same seed on the same snapshot therefore gives the
same sample on any machine.

Session statements (`LakeSpaceSession::execute`): `USE DATABASE d` resolves
unqualified names in `d.public`, and `USE SCHEMA s` or `USE SCHEMA d.s` in
that schema. Both fail with `LAKESPACE_OBJECT_NOT_FOUND` and leave the session
unchanged when the target does not exist. `CURRENT_DATABASE()` and
`CURRENT_SCHEMA()` follow them, and an unresolved name is never looked up in
another schema. `USE ROLE r` activates `r` when the policy store
(`PolicyProvider::may_activate`) grants it to the signed-in user, directly or
through the role hierarchy. An unquoted name folds to lower case. A role that
is not granted, or does not exist, is the same `LAKESPACE_PERMISSION_DENIED`. A
session without a store or a user refuses every `USE ROLE`. A store error
fails the statement. Each refusal leaves the active role unchanged
(NSQL-SESS-001). `DESCRIBE SESSION` returns one `(property, value)` row each
for the user, the one active role (`NULL` when none), the database, the
schema, the time zone, the policy store revision and every other session
parameter set (NSQL-SHOW-007). The production store is the PostgreSQL
privilege store of ADR-003 D1. Re-checking an active role when the revision
changes waits for that store and its security context version.

`ALTER SESSION SET` checks every value before applying any, so a failed
statement leaves the session unchanged. `ALTER SESSION UNSET` restores the
value of the level below. A parameter resolves to the session's own value,
else the user's default, else the account's (NSQL-SESS-005). The gateway
reads both defaults from the control store at sign-in
(`LakeSpaceSession::set_parameter_levels`, which checks them and fails without
change). `DESCRIBE SESSION` shows the resolved value of each. `TIMEZONE` takes an IANA zone name. It sets the zone that
`CURRENT_DATE` and `CURRENT_TIMESTAMP` read the clock in, and a final
projection shows each `TIMESTAMPTZ` output column in that zone. Only the
Arrow time zone of the column changes, never the stored instant
(NSQL-SESS-003). The session keeps the other v1 parameters for the gateway,
which applies the output formats and the statement timeout where results
leave the engine.

Quoted identifiers are put in Unicode NFC right after tokenizing, so two
spellings of one name compare equal everywhere and collide where a name must
be unique (NSQL-LEX-004). Unquoted identifiers are ASCII, and string literals
keep their code points.

**Parameters (W2, 2026-11-30).** `plan/params.rs` numbers `?` placeholders
`$1`, `$2`, ... in order. A statement uses `?` or `$n`, not both. Values bind
into the planned query as typed literals (`LakeSpaceSession::execute_with`), so
they are never parsed as SQL, and an error names the parameter, never its
value. A value of another type that converts to the parameter's type is
converted (bound text for a number). A value that does not convert is
`LAKESPACE_TYPE_MISMATCH`. A wrong number of values, or a gap in `$n`, is
`LAKESPACE_SYNTAX_ERROR` (NSQL-LEX-008). A parameter used where two types are
expected is `LAKESPACE_TYPE_MISMATCH` with a hint to cast it. `IDENTIFIER(:name)`
takes a bound name before planning: `t`, `s.t` or `db.s.t`, with
double-quoted parts kept as written. It resolves like a name written in the
text, and a bound string that is not a name is `LAKESPACE_SYNTAX_ERROR` that does
not echo it (NSQL-NAME-005). `LakeSpaceSession::describe` returns a query's
result schema and parameter types without running it, for prepared
statements.

**Distributed path (W2, 2026-11-30).** A session runs on Ballista through
`LakeSpaceSession::with_state`, which keeps the session's catalogs and functions
when the state is rebuilt for the cluster. The client plans and optimizes
the statement with every LakeSpace rule, so session values (`CURRENT_ROLE`,
`CURRENT_TIMESTAMP`, `CURRENT_QUERY_ID`) are literals before the plan leaves
it: one `CURRENT_TIMESTAMP` per statement on every partition (NSQL-FN-005).
`LakeSpaceLogicalCodec` and `LakeSpacePhysicalCodec` (`plan/distributed.rs`) wrap the
codecs of the deployment and write each LakeSpace function's definition next to
its name, so an executor rebuilds LakeSpace functions without a LakeSpace registry and
never resolves `GREATEST` or `LEAST` to the DataFusion versions, and a cast
from `VARIANT` keeps its target type. A function's result loses its field
metadata on the way to an executor, so no function decides at run time from
the variant tag of an argument: the plan converts object function values to
`VARIANT`, and `FLATTEN` reads a struct input as a variant (planning admits
no other struct). A failed task comes back as text; `engine_error` recovers
the LakeSpace code from it and drops the data values the text holds. The same
accepted and rejected statements, with the same rows and error codes, hold
locally and on a two-executor cluster (NSQL-VAL-009). The gateway admits
the single-list unnest produced by `FLATTEN` and the two split functions.
Selecting `SEQ` gathers the parents for global numbering. Upgrade gateway
and workers together. The codec rejects the earlier element layout, which
included a task-local sequence.

DataFusion's `enable_ident_normalization` stays on, which gives the lowercase
folding of Q1 without LakeSpace code. Platform statements (DDL, stream, task,
dynamic table, policy, grant, maintenance) never reach `SqlToRel`; they go to
the LakeSpace command services.

### 6.5 Feature registry

The feature registry of NOVA-SQL-002 §2 is the single source for the phase
of each grammar form, the validator's phase gate, the generated `/docs`
reference, Studio autocomplete and the assistant's capability list. A feature
is `supported` only when its conformance cases in §7 pass on the local and
the distributed path.

## 7. Conformance

The test ID list is in [grammar/conformance.md](grammar/conformance.md). It
has one family per area:

| Family | Area | Count |
|---|---|---|
| `NSQL-LEX`, `NSQL-NAME` | Lexical rules, names | 15 |
| `NSQL-DDL` | Common object forms and DDL | 21 |
| `NSQL-SHOW`, `NSQL-SESS` | Discovery, `USE`, session | 13 |
| `NSQL-QRY` | Queries | 19 |
| `NSQL-TT` | Time travel and `CHANGES` | 8 |
| `NSQL-EXPR`, `NSQL-TYPE` | Expressions and types | 24 |
| `NSQL-FN` | Functions | 7 |
| `NSQL-DML` | DML | 14 |
| `NSQL-TXN` | Transactions | 11 |
| `NSQL-STG` | Stage, `COPY INTO`, pipe | 8 |
| `NSQL-STRM` | Streams | 7 |
| `NSQL-TASK` | Tasks | 9 |
| `NSQL-DT` | Dynamic tables | 6 |
| `NSQL-GOV`, `NSQL-POL` | Grants and policies | 20 |
| `NSQL-MNT` | Maintenance | 9 |
| `NSQL-VAL` | Admission validator | 9 |
| `NSQL-PARSE` | Upstream parser regression | 4 |
| `NSQL-ERR` | Error format | 5 |

Grant and policy cases (`NSQL-GOV`, `NSQL-POL`) run against the gateway with
the PostgreSQL policy store, as the root contract requires for security
changes: `lakespace-gateway` `tests/it/policy_store.rs` writes grants and
policies through SQL into a PostgreSQL 18 store and reads under each role,
in CI's "Engine policy store (PostgreSQL 18)" job. `NSQL-GOV-004` (`GRANT ROLE`
and `REVOKE ROLE` as statements) and `NSQL-GOV-005` (`GRANT OWNERSHIP` with
`KEEP` or `DROP CURRENT GRANTS`) run there too, over metadata 0136
([POLICY_STORE.md](POLICY_STORE.md)).

## Phases

| Phase | Gate | Content |
|---|---|---|
| v1 | M0–M3 | Lexical rules and names; common forms for database, schema, table, view, stage, role and user; `SHOW`/`DESCRIBE`/`USE`/session/`EXPLAIN`; full v1 query grammar including `AT/BEFORE` and `SAMPLE`; `INSERT [OVERWRITE]`, `UPDATE ... FROM`, `DELETE ... USING`, `MERGE`; one-table transactions; all types except `GEOMETRY`; `GRANT`/`REVOKE`; table maintenance and `SHOW TABLE HEALTH` (moved from v1.x on 2026-12-01); `PIVOT`/`UNPIVOT` (moved from Phase 2 on 2026-12-01); single-node `ASOF JOIN`; streams, root SQL tasks and task graphs. |
| v1.x | M5 | Dynamic table, pipe, `COPY INTO`, `UNDROP`, `CHANGES`, connection and linked database, model, row access and masking policies. |
| Phase 2 | — | `CREATE OR ALTER`, `CLONE` (after OBJ-004), `SWAP WITH`, secure view, tags (Q6), semantic view DDL, named file format, `INSERT ALL/FIRST`, `MERGE ... NOT MATCHED BY SOURCE`. |
| Phase 3 | — | `MATCH_RECOGNIZE`, `GEOMETRY` (`GEOGRAPHY` moved to v1 on 2027-01-02). |

The P2 query form [SEMANTIC_VIEW](grammar/query.md#34-semantic-view-query)
expands to a governed relation in the Rust planner. The application publishes
definitions and supplies versioned metadata through its private resolver.
Semantic view DDL retains its separate phase.

## Legal boundary

- The dialect is described as LakeSpace SQL. LakeSpace does not call it compatible with,
  or a version of, any vendor's SQL, and does not use another vendor's name,
  logo or marks in product metadata.
- The grammar, this ADR and the future `/docs` pages are written
  independently. No vendor documentation text or examples are copied,
  translated or paraphrased; vendor pages are cited only by link.
- Before any public material (product docs, release notes, marketing, the
  dialect's name), legal reviews the name and the degree of grammar
  similarity (Q9). This ADR is internal.
- `sqlparser` and DataFusion are Apache-2.0; contributing to them and
  building on them carries no licensing conflict.

## Alternatives considered

- **Uppercase folding like the reference dialect.** Rejected (Q1): it needs a
  custom binder fold, fights DataFusion's default and makes Iceberg catalog
  names awkward.
- **A near-compatible subset to ease migration from the reference dialect.**
  Rejected (Q2): it inherits the inconsistencies and invites a compatibility
  claim LakeSpace cannot make.
- **Accepting popular synonyms.** Rejected (Q3): it multiplies documentation,
  autocomplete and test surface, and AI-generated SQL drifts between
  spellings.
- **Implicit commit on DDL and partial commit after a failed statement.**
  Rejected (Q4): both hide outcomes from the user.
- **Free-form policy bodies with a LakeSpace evaluator.** Rejected (Q5): a
  per-role `CASE` keeps every policy a set of per-role branches the policy
  store can hold and the policy engine can rank; a free-form evaluator would
  need its own decision.
- **Forking `sqlparser`.** Rejected: every measured gap can be handled by
  `LakeSpaceParser` interception or an upstream contribution.
- **Relying on DataFusion to reject unsupported clauses.** Rejected: measured
  silent drops (§6.3).

## Follow-up

- Legal review (Q9) before any public dialect material.
- Update NOVA-SQL-002 §3 and §4 to point at this ADR when that draft is next
  revised.
- Design records still needed: tag service and tag synchronization
  (Q6, phase 2), secure view semantics, the decimal arithmetic rule table
  (LANG-002), and the AI function catalog.
- Re-run the parser corpus on the `sqlparser` version pinned by the DataFusion
  release the research track adopts, and test the validator on Ballista.
- Reference-dialect behavior in the research was taken from public
  documentation and not checked on a live account; it informs design only.
