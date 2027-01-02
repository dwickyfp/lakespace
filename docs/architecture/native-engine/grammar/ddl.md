# DDL, discovery and session grammar

Target grammar from [ADR-002](../ADR-002-lakespace-sql-dialect.md). Notation,
lexical rules, names and `property` are defined in [README.md](README.md).

## 1. Common object forms

Every object kind uses the same five verbs. Kind-specific grammar only adds
structural clauses, properties and actions.

```ebnf
statement ::= create_stmt | alter_stmt | drop_stmt | undrop_stmt
            | show_stmt | describe_stmt | use_stmt | session_stmt | explain_stmt
            | query | dml_stmt | transaction_stmt            -- query.md, dml.md
            | grant_stmt | revoke_stmt                       -- governance.md
            | copy_stmt | list_stmt | remove_stmt | get_stmt | put_stmt | execute_task_stmt  -- pipelines.md
            | call_stmt                                     -- section 12

-- [v1] general form; each kind below narrows it
create_stmt ::= CREATE [ OR REPLACE ] kind [ IF NOT EXISTS ] object_name
                kind_body
-- OR REPLACE together with IF NOT EXISTS is LAKESPACE_PROPERTY_CONFLICT.
-- OR REPLACE replaces the object in one metadata commit; readers see the old
-- or the new object, never neither. The old object enters the drop retention.

-- [P2] declarative form; reserved in v1
create_or_alter_stmt ::= CREATE OR ALTER kind object_name kind_body

alter_stmt   ::= ALTER kind [ IF EXISTS ] object_name alter_action
alter_action ::= SET property+                                   -- [v1]
               | UNSET list(property_key)                        -- [v1]
               | RENAME TO object_name                           -- [v1]
               | kind_action                                     -- per kind

drop_stmt    ::= DROP kind [ IF EXISTS ] object_name [ CASCADE | RESTRICT ]   -- [v1]
-- Default is RESTRICT for every kind: the drop fails while another object
-- depends on it. CASCADE drops the dependents in the same metadata commit.

undrop_stmt  ::= UNDROP kind object_name [ RENAME TO object_name ]           -- [v1] TABLE, SCHEMA, DATABASE; other kinds [v1.x]
-- Restores the most recently dropped object of that name while it is inside
-- its RETENTION window. The target name must be free.

kind ::= DATABASE | SCHEMA | TABLE | VIEW | DYNAMIC TABLE | STREAM PIPELINE | STREAM | TASK
       | STAGE | FUNCTION | PIPE | ALERT | CONNECTION | NOTIFICATION INTEGRATION | ROLE | USER
       | MODEL | SEMANTIC VIEW | ROW ACCESS POLICY | MASKING POLICY | TAG | SECURE VIEW
```

Properties shared by every kind, with one meaning everywhere:

| Property | Value | Notes |
|---|---|---|
| `COMMENT` | string | `UNSET COMMENT` clears it. There is no `COMMENT ON` statement. |
| `RETENTION` | duration | Time travel and undrop window, capped by the storage safety policy. Kinds without data accept it for undrop only. |
| `TAGS` | `( tag_name = string, ... )` | Phase 2 (Q6); rejected in v1. |

There is no `OWNER` property. Ownership moves with `GRANT OWNERSHIP`
([governance.md](governance.md)).

## 2. Database and schema

```ebnf
-- [v1]
create_database ::= CREATE [ OR REPLACE ] DATABASE [ IF NOT EXISTS ] database_name
                    [ FROM CONNECTION object_name ]      -- [v1.x] linked database
                    [ CLONE database_name ]              -- refused in v1 (NSQL-DDL-016)
                    property*
-- properties: COMMENT, RETENTION
database_action ::= REFRESH [ SCHEMA identifier ]        -- [v1.x] linked database only

create_schema   ::= CREATE [ OR REPLACE ] SCHEMA [ IF NOT EXISTS ] schema_name
                    [ CLONE schema_name [ time_travel ] ]  -- [v1] (NSQL-DDL-030)
                    property*
-- properties: COMMENT, RETENTION
```

- A new database always contains `public`. `DROP SCHEMA public` is allowed
  only together with its database.
- A linked database exposes a foreign source (through a connection) as a
  read-only database. Writes to it are `LAKESPACE_FEATURE_UNSUPPORTED`.
- Implemented now (ADR-002 "Schemas"): `CREATE SCHEMA [IF NOT EXISTS]
  [database.]schema` with `COMMENT` and `RETENTION`, which needs `CREATE`
  on the database (under a governance store: `USAGE` on the database and
  `CREATE SCHEMA` or `OWNERSHIP` on it), and `DROP SCHEMA [IF EXISTS] ... [RESTRICT | CASCADE]`,
  which needs `DROP` or `OWNERSHIP` on the schema. `DROP SCHEMA` is
  `RESTRICT` by default and fails with `LAKESPACE_DEPENDENT_OBJECTS` while the
  schema holds a table or view; `CASCADE` drops them, and the views in
  other schemas that read them, in one metadata commit. A schema's
  `RETENTION` is the default for its tables that set none. `SHOW SCHEMAS`
  reads the owner, comment and creation time of schemas LakeSpace made.
- `CREATE DATABASE [IF NOT EXISTS] d` makes an internal database when the
  gateway configures `internal_catalog`: a Polaris catalog of its own,
  `<catalog_prefix>d` (default `lakespace_d`), allowed only the folder
  `<lake_root>/d`, and served by the principals of the configured template
  database. It needs `CREATE DATABASE` on the account; the creating role is
  then granted `USAGE` and `CREATE SCHEMA` on it through the policy store
  (a store that refuses leaves a notice; the database exists either way).
  The name is lower case, `[a-z][a-z0-9_]{0,62}`. The row in
  `lakespace_engine.internal_databases` (migration `0037_internal_databases.sql`)
  holds the name, catalog and owner role, never an address or credential;
  it is written `creating` before Polaris is touched and set `ready` once the
  database is served, so a repeated create finishes an interrupted one. Every
  gateway serves the `ready` rows at start and every 30 s after. A taken name
  is `LAKESPACE_OBJECT_EXISTS` (a notice with `IF NOT EXISTS`). Without an
  `internal_catalog` it is `LAKESPACE_FEATURE_UNSUPPORTED` with a message
  that says so. `OR REPLACE` and properties are refused, and a new database
  holds schema `public`, owned by the creating role (NSQL-NAME-003; if it
  cannot be made the statement leaves a notice and `CREATE SCHEMA` adds it).
  `DROP DATABASE d [RESTRICT | CASCADE]` drops an internal database
  (migration `0039_internal_database_drop.sql`); a configured database is
  `LAKESPACE_FEATURE_UNSUPPORTED`. `SHOW SCHEMAS`
  lists a recorded schema to a role that owns it or holds `USAGE` on it,
  even while it holds no table.
  `OR REPLACE` and other properties on a schema are
  `LAKESPACE_FEATURE_UNSUPPORTED`.
- `UNDROP SCHEMA s` (NSQL-DDL-032) restores the schema dropped last under
  the name while it is inside its `RETENTION` (1 day without one), with its
  owner, comment and retention, the tables its `DROP SCHEMA` dropped, and
  the views (in it or elsewhere) that the drop removed with them. It needs
  `CREATE` on the database. The schema's record comes back first, then its
  namespace, then each table's record and last metadata file, then the
  views in the order they read each other. If a step fails, what was
  restored is dropped again. A live schema of the name is
  `LAKESPACE_OBJECT_EXISTS`; `RENAME TO` is `LAKESPACE_FEATURE_UNSUPPORTED`.
- `UNDROP DATABASE d` (NSQL-DDL-031) restores the internal database
  dropped last under the name. `DROP DATABASE` notes when it began and its
  last step moves the database's row to
  `lakespace_engine.dropped_internal_databases` (migration
  `0041_internal_database_undrop.sql`) instead of deleting it. `UNDROP`
  makes the Polaris catalog again at the same folder, owned by the role
  that created the database, grants that role `USAGE` and `CREATE SCHEMA`
  again, and restores, as `UNDROP SCHEMA` does, each schema the drop
  removed. It is restorable while one of those schemas is inside its
  `RETENTION` (1 day for a database without schemas). It needs
  `CREATE DATABASE` on the account. A served database of the name is
  `LAKESPACE_OBJECT_EXISTS`; a schema made again since stays as it is and
  is named in a notice. Grants other roles held on the database or its
  objects by name are not restored.
- `CREATE SCHEMA s2 CLONE s [AT | BEFORE (TIMESTAMP | OFFSET => ...)]`
  (NSQL-DDL-030) clones every table of `s` as `CREATE TABLE ... CLONE`
  does (§3), all as of the same instant, and makes each view of `s` again
  in `s2` reading the clones of the tables and views it read in `s` (and
  what it read elsewhere, unchanged). It needs `CREATE` on the database
  and read access to each table and view, as a query has. Streams, tasks and dynamic tables
  are not cloned; a notice names them. `SNAPSHOT =>` names one table's
  history and is `LAKESPACE_FEATURE_UNSUPPORTED`, as are a source in
  another database and `OR REPLACE`. If any table cannot be cloned, `s2`
  is dropped again. The statement's lineage records the first object it
  creates.
- `CREATE DATABASE ... CLONE` is `LAKESPACE_FEATURE_UNSUPPORTED`
  (NSQL-DDL-016): a clone in another database would share the source's
  folder across two catalogs, and the source's orphan sweep would stop
  for as long as the clone lives. Clone its schemas instead.

## 3. Table `[v1]`

```ebnf
create_table ::= CREATE [ OR REPLACE ] TABLE [ IF NOT EXISTS ] object_name
                 ( '(' list(table_element) ')' [ table_clause* ] property* [ AS query ]
                 | table_clause* property* AS query
                 | CLONE object_name [ time_travel ] )               -- CLONE: [v1] (NSQL-DDL-029)

table_element ::= column_def | table_constraint
column_def    ::= column_name data_type [ column_option* ]
column_option ::= NOT NULL
                | DEFAULT expr                    -- constant or deterministic expression
                | COMMENT '=' string_literal
                | WITH MASKING POLICY object_name  -- [v1.x]
table_constraint ::= [ CONSTRAINT identifier ] PRIMARY KEY '(' list(column_name) ')'
                   -- informational only: not enforced, used by the optimizer and
                   -- semantic views; NOT ENFORCED is implied and not written
                   | [ CONSTRAINT identifier ] CHECK '(' expr ')'
                   -- enforced on every write; the condition reads the table's
                   -- columns, literals, comparisons, arithmetic, AND/OR/NOT,
                   -- IS NULL, IN, BETWEEN, LIKE, LENGTH/LOWER/UPPER/ABS/COALESCE

table_clause  ::= PARTITION BY '(' list(partition_transform) ')'
                | CLUSTER BY '(' list(column_name) ')'
partition_transform ::= column_name
                      | ( YEAR | MONTH | DAY | HOUR ) '(' column_name ')'
                      | BUCKET '(' integer_literal ',' column_name ')'
                      | TRUNCATE '(' integer_literal ',' column_name ')'
-- properties: COMMENT, RETENTION, PARQUET_COMPRESSION

table_action ::= ADD COLUMN [ IF NOT EXISTS ] column_def
               | DROP COLUMN [ IF EXISTS ] column_name
               | ADD CONSTRAINT identifier CHECK '(' expr ')'
               | DROP CONSTRAINT [ IF EXISTS ] identifier
               | RENAME COLUMN column_name TO column_name
               | ALTER COLUMN column_name column_change
               | PARTITION BY '(' list(partition_transform) ')'   -- partition evolution
               | CLUSTER BY '(' list(column_name) ')'
               | DROP CLUSTER BY
               | ADD ROW ACCESS POLICY object_name ON '(' list(column_name) ')'   -- [v1]
               | DROP ROW ACCESS POLICY object_name                              -- [v1]
               | SWAP WITH object_name                                           -- [P2]
               | CREATE [ OR REPLACE ] ( BRANCH | TAG ) [ IF NOT EXISTS ] identifier
                   [ ( AT | BEFORE ) '(' point ')' ] [ RETAIN duration ]         -- [v1] branches and tags
               | DROP ( BRANCH | TAG ) [ IF EXISTS ] identifier                  -- [v1] branches and tags
               | PUBLISH BRANCH identifier                                       -- [v1] write-audit-publish
               | maintenance_action                                              -- maintenance.md
column_change ::= SET DATA TYPE data_type      -- only Iceberg-safe promotions
                | SET NOT NULL | DROP NOT NULL
                | SET DEFAULT expr | DROP DEFAULT
                | SET COMMENT '=' string_literal | UNSET COMMENT
                | SET MASKING POLICY object_name | UNSET MASKING POLICY        -- [v1]
```

- `CREATE TABLE` always creates a managed Iceberg v3 table. There is no
  `USING`, `ENGINE`, `DISTRIBUTED BY` or free-form `PROPERTIES (...)`.
- Partition transforms are the Iceberg partition transforms. `CLUSTER BY`
  names one to four clustering keys, scalar columns with an order, kept as
  the table property `lakespace.cluster-by` (their field ids, so a rename
  keeps a key and a drop removes it). `INSERT` and `COPY INTO` (not with
  `ON_ERROR = CONTINUE`, which keeps file order) sort their rows by the keys; `OPTIMIZE` rewrites the files that overlap on
  them, sorted (one key) or along a Hilbert curve (two to four). Not with
  `AS SELECT`.
- `ADD COLUMN ... DEFAULT v` sets both the Iceberg `initial-default` (value
  for existing rows) and `write-default`. `SET DEFAULT` changes only
  `write-default`.
- `SET DATA TYPE` accepts only promotions that Iceberg v3 allows without a
  rewrite: `INT` to `BIGINT`, `REAL` to `DOUBLE`, widening `DECIMAL` precision
  with the same scale, and `DATE` to `TIMESTAMP`. Anything else is
  `LAKESPACE_TYPE_MISMATCH` with a hint to use `CREATE TABLE ... AS SELECT`.
- `SMALLINT` and `VARCHAR(n)` columns, also inside `ARRAY`, `MAP` and
  `STRUCT`, are stored as Iceberg `int` and `string`. `CREATE TABLE` and
  `ADD COLUMN` record the declared type by field ID in the table property
  `lakespace.declared-types`, and every write checks it ([dml.md §1](dml.md)).
  `SET DATA TYPE INT` (or `VARCHAR`) widens such a column by removing its
  declaration, and `SET DATA TYPE VARCHAR(m)` with `m` at least the declared
  length replaces the declaration in the same commit (every stored value
  fits); narrowing a column is `LAKESPACE_TYPE_MISMATCH`. Reads still
  return these columns as `INT` and `VARCHAR`.
- `GEOGRAPHY` columns are stored as Iceberg `binary` holding WKB, and
  recorded in `lakespace.declared-types` the same way. Every write checks
  that each value is WKB whose coordinates are longitude in -180..180 and
  latitude in -90..90; anything else is `LAKESPACE_INVALID_CAST`
  (NSQL-FN-009). Reads return the column as `GEOGRAPHY`. `GEOMETRY` is a
  Phase 3 type and is refused with a hint to use `GEOGRAPHY`.
- `VECTOR(FLOAT, n)` and `VECTOR(INT, n)` columns are stored as Iceberg
  `list<float>` and `list<int>` and recorded in `lakespace.declared-types`;
  every write checks the length and the elements ([query.md
  §3.6](query.md#36-vectors-v1)). A vector column cannot be a clustering
  key.
- `CREATE [OR REPLACE] TABLE [IF NOT EXISTS] t CLONE s [AT | BEFORE (...)]`
  (NSQL-DDL-029) is a zero-copy clone: `t` gets new metadata and no new
  data. The manifests of the source snapshot (the current one, or the one
  `AT` or `BEFORE` names, read with that snapshot's schema) are copied
  under `t`'s own location with a new manifest list and metadata file;
  the data files stay where they are. `t` records the source's data
  folder as its `write.data.path`, so the catalog vends `t` credentials
  for it and `t`'s own writes land there too. After the clone, `t` and `s`
  change independently: neither sees the other's writes, and `t` keeps
  reading after `DROP TABLE s`. `t` starts without history: one snapshot,
  which keeps the source snapshot's ID and time, without a parent, and an
  empty metadata log, statistics and change records; time travel on `t`
  to before that snapshot is `LAKESPACE_SNAPSHOT_EXPIRED`.
  - Who: a role that may read `s` as a query reads it (a grant, `SELECT`
    in the policy store, or ownership) and `CREATE` on `t`'s schema; `OR REPLACE` also
    needs `OWNERSHIP` of the table it replaces, which is dropped as
    `DROP TABLE` drops it (restorable with `UNDROP TABLE`). `t` is owned
    by the creating role and copies `s`'s comment and retention; grants on
    `s` are not copied.
  - Refused, creating nothing: a table with a row access or masking
    policy (the policies follow the table's name, so `t` would be read
    without them; use `CREATE TABLE ... AS SELECT`), a view (clone its
    schema), a property list, a target in another database, a dynamic
    table, and a source with a live file outside its data folder.
  - Files: the tables sharing a data folder are one share group, recorded
    in `lakespace_engine.table_clones` (migration `0040_table_clones.sql`)
    before the clone is registered. Snapshot expiry removes metadata only,
    and the orphan sweep of the table that owns the folder keeps every
    file any live member references, with its pins and in-flight writes. A
    member in another database, a member the sweep cannot read, and a
    dropped member still inside its retention stop the sweep before it
    deletes anything. A member past its retention no longer counts.
  - Catalog: Polaris allows a table location outside the namespace
    folder and a data folder another table owns only with
    `polaris.config.allow.unstructured.table.location` and
    `polaris.config.allow.overlapping.table.location` set on the catalog.
    The bootstraps set both on the lake catalog and every internal
    database's catalog (an existing catalog is updated in place). Only the
    gateway's writer principal creates tables and sets their locations,
    always at a folder of their own (`<name>_<uuid>`).
  - The clone is made through a placeholder table at the clone's
    location, whose `write.data.path` is the source's folder: its vended
    credentials write the clone's metadata. The placeholder is dropped
    (its files kept) and the clone registered from its metadata file. A
    failure removes what was written and the lineage row.
- There is no `TRANSIENT`, `TEMPORARY` or `ICEBERG` table kind in v1.
- Implemented now (ADR-002 "Table DDL"): the column, `NOT NULL`, `COMMENT`
  and `PARTITION BY` forms of `CREATE TABLE` with `COMMENT`, `RETENTION`
  and `PARQUET_COMPRESSION`, the column actions of `ALTER TABLE`,
  `ALTER TABLE ... SET | UNSET` of `COMMENT` and `RETENTION`, and
  `DROP TABLE`, `UNDROP TABLE [RENAME TO]` in the table's own schema (a
  one-part new name stays in it, as with `ALTER TABLE ... RENAME TO`),
  `CREATE OR REPLACE TABLE`, and `CREATE TABLE ... AS query`.
  `PARQUET_COMPRESSION` takes one unquoted value from `SNAPPY`, `ZSTD` and
  `UNCOMPRESSED`. It sets Iceberg's `write.parquet.compression-codec` on
  creation, before the first write. For CTAS it precedes `AS`. Omission
  leaves catalog and writer defaults intact. Clones, dynamic tables and
  `ALTER TABLE` do not accept this property.
  `RETENTION` takes whole days; another duration is
  `LAKESPACE_INVALID_PROPERTY`. A table without `RETENTION` can be restored for
  1 day after `DROP`. Each table is created at a location of its own, so a
  new table never shares a dropped table's files. `ADD COLUMN ... NOT NULL`
  needs a `DEFAULT` that gives a value (NSQL-DDL-028): the column is a required
  field whose `initial-default` the rows already written read; without one, or
  with `DEFAULT NULL`, it is `LAKESPACE_FEATURE_UNSUPPORTED`. `ADD COLUMN ... DEFAULT expr` (NSQL-DDL-013) takes a constant:
  a literal or an expression of literals and immutable functions, cast to the
  column type. It sets both the `initial-default`, which existing rows read,
  and the `write-default`. It needs table format version 3. A non-constant
  default such as `random()`, `current_timestamp`, a subquery or a column is
  `LAKESPACE_FEATURE_UNSUPPORTED`. A value that does not cast is
  `LAKESPACE_INVALID_CAST`.
  `DEFAULT expr` in `CREATE TABLE` (NSQL-DDL-026) takes the same constants and
  sets the field's `write-default` only, on `NOT NULL` columns too; with
  `AS query` it is `LAKESPACE_FEATURE_UNSUPPORTED`. `DATE` to `TIMESTAMP` is `LAKESPACE_FEATURE_UNSUPPORTED` until the
  Iceberg library promotes it. The other forms above are
  `LAKESPACE_FEATURE_UNSUPPORTED`.
- `CREATE TABLE [IF NOT EXISTS] t [(columns)] [PARTITION BY ...]
  [properties] AS query` (NSQL-DDL-015) commits the table and its rows
  together. It needs `CREATE` on the schema; the query reads under the
  creating role's row filters and masks, and that role owns the table.
  Without a column list the table takes the query's column names, LakeSpace
  types and nullability; a column whose type a table cannot hold (an
  untyped `NULL`, `VARIANT`) is `LAKESPACE_TYPE_MISMATCH`, and two columns of
  one name are `LAKESPACE_AMBIGUOUS_NAME`. A column list names one column per
  query column, cast by position (`LAKESPACE_TYPE_MISMATCH` otherwise). The
  table is made and filled under a staged name in the same schema and
  takes its name with one catalog rename, then is recorded like a
  `CREATE TABLE`: under its name there is the whole table or none. A
  failed write, a failed rename or a lost race for the name drops the
  staged table; a taken name is `LAKESPACE_OBJECT_EXISTS`, and `IF NOT EXISTS`
  on it runs nothing and leaves a notice. A query without rows makes a
  table without a snapshot. `OR REPLACE` with `AS query`, and a query
  that reads a stream, are `LAKESPACE_FEATURE_UNSUPPORTED`. Known limit: a
  gateway that stops between the staged create and the rename leaves the
  staged table (`<name>_lakespace_creating_<id>`) in the schema, as an
  interrupted `CREATE OR REPLACE TABLE` leaves `<name>_lakespace_replacing_<id>`;
  drop it with `DROP TABLE`.
- `ALTER TABLE t RENAME TO u` (NSQL-DDL-027) renames the table in its own
  schema: a one-part `u` stays in `t`'s schema, and a name in another
  schema is `LAKESPACE_FEATURE_UNSUPPORTED`. The table keeps its object ID,
  so its owner, grants, streams and history stay with it. It needs
  `OWNERSHIP`. A taken name is `LAKESPACE_OBJECT_EXISTS`. A view or dynamic
  table that reads it, or a row access or masking policy attached to it
  (policies follow table names), is `LAKESPACE_DEPENDENT_OBJECTS`; nothing
  changes. The object record takes the new name first, then the catalog;
  a refused catalog rename puts the record back.
- `CREATE OR REPLACE TABLE` on an existing table makes a new, empty table
  from the definition, with a new object ID and a location of its own, and
  drops the old table in the same metadata commit; the old table can be
  restored with `UNDROP TABLE ... RENAME TO` within its retention. A
  concurrent reader reads the old or the new table, never neither; a query
  planned against the old table that runs after the swap fails with
  `LAKESPACE_CATALOG_CONFLICT` if the columns changed, as after a concurrent
  `ALTER`. Replacing needs `CREATE` on the schema and `OWNERSHIP` of the
  existing table; the replacing role owns the new table. Grants on the old
  table do not carry over to the new one (`COPY GRANTS` is a follow-up);
  this differs from `CREATE OR REPLACE VIEW`, which keeps the view's object
  ID and grants. A table that a view reads is `LAKESPACE_DEPENDENT_OBJECTS`
  (drop or replace those views first), and so is a table whose columns a
  row access or masking policy reads (unset the policy first), so no policy
  is left pointing at a dropped column. Without a table of that name it
  creates one. `OR REPLACE` on a schema stays `LAKESPACE_FEATURE_UNSUPPORTED`.

### Table freshness

```ebnf
alter_freshness ::= ALTER TABLE object_name
                    ( SET FRESHNESS = duration [ FRESHNESS_INTEGRATION = object_name ]
                    | SET FRESHNESS_INTEGRATION = object_name
                    | UNSET ( FRESHNESS | FRESHNESS_INTEGRATION ) )
show_freshness ::= SHOW FRESHNESS [ LIKE string_literal ]
                   [ IN ( ACCOUNT | DATABASE object_name | SCHEMA object_name ) ]
                   [ LIMIT integer_literal ]
```

An active role with `ALTER` sets an interval from one second to 365 days.
The integration must allow that role. Removing the target removes its
integration. A table with no data commit uses the time the target was set.
Compaction does not count as a data commit. If older snapshots are unavailable,
the gateway retries instead of treating a replacement as a data commit.

`SHOW FRESHNESS` and `information_schema.table_freshness` show tables the
role can read or alter. A target is `pending` until checked, then `on_time`
or `late`. Each transition into `late` queues at most one notification.
The gateway checks the integration grant again when it queues the message.

### Branches and tags

```ebnf
show_branches ::= SHOW BRANCHES [ LIKE string_literal ] IN TABLE object_name
                  [ LIMIT integer_literal ]
```

A branch or tag is a name for one snapshot of a table, kept in the table's
Iceberg metadata beside `main`, the table itself. A tag always names the
same snapshot; a branch is the reference that writes to a branch will move.
Reads take them as time-travel points: `t AT (BRANCH => 'b')` reads the
branch's head and `t AT (TAG => 'v1')` the tagged snapshot ([query.md
§2.1](query.md#21-time-travel-and-change-queries)); `BEFORE` reads its
parent. `DIFF` compares either with `main` ([query.md §2.7](query.md#27-data-diff-v1)),
and `CREATE TABLE ... CLONE t AT (TAG => 'v1')` copies one.

- `CREATE BRANCH | TAG name` names `main`'s current snapshot, or with `AT`
  or `BEFORE` the snapshot at that point (`SNAPSHOT`, `TIMESTAMP`,
  `OFFSET`, `BRANCH` or `TAG`; not `QUERY`). `RETAIN duration` lets snapshot
  expiry drop the reference after that long; without it the reference is
  kept until it is dropped. Names fold to lower case unless quoted.
- While it exists, the snapshot it names and that snapshot's files are
  kept: expiry and orphan removal keep every referenced snapshot.
- A name already used is `LAKESPACE_OBJECT_EXISTS` (`IF NOT EXISTS` leaves
  it; `OR REPLACE` moves a reference of the same kind). Dropping or reading
  a name the table does not have is `LAKESPACE_OBJECT_NOT_FOUND`
  (`DROP ... IF EXISTS` drops nothing). Naming a tag as a branch, or the
  other way round, is `LAKESPACE_FEATURE_UNSUPPORTED`; `main` is
  `LAKESPACE_SYNTAX_ERROR`. A snapshot the table no longer holds is
  `LAKESPACE_SNAPSHOT_EXPIRED`.
- Creating or dropping one takes `ALTER` on the table. Listing and reading
  take what reading the table takes, and the role's row filters and masks
  apply to every branch and tag read.
- Each change is one metadata commit under the table's commit gate.
- `INSERT INTO t AT (BRANCH => 'b')` commits to the branch and leaves
  `main` ([dml.md §1](dml.md#1-insert-v1)). `PUBLISH BRANCH b` then moves
  `main` to the branch's head, when `main`'s current snapshot is in the
  branch's history (a fast-forward: nothing on `main` is lost); the branch
  stays. When `main` has moved on since the branch left it, publishing is
  `LAKESPACE_SERIALIZATION_CONFLICT`; make a new branch from `main` and
  write again. Publishing takes `ALTER` and `INSERT` on the table, and
  publishing a branch `main` already points at changes nothing.

`SHOW BRANCHES` returns `name`, `kind` (`BRANCH` or `TAG`), `snapshot_id`,
`committed_at` (when the snapshot was committed) and `retain_seconds`
(`NULL`: kept until dropped), by name.

### Environments

```ebnf
environment_stmt ::= CREATE ENVIRONMENT [ IF NOT EXISTS ] identifier [ IN SCHEMA schema_name ]
                   | DROP ENVIRONMENT [ IF EXISTS ] identifier [ IN SCHEMA schema_name ]
                   | PROMOTE ENVIRONMENT identifier [ IN SCHEMA schema_name ]
                   | USE ENVIRONMENT ( identifier | NONE )
show_environments ::= SHOW ENVIRONMENTS [ LIKE string_literal ] [ IN SCHEMA schema_name ]
```

An environment is a branch of one name on every table of a schema
(NSQL-DDL-035). It has no record of its own: the tables' branches are the
environment.

- `CREATE ENVIRONMENT dev` branches every Iceberg table of the schema (the
  current one without `IN SCHEMA`) at `main`'s current snapshot. Views,
  dynamic tables and stream pipeline targets are not branched. A table that
  already has a branch of that name makes it `LAKESPACE_OBJECT_EXISTS`;
  `IF NOT EXISTS` branches the tables that lack it. A tag of that name, or
  `main`, is refused.
- Under `USE ENVIRONMENT dev` a session reads every table that has branch
  `dev` at the branch, unless the query names a point itself, and `INSERT`
  into such a table commits to the branch. Tables without the branch read and
  write `main`. `UPDATE`, `DELETE` and `MERGE` are
  `LAKESPACE_FEATURE_UNSUPPORTED` in an environment for now.
  `USE ENVIRONMENT NONE` leaves it.
- `PROMOTE ENVIRONMENT dev` publishes the branch of every table that has it
  ([Branches and tags](#branches-and-tags), `PUBLISH BRANCH`). Every table is
  checked first: when `main` of one has moved on since the branch left it,
  the statement is `LAKESPACE_SERIALIZATION_CONFLICT` and no table changes.
  Each table is then published in its own commit; if one fails after the
  check, the tables before it are published, and `PROMOTE` again publishes
  the rest (a published table does not change again). The branches stay.
- `DROP ENVIRONMENT dev` drops the branch from every table that has it;
  without any, it is `LAKESPACE_OBJECT_NOT_FOUND` unless `IF EXISTS`.
- Each statement needs `ALTER` on every Iceberg table of the schema, and
  `PROMOTE` also `INSERT`: a role that lacks it on one table changes none.
- `SHOW ENVIRONMENTS` returns `name`, `schema_name` and `tables` (how many
  of the role's readable tables have the branch), by name.

## 4. View `[v1]`

```ebnf
create_view ::= CREATE [ OR REPLACE ] [ SECURE ] VIEW [ IF NOT EXISTS ] object_name
                [ '(' list(column_name [ COMMENT '=' string_literal ]) ')' ]
                property* AS query
-- SECURE: [P2]. properties: COMMENT
view_action ::= SET SECURE | UNSET SECURE      -- [P2]
```

A view stores its bound query. Column types are fixed at `CREATE`; a source
change that breaks the view makes the view invalid (visible in `DESCRIBE`)
instead of silently changing its result type.

- A plain view has invoker rights: the reader needs a grant on the view and
  on every object it reads, and the row filters and masks of those objects
  apply to the reader's role. A view never widens access. `SECURE VIEW`
  (phase 2) is the future owner-rights form.
- Implemented now (ADR-002 "Views"): `CREATE VIEW [IF NOT EXISTS]` with
  column names and `COMMENT`, reading, `DESCRIBE VIEW`, `SHOW VIEWS`, and
  `DROP VIEW`. Sources are bound by object ID, so renaming a source keeps
  the view. A view that no longer returns its recorded types fails with
  `LAKESPACE_TYPE_MISMATCH` and is marked invalid. `DROP` of an object a view
  reads is `LAKESPACE_DEPENDENT_OBJECTS` unless `CASCADE`, which drops those
  views too. `SECURE`, column comments, views of another database or of
  `information_schema`, and `AT`/`BEFORE` in a view are
  `LAKESPACE_FEATURE_UNSUPPORTED`.
- `CREATE OR REPLACE VIEW` replaces an existing view in place, in one
  metadata commit: a concurrent reader sees the old or the new view. The
  view keeps its object ID, so its grants, its owner and the views that
  read it stay bound. This differs from Snowflake, where a replaced view
  is a new object without its grants, and it is intentional. Replacing
  needs `CREATE` on the schema and `OWNERSHIP` of the view; without a view
  of that name it creates one. The new columns are fixed like a new
  view's: views that read it and no longer fit become invalid
  (NSQL-DDL-019), and a replaced invalid view is valid again. A view may
  not read itself or a view that reads it (`LAKESPACE_DEPENDENT_OBJECTS`).
- Known limits: `UNDROP TABLE` restores the table only; views that `DROP
  ... CASCADE` dropped with it stay dropped and must be created again. An
  invalid view is reported as `LAKESPACE_TYPE_MISMATCH` (or
  `LAKESPACE_OBJECT_NOT_FOUND` for a dropped source); a dedicated error code is
  a follow-up.

## 5. Connection `[v1.x]`

```ebnf
create_connection ::= CREATE [ OR REPLACE ] CONNECTION [ IF NOT EXISTS ] object_name property+
-- required: TYPE = POSTGRES | STARROCKS | SNOWFLAKE | S3 | ...
--           ENDPOINT = string, SECRET = string (a reference to a managed secret)
-- optional: COMMENT
```

`SECRET` holds a reference to a secret stored by LakeSpace's secret service, never
the credential itself. `DESCRIBE CONNECTION` shows the reference name only.

Implemented now (NSQL-DDL-021):

- A connection is an account-level object with a one-part name. `CREATE
  [OR REPLACE] CONNECTION [IF NOT EXISTS] c TYPE = ... ENDPOINT = '...'
  SECRET = '...' [COMMENT = '...']` needs `CREATE CONNECTION` on the
  account, and the creating role owns the connection. `SHOW CONNECTIONS
  [LIKE '...'] [IN ACCOUNT]` and `DESCRIBE CONNECTION c` list the
  connections the role holds `USAGE` on or owns; to any other role a
  connection does not exist. `ALTER CONNECTION [IF EXISTS] c SET ENDPOINT |
  SECRET | COMMENT`, `UNSET COMMENT` and `DROP CONNECTION [IF EXISTS] c`
  need its ownership. `TYPE` is fixed when the connection is created.
- `SECRET` is a reference in the form the control plane resolves storage
  and catalog connections with: `aws://<name>` (or `aws-sm://`,
  `secretsmanager://`, `aws_secrets_manager://`), an AWS Secrets Manager
  ARN, or `lakespace://<connection>` for a credential entered through
  LakeSpace (connections created before rebrand R8c keep their earlier
  scheme, which is still accepted).
  Anything else is `LAKESPACE_INVALID_PROPERTY`, and so is an `ENDPOINT` with user
  information or a query string; neither error repeats the value written.
  Connection DDL stores and returns the reference. An authorized PostgreSQL scan resolves it through the private control-plane broker.
- `DESCRIBE CONNECTION` returns one row per property (`name`, `type`,
  `endpoint`, `secret`, `object_id`, `endpoint_revision`, `owner_role`, `created_at`, `comment`); `secret` is
  the reference.
- The gateway keeps connections in its coordinator's engine database
  (`lakespace_engine.engine_connections`, migration `0025_connections.sql`),
  whose `CHECK` refuses a non-reference `secret_ref` even when written
  directly. A gateway without a coordinator database does not serve
  connections (`LAKESPACE_FEATURE_UNSUPPORTED`).
- `CREATE DATABASE name FROM CONNECTION source` requires account-level
  `CREATE DATABASE` and access to the PostgreSQL connection. Query
  `name.schema.table` with database and connection usage and table read
  privileges. A linked database is read-only. Drop the link before dropping
  its connection. Ownership transfer with `GRANT OWNERSHIP` remains open.

## 5a. Notification integration `[v1]`

```ebnf
create_notification_integration ::= CREATE [ OR REPLACE ] NOTIFICATION INTEGRATION [ IF NOT EXISTS ]
                                    object_name property+
-- required: TYPE = WEBHOOK, URL = string (an https:// webhook URL)
--       or: TYPE = EMAIL, SMTP_URL = string (smtps:// or smtp://),
--           FROM_ADDRESS = string, ALLOWED_RECIPIENTS = ( string, ... )
-- optional: ALLOWED_ROLES = ( role_name, ... ), COMMENT
alter_notification_integration ::= ALTER NOTIFICATION INTEGRATION [ IF EXISTS ] object_name
                                   ( SET property+ | UNSET name ( ',' name )* )
-- SET URL | SMTP_URL | FROM_ADDRESS | ALLOWED_RECIPIENTS | ALLOWED_ROLES | COMMENT
-- (the properties of the integration's TYPE); UNSET ALLOWED_ROLES | COMMENT
send_email ::= CALL SYSTEM$SEND_EMAIL ( string , string , string , string )
-- the integration, comma-separated recipients, the subject, the message
```

A notification integration is an account-level destination LakeSpace posts
messages to. A task's `ERROR_INTEGRATION` names one
([pipelines.md](pipelines.md) §5).

Implemented now:

- An integration has a one-part name. Only the `ACCOUNTADMIN` role creates,
  alters, drops or describes one; `ALLOWED_ROLES` names the other roles
  that may use it. `SHOW NOTIFICATION INTEGRATIONS [LIKE '...']` lists the
  integrations the active role may use, and any other is reported as not
  existing (`LAKESPACE_OBJECT_NOT_FOUND`). Use is checked against the active
  role only, not the roles granted to it.
- `TYPE = WEBHOOK` posts a JSON body (`text`, `content`, and a `lakespace`
  object with the source, its name, the error code and the time) to `URL`
  with the header `X-LakeSpace-Notification-Id`, the message's ID, which
  stays the same across retries. Slack and Discord incoming webhooks and
  Microsoft Teams workflows read the body as it is.
- `URL` is `https://host[:port][/path][?query]` without user information, a
  fragment or whitespace, at most 2048 characters; anything else is
  `LAKESPACE_INVALID_PROPERTY`, and the error never repeats the URL. A host
  that is an internal address literal (loopback, private, link-local,
  shared, documentation, multicast, reserved, or IPv6 unique and link
  local) or a name without a dot is refused. The URL is sealed
  (AES-256-GCM) under the gateway's notification key, bound to the
  integration, and never returned: `SHOW` and `DESCRIBE` give its `host`.
  The statement counts as carrying a secret, so its text is not kept.
- A gateway without a notification key, or without a coordinator database,
  does not serve integrations (`LAKESPACE_FEATURE_UNSUPPORTED`). A gateway
  whose key differs from the one an integration was sealed with reports
  the URL as unreadable and delivers nothing until `ALTER ... SET URL`.
- Delivery: the message is recorded first, in the transaction that decides
  it, then a gateway worker posts it. Before connecting, the worker
  resolves the host and refuses every internal address, and connects only
  to an address it checked; it never follows a redirect or uses a proxy.
  A 2xx answer delivers it. A 408, 429, 5xx answer or a network failure is
  tried again after 30 seconds, doubling up to an hour, for 8 attempts in
  all; any other answer fails it at once. `SHOW` and `DESCRIBE` count the
  `pending` and `failed` messages and give `last_sent_at` and the fixed
  reason of the latest failure (`last_error`, such as `HTTP 404`).
- `DROP NOTIFICATION INTEGRATION` drops its undelivered messages. A task
  whose `ERROR_INTEGRATION` names a dropped integration reports nothing.
- `TYPE = EMAIL` (engine migration 0048) mails through an SMTP relay.
  `SMTP_URL` is `smtps://[user[:password]@]host[:port]` (TLS from the
  start, port 465) or `smtp://...` (port 587, `STARTTLS` required: a relay
  that does not offer it gets nothing), percent-encoded, without a path; its
  host follows the webhook host rules. It is the sealed secret, and the
  statement carries a secret. `FROM_ADDRESS` is the sender and
  `ALLOWED_RECIPIENTS` 1 to 50 addresses (`local@domain`, ASCII, without
  spaces, brackets, quotes or line breaks); both are shown by `SHOW` and
  `DESCRIBE` (`from_address`, `allowed_recipients`). A task failure, an
  alert or `SYSTEM$SEND_NOTIFICATION` mails every allowed recipient, with
  the subject `LakeSpace <source>: <name>`.
  `CALL SYSTEM$SEND_EMAIL('<integration>', '<recipients>', '<subject>',
  '<message>')` mails the named recipients (comma-separated), each of which
  must be allowed (`LAKESPACE_PERMISSION_DENIED` otherwise, before anything
  is queued); the subject is one line of at most 200 characters. At
  delivery the recipients still allowed get it, and a message none of
  whose recipients is still allowed fails. The relay's certificate is
  checked against the platform roots; the user and password go only inside
  TLS, as `AUTH PLAIN`. The mail is UTF-8 text, base64 encoded, with a
  `Message-ID` from the notification ID. A 4xx reply or a network failure
  is tried again as a webhook is; a 5xx reply fails it, and `last_error`
  keeps the step and code only (`SMTP 550 at RCPT`).

## 6. Model `[v1]` and semantic view `[P2]`

```ebnf
create_model ::= CREATE [ OR REPLACE ] MODEL [ IF NOT EXISTS ] object_name
                 property+ AS query
-- properties: TYPE = FORECAST | CLASSIFICATION | REGRESSION | ANOMALY | CLUSTERING
--             TARGET = column_name, TIMESTAMP_COLUMN = column_name,
--             SERIES = ( list(column_name) ), OPTIONS = ( property+ ), COMMENT

create_semantic_view ::= CREATE [ OR REPLACE ] SEMANTIC VIEW [ IF NOT EXISTS ] object_name
    TABLES '(' list(sv_table) ')'
    [ RELATIONSHIPS '(' list(sv_relationship) ')' ]
    [ DIMENSIONS '(' list(sv_item) ')' ]
    [ METRICS '(' list(sv_item) ')' ]
    property*
sv_table        ::= identifier AS object_name [ PRIMARY KEY '(' list(column_name) ')' ]
sv_relationship ::= identifier '(' list(column_name) ')' REFERENCES identifier
sv_item         ::= identifier '.' identifier AS expr [ COMMENT '=' string_literal ]
```

The LakeSpace app trains a model: its statement path reads the statement
analysis's `model` detail, asks `AuthorizeCreateModel` (`CREATE MODEL` on the
current schema) and runs the query as the caller. The model name has one
part, `SERIES` names one column, and `OPTIONS` takes `ALGORITHM`, `FEATURES`,
`HYPERPARAMETERS`, `TEST_SIZE`, `HORIZON`, `FREQUENCY` and `MODE`; the app
refuses anything else, `COMMENT` included. A plain `CREATE MODEL` refuses an
existing model, `OR REPLACE` trains a new version and `IF NOT EXISTS` keeps
it. A Flight SQL or ADBC client is refused with a hint to a worksheet or the
MySQL connection.

Models are queried with `TABLE(FORECAST(MODEL => m, HORIZON => 14))` and
`TABLE(PREDICT(MODEL => m, INPUT => (query)))` ([query.md §2.6](query.md)),
and semantic views with `SEMANTIC_VIEW(...)` ([query.md](query.md)).

## 7. Discovery: SHOW and DESCRIBE `[v1]`

```ebnf
show_stmt  ::= SHOW show_kind [ LIKE string_literal ] [ IN scope ] [ LIMIT integer_literal ]
             | show_grants                               -- governance.md
show_kind  ::= DATABASES | SCHEMAS | TABLES | VIEWS | DYNAMIC TABLES | STREAMS | TASKS
             | STAGES | PIPES | CONNECTIONS | ROLES | USERS | MODELS | SEMANTIC VIEWS
             | ROW ACCESS POLICIES | MASKING POLICIES | TAGS | COLUMNS | FUNCTIONS
             | USER FUNCTIONS | PARAMETERS | QUERIES | TABLE HEALTH
             | COLUMN LINEAGE | IMPACT
scope      ::= ACCOUNT | DATABASE database_name | SCHEMA schema_name
             | TABLE object_name | SESSION | ROLE role_name | USER user_name

describe_stmt ::= DESCRIBE kind object_name
                | DESCRIBE SESSION
                | DESCRIBE QUERY string_literal          -- by query ID
cancel_stmt   ::= CANCEL QUERY string_literal            -- by query ID
```

- `SHOW <kinds>` returns exactly the rows of the matching
  `information_schema` view, with the same lowercase snake_case columns
  (`name`, `database_name`, `schema_name`, `owner_role`, `created_at`,
  `comment`, then kind-specific columns). Anything more complex is a normal
  `SELECT` on `information_schema`.
- Without `IN`, `SHOW DATABASES` lists the account, `SHOW SCHEMAS` the
  current database and every other kind the current schema.
- `SHOW DATABASES` lists each database the role reads a table in, and each
  database it holds `USAGE` on (granted, inherited or through ownership),
  so a new, empty database shows once the role may use it. Its `owner_role`
  is the role that created it with `CREATE DATABASE`; a database the
  deployment configures has none (NULL).
- `LIKE` is case-insensitive. There is no `STARTS WITH`, `TERSE` or `FROM`.
- Without `LIMIT`, the server limit applies. A truncated result carries a
  warning in the result metadata; it is never cut silently.
- `SHOW ROLES` lists the roles granted to the current user. `SHOW GRANTS`
  always names its scope (`ON` object, `TO ROLE`, `TO USER`, `OF ROLE`); its
  grammar is in [governance.md](governance.md).
- `DESCRIBE <kind>` returns one row per property (`property`, `value`,
  `default`, `source`); for tables and views, one row per column.
  The properties are the columns of the object's `SHOW` row, in order;
  `value` is their text (NULL for NULL). `source` is `DEFAULT` for a
  property the creator gives that holds its default, `USER` for one that
  does not, and `SYSTEM` for a value LakeSpace keeps (state, offsets, owner,
  times); `default` is set for the given properties only. Implemented now
  (NSQL-SHOW-005): `DATABASE`, `SCHEMA`, `STREAM`, `TASK` and
  `DYNAMIC TABLE`. A database or schema is described while the role reads
  a table in it, as `SHOW` lists it. Kinds without objects yet are
  `LAKESPACE_FEATURE_UNSUPPORTED`.
- Implemented now (NSQL-SHOW-001): `SHOW DATABASES | SCHEMAS | TABLES |
  VIEWS | COLUMNS | STREAMS | TASKS | TASK RUNS | LOADS | DYNAMIC TABLES`
  and the `information_schema` views `databases`, `schemata`, `tables`,
  `views`, `columns`, `streams`, `tasks`, `task_runs`, `loads` and
  `dynamic_tables`, with the same rows
  and columns. `SHOW QUERIES` and `SHOW TABLE HEALTH` are inspectors
  without a view. The other kinds are `LAKESPACE_FEATURE_UNSUPPORTED` until
  their objects exist.
- `DESCRIBE SESSION` returns the principal, the single active role, the
  current database and schema, the session parameters and the policy revision.
- `DESC` is not an abbreviation of `DESCRIBE` (`LAKESPACE_SYNONYM_NOT_ALLOWED`).
- Query inspector (M6-004). `SHOW QUERIES` lists statement records newest
  first, with columns `query_id`, `user_name`, `role_name`, `pool`, `kind`
  (`read` or `write`), `state` (`queued`, `running`, `succeeded`, `failed`,
  `cancelled`, `interrupted`), `error_code`, `reason`, `started_at`,
  `finished_at`, and the counts `rows_scanned` (rows the scans produced),
  `bytes_read`, `estimated_rows` (what the scans are expected to produce in
  all, from table metadata, `NULL` when unknown), `peak_memory_bytes`
  (the most memory the query held at once) and `cpu_time_ms` (the
  milliseconds its operators spent computing, summed over operators and
  partitions; `NULL` for a record written before it was counted,
  NSQL-SHOW-009) and `rows_produced` (the rows the statement returned;
  `NULL` for a record written before they were counted, NSQL-SHOW-010);
  never a statement's text. A statement waiting for its pool's admission
  on the gateway instance asked is listed first as `queued`, with
  `started_at` the time it arrived and no counts, under the same `IN`
  rules; `CANCEL QUERY` stops it before it runs, and once admitted it is
  `running`. Queued statements of another instance are not listed. The
  counts are final once a query ended and so far while it runs on the
  gateway instance asked (its progress, for example "2 of about 5 rows
  scanned"); they are `NULL` for a statement without rows and for a
  running statement of another instance. Without `IN` it lists the
  user's own statements, or every statement under the active role
  `ACCOUNTADMIN`. `IN USER user_name` names one user (another user only
  for `ACCOUNTADMIN`), `IN ACCOUNT` every user (`ACCOUNTADMIN` only); other
  scopes and `LIKE` are `LAKESPACE_FEATURE_UNSUPPORTED`. `DESCRIBE QUERY` returns
  the same columns for one statement and one more, `function_calls`: a JSON
  object that maps each user function's qualified name to the rows the
  statement evaluated it for, for example
  `{"sales.public.net_price":120}`. User functions are SQL functions
  ([section 10](#10-sql-function-v1)), counted as
  `database.schema.function`, and the registered AI functions, counted as
  `lakespace.ai_<name>` ([ai_functions.md](ai_functions.md)); built-in
  functions are not counted. It is `{}`
  for a query that ran no user function and `NULL` for a statement without
  a query plan (DDL, DML without one) or a running statement of another
  instance. Like the counts, it is so far while the statement runs on the
  instance asked and final once it ended; a cancelled or failed statement
  keeps the count it reached, and a result served from the result cache
  evaluated nothing. It is kept with the record for the records' retention
  (`retain_days`); it holds names and counts, never an argument or a
  result. `CANCEL QUERY` stops a statement
  that has not ended, whether it waits for its pool, plans, runs without
  rows or has rows kept or being read, with `LAKESPACE_QUERY_CANCELLED`, frees
  its place and returns one row,
  `status` = `cancelled`: the user's own from any of their sessions, any
  statement under `ACCOUNTADMIN` (audited with reason `accountadmin`). A
  statement that does not exist, is not visible or is no longer running is
  `LAKESPACE_OBJECT_NOT_FOUND`, so an ID reveals nothing. These run beside the
  workload pool's places, so they work while the pool is full.

### Column lineage

`SHOW COLUMN LINEAGE IN TABLE t` lists, for each column of `t`, the
columns of other tables a write into `t` took its value from;
`SHOW IMPACT IN TABLE t` lists the columns of other tables written from a
column of `t` (NSQL-SHOW-011).

- A write records its column lineage when it runs: `INSERT ... SELECT`
  (and `INSERT ... VALUES`, which has no source) and `CREATE TABLE ... AS
  SELECT`. The planner traces each target column through projections,
  aggregates, windows, joins, unions and scalar subqueries. A column that
  only filters, joins, groups or orders rows is not a source: in
  `SELECT c.city, SUM(o.amount) FROM o JOIN c ON ... WHERE o.id > 0 GROUP BY
  c.city`, `city` comes from `c.city` and the sum from `o.amount`. A plan
  node the planner does not trace gives its outputs every column of its
  inputs, so no source is left out.
- Writes in an explicit transaction, `MERGE`, `UPDATE`, `COPY INTO` and
  refreshes of dynamic tables and stream pipelines record table lineage
  only, not yet column lineage.
- `SHOW COLUMN LINEAGE` returns `column`, `source_table`, `source_column`,
  `statement_kind` and `last_seen_at` (when a write last recorded the edge,
  RFC 3339 in UTC); `SHOW IMPACT` returns `column`, `target_table`,
  `target_column`, `statement_kind` and `last_seen_at`. One row per edge,
  by column. `LIKE` filters the column of `t`; `LIMIT` applies as for
  other `SHOW` forms.
- The role must be able to read `t`. An edge to a table the role cannot
  read is left out, so the listing reveals no table the role does not see.
- An edge stays listed after the query that made it changes; `last_seen_at`
  tells an old edge from a current one. The record is the gateway's write
  lineage, kept as long as the table lineage it belongs to.

## 8. USE and session `[v1]`

```ebnf
use_stmt     ::= USE DATABASE database_name
               | USE SCHEMA schema_name
               | USE ROLE role_name
session_stmt ::= ALTER SESSION SET property+
               | ALTER SESSION UNSET list(property_key)
               | ALTER USER user_name SET property+        -- user-level defaults
               | ALTER ACCOUNT SET property+               -- ACCOUNTADMIN only
```

- `USE ROLE` switches the one active role. `USE SECONDARY ROLES` does not
  exist and is a syntax error with a hint.
- `USE <name>` without a kind is not accepted; the kind is always written.
- Session parameters in v1: `TIMEZONE`, `QUERY_TAG`, `STATEMENT_TIMEOUT`,
  `DATE_OUTPUT_FORMAT`, `TIMESTAMP_OUTPUT_FORMAT`, `BINARY_OUTPUT_FORMAT`.
  Levels resolve account, then user, then session.
- No parameter changes parsing, name binding, typing or whether an operation
  is deterministic. A new parameter must pass this rule before it is added.
- There is no `SET x = v` session variable statement in v1.

## 9. EXPLAIN `[v1]`

```ebnf
explain_stmt ::= EXPLAIN [ LOGICAL | PHYSICAL | DISTRIBUTED ] [ ANALYZE ] statement
```

`EXPLAIN` redacts policy expressions and secrets. `EXPLAIN ANALYZE` runs the
statement and needs the privileges of that statement. On DML, DDL and other
statements with side effects it is `LAKESPACE_FEATURE_UNSUPPORTED` in v1, so an
`EXPLAIN` never writes.

`EXPLAIN` returns `plan_type` and `plan` rows: the query's own logical plan
(`logical_plan`), then a `lakespace_policy` row for each table whose row access or
masking policy applies to the active role. Policy expressions are left out,
not shown in a redacted form.

`EXPLAIN ANALYZE <query>` runs the governed query on the gateway, discards
its rows and returns an `analyzed_plan` row (one line per physical operator,
children indented, each with `rows=`, `time=` and any spills), a `summary`
row (rows returned, total time) and the `lakespace_policy` rows. Operators
are shown by name only: no expressions, files or locations. Under a policy
the row counts of each scan and of the pass-through operators directly
above it are `rows=not shown`, since they may count rows the role cannot
see.

## 10. SQL function `[v1]`

```ebnf
create_function ::= CREATE [ OR REPLACE ] FUNCTION [ IF NOT EXISTS ] object_name
                    '(' [ list(argument_name type) ] ')' RETURNS type
                    [ LANGUAGE SQL ] property* AS ( string_literal | dollar_string )
-- properties: COMMENT
drop_function   ::= DROP FUNCTION [ IF EXISTS ] object_name
show_functions  ::= SHOW USER FUNCTIONS [ LIKE string_literal ]
                    [ IN ( ACCOUNT | DATABASE database_name | SCHEMA schema_name ) ]
```

**What it does.** A SQL function gives one scalar expression of its
arguments a name. A query calls it like a built-in function and gets the
expression's value, cast to the declared return type:

```sql
CREATE FUNCTION sales.public.net_price(price DECIMAL(12,2), tax DECIMAL(4,2))
  RETURNS DECIMAL(12,2)
  COMMENT = 'price with tax'
  AS 'price * (1 + tax)';

SELECT order_id, net_price(price, tax) AS net FROM sales.public.orders;
```

**Why.** A rule written once (a net price, a fiscal quarter, a cleaned-up
code) is called everywhere by name instead of being copied into every
query, and replacing the function changes every caller at once. Because a
function is a governed schema object, who may call it is decided the same
way as who may read a view.

**How it behaves.**

- **A schema object.** A function has a `database.schema.name` name in the
  same name space as the schema's tables, views and stages, an owner (the
  role that created it), a comment and a revision. A call names it with
  one, two or three parts, resolved like a table name
  ([section 1](#1-common-object-forms)); no other schema is searched.
- **Privileges.** Creating needs `CREATE FUNCTION` on the schema; calling
  or listing it needs `USAGE` on the function or its ownership, and `USAGE`
  on its database and schema; `OR REPLACE` and `DROP` need its ownership. A
  role without `USAGE` is told the function does not exist, so a call
  reveals nothing about functions the role may not use
  ([governance.md section 2](governance.md#2-grants-v1)).
- **The body is one expression of the arguments.** It may use the
  arguments, literals, built-in functions and other SQL functions. It may
  not read a table, hold a subquery, or use an aggregate, a window function
  or an AI function ([ai_functions.md](ai_functions.md)): reading tables is
  what a view is for, a function called on each row must not hide a query,
  and AI functions run in the statement's batches and limits. Such a body is
  `LAKESPACE_FEATURE_UNSUPPORTED` at `CREATE`, and nothing is recorded. A
  function may call others at most 8 deep and never itself, directly or
  through another.
- **Checked at `CREATE`, planned again at every call.** `CREATE` plans the
  body once under the creating role, so a body that does not plan (an
  unknown name, a type that does not fit) is refused before it is recorded.
  The body is kept as written. Each statement that calls the function
  plans it again under the caller's active role: a function never carries
  its creator's rights, the functions it calls are resolved when it runs,
  a replaced function is used from the next statement on, and a dropped one
  makes the call fail as an unknown function.
- **Arguments and result.** Each argument is converted to its declared type
  when it fits without loss: integers widen, an integer or a `DECIMAL`
  becomes a `DECIMAL` whose scale is at least its own (so `0.11` is a
  `DECIMAL(4,2)` argument), any number becomes a `DOUBLE`, text stays
  text, a `DATE` becomes a `TIMESTAMP` and `NULL` becomes anything. Any
  other type (a `DOUBLE` for a `DECIMAL`, a scale that would be rounded,
  text for a number) is `LAKESPACE_TYPE_MISMATCH` when the call is
  planned, and a value whose digits do not fit the declared precision is
  an error when the call runs. The result is cast to the return type with
  `CAST`. A `NULL` argument is
  passed to the body, which decides the result.
- **Built-in names come first.** An unqualified call of a built-in
  function's name always calls the built-in; a function of the same name
  is called with a qualified name (`public.abs(x)`).
- **Counted, never cached.** `DESCRIBE QUERY` reports the rows each function
  was evaluated for under `database.schema.function`
  ([section 7](#7-discovery-show-and-describe-v1)). A query that calls a
  SQL function is never served from the result cache.
- `SHOW USER FUNCTIONS` returns `name`, `database_name`, `schema_name`,
  `arguments` (for example `(price DECIMAL(12,2), tax DECIMAL(4,2))`),
  `return_type`, `language` (`SQL`), `body`, `owner_role`, `created_at` and
  `comment`, for the functions the role may call. Without `IN` it lists the
  current schema. It has no `information_schema` view yet; `SHOW FUNCTIONS`
  lists the built-in functions.
- Not served (`LAKESPACE_FEATURE_UNSUPPORTED`): languages other than SQL
  (Python, Java and JavaScript functions are deferred), `RETURNS TABLE`,
  `SECURE` functions, two functions of one name with different arguments,
  `ALTER FUNCTION`, `DESCRIBE FUNCTION`, and calls from a query that runs on
  the distributed runtime. `DROP FUNCTION` takes the name without its
  argument types.

## 12. System procedures: CALL `[v1]`

```ebnf
call_stmt ::= CALL system_procedure '(' [ list(call_argument) ] ')'
system_procedure ::= SYSTEM$CREATE_SEMANTIC_VIEW_FROM_OSSIE_YAML   -- (schema, yaml [, validate_only])
                   | SYSTEM$READ_OSSIE_YAML_FROM_SEMANTIC_VIEW     -- (semantic view)
call_argument ::= string_literal | dollar_string | TRUE | FALSE
```

- **What.** `CALL` runs a system procedure. The two procedures create a
  semantic view from an Apache Ossie (incubating; formerly Open Semantic
  Interchange) semantic model and read one back as Ossie YAML, as
  Snowflake's procedures of the same names do. LakeSpace accepts Ossie
  `0.1.1`, the stable release.
- **Why.** Semantic views are LakeSpace's semantic layer. Following the open
  standard lets a model written for another tool, or exported from one, be
  used as is, and lets a LakeSpace view move to any tool that reads Ossie.
- **How.** The parser checks the procedure and its signature: the schema is
  a string `'<database>.<schema>'`, the YAML a string (`$$...$$` keeps it
  readable), `validate_only` `TRUE` or `FALSE` (default `FALSE`); the view a
  string `'<database>.<schema>.<view>'`. Any other procedure is
  `LAKESPACE_FEATURE_UNSUPPORTED`; a wrong argument is a syntax error at it.
  The LakeSpace app keeps semantic views, so it answers the call as the
  caller, from the statement analysis's `procedure` detail
  (`{"name", "arguments"}`), as it trains a `CREATE MODEL`. A create asks the
  gateway's `AuthorizeCreateSemanticView` action first: the active role needs
  `CREATE SEMANTIC VIEW` on the schema (granted, or through the schema's
  ownership) with `USAGE` on its database and the schema
  ([governance.md](governance.md) section 2). The app then checks that the
  role reads every dataset's source table, and the creator owns the view.
  `validate_only => TRUE` runs every check and stores nothing.
- **Results.** A create returns one row, `status`; a read returns one row,
  `ossie_yaml`. The statement analysis reports a create as changing the
  schema, and a check or a read as reading only.
- **Not served here.** A Flight SQL or ADBC client is refused with a hint to
  a LakeStudio worksheet or the MySQL connection, where the app answers
  system procedures. User procedures (`CREATE PROCEDURE`) are not LakeSpace
  SQL.
