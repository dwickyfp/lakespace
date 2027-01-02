# DML and transaction grammar

Target grammar from [ADR-002](../ADR-002-lakespace-sql-dialect.md). Notation and
lexical rules are in [README.md](README.md). Every write to a managed table
commits one Iceberg v3 snapshot; row-level changes are written as deletion
vectors.

## 1. INSERT `[v1]`

```ebnf
dml_stmt     ::= insert_stmt | update_stmt | delete_stmt | merge_stmt

insert_stmt  ::= INSERT [ OVERWRITE ] INTO object_name
                 [ AT '(' BRANCH '=>' string_literal ')' ]
                 [ '(' list(column_name) ')' | BY NAME ]
                 ( VALUES list('(' list(expr_or_default) ')') | query )
expr_or_default ::= expr | DEFAULT
```

- Without a column list, values are matched by position to all columns.
  `BY NAME` matches the query's output columns to table columns by name;
  table columns that are not named get their default.
- `INSERT OVERWRITE` replaces the whole content of the table in one snapshot.
  Readers see the old or the new content, never a mix. There is no partial
  overwrite of selected partitions in v1.
- A column omitted from the list gets its `write-default`, or `NULL`. A
  `NOT NULL` column with neither is an error before any data is written.
- Multi-table insert (`INSERT ALL`, `INSERT FIRST`) is `[P2]`: it needs a
  multi-table commit.
- `AT (BRANCH => 'b')` writes to branch `b` of the table ([ddl.md
  §3](ddl.md#branches-and-tags)): the commit moves the branch and leaves
  `main`, so the rows can be checked (`SELECT ... FROM t AT (BRANCH =>
  'b')`) before `ALTER TABLE t PUBLISH BRANCH b` makes them `main`'s
  (write, audit, publish; NSQL-DDL-034). It takes the same `INSERT`
  privilege, defaults, casts, declared-type and `CHECK` rules as any
  `INSERT`. A tag is `LAKESPACE_FEATURE_UNSUPPORTED` and a name the table
  has no branch of `LAKESPACE_OBJECT_NOT_FOUND`. `OVERWRITE`, a stream as
  the source and an open transaction are not served with a branch yet, and
  neither are `UPDATE`, `DELETE` and `MERGE` on a branch.

What the engine serves today (`lakespace-sql` with `lakespace-gateway`):

- `INSERT [OVERWRITE] INTO t [(columns) | BY NAME] VALUES ... | query` into
  an Iceberg table, as one snapshot (`OVERWRITE` as one `overwrite`
  snapshot). An `INSERT` that adds no rows commits nothing.
- The role needs `INSERT` on the table, and `INSERT OVERWRITE` also needs
  `DELETE`. The query is read under the inserting role's policy, so row
  filters and masks apply to what it copies. `INSERT OVERWRITE` is refused
  when the role reads the table through a row filter, because it would
  remove rows the role cannot see.
- Values are cast to the column types. A `NOT NULL` column with no value,
  or a `NULL` in one, fails with `LAKESPACE_CONSTRAINT_VIOLATION` and nothing
  is committed. `DEFAULT` in `VALUES` writes `NULL`.
- The writer checks every row it writes, for every statement and rewrite,
  naming the column, never the value; nothing is committed:
  - a `MAP` that repeats a key fails with `LAKESPACE_CONSTRAINT_VIOLATION`. (No
    Arrow map holds a `NULL` key.)
  - a `SMALLINT` value outside -32768..32767 fails with
    `LAKESPACE_NUMERIC_OUT_OF_RANGE`, and a `VARCHAR(n)` value longer than `n`
    characters with `LAKESPACE_VALUE_TOO_LONG`. Iceberg stores these columns as
    `int` and `string`; the declared type is kept by field ID in the table
    property `lakespace.declared-types`, which `CREATE TABLE` sets and
    `ALTER TABLE` changes in the same commit as the schema (`ADD COLUMN`
    declares, `DROP COLUMN` and `SET DATA TYPE` remove the declaration, a
    rename keeps it). A property that does not parse refuses every write.

  A row another engine wrote with such a value can be read but not written
  again, so a rewrite of its file fails the same way.
- No DML writes a dynamic table (only its refresh does) or a table of a
  database the deployment configures without write credentials: `INSERT`,
  `INSERT OVERWRITE`, `UPDATE`, `DELETE` and `MERGE` fail with
  `LAKESPACE_FEATURE_UNSUPPORTED` and commit nothing, whatever the role's
  privileges. The same holds for a table of a linked database (`CREATE
  DATABASE ... FROM CONNECTION`, NSQL-DDL-020), inside a transaction too:
  the refusal comes before the source table is opened, and a role without
  `USAGE` on the linked database or its connection is refused with
  `LAKESPACE_PERMISSION_DENIED` first (NSQL-DML-013).
- The result is one row, `rows_inserted`; a Flight SQL update returns the
  same count. An `INSERT` into a change-tracked table is a change that its
  streams return.
- An `INSERT` whose query reads a stream consumes it: the stream's offset
  moves once the write commits ([pipelines.md §4](pipelines.md)).
- Not yet: columns with a `write-default` (refused with
  `LAKESPACE_FEATURE_UNSUPPORTED`), `INSERT OVERWRITE` inside an explicit
  transaction, and `INSERT OVERWRITE` that reads a stream. Inside `BEGIN`,
  a query-sourced insert reads the transaction's view; a query that reads a
  stream must read it directly as its only source. `UPDATE` and `DELETE` are
  in §2 and §3.

## 2. UPDATE `[v1]`

```ebnf
update_stmt ::= UPDATE object_name [ alias ]
                SET list(column_name '=' expr_or_default)
                [ FROM list(from_item) ]
                [ WHERE expr ]
```

If one target row matches more than one source row through `FROM`, the
statement fails with `LAKESPACE_DML_NONDETERMINISTIC` and writes nothing. No
parameter turns this check off.

What the engine serves today (`lakespace-sql` with `lakespace-gateway`), for `UPDATE`
and `DELETE` alike:

- One target table. Without `FROM` or `USING`, the `WHERE` condition and
  each `SET` value are scalar expressions over the target row, and a
  subquery fails with `LAKESPACE_FEATURE_UNSUPPORTED`.
- With `UPDATE ... FROM` or `DELETE ... USING`, the target is joined with
  the other relations under the `WHERE` condition when the statement runs;
  the other relations are read under the role's policies. Each matched
  target row is then changed in the bound version, identified by its whole
  value (identical rows change together and take the values computed for
  the first of them). An `UPDATE` target row that matches more than one row
  fails with `LAKESPACE_DML_NONDETERMINISTIC`; `DELETE` removes such a row once.
  The matched rows are held in memory (64 MiB). A stream source is
  `LAKESPACE_FEATURE_UNSUPPORTED`.
- The statement is bound against the table version current at its start and
  commits one snapshot, copy-on-write or merge-on-read as the table's
  `write.update.mode` / `write.delete.mode` select. When the operation has no
  explicit mode, a [small single-file change](../M3_WRITE_AMPLIFICATION.md)
  may use merge-on-read. Uncertain estimates use copy-on-write. If the table changed
  before the commit, the statement fails with `LAKESPACE_SERIALIZATION_CONFLICT`
  and writes nothing. A row whose condition is `NULL` does not match. A
  statement that matches no row commits nothing and returns 0.
- Values are cast to the column type. `SET c = DEFAULT` writes the column's
  `write-default`, or `NULL` when it has none. A `NULL` in a `NOT NULL`
  column fails with `LAKESPACE_CONSTRAINT_VIOLATION` and nothing is committed.
- `UPDATE` needs the `UPDATE` privilege and `DELETE` the `DELETE` privilege
  (or ownership). As for `MERGE`, the role must read the table without a row
  filter or mask, so a statement never changes rows the role cannot see
  whole; otherwise it fails with `LAKESPACE_PERMISSION_DENIED`.
- The result is one row, `rows_updated` or `rows_deleted`; a Flight SQL
  update returns the same count. When the commit outcome is unknown the
  statement fails with `LAKESPACE_COMMIT_OUTCOME_UNKNOWN`; `DESCRIBE QUERY` with
  its query ID verifies the outcome without sending the change again.
- Inside `BEGIN` (§5) the statement changes the transaction's private view:
  its count, `NOT NULL` check and privilege checks run when it executes,
  later statements see its result, and `COMMIT` publishes every change of
  the transaction as one snapshot of the table version pinned by its first
  write. A function whose value changes per call (`RANDOM()`, `UUID()`) fails
  with `LAKESPACE_FEATURE_UNSUPPORTED`, because the commit reapplies the same
  change to the pinned rows. A transaction that consumes a stream cannot
  also update or delete rows.

## 3. DELETE `[v1]`

```ebnf
delete_stmt ::= DELETE FROM object_name [ alias ]
                [ USING list(from_item) ]
                [ WHERE expr ]
```

`DELETE` without `WHERE` is allowed and removes every row; Studio and the
assistant ask for confirmation before running it, as with other destructive
statements. `TRUNCATE TABLE` is not part of the dialect (use `DELETE FROM t`
or `INSERT OVERWRITE`).

What the engine serves today is the single-table form described in §2.

## 4. MERGE `[v1]`

```ebnf
merge_stmt   ::= MERGE [ WITH SCHEMA EVOLUTION ] INTO object_name [ alias ]
                 USING ( object_name [ time_travel ] | '(' query ')' ) [ alias ]
                 ON expr
                 merge_when+
merge_when   ::= WHEN MATCHED [ AND expr ] THEN matched_action
               | WHEN NOT MATCHED [ BY TARGET ] [ AND expr ] THEN not_matched_action
               | WHEN NOT MATCHED BY SOURCE [ AND expr ] THEN by_source_action
matched_action ::= UPDATE SET list(column_name '=' expr_or_default)
                 | UPDATE ALL BY NAME
                 | DELETE
by_source_action ::= UPDATE SET list(column_name '=' expr_or_default)
                   | DELETE
not_matched_action ::= INSERT [ '(' list(column_name) ')' ] VALUES '(' list(expr_or_default) ')'
                     | INSERT ALL BY NAME
```

- A pinned MERGE whose only clause is `WHEN MATCHED THEN DELETE` can use
  [bounded mode selection](../M3_WRITE_AMPLIFICATION.md) when
  `write.merge.mode` is absent. Explicit modes take precedence.
- `WHEN` branches are tried in order; the first branch whose condition holds
  applies.
- If a target row matches more than one source row, the statement fails with
  `LAKESPACE_DML_NONDETERMINISTIC`, the same rule as `UPDATE`.
- `UPDATE ALL BY NAME` sets every target column that has a source column of the
  same name. `INSERT ALL BY NAME` inserts by name and uses defaults for the
  other columns. A source column without a target column is an error.
- The served by-name forms: `UPDATE ALL BY NAME` assigns `c = source.c` for
  every source column and keeps the other target columns.
  `INSERT ALL BY NAME` writes each source column into the target column of
  its name, without casts like the explicit `INSERT`, and gives every other
  column its write default, or `NULL`; a `NOT NULL` column with neither, or a
  write default the store cannot give as a value, fails before anything is
  written. A source column without a target column fails with
  `LAKESPACE_COLUMN_NOT_FOUND` before either action writes. The privileges are
  those of the explicit form (`UPDATE` and `INSERT`). With
  `INSERT ALL BY NAME`, every `ON` key pairs columns of the same name. The
  upstream spellings `UPDATE SET *` and `INSERT *` are not LakeSpace SQL
  (`LAKESPACE_SYNONYM_NOT_ALLOWED`).
- `WITH SCHEMA EVOLUTION` (feature `dml.merge_schema_evolution`) needs an
  `UPDATE ALL BY NAME` or `INSERT ALL BY NAME` clause
  (`LAKESPACE_SYNTAX_ERROR` otherwise). Before the write binds, each source
  column without a target column of its name is added, in source order, as
  `ALTER TABLE ... ADD COLUMN <name> <source type>` (nullable, no default):
  the `ALTER` privilege on the target, one schema commit per column, the
  target read again after. The added columns stay if the write then fails.
  Refused inside a transaction (`LAKESPACE_FEATURE_UNSUPPORTED`).
- In the served equality-key form, `UPDATE SET` values are scalar
  expressions over the matched target row and its source row (target
  columns, source columns, functions, `DEFAULT`), planned with the query
  rules and cast to the column's type. The session binds them; the writer
  evaluates them on the rows it matches, so every value reads the row before
  the update. Source columns the values read are materialized with the
  source. Subqueries are not served, and volatile functions are refused
  inside `BEGIN`, where each read evaluates the change again.
- `INSERT VALUES` values are source columns or scalar expressions over the
  source row (literals, functions). The session plans each expression as a
  computed column of the source query and casts it to its target column; the
  writer receives the same source shape as for plain columns. A column left
  out of the `INSERT` list gets its `write-default`, or `NULL`, and a
  `NOT NULL` one without either is `LAKESPACE_CONSTRAINT_VIOLATION`. The list
  names every `ON` key column, whose value must be its key
  (`LAKESPACE_FEATURE_UNSUPPORTED` otherwise): the writer inserts by the key.
- `WHEN NOT MATCHED BY SOURCE [AND <condition>] THEN UPDATE SET ... |
  DELETE` acts on target rows that no source row matches, a target row
  with a NULL key included. Its condition and values are planned over the
  target row alone; a source column in them is `LAKESPACE_COLUMN_NOT_FOUND`,
  and `UPDATE ALL BY NAME` or `INSERT` there is `LAKESPACE_SYNTAX_ERROR`.
  The clauses are tried in order, like `WHEN MATCHED`, and a row none takes
  is kept; they need `UPDATE` or `DELETE`. The writer reads every target
  file for them (no key range bounds the rows they change) and commits the
  matched, inserted and by-source changes as one snapshot. Inside `BEGIN`
  it is `LAKESPACE_FEATURE_UNSUPPORTED`.
- Inside `BEGIN` (§5) the served equality-key form matches the transaction's
  view of the target, including rows it inserted or changed earlier. The
  source is read once when the statement runs; its matched rows become one
  row change keyed by that source and its not-matched rows are staged as
  inserts. The cardinality rule, `NOT NULL` and privileges are checked when
  the statement runs, and `COMMIT` publishes the change with the rest of the
  transaction as one snapshot.

## 5. Transactions `[v1]`

```ebnf
transaction_stmt ::= BEGIN
                   | COMMIT
                   | ROLLBACK
```

The native Flight SQL session stages up to 16 MiB of appends to one managed
table. It accepts VALUES and one INSERT selecting directly from a stream in
the same database. COMMIT verifies the range and advances the cursor through
the source snapshot read by the INSERT after verifying the sink write. Each
ordinary read applies current target policies to committed and private rows. COMMIT checks the original table UUID, schema and snapshot.
Its query ID identifies the durable writer request. Closing the owning Flight
connection discards private rows, including when its bearer is reused.

Rules (decision Q4):

1. **Autocommit.** Outside `BEGIN`, each statement commits on its own.
2. **No DDL inside a transaction.** Between `BEGIN` and `COMMIT` only queries
   and DML are accepted. Any other statement (DDL, `GRANT`, `USE`,
   `ALTER SESSION`, `COPY INTO`, `EXECUTE TASK`) fails with
   `LAKESPACE_DDL_IN_TRANSACTION`. There is no implicit commit.
3. **A failed statement aborts the transaction.** After any error inside a
   transaction, every statement except `ROLLBACK` fails with
   `LAKESPACE_TRANSACTION_ABORTED`, and `COMMIT` on an aborted transaction rolls
   back and reports it. Partial commit is impossible.
4. **One target table.** A transaction may write to one table, plus the
   offsets of the streams it reads. DML to a second table fails with
   `LAKESPACE_FEATURE_UNSUPPORTED` until the multi-table transaction protocol
   passes its gates.
5. **Isolation.** Each statement reads a consistent snapshot taken at its
   start. Statements in one transaction see the transaction's own earlier
   writes. A write conflict at `COMMIT` fails with
   `LAKESPACE_SERIALIZATION_CONFLICT` (SQLSTATE `40001`); the client may retry the
   whole transaction.
6. **Unknown outcome.** When the commit outcome cannot be confirmed, the
   statement fails with `LAKESPACE_COMMIT_OUTCOME_UNKNOWN` (SQLSTATE `08007`). LakeSpace
   never retries it automatically; the outcome is checked by query ID.
7. **One spelling.** `START TRANSACTION`, `BEGIN TRANSACTION`, `BEGIN WORK`,
   `COMMIT WORK`, `END` and named transactions are rejected with
   `LAKESPACE_SYNONYM_NOT_ALLOWED`.
8. A session that disconnects with an open transaction rolls it back.
