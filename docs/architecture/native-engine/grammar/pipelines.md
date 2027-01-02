# Stage, stream, task, dynamic table and stream pipeline grammar

Target grammar from [ADR-002](../ADR-002-lakespace-sql-dialect.md). Notation,
lexical rules, names, `duration` and `property` are in
[README.md](README.md). These statements are platform commands: they change
durable LakeSpace metadata and start no query by themselves.

## 1. Stage and files

```ebnf
-- [v1]
create_stage ::= CREATE [ OR REPLACE ] STAGE [ IF NOT EXISTS ] object_name property*
-- properties: CONNECTION = object_name (omit for a LakeSpace-managed stage),
--             PATH = string, FORMAT = format_spec, COMMENT
format_spec  ::= '(' TYPE '=' ( PARQUET | CSV | JSON | AVRO | ORC ) property* ')'
-- CSV: HEADER = boolean, DELIMITER = string, QUOTE = string, NULL_IF = ( list(string) )
--      SKIP_ROWS = integer, ENCODING = string
-- JSON: STRIP_OUTER_ARRAY = boolean

list_stmt    ::= LIST stage_ref [ LIKE string_literal ]
remove_stmt  ::= REMOVE stage_ref [ LIKE string_literal ]
get_stmt     ::= GET stage_ref   -- stage_ref names one file: @stage/path/to/file
put_stmt     ::= PUT string_literal stage_ref [ OVERWRITE '=' boolean ]
-- string_literal: 'file://<name>'; stage_ref names the folder the file goes in
```

- `GET @stage/path` returns one file as one row: `path` (below the stage),
  `size` and `content` (binary). It needs `READ` on the stage; a role that
  cannot see the stage is told it does not exist, as for `LIST`. The path is
  a file, never a folder; `.`, `..` and empty parts are refused. A file larger
  than the gateway's `stage_get_max_bytes` (2 MiB unless set) is refused
  before it is read. The `Capabilities` Flight action reports whether a
  session serves `GET` and its limit.

- `PUT 'file://<name>' @stage[/folder] [OVERWRITE = TRUE | FALSE]` stores
  the file the client sends with the statement as `<folder>/<name>` in an
  internal stage. The client sends the statement as a Flight SQL update
  (`DoPut`) whose stream is the file, as Arrow batches of one `binary`
  column, `content`, in chunks of 1 MiB or less; the gateway refuses a
  file sent with any other statement, and `PUT` without a file. Only the
  name after the last `/` or `\` is kept. The name is quoted because `//`
  starts a comment in the dialect; an unquoted `file://` is refused with a
  hint. It needs `WRITE` on the stage (a role that cannot see the stage is
  told it does not exist); an external stage is read-only
  (`LAKESPACE_FEATURE_UNSUPPORTED`). `OVERWRITE` is `FALSE` unless given: a
  file of the same name is then kept and `PUT` fails with
  `LAKESPACE_OBJECT_EXISTS` (Snowflake skips it instead). The check and the
  write are not one atomic step: two `PUT`s of one name at once both
  succeed and the later write wins. A file over `stage_get_max_bytes` is
  refused. The file is stored as sent: `AUTO_COMPRESS`,
  `SOURCE_COMPRESSION` and `PARALLEL` are refused. It returns one row:
  `source`, `target`, `size` and `status` (`UPLOADED`). The gateway audits
  it as a statement without its text. `Capabilities` reports `stage_put`
  and `stage_put_max_bytes`. The Database Explorer's and Stage Manager's
  **Upload** send `PUT` this way, after the app checks the same limit.

- Users name files through `@stage` and connection names only, never physical
  storage locations.
- `REMOVE` deletes files and requires the destructive-action confirmation.
- `FORMAT` is the only name for the file format property. A named
  `FILE FORMAT` object is `[P2]`.

- Implemented now: `CREATE [OR REPLACE] STAGE [IF NOT
  EXISTS]` with `PATH`, `FORMAT` and `COMMENT`, `ALTER STAGE [IF EXISTS] ...
  SET | UNSET` of the same properties, `DROP STAGE [IF EXISTS]`, `SHOW STAGES
  [LIKE ...] [IN ACCOUNT | DATABASE | SCHEMA]` and `DESCRIBE STAGE`. A stage
  is an object of its schema, in the same name space as its tables. Creating
  one needs `CREATE STAGE` on the schema, and the creating role owns it.
  `USAGE`, `READ` or `WRITE` on a stage lets a role see it; a role without
  any of them gets `LAKESPACE_OBJECT_NOT_FOUND`, as for a stage that does not
  exist. Altering, replacing and dropping need its ownership. Each change
  moves the stage's revision, and `OR REPLACE` makes a new stage, so a
  statement that resolved the old one finds the change before it commits.
  `PATH` names folders below the stage; `.`, `..`, empty folders and storage
  addresses are `LAKESPACE_INVALID_PROPERTY`, and so is a format option of
  another `TYPE`. `SHOW` and `DESCRIBE` never return a storage location.
  Both return the stage's `object_id`, which `OR REPLACE` changes: a
  `COPY INTO` names the files it loaded by it, with their path, size and
  ETag, so the W5 pipe migration records loaded files by it.
- Stage files (gateway): `LIST @stage[/path] [LIKE ...]` needs `READ` (or
  ownership) and returns each file's path below the stage, size, last
  modification and ETag, never a storage location. `REMOVE @stage[/path]
  [LIKE ...]` needs `WRITE` and returns the number of files removed. After
  the privilege check, the gateway issues storage credentials for that one
  stage: STS `AssumeRole` as the database's `stage_vendor` storage user, with
  a session policy limited to the stage's folder and to the checked access.
  A `READ` key gets and lists files; a `WRITE` key puts, deletes and lists
  them and cannot read them. Neither reaches another stage's folder. Keys
  live at most `duration_secs` (900 to 3600) and are cached per stage,
  revision and access until five minutes before they expire. The storage
  user's own permissions cover only `<lake_root>/_stages/`, and its secret
  is read from an environment variable or a file, never from the
  configuration. A database without `stage_vendor` answers
  `LAKESPACE_FEATURE_UNSUPPORTED` after the privilege check.
- External stages: `CREATE STAGE s CONNECTION = c [PATH = '...'] [FORMAT =
  (...)]` reads the files where they already are, under the `ENDPOINT` of
  the account connection `c`. `c` must be an `S3` connection whose
  `ENDPOINT` is `s3://bucket` or `s3://bucket/folder` (folders of letters,
  digits, `-`, `_`, `.` and `=`); anything else is
  `LAKESPACE_INVALID_PROPERTY`, without repeating the endpoint. Creating one
  needs `CREATE STAGE` on the schema and `USAGE` on the connection (a
  connection the role may not use is `LAKESPACE_OBJECT_NOT_FOUND`). The
  connection is fixed at `CREATE`: `ALTER STAGE ... SET CONNECTION` is
  `LAKESPACE_INVALID_PROPERTY`. An external stage is read-only: `LIST`,
  `COPY INTO` a table and `SELECT ... FROM @s` need `READ`; writing to it
  (`COPY INTO @s`, `REMOVE`) is `LAKESPACE_FEATURE_UNSUPPORTED`. The
  location is read from the connection after the privilege check, each
  time a statement resolves the stage, and is never shown: `SHOW` and
  `DESCRIBE` return the connection name and type `EXTERNAL`. A connection
  dropped since is `LAKESPACE_OBJECT_NOT_FOUND`. The files are read with a
  key from the same `stage_vendor` storage user, issued after the
  privilege check: `READ` only, with the session policy limited to that
  bucket and folder (and the folder the statement names). A location that
  holds or lies within any database's lake root is refused
  (`LAKESPACE_PERMISSION_DENIED`), so a stage never reaches table files.
  The storage user's own policy must allow reading the external locations
  the owner approves; the connection's `SECRET` is not used for stages.
- `REMOVE` asks for confirmation (NSQL-STG-003). The confirmation is
  the client's, as for `DELETE`: the statement analysis (`AnalyzeStatements`)
  reports `REMOVE` with the effects `drops_objects` and `external_io` and the
  stage as its `write` target, and the backend's confirmation rule asks
  before any statement that drops objects. `LIST` and a query over a stage
  are read-only.

Reading files as a table (see `table_ref` in [query.md](query.md)):

```sql
SELECT $1, $2 FROM @landing/orders.csv (FORMAT => (TYPE = CSV HEADER = TRUE));
```

`$n` addresses columns by position for formats without a schema.

- Implemented (NSQL-STG-001): `@stage[/path] [(FORMAT => (...))] [alias]`
  after `FROM` or `JOIN` in a query, and in the statements that run one
  (DML, `CREATE TABLE ... AS`, `COPY INTO @stage FROM (query)`, `EXPLAIN`).
  It needs `READ` on the stage (or its ownership), checked when the
  statement is planned; the files are the stage's, so no table grant, row
  filter or mask applies to them. The path names one file or a folder (every
  file below it); without one, the stage's `PATH` or the whole stage. At
  most 1000 files are read (`LAKESPACE_RESOURCE_EXHAUSTED` otherwise), and a
  path without files is `LAKESPACE_OBJECT_NOT_FOUND`. The read's `FORMAT`
  applies, else the stage's (`LAKESPACE_INVALID_PROPERTY` without either),
  with the options `COPY INTO` reads (§2). CSV columns are text named `$1`,
  `$2`, ... by position (the header line is skipped with `HEADER = TRUE`);
  Parquet and JSON columns keep their names. In a statement that reads a
  stage, `$n` is a column, never a parameter, and the statement analysis
  reports the stage as read. A view, task or dynamic table that reads a
  stage is `LAKESPACE_FEATURE_UNSUPPORTED`. On the gateway the files are
  read with a `READ` key issued for that one stage.

## 2. COPY INTO `[v1.x]`

```ebnf
copy_stmt ::= COPY INTO object_name [ '(' list(column_name) ')' ]
              FROM ( stage_ref | '(' SELECT list(expr) FROM stage_ref ')' )
              copy_property*
            | COPY INTO stage_ref
              FROM ( object_name | '(' query ')' )
              copy_property*
copy_property ::= PATTERN '=' string_literal          -- regular expression on file names
                | FORMAT '=' format_spec
                | ON_ERROR '=' ( ABORT | SKIP_FILE | CONTINUE )
                | MATCH_BY_NAME '=' boolean_literal
                | FORCE '=' boolean_literal           -- reload already loaded files
                | MAX_FILE_SIZE '=' integer_literal   -- unload only, bytes
                | MAX_FILES_PER_RUN '=' integer_literal
                | SCHEMA_EVOLUTION_MODE '=' ( ADD_NEW_COLUMNS
                                            | ADD_NEW_COLUMNS_WITH_TYPE_WIDENING
                                            | RESCUE | FAIL_ON_NEW_COLUMNS | NONE )
                | SCHEMA_HINTS '=' string_literal     -- 'name type, ...'
                | INFER_COLUMN_TYPES '=' boolean_literal
                | RESCUED_DATA_COLUMN '=' column_name
                | INCLUDE_METADATA '=' boolean_literal
                | PARTITION_COLUMNS '=' '(' list(string_literal) ')'
                | CLEAN_SOURCE '=' ( OFF | DELETE | MOVE )
                | CLEAN_SOURCE_MOVE_TO '=' string_literal   -- a folder of the stage
                | CLEAN_SOURCE_RETENTION '=' duration
```

- Loading records the files it loaded; the same file is not loaded twice
  unless `FORCE = TRUE`.
- One `COPY INTO` table commits one snapshot. `ON_ERROR = CONTINUE` reports
  skipped rows in the result; nothing is skipped silently.
- Implemented (NSQL-STG-004): `COPY INTO
  table [(columns)] FROM @stage[/path]` with `PATTERN`, `FORMAT`,
  `ON_ERROR`, `MATCH_BY_NAME` and `FORCE`. It needs
  `INSERT` on the table and `READ` on the stage. The statement's `FORMAT`
  applies, else the stage's; without either it is
  `LAKESPACE_INVALID_PROPERTY`. CSV (`HEADER`, `DELIMITER`, `QUOTE`,
  `NULL_IF`; values read as text and cast to the column), Parquet and JSON
  (one record per line) are read. `PATTERN` must match the whole path
  below the stage. At most 1000 files not loaded before load per statement
  (`LAKESPACE_RESOURCE_EXHAUSTED` otherwise; files loaded before do not
  count). `MAX_FILES_PER_RUN = n` (1 to 1000) loads the `n` oldest of them
  by modification time, then path, and leaves the others for the next
  statement, saying how many wait in the statement's notice. Columns go by position onto
  the listed columns (all without a list; another count is
  `LAKESPACE_TYPE_MISMATCH`), or by name ignoring case with
  `MATCH_BY_NAME = TRUE`. A column the files do not fill is `NULL`.
- The loaded files are recorded in the snapshot summary of the commit that
  adds their rows (`lakespace.copy.loaded-files`), keyed by the stage's object
  ID, the path, the size and the ETag, so a file written again under its
  path loads again. The commit is pinned to the table version whose history
  was read; a concurrent commit is `LAKESPACE_SERIALIZATION_CONFLICT`, and
  running the `COPY` again skips what loaded. Once older snapshots expire,
  a file older than the oldest kept snapshot (or without a modification
  time) is skipped as of unknown status unless `FORCE = TRUE`. A stage
  changed while its files load is `LAKESPACE_CATALOG_CONFLICT`, before the
  commit. A load with no rows commits nothing.
- `ON_ERROR = ABORT` (the default) fails the statement at the first error
  and commits nothing. `SKIP_FILE` leaves out each file with an error.
  `CONTINUE` (NSQL-STG-005) leaves out each row whose value
  does not cast to its column type, or that gives a `NOT NULL` column no
  value, and loads the rest of the file; a file that cannot be read at all
  is left out as under `SKIP_FILE`. A `VARIANT` column takes what its
  conversion takes; a value it refuses fails the file. A file read under
  `CONTINUE` is recorded as loaded, skipped rows included; `FORCE = TRUE`
  reads it again.
- The result has one row per file: `file`, `status` (`LOADED`,
  `PARTIALLY_LOADED` with skipped rows, `LOAD_FAILED`, `SKIPPED`),
  `rows_loaded`, `rows_skipped` and `note`.
- Load history (NSQL-STG-009). A `COPY INTO` table that read at least one
  file, a pipe's loads included, is recorded once it committed or failed:
  its table, stage, user and role, the pipe run it ran in, its state
  (`loaded`, `partially_loaded`, `load_failed`), the statement's error code
  when it failed, the rows it loaded and rejected, its load log (per file:
  `file`, `status`, `rows_loaded`, `rows_rejected`, `note`) and where its
  first rejected row is: the file, the row number among the file's data
  rows (a CSV header is not counted), the column and the reason ("does not
  cast to INT", "is empty for a NOT NULL column"). It never keeps a value
  the load read: a failed file's note is its error code, not the engine's
  message. Under `ON_ERROR = CONTINUE` each file is read in order (one
  partition) so the row number is exact. A failed load keeps no rows and no
  rejected row, since nothing of it committed. A load whose record cannot
  be written keeps its outcome, and its result carries a warning.
- `SHOW LOADS [LIKE '<table>'] [IN ACCOUNT | DATABASE d | SCHEMA s] [LIMIT n]`
  and `information_schema.loads` list the loads newest first. A load is
  visible to the user who loaded it, to every caller under the active role
  `ACCOUNTADMIN`, and for a pipe's load to the roles that may monitor or
  operate the pipe. Reading the target table does not show its loads.
  Columns: `load_id`, `table_name`, `database_name`, `schema_name`,
  `stage_name`, `user_name`, `role_name`, `pipe_schema`, `pipe_name`, `task_run_id`,
  `state`, `error_code`, `files_loaded`, `files_failed`, `rows_loaded`,
  `rows_rejected`, `first_rejected_file`, `first_rejected_row`,
  `first_rejected_column`, `first_rejected_reason`, `started_at`,
  `finished_at` and `load_log` (the load log as JSON).
- On the gateway, `COPY INTO` reads the files with a `READ` key issued for
  that one stage after the privilege checks (§1); a database without
  `stage_vendor` answers `LAKESPACE_FEATURE_UNSUPPORTED` there.
- Unloading (NSQL-STG-006): `COPY INTO @stage[/path] FROM (table |
  (query))` with `FORMAT` and `MAX_FILE_SIZE`. It needs `WRITE` on the stage
  (or its ownership), checked before the query runs; the query reads as the
  role's `SELECT` would, with its row filters and masks, and a query that
  reads a stream is `LAKESPACE_FEATURE_UNSUPPORTED`. The statement's
  `FORMAT` applies, else the stage's. CSV (`HEADER`, `DELIMITER`, `QUOTE`;
  `NULL` is written as the first `NULL_IF` value, else empty), JSON (one
  object per line) and Parquet are written. Files are new objects below the
  path, `data_<statement>_<n>.<csv|json|parquet>` with an ID new for each
  statement; an unload never replaces a file. A file closes once it holds
  `MAX_FILE_SIZE` bytes (default 16 MiB, at most 256 MiB, as a file is held
  in memory until it closes) and can pass it by part of a batch of rows. A
  query without rows writes no file. When the query or a write fails, or
  the stage changed while the files were written
  (`LAKESPACE_CATALOG_CONFLICT`), the files the statement wrote are removed.
  The result has one row per file: `file` (its path below the stage),
  `rows_unloaded` and `bytes`. `PATTERN`, `ON_ERROR`, `MATCH_BY_NAME`,
  `FORCE`, `SKIP_ROWS` and `STRIP_OUTER_ARRAY` apply to loading only
  (`LAKESPACE_INVALID_PROPERTY`). On the gateway it writes with a `WRITE`
  key issued for that one stage (§1).
- Not served yet (`LAKESPACE_FEATURE_UNSUPPORTED`): loading from a query
  over a stage, `AVRO` and `ORC`, and `SKIP_ROWS`, a non-UTF8 `ENCODING`
  and `STRIP_OUTER_ARRAY = TRUE` when loading.

### Auto Loader options

`SCHEMA_EVOLUTION_MODE` makes a `COPY INTO` table (and the pipe that runs
it) an Auto Loader load (`lakespace-sql` `plan/autoload.rs`):

- The files' columns go to the table's by name, ignoring case, as with
  `MATCH_BY_NAME = TRUE`; `MATCH_BY_NAME = FALSE` is
  `LAKESPACE_PROPERTY_CONFLICT`, a column list is
  `LAKESPACE_FEATURE_UNSUPPORTED`, and CSV needs `HEADER = TRUE`.
  `SCHEMA_HINTS`, `INFER_COLUMN_TYPES`, `RESCUED_DATA_COLUMN` and
  `INCLUDE_METADATA` without it are `LAKESPACE_INVALID_PROPERTY`.
- **Inference.** A table that does not exist is created from up to 100 of
  the files the load would read, oldest first, its columns in the order the
  files first give them. CSV and JSON columns are `VARCHAR` unless
  `INFER_COLUMN_TYPES = TRUE`; Parquet columns keep their types, widened to
  a stored type (`TINYINT` to `SMALLINT`, unsigned to the next signed type,
  second and millisecond timestamps to microseconds); a type no table
  stores becomes `VARCHAR`. `SCHEMA_HINTS = 'name type, ...'` sets a
  column's type, or adds the column when no file has it. Creating needs
  `CREATE` on the schema, and the active role owns the table; a table made
  meanwhile by another load is kept. No file and no hint is
  `LAKESPACE_OBJECT_NOT_FOUND`.
- **New columns.** For a file column the table lacks, `ADD_NEW_COLUMNS`
  adds it (nullable, its hinted or inferred type; a new CSV column is
  `VARCHAR` unless hinted) and loads the file in the same statement;
  `RESCUE` keeps its values in the rescued data column;
  `FAIL_ON_NEW_COLUMNS` fails the file with `LAKESPACE_TYPE_MISMATCH`,
  under `ON_ERROR` (a file left out is tried again by the next load);
  `NONE` leaves it out. A column never changes its type and is never
  dropped.
- **Rescued data.** Under `ADD_NEW_COLUMNS` and `RESCUE`, and under any
  mode that names `RESCUED_DATA_COLUMN`, the table has a `VARCHAR` column
  (`_rescued_data` unless named). Per row it holds a JSON object of the
  values that did not fit, a value that does not cast to its column and a
  column the table does not take, with the file's path as `_file_path`;
  numbers and booleans stay JSON numbers and booleans, other values are
  their text. A row with nothing rescued has `NULL`. A rescued value no
  longer fails the row, so `ON_ERROR` sees only what remains (a `NOT NULL`
  column left empty).
- **File metadata.** `INCLUDE_METADATA = TRUE` fills `_file_path`
  (`VARCHAR`, the path below the stage) and `_file_modified`
  (`TIMESTAMPTZ`).
- **Type widening.** `ADD_NEW_COLUMNS_WITH_TYPE_WIDENING` is
  `ADD_NEW_COLUMNS`, and when the files give their types (Parquet, or
  JSON with `INFER_COLUMN_TYPES = TRUE`) a column whose file type is wider
  and promotable in place (`ALTER COLUMN ... SET DATA TYPE`: `SMALLINT` to
  `INT` or `BIGINT`, `INT` to `BIGINT`, `REAL` to `DOUBLE`, `DECIMAL` to a
  larger precision of the same scale) takes the wider type before the rows
  load. Several files widen a column to the widest of their types. Any
  other change of type is rescued as a value that does not cast.
- **Partition columns.** Hive-style folders (`name=value`) of a file's path
  below the folder the load reads become columns: every key of the sampled
  files for a table that inference creates (`BIGINT` for whole numbers and
  `DATE` for `YYYY-MM-DD` with `INFER_COLUMN_TYPES = TRUE`, else
  `VARCHAR`), and later the keys the table has a column of.
  `PARTITION_COLUMNS = ('k', ...)` names the keys instead, and with
  `ADD_NEW_COLUMNS` adds those the table lacks. Names and values are
  percent-decoded; an empty value and `__HIVE_DEFAULT_PARTITION__` are
  `NULL`; a column of the file itself keeps the file's value. The table is
  not partitioned by them.
- **Columns the load fills.** A rescued data or metadata column the table
  lacks is added before the rows load, like a new column. Adding any
  column needs `ALTER` on the table (or its ownership), checked only when
  there is one to add; the statement's notice names the columns added and
  widened. The load then commits on the table version that has them.

### Cleaning loaded files

`CLEAN_SOURCE` (with or without `SCHEMA_EVOLUTION_MODE`) removes or moves the
files the table has loaded, once they are `CLEAN_SOURCE_RETENTION` old (30
days unless given):

- `OFF` (the default) keeps them. `DELETE` removes them; `MOVE` writes each
  to `CLEAN_SOURCE_MOVE_TO`, keeping its path below the folder the load
  reads, then removes it. `MOVE` needs the load to read a folder, and the
  destination outside it (`LAKESPACE_INVALID_PROPERTY` otherwise), so a
  moved file is never loaded again. An external stage is read-only
  (`LAKESPACE_FEATURE_UNSUPPORTED`). It needs `WRITE` on the stage, checked
  before any file is read.
- Only files of the load's folder and `PATTERN` whose `file_key` an earlier
  commit of this table's kept history records go, and only once that
  commit is the retention old. A file whose load is no longer known after
  snapshot expiry, and a file the statement loads (again), stay. Files go
  after the statement's own commit (or when it has nothing to load), with
  the stage checked unchanged first.
- A cleaned file's result row says so in its note (`already loaded;
  deleted`, `already loaded; moved to <path>`). A file that cannot be moved
  or removed stays for the next load, and the statement's notice counts it;
  the load itself is not undone.
- Another table loading the same files does not keep them: it finds them
  gone.

## 3. Pipe `[v1.x]`

```ebnf
create_pipe ::= CREATE [ OR REPLACE ] PIPE [ IF NOT EXISTS ] object_name
                property* AS copy_stmt
-- properties: AUTO_INGEST = boolean, SCHEDULE = schedule, COMMENT
pipe_action ::= RESUME | SUSPEND | REFRESH
              | SET ( SCHEDULE = schedule | COMMENT = string_literal )+
```

A pipe runs its `COPY INTO` as files arrive. It runs as its owner role.

- Implemented (NSQL-STG-007): `CREATE [OR REPLACE] PIPE
  [IF NOT EXISTS]` with `AUTO_INGEST` and `COMMENT`, `ALTER PIPE [IF EXISTS]
  ... RESUME | SUSPEND | REFRESH`, `DROP PIPE [IF EXISTS]`, `SHOW PIPES` and
  `DESCRIBE PIPE` (the columns of `SHOW TASKS`). A pipe is an object of its
  schema (migration `0029_pipes.sql`) that runs on the task schedule (§5):
  its definition is a task whose body is its one `COPY INTO`, and the
  gateway's task runner runs each load as the creating user under the role
  that created it, both checked again before every load.
- The stage has no event feed, so a running pipe looks for new files every
  minute, or as often as its `SCHEDULE` says (`EVERY` at least 10 seconds,
  or `CRON`); `ALTER PIPE ... SET SCHEDULE | COMMENT` changes them and
  needs the pipe's ownership. `COPY INTO` loads each file once, so a look
  that finds nothing new commits nothing. Without `MAX_FILES_PER_RUN`, a
  pipe's load takes `MAX_FILES_PER_RUN = 1000`, so a backlog loads over
  several runs.
- File notification: a statement that writes a file to a stage, `PUT` (the
  app's **Upload**) and `COPY INTO @stage` with at least one file, brings
  the next run of each started pipe of the stage's database whose load is
  bound to that stage forward to now (`wake_pipes`), so it loads within the
  scheduler's next tick; its schedule then goes on. A suspended pipe stays
  suspended. A failed wake does not fail the write. Files written to an
  external stage's storage outside LakeSpace are found on the schedule. A pipe with Auto Loader options (§2) whose table does not
  exist creates it at `CREATE PIPE` from the stage's files and binds to
  it. `AUTO_INGEST = TRUE` starts the pipe when it is created;
  otherwise it waits for `RESUME`. `REFRESH` queues one load now, even while
  the pipe is suspended, and names the run in the statement's notice.
- The body is `COPY INTO table FROM @stage[/path]` with the options of §2
  except `FORCE`. Unloading and loading from a query are
  `LAKESPACE_FEATURE_UNSUPPORTED`. Without `ON_ERROR`, a pipe uses
  `SKIP_FILE`, so one bad file does not hold back the others; the run
  records the failure. The table and the stage must be in the pipe's
  database and are bound by object ID: a rename keeps the pipe on them, a
  dropped one fails its loads.
- Privileges: `CREATE PIPE` on the schema, and for the creating role
  `INSERT` on the table and `READ` on the stage, checked at `CREATE` and by
  every load. `OPERATE` on the pipe resumes, suspends and refreshes it;
  `MONITOR` or `OPERATE` lists it; its ownership replaces and drops it. A
  task and a pipe of one name are different objects.
- Owner and run-as user (W5 R8): `GRANT OWNERSHIP ON PIPE p TO ROLE r
  [KEEP CURRENT GRANTS]` makes `r` the owner in the policy store (needs
  `OWNERSHIP` of the pipe, or `accountadmin`) and the role its loads run
  under. `ALTER PIPE p SET RUN_AS_USER = u` makes `u` the user they run
  as: it needs `OWNERSHIP` of the pipe and `IMPERSONATE` on `u`, or
  `accountadmin`, and `u` must be able to activate the pipe's role. A new
  pipe runs as its creator; `RUN_AS_USER` in `CREATE PIPE` is
  `LAKESPACE_INVALID_PROPERTY`. `SHOW PIPES` and `DESCRIBE PIPE` show both
  (`owner_role`, `run_as_user`, `run_as_role`). Pending loads of the old
  identity are cancelled. `DROP CURRENT GRANTS` is not served.

## 4. Stream `[v1]`

```ebnf
create_stream ::= CREATE [ OR REPLACE ] STREAM [ IF NOT EXISTS ] object_name
                  ON TABLE object_name
                  [ AT '(' point ')' ]
                  property*
-- properties: MODE = ALL | APPEND_ONLY   (default ALL)
--             INITIAL_ROWS = boolean     (default FALSE)
--             COMMENT
stream_action ::= SET property+ | UNSET list(property_key)    -- MODE is fixed at CREATE
```

Semantics:

- A stream records an offset on its source table: the last snapshot it has
  returned. `SELECT` from a stream returns the changes after the offset and
  does **not** move it; reading again returns the same events plus newer
  ones. An `INSERT` whose query reads the stream consumes it
  (NSQL-STRM-002): once its write is verified committed, the offset moves
  to the snapshot the statement read up to. A failed `INSERT` moves
  nothing, and one whose commit outcome is unknown holds the stream until
  that outcome is resolved (`LAKESPACE_COMMIT_OUTCOME_UNKNOWN`); the next
  statement on the stream resolves it from the write's transaction, never
  writing it twice and never skipping its range. The whole range read is
  consumed, also events a filter or the source's row policy left out, and
  an `INSERT` whose query returns no rows still consumes it. Two
  statements never consume the same range: the second is refused
  (`LAKESPACE_CATALOG_CONFLICT`) and, run again, reads after the new offset. A
  stream read twice in one statement is one range. Not yet: `INSERT
  OVERWRITE` that reads a stream, `UPDATE`, `DELETE` and `MERGE` that read
  one, and an `INSERT` into a table of another database than the stream.
- Inside an explicit Flight SQL transaction, one INSERT may select directly
  from one stream in the target database. The staged rows are private and
  the shared cursor stays at its previous offset through rollback or disconnect.
  COMMIT claims the captured range. A competing consumer that moved the
  cursor causes a serialization conflict. If the outcome is unknown, use
  DESCRIBE QUERY with the COMMIT query ID to settle that range.
- The offset starts at the source's current snapshot, or at the snapshot an
  `AT` point names. `CREATE STREAM` turns on change tracking on the source
  (table property `lakespace.change-tracking`); commits before that are not
  reported. `OR REPLACE` starts the stream again from the current snapshot.
- `MODE = ALL` returns every change event (insert and delete events; an update
  is a delete plus an insert with `lakespace$is_update = TRUE`). It is an event
  feed, not a net-change summary. `MODE = APPEND_ONLY` returns inserts that
  are not half of an update. `MODE` is fixed at `CREATE`.
- `INITIAL_ROWS = TRUE` also returns the rows of the starting snapshot, as
  insert events, before the first change.
- Columns: the source table's current columns, then metadata columns, which
  cannot clash with user columns:

  | Column | Type | Meaning |
  |---|---|---|
  | `lakespace$action` | `VARCHAR` | `INSERT` or `DELETE` |
  | `lakespace$is_update` | `BOOLEAN` | Event is half of an update |
  | `lakespace$row_id` | `BIGINT` | Iceberg v3 row lineage `_row_id` |
  | `lakespace$commit_sequence` | `BIGINT` | Iceberg sequence number of the change |

- Access: reading needs a grant on the stream and on its source. The
  source's row filters and masks apply to every event, the before image of a
  delete included. A row filter or mask on the stream itself is refused
  (`LAKESPACE_FEATURE_UNSUPPORTED`); put it on the source. `CREATE STREAM` needs
  `CREATE` on the schema and read access to the source; `ALTER` and `DROP`
  need those privileges on the stream.
- A stream is bound to its source by object ID and Iceberg table UUID, never
  by name. When the source is dropped, reading fails with
  `LAKESPACE_STREAM_STALE` and `SHOW STREAMS` reports `BROKEN_SOURCE`; a new
  table of the same name is never read instead. `UNDROP` of the same table
  (under any name) binds it again.
- Snapshot expiry run by LakeSpace keeps each live stream's offset snapshot and
  every later snapshot of the source's main branch. If that history is
  removed anyway (for example by maintenance outside LakeSpace), the stream is
  stale: reading fails with `LAKESPACE_STREAM_STALE` and it is never reset
  silently. A stream created `AT` an old snapshot while an expiry removes it
  fails the `CREATE` or becomes stale; it never starts elsewhere.
- Not supported: reading a stream `AT` or `BEFORE` a point, a view that reads
  a stream, a stream on a table of another database. Each is
  `LAKESPACE_FEATURE_UNSUPPORTED`.
- `SHOW STREAMS` (and `information_schema.streams`) returns one row per
  stream the role holds a grant on; `DESCRIBE STREAM` returns that row as
  one row per property ([ddl.md §7](ddl.md)). The columns are `name`, `database_name`, `schema_name`, `table_name` (the
  source's full name, NULL once it is dropped), `mode`, `initial_rows`,
  `state` (`ACTIVE`, `STALE` or `BROKEN_SOURCE`), `stale`, `reason`,
  `offset_snapshot_id`, `current_snapshot_id`, `pending_commits` (source
  commits after the offset), `owner_role`, `created_at` and `comment`.

## 5. Task `[v1; Python v1.x]`

```ebnf
create_task ::= CREATE [ OR REPLACE ] TASK [ IF NOT EXISTS ] object_name
                [ AFTER list(object_name) ]
                [ WHEN task_condition ]
                task_property*
                AS task_body
task_condition ::= STREAM object_name HAS DATA
                   ( ( AND | OR ) STREAM object_name HAS DATA )*
task_property ::= SCHEDULE '=' schedule
                | OVERLAP '=' ( SKIP | QUEUE | ALLOW )        -- default SKIP
                | FINALIZER_OF '=' object_name
                | LANGUAGE '=' ( SQL | PYTHON )               -- default SQL
                | RUNTIME_VERSION '=' string_literal          -- PYTHON only
                | PACKAGES '=' '(' list(string_literal) ')'   -- PYTHON only
                | RETRIES '=' integer_literal
                | TIMEOUT '=' duration
                | ERROR_INTEGRATION '=' object_name           -- a notification integration
                | COMMENT '=' string_literal
schedule  ::= EVERY duration
            | CRON string_literal [ TIMEZONE string_literal ]  -- five-field cron, IANA zone
task_body ::= statement
            | BEGIN ( statement ';' )+ END
            | dollar_string                                    -- LANGUAGE = PYTHON

task_action ::= RESUME [ AFTER string_literal ] | SUSPEND
              | SET task_property+ | UNSET list(property_key)
              | SET RUN_AS_USER '=' user_name
              | ADD AFTER list(object_name) | REMOVE AFTER list(object_name)
execute_task_stmt ::= EXECUTE TASK object_name
```

- A task is created suspended; `ALTER TASK t RESUME` starts it.
  `RESUME AFTER '<instant>'` (RFC 3339 with an offset, not in the future)
  starts it at the first schedule time strictly after the instant: when
  that time has passed, one run is due at once and the schedule then moves
  to the next future time, so the times between coalesce into one run. It
  needs `OPERATE`, applies to a suspended graph root, and is what the W5
  task transfer uses with the app scheduler's last occurrence (R7).
- A root task has `SCHEDULE`, `WHEN`, or both. A child task has `AFTER` and
  no `SCHEDULE`. The task graph must be acyclic; a cycle is rejected at
  `CREATE` or `ALTER`. All members share one database, one owner role and one root.
  `ADD AFTER` and `REMOVE AFTER` change the predecessors of a task. A parent
  can be dropped once its dependents have been removed.
- `WHEN STREAM s HAS DATA` is checked before each scheduled run and skips the
  run when false. Stream names are bound, not strings.
- A scheduled or stream-triggered run runs as the task's run-as user (its
  creator) under the execution role persisted at `CREATE` or given by
  `GRANT OWNERSHIP ON TASK`; both are revalidated before every run.
  `ALTER TASK t SET RUN_AS_USER = u` pins the run-as user, alone in its
  `SET`, under the pipe's rules: `OWNERSHIP` of the task and `IMPERSONATE`
  on `u`, or `accountadmin`, and `u` must be able to activate the task's
  role. In `CREATE TASK` it is `LAKESPACE_INVALID_PROPERTY`. Pending runs
  of the old identity are cancelled. There is no `EXECUTE AS USER` and no
  warehouse property; compute placement is decided by LakeSpace admission.
- A manual run (`EXECUTE TASK`) runs as the requesting user under that
  user's active role, and so does every member of the graph run it starts.
  It is admitted on `OPERATE` (the owner holds it) of the graph root, which
  the runner checks again before it runs, and each statement runs with the
  requester's own privileges: a privilege the requester lacks fails the run
  as theirs. The run records the requester, their active role and the
  task's owner role, and the gateway audits it (`execute_task`). A pipe's
  `REFRESH` stays its run-as user's load.
- A `BEGIN ... END` body runs its statements in order, each with autocommit,
  and stops at the first error. The block is not a transaction, and
  `BEGIN`, `COMMIT` and `ROLLBACK` statements are rejected inside it in
  v1.x, so a block keyword is never confused with a transaction start. A
  task that needs an atomic write uses one statement (for example `MERGE`).
- `EXECUTE TASK` queues one root run now, even when suspended, and
  returns its ID. A graph snapshots its edges and member revisions on admission.
  Each child waits for every predecessor to succeed. A failed or skipped
  predecessor skips dependent tasks. One optional `FINALIZER_OF = root`
  runs after successful completion of the graph. A failed, interrupted or
  cancelled member suppresses it. A skipped root suppresses it as well.
  A graph root controls scheduling and overlap for all its members.
  In a scheduled graph run each node runs as its own recorded principal and
  role; in a manual one each runs as the requester.
- `SHOW TASKS` and `DESCRIBE TASK` include `last_scheduled_at`, the latest
  scheduled occurrence the gateway recorded (manual runs and graph members
  are not occurrences). The W5 rollback resumes the app scheduler strictly
  after it.
- `SHOW TASK RUNS [LIKE '...'] [IN ACCOUNT | DATABASE d | SCHEMA s] [LIMIT n]`
  and `information_schema.task_runs` list the recorded runs of the tasks and
  pipes the active role may monitor or operate, a pipe's loads included,
  newest first (NSQL-TASK-010). Columns: `run_id`, `name`, `database_name`,
  `schema_name`, `kind` (`task` or `pipe`), `trigger`, `state`,
  `run_as_user`, `run_as_role`, `requested_by`, `scheduled_at`,
  `started_at`, `finished_at`, `attempt`, `failed_statement`, `error_code`
  and `reason`; never a value the run read. `LIKE` matches the task's name.
- In the native gateway, `EVERY` uses elapsed time (at least 10 seconds).
  Five-field `CRON` uses local time in the specified IANA zone or UTC.
  When clocks move forward, a missing wall time fires at the end of the gap.
  A repeated wall time fires at its first occurrence. After downtime the
  gateway records one due occurrence and advances to the next future time.
- The gateway serves SQL queries and inserts in task bodies. A task with only
  a stream condition checks every minute. Each check reads as the task
  owner. A false condition records a skipped run and preserves the cursor.
  Only a consuming write advances it. A lost run lease records an interruption.
  A known retryable failure before a write starts can use `RETRIES`.
- `ERROR_INTEGRATION = n` names a notification integration
  ([ddl.md](ddl.md) §5a) that the role setting it may use; any other is
  `LAKESPACE_OBJECT_NOT_FOUND`. `UNSET ERROR_INTEGRATION` removes it, and
  `SHOW TASKS` and `DESCRIBE TASK` show it (`error_integration`). When a
  run ends `failed` (after its retries) or `timed_out`, the same statement
  that records the outcome queues one message to the integration, when it
  still exists and the task's run role may use it: the task's full name,
  its run ID, its state, the failing statement's position and its error
  code. The message holds no statement text, error text or value the run
  read.

## 5b. Alert `[v1]`

```ebnf
create_alert ::= CREATE [ OR REPLACE ] ALERT [ IF NOT EXISTS ] object_name
                 alert_property*
                 IF '(' EXISTS '(' query ')' ')' THEN statement
alert_property ::= SCHEDULE '=' schedule                   -- required
                 | TIMEOUT '=' duration
                 | ERROR_INTEGRATION '=' object_name       -- a notification integration
                 | COMMENT '=' string_literal
alert_action ::= RESUME | SUSPEND
               | SET alert_property+ | UNSET list(property_key)
execute_alert_stmt ::= EXECUTE ALERT object_name
send_notification_stmt ::= CALL SYSTEM$SEND_NOTIFICATION '(' string_literal ',' string_literal ')'
```

- An alert is a task of kind `alert` in the engine object catalog
  (gateway migration `0045_alerts.sql`): its body is its condition query
  and then its action, bound to their objects by ID at `CREATE`. It shares
  the name space of its schema and is created suspended; `ALTER ALERT a
  RESUME` starts it.
- On each scheduled check the task runner runs the query as the alert's
  run-as user (its creator) under the role persisted at `CREATE`, both
  revalidated before every check, and stops reading at the first row. No
  row records a `skipped` run and the action does not run; a row runs the
  action in the same session. The condition and the action read and write
  with that role's privileges, row access policies and masks, so an alert
  never sees a row its role may not.
- An alert never overlaps itself (`OVERLAP = SKIP`) and a failed check is
  not retried: the next scheduled check looks again. `TIMEOUT` bounds one
  check and its action. `UNSET` takes `TIMEOUT`, `COMMENT` and
  `ERROR_INTEGRATION`; `SCHEDULE` cannot be unset.
- `EXECUTE ALERT a` queues one check now, even while suspended, as the
  alert's run-as user, and returns its run ID. It needs `OPERATE`.
- `SHOW ALERTS [LIKE '...'] [IN ACCOUNT | DATABASE d | SCHEMA s]` and
  `DESCRIBE ALERT` have the `SHOW TASKS` columns: `condition` is
  `EXISTS (<query>)` and `definition` is the action. `SHOW TASK RUNS`
  lists each check with `kind` `alert`. `ERROR_INTEGRATION` reports a
  failed or timed-out check as a task's does.
- Privileges: `CREATE ALERT` on the schema; `OPERATE` resumes, suspends
  and executes; `MONITOR` or `OPERATE` lists it; ownership alters, replaces
  and drops it. `GRANT OPERATE | MONITOR ON ALERT a` and `GRANT CREATE
  ALERT ON SCHEMA s` grant them, and `GRANT OPERATE | MONITOR ON ALL | FUTURE
  ALERTS IN SCHEMA s | DATABASE d` grants them on every alert of a scope,
  by name in the policy store. `GRANT OWNERSHIP ON ALERT a TO ROLE r
  [KEEP | DROP CURRENT GRANTS]` moves the alert's owner role in the policy
  store (by object ID) and the role its checks run under, as for a task.
- `CALL SYSTEM$SEND_NOTIFICATION('<integration>', '<message>')` queues one
  message, trimmed and at most 4000 characters, to a notification
  integration ([ddl.md](ddl.md) §5a) the active role may use; any other is
  `LAKESPACE_OBJECT_NOT_FOUND`. It returns the integration and the
  message's ID, and the gateway's outbox delivers it as it delivers a
  task's failure message. In a task or alert run, the run and the call's
  place in it make the message's key, so an attempt that runs the
  statements again queues the message once. The engine serves this
  procedure on every connection; the LakeSpace app answers the others.

## 6. Dynamic table `[v1.x]`

```ebnf
create_dynamic_table ::= CREATE [ OR REPLACE ] DYNAMIC TABLE [ IF NOT EXISTS ] object_name
                         [ '(' list(column_name [ COMMENT '=' string_literal ]) ')' ]
                         [ table_clause* ]
                         property+
                         AS query
-- required: TARGET_LAG = duration | DOWNSTREAM
-- optional: REFRESH_MODE = AUTO | FULL | INCREMENTAL (default AUTO)
--           INITIALIZE = ON_CREATE | ON_SCHEDULE   (default ON_CREATE)
--           RETENTION, COMMENT
dynamic_table_action ::= REFRESH | SUSPEND | RESUME
                       | SET property+ | UNSET list(property_key)
```

- `TARGET_LAG` is the maximum staleness LakeSpace tries to keep. `DOWNSTREAM`
  refreshes only when a dependent dynamic table needs it.
- `REFRESH_MODE = INCREMENTAL` is rejected at `CREATE` when the query cannot
  be maintained incrementally; `AUTO` chooses and records the choice, visible
  in `DESCRIBE DYNAMIC TABLE`.
- Each refresh commits one snapshot and records the source snapshots it read.
- A dynamic table is read-only for DML.

The native gateway records the execution principal and active role at creation.
`ON_CREATE` queues the first refresh as part of attaching the verified target.
`ON_SCHEDULE` defers it until the first due, downstream or manual refresh.
Before the first successful publication, reads fail closed. A downstream
refresh waits for the particular upstream occurrence it requested and fails if
that occurrence fails. Suspending the schedule still permits a manual refresh.

Reading the published snapshot requires current target SELECT, target filters
and masks, and matching effective access to all transitive sources under the
invoker contract in ADR-002. The same rule applies to aggregate results.

Incremental admission currently covers a projection or filter over one base
table with row-local expressions. The initial refresh reads the whole source.
Subsequent refreshes can append output for new files when the retained snapshot
ancestry contains only appends, the original files are still present unchanged,
and the source schema and effective policy still match. An empty delta produces
no new rows. A delete, replacement, expired range or changed source policy
requires a full recomputation. AUTO can perform that recomputation. Explicit
INCREMENTAL reports the unsupported range and preserves the previous result.
DESCRIBE reports the requested strategy and the mode used by the last writer.

## 7. Stream pipeline `[v1]`

```ebnf
create_stream_pipeline ::= CREATE STREAM PIPELINE [ IF NOT EXISTS ] [ INTO ] object_name
                           [ '(' list(column_name [ COMMENT '=' string_literal ]) ')' ]
                           [ PARTITION BY '(' list(partition_transform) ')' ]
                           [ PRIMARY KEY '(' list(column_name) ')' ]
                           expectation*
                           property*
                           AS query
expectation ::= CONSTRAINT name EXPECT '(' expr ')'
                [ ON VIOLATION ( DROP ROW | FAIL | QUARANTINE INTO object_name ) ]
-- optional: SCHEMA_EVOLUTION = ON | OFF        (default OFF)
--           AUTO_COMPACT = ON | OFF            (default ON)
--           COMPACT_EVERY = integer            (default 32 commits)
--           REFRESH_MODE = AUTO | FULL | INCREMENTAL (default AUTO)
--           CHECK_INTERVAL = duration          (default 1 SECOND)
--           RETENTION, COMMENT
stream_pipeline_action ::= REFRESH | SUSPEND | RESUME | SET property+
                         | REPLAY FROM TIMESTAMP '=>' string
```

An `expectation` (feature `pipeline.expect`) is a condition over the
result columns, kept with the pipeline options as LakeSpace SQL and
compiled for each run over an empty table of the target's columns alone (a
column the result lacks, a non-BOOLEAN condition or a subquery fails
`CREATE`). Every row a run writes, full or keyed, is checked: false fails
it, `NULL` passes. Without `ON VIOLATION` the row is written and counted;
`DROP ROW` leaves it out and counts it; `FAIL` fails the occurrence with
`LAKESPACE_CONSTRAINT_VIOLATION` before the commit; `QUARANTINE INTO t`
leaves it out, counts it and appends it to `t` (recorded as
`database.schema.table`; `CREATE` needs `INSERT` on `t` and checks that it
exists and that each of its columns is a result column, `expectation`,
`run_id` or nullable). Each occurrence appends, one `INSERT` per quarantine
table as the owner role (`INSERT` checked again), the result columns by
name, the expectation's name and the refresh ID: before the keyed commit,
or after the full write and before publication. A failed occurrence keeps
its appended rows. Each occurrence records
`[{name, action, rows}]` in `engine_dynamic_refreshes.expectation_failures`
(migration 0049), which `SHOW PIPELINE EVENTS` lists as kind `expectation`
(event = name, state = action, `row_count`) for each expectation with
failing rows. Expectations are fixed at `CREATE`; a pipeline with any runs
a `GROUP BY` as `grouped`, never `aggregate`.

`ALTER STREAM PIPELINE`, `DROP STREAM PIPELINE`, `SHOW STREAM PIPELINES` and
`DESCRIBE STREAM PIPELINE` take the pipeline by its target's name. `SET` takes
`SCHEMA_EVOLUTION`, `AUTO_COMPACT`, `COMPACT_EVERY` and `CHECK_INTERVAL`.

`REPLAY FROM TIMESTAMP => '<instant>'` (RFC 3339 with an offset, not in the
future; `OPERATE`) queues a `replay` occurrence (migration 0047). A pending
occurrence becomes that replay, from the earlier instant of the two; while
one runs the replay is `LAKESPACE_SERIALIZATION_CONFLICT`, to be asked
again. The occurrence reads each source's changes after the older of its
published snapshot and its newest snapshot at or before the instant, and
applies them as a `keyed` or `grouped` run: the touched keys and groups get
their current rows. An `aggregate` or `incremental` pipeline, a source
without a published input, or an instant older than a source's kept
history recomputes in full. Snapshots a pipeline still reads are kept by
the pins of §4, so expiry does not take a published input away.

A stream pipeline is a dynamic table that follows its sources' commits. The
gateway records it as a dynamic table with pipeline options
(`engine_dynamic_tables.pipeline`), so it has the same owner role, refresh
receipts, publication and read rules as §6, the same privileges
(`CREATE DYNAMIC TABLE` on the schema, `SELECT`, `OPERATE`, `MONITOR` on the
pipeline) and the same read-only target. Creating one turns on change
tracking for each base source (§4).

Every `CHECK_INTERVAL` the gateway compares each source's current snapshot
with the snapshots the visible publication read and queues a `change`
occurrence when one moved; no occurrence is recorded while nothing moved.
An occurrence reads each source's change records after the published
snapshot, nets them by row value, and applies them by key in one
merge-on-read commit:

- `keyed`: filters, projections and inner joins with a declared
  `PRIMARY KEY`. For each scan, the query runs with that scan reading the
  removed rows and the others the old snapshot, and with the added rows and
  the new snapshots. Both give the touched keys; the second gives their
  current rows. Two different rows of one key fail the occurrence with
  `LAKESPACE_CONSTRAINT_VIOLATION`.
- `grouped`: `GROUP BY` over such a query whose grouping expressions are all
  output columns. The same runs below the aggregate give the touched groups;
  the query then runs over the new snapshots semi-joined (null-safe) to them,
  so every deterministic aggregate is exact.
- `aggregate`: `grouped` where every aggregate is `SUM` or `AVG` of whole
  numbers or decimals, `COUNT`, or `MIN`/`MAX` of a scalar type, any
  `HAVING` reads only output columns, every output column is a grouping
  expression or an aggregate (each aggregate but `AVG` among them), and
  `SCHEMA_EVOLUTION = OFF`. The target keeps hidden state columns after
  the query's own (`lakespace$rows`, and a non-NULL count per `SUM`, `MIN`
  and `MAX` and a sum and count per `AVG`), which every read leaves out.
  A `MIN`/`MAX` takes the extreme of its stored value and the added rows';
  a group whose removed rows reach that extreme with no added row past
  them (and any touched group the target does not hold, under `HAVING`)
  is computed again as `grouped` computes it. `HAVING` is applied to the
  other groups' new totals. An occurrence
  aggregates the netted changes signed (removed rows negative), each scan's
  changed rows joining the scans before it at their new snapshots and those
  after it at their old ones, adds the totals to the touched groups' stored
  ones and writes those groups; a group whose row count reaches zero is
  removed. An `AVG` is the stored sum, scaled to the result's scale, divided
  by the count and truncated, as the engine's `AVG` of decimals. A full
  recomputation writes the state columns too. Migration 0043 adds the mode.
- Otherwise §6 applies: one row-local source with appends only appends
  (`incremental`), anything else recomputes (`full`). Outer joins, window
  functions, subqueries, `UNION`, `LIMIT`, an aggregate without `GROUP BY`,
  and a source that is itself a dynamic table or pipeline recompute.
  `REFRESH_MODE = INCREMENTAL` refuses such a query at `CREATE`.

A range the change records cannot account for (expired history, a commit
without a change record), a changed source schema, policy or table UUID, or
the first occurrence recomputes in `AUTO`.

Schema evolution compares the query's output with the declared columns on
each occurrence. A declared column the query no longer produces, or produces
with another type, stops the pipeline; no target column is dropped. With
`OFF`, new output columns are left out. With `ON`, they are added to the
target (nullable) and the occurrence rebuilds it.

With `AUTO_COMPACT = ON`, after `COMPACT_EVERY` publications the next
occurrence is a `compact` one: a binpack rewrite of the target's small and
delete-heavy files, published with the source snapshots of the visible
publication, under the occurrence's idempotency key.

## 7a. Stream pipeline test `[v1]`

```ebnf
create_test ::= CREATE [ OR REPLACE ] TEST [ IF NOT EXISTS ] identifier
                FOR STREAM PIPELINE object_name AS query
drop_test ::= DROP TEST [ IF EXISTS ] identifier FOR STREAM PIPELINE object_name
execute_tests ::= EXECUTE TESTS FOR STREAM PIPELINE object_name
show_tests ::= SHOW TESTS FOR STREAM PIPELINE object_name
test_report ::= CALL SYSTEM$PIPELINE_TEST_REPORT '(' string_literal ')'
```

- A test is a query kept with its pipeline (gateway migration
  `0050_pipeline_tests.sql`). It passes when the query returns no row; each
  row it returns is one violation. Its name is unique among the pipeline's
  tests, and it goes with the pipeline when the pipeline is dropped.
- `CREATE TEST` keeps the query with every table named in full, after
  planning it under the creator's role (a query that does not plan is
  refused). It is planned again at every run under the running role, so a
  test never carries its creator's rights and reads with that role's
  privileges, row access policies and masks.
- `EXECUTE TESTS` runs every test of the pipeline in name order as the
  caller and returns one row per test: `test`, `state` (`passed`, `failed`
  or `error`), `violations`, `sample` (up to three violating rows, each cut
  at 300 characters), `error_code`, `error_message`, `duration_ms` and
  `run_id`. The sample and the message are shown, never stored.
- After each refresh of the pipeline that publishes (not a `compact` run),
  the gateway runs its tests in the refresh's session, as the pipeline's
  run-as user and role. A test that fails or cannot run is recorded and
  never fails the refresh.
- Each run records its trigger (`manual` or `refresh`), state, number of
  violations, error code, role, start and duration, never a value the query
  read; each test keeps its newest 100 runs. `SHOW TESTS` lists each test
  (`created_on`, `name`, `pipeline`, `query`, `created_by_role`) with its
  newest run (`last_state`, `last_violations`, `last_trigger`,
  `last_run_on`). `SHOW PIPELINE EVENTS` (§8) lists the runs with kind
  `pipeline_test`.
- `CALL SYSTEM$PIPELINE_TEST_REPORT('<pipeline>')` returns one row, `report`:
  the newest run of each test as a JUnit XML `testsuite` named after the
  pipeline. A failed test is a `failure` with its number of violating rows,
  a test that could not run is an `error` with its error code, and a test
  never run is `skipped`. The engine serves this procedure on every
  connection.
- Privileges: ownership of the pipeline creates, replaces and drops its
  tests; `OPERATE` runs them; `MONITOR` or `OPERATE` lists them and their
  report.

## 8. Pipeline events `[v1]`

```ebnf
show_pipeline_events ::= SHOW PIPELINE EVENTS [ LIKE string_literal ]
                         [ IN ( ACCOUNT | DATABASE object_name | SCHEMA object_name ) ]
                         [ LIMIT integer_literal ]
```

- One newest-first list of what the pipelines did: task, pipe and alert
  runs (as `SHOW TASK RUNS`), loads (as `SHOW LOADS`), refreshes of dynamic
  tables and stream pipelines, runs of stream pipeline tests (§7a), and
  notification deliveries.
  `information_schema.pipeline_events` holds the same rows.
- Columns: `event_at`, `kind` (`task`, `pipe`, `alert`, `load`,
  `dynamic_table`, `stream_pipeline`, `pipeline_test`, `freshness` or
  `notification`), `database_name`,
  `schema_name`, `name`, `event` (a run's trigger, a refresh's reason,
  `pipe` or `copy` for a load, a message's source), `state`, `error_code`
  (a message's last failure reason), `role` and `id`. Never a value a run
  read, a statement's text or a message.
- A late table contributes one `freshness` row with event `deadline` and
  state `late` until recovery or removal of the target. The row uses the
  deadline as its event time and follows the same table privileges as
  `SHOW FRESHNESS`. Its notification delivery is a separate event.
- Each source keeps its own visibility rule: runs of the tasks, pipes and
  alerts the role may monitor or operate; loads of the signed-in user or of
  pipes the role may monitor (`accountadmin` sees all); refreshes of the
  dynamic tables and pipelines the role may monitor or operate, and the
  test runs of those pipelines; messages of
  the integrations the role may use. Each source is filtered before the
  newest are kept, so a hidden event never takes a visible one's place.
- `IN DATABASE` and `IN SCHEMA` keep events of objects there. A message
  keeps its task's or alert's place; a message sent outside a run is listed
  only `IN ACCOUNT`. `LIKE` matches the object's name (the integration's for
  a message).
