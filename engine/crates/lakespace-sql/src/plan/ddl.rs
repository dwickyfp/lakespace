//! Table DDL (grammar/ddl.md §1, §3): `CREATE TABLE`, `ALTER TABLE` and
//! `DROP TABLE`, carried out by the session's [`TableDdl`] hook.
//!
//! The session checks each statement before the hook sees it:
//!
//! - **Privilege first.** `CREATE TABLE` needs `CREATE` on the schema,
//!   `ALTER TABLE` needs `ALTER` or `OWNERSHIP` on the table, and `DROP
//!   TABLE` needs `DROP` or `OWNERSHIP`
//!   ([`PolicyProvider::may`](super::policy::PolicyProvider::may), which
//!   denies by default). A refused role gets `LAKESPACE_PERMISSION_DENIED` and
//!   learns nothing about whether the object exists.
//! - **Only what the hook can keep.** A clause it does not serve yet
//!   (`CLUSTER BY`, `DEFAULT` or `PRIMARY KEY` with `AS query`, `ADD COLUMN
//!   ... NOT NULL` without a default, `SET NOT NULL`) is
//!   `LAKESPACE_FEATURE_UNSUPPORTED`; nothing is dropped silently.
//! - **An informational `PRIMARY KEY`** is not enforced. Its columns become
//!   `NOT NULL` and the table's Iceberg identifier fields, so readers such
//!   as the optimizer and semantic views can see it.
//!   A key column must exist, appear once and have a type Iceberg allows
//!   in an identifier (no `REAL`, `DOUBLE`, `VARIANT` or nested type).
//! - **`AS query` commits table and rows together** (NSQL-DDL-015): the
//!   session plans the query under the role's read policy, takes the
//!   columns from it (or from the column list, cast by position), and
//!   [`TableDdl::create_table_as`] makes the table appear with all its rows
//!   or not at all.
//! - **Object properties.** `COMMENT` and `RETENTION` (whole days) on
//!   `CREATE TABLE`, and `ALTER TABLE ... SET | UNSET` of them, go to the
//!   hook with the creating role as the table's owner. The hook keeps them
//!   in the LakeSpace object catalog, and [`TableDdl::objects`] gives them back
//!   to discovery.
//! - **Type changes.** `SET DATA TYPE` accepts wider integers, `REAL` to `DOUBLE`,
//!   bounded to unbounded `VARCHAR` and wider `DECIMAL` precision at the same scale. Any other
//!   change is `LAKESPACE_TYPE_MISMATCH` with a `CREATE TABLE ... AS SELECT` hint.
//!
//! `IF NOT EXISTS` on an existing table and `IF EXISTS` on a missing one do
//! nothing and leave a notice ([`LakeSpaceSession::notice`](super::LakeSpaceSession::notice)).
//!
//! `UNDROP TABLE t [RENAME TO u]` needs `CREATE` on the schema it restores
//! into, which must be the schema `t` was dropped from; the hook restores
//! the most recently dropped `t` while its `RETENTION` lasts.
//! Each statement is one catalog commit.

use std::fmt::Debug;
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use datafusion::common::TableReference;

use crate::ast::{
    Alter, AlterAction, ColumnChange, ColumnDef, Create, CreateBody, Drop, DropBehavior,
    DurationUnit, ObjectKind, PartitionTransform, Property, PropertyValue, TableAction,
};
use crate::error::{ErrorCode, LakeSpaceError, Result};
use crate::types::LakeSpaceType;

/// A column of a new table, or one added to a table.
#[derive(Debug, Clone, PartialEq)]
pub struct NewColumn {
    pub name: String,
    pub data_type: LakeSpaceType,
    pub nullable: bool,
    pub comment: Option<String>,
    /// `ADD COLUMN ... DEFAULT`: the constant, of the column's type, that
    /// rows written before the column existed read (Iceberg
    /// `initial-default`) and that writes omitting the column take
    /// (`write-default`). Always `None` for a new table.
    pub default: Option<datafusion::common::ScalarValue>,
}

/// A partition transform of a new table, on a column by name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Partition {
    Identity(String),
    Year(String),
    Month(String),
    Day(String),
    Hour(String),
    Bucket(u32, String),
    Truncate(u32, String),
}

/// Explicit compression for newly written Parquet files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParquetCompression {
    Snappy,
    Zstd,
    Uncompressed,
}

/// A table `CREATE TABLE` defines.
#[derive(Debug, Clone, PartialEq)]
pub struct NewTable {
    pub columns: Vec<NewColumn>,
    pub partition_by: Vec<Partition>,
    /// The role that creates the table, filled in by the session.
    pub owner_role: Option<String>,
    pub comment: Option<String>,
    /// The time travel and undrop window, in days.
    pub retention_days: Option<u32>,
    /// Omission leaves the catalog and writer defaults intact.
    pub parquet_compression: Option<ParquetCompression>,
    /// The informational `PRIMARY KEY` columns, as written: not enforced,
    /// kept as the table's Iceberg identifier fields (a set, so the order
    /// is not stored). Each is `NOT NULL`.
    pub primary_key: Vec<String>,
    /// The clustering keys (`CLUSTER BY`), in order: kept as a table
    /// property; writes sort by them and `OPTIMIZE` clusters by them.
    pub cluster_by: Vec<String>,
    /// `CHECK` constraints every row meets, checked on every write.
    pub checks: Vec<super::checks::NewCheck>,
}

/// What `CREATE TABLE ... CLONE` makes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NewClone {
    /// The source's snapshot current at the point (with `true`, the one
    /// before it); `None` for its current state.
    pub point: Option<(super::travel::TravelPoint, bool)>,
    /// The creating role, which owns the clone.
    pub owner_role: Option<String>,
    /// `CREATE OR REPLACE`: a live table of the target name is dropped (and
    /// can be restored with `UNDROP TABLE`) once the clone is made.
    pub replace: bool,
}

/// `ALTER TABLE ... SET | UNSET` of object properties; `None` leaves one
/// as it is, `Some(None)` unsets it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PropertyChanges {
    pub comment: Option<Option<String>>,
    pub retention_days: Option<Option<u32>>,
    /// `FRESHNESS`, in seconds; `UNSET FRESHNESS` also unsets its
    /// integration.
    pub freshness: Option<Option<u64>>,
    /// `FRESHNESS_INTEGRATION`, the integration a late table is reported
    /// to.
    pub freshness_integration: Option<Option<String>>,
    /// The role a freshness change is made as (set by the session): the
    /// role a late table's message is sent as.
    pub freshness_role: Option<String>,
}

impl PropertyChanges {
    /// Whether the change sets or unsets a freshness target or its
    /// integration.
    pub fn touches_freshness(&self) -> bool {
        self.freshness.is_some() || self.freshness_integration.is_some()
    }
}

/// What the object catalog records about a table, view or schema, for
/// discovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectInfo {
    pub schema: String,
    /// The object's name; a schema's own name for a schema.
    pub name: String,
    /// `None` when LakeSpace did not see the object's creation.
    pub owner_role: Option<String>,
    pub created_at: Option<SystemTime>,
    pub comment: Option<String>,
    pub kind: RecordKind,
}

/// The kind of a recorded object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordKind {
    Table,
    View,
    Schema,
    Stream,
    Task,
    DynamicTable,
}

/// A schema `CREATE SCHEMA` defines.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct NewSchema {
    /// The creating role.
    pub owner_role: Option<String>,
    pub comment: Option<String>,
    /// Days a dropped table of the schema can be restored, for tables
    /// without their own `RETENTION`.
    pub retention_days: Option<u32>,
}

/// One `ALTER TABLE` change.
#[derive(Debug, Clone, PartialEq)]
pub enum TableChange {
    /// A nullable column, added last.
    AddColumn(NewColumn),
    DropColumn(String),
    RenameColumn {
        from: String,
        to: String,
    },
    /// An allowed promotion (checked by the session).
    SetDataType {
        column: String,
        to: LakeSpaceType,
    },
    DropNotNull(String),
    /// Object properties; the table's columns do not change.
    SetProperties(PropertyChanges),
    /// New clustering keys (`CLUSTER BY`); the rows already written keep
    /// their order until `OPTIMIZE`.
    ClusterBy(Vec<String>),
    /// No clustering keys any more (`DROP CLUSTER BY`).
    DropClusterBy,
    /// A `CHECK` constraint (`ADD CONSTRAINT`), added once no row breaks it.
    AddCheck(super::checks::NewCheck),
    /// `DROP CONSTRAINT [IF EXISTS] name`.
    DropConstraint {
        name: String,
        if_exists: bool,
    },
    /// A new partition spec (`PARTITION BY (...)`): rows written from now
    /// on are partitioned by it; files already written keep the spec they
    /// were written with until `OPTIMIZE` rewrites them.
    PartitionBy(Vec<Partition>),
    /// A branch or tag of the table (grammar/ddl.md §3 (branches and tags)), at `at` (the
    /// current snapshot when `None`; with `before`, the one before it).
    CreateRef {
        kind: crate::ast::RefKind,
        name: String,
        replace: bool,
        if_not_exists: bool,
        at: Option<super::travel::TravelPoint>,
        before: bool,
        /// How long the reference is kept, in milliseconds; `None`: until
        /// it is dropped.
        retain_ms: Option<i64>,
    },
    /// Drops a branch or tag; the snapshots only it kept expire with the
    /// table's retention.
    DropRef {
        kind: crate::ast::RefKind,
        name: String,
        if_exists: bool,
    },
    /// Moves `main` to branch `name`'s head, when `main` is in its history.
    PublishBranch {
        name: String,
    },
}

/// The name of a branch or tag: `main` is the table itself.
fn ref_name(id: &sqlparser::ast::Ident) -> Result<String> {
    let name = column_name(id);
    if name.is_empty() || name.eq_ignore_ascii_case("main") {
        return Err(LakeSpaceError::new(
            ErrorCode::SyntaxError,
            format!("{name:?} cannot name a branch or tag"),
        )
        .with_hint("main is the table itself; pick another name"));
    }
    Ok(name)
}

fn duration_ms(d: &crate::ast::Duration) -> i64 {
    let unit = match d.unit {
        crate::ast::DurationUnit::Second => 1_000,
        crate::ast::DurationUnit::Minute => 60_000,
        crate::ast::DurationUnit::Hour => 3_600_000,
        crate::ast::DurationUnit::Day => 86_400_000,
    };
    (d.amount as i64).saturating_mul(unit)
}

/// What a `CREATE` left besides the new object: a warning the statement
/// returns with its result, for example that the new object's ownership
/// grant is pending.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Created {
    pub warning: Option<String>,
}

/// Carries out table DDL in the store that holds the tables. The session
/// has authorized the statement and checked its form.
#[async_trait]
pub trait TableDdl: Debug + Send + Sync {
    /// Creates `table`; `LAKESPACE_OBJECT_EXISTS` if it exists.
    async fn create_table(&self, table: &TableReference, definition: &NewTable) -> Result<Created>;

    /// The branches and tags of `table` (grammar/ddl.md §3 (branches and tags)). The session
    /// has checked the role may read it.
    async fn table_refs(&self, table: &TableReference) -> Result<Vec<super::refs::TableRef>> {
        let _ = table;
        Err(unsupported("branches and tags"))
    }

    /// Creates `table` from `definition` holding `rows`, and returns how many
    /// rows it holds. The table appears under its name with all its rows or
    /// not at all: an error in `rows`, a failed write or a lost race for the
    /// name (`LAKESPACE_OBJECT_EXISTS`) leaves no table behind.
    async fn create_table_as(
        &self,
        table: &TableReference,
        definition: &NewTable,
        rows: datafusion::execution::SendableRecordBatchStream,
    ) -> Result<(Created, u64)> {
        let _ = (table, definition, rows);
        Err(unsupported("CREATE TABLE ... AS SELECT"))
    }

    /// Changes `table`; `LAKESPACE_OBJECT_NOT_FOUND` if it does not exist, and
    /// `LAKESPACE_COLUMN_NOT_FOUND` for a column it does not have.
    async fn alter_table(&self, table: &TableReference, change: &TableChange) -> Result<()>;

    /// Drops `table`; `LAKESPACE_OBJECT_NOT_FOUND` if it does not exist. Views
    /// that read it are `LAKESPACE_DEPENDENT_OBJECTS` unless `cascade`, which
    /// drops them in the same metadata commit.
    async fn drop_table(&self, table: &TableReference, cascade: bool) -> Result<()>;

    /// The object IDs of `objects` (tables or views), recording a table that
    /// has no record yet. `LAKESPACE_OBJECT_NOT_FOUND` for one that does not exist.
    async fn object_ids(&self, objects: &[TableReference]) -> Result<Vec<String>> {
        let _ = objects;
        Err(unsupported("CREATE VIEW"))
    }

    /// Records the view `view`; `LAKESPACE_OBJECT_EXISTS` if the name is taken.
    async fn create_view(&self, view: &TableReference, new: &super::views::NewView) -> Result<()> {
        let _ = (view, new);
        Err(unsupported("CREATE VIEW"))
    }

    /// Replaces the table `table` with a new, empty one made from
    /// `definition`, in one metadata commit: the new table has its own
    /// object ID and location, and the old one is dropped (restorable with
    /// `UNDROP TABLE ... RENAME TO` within its retention). A reader sees the
    /// old or the new table. Views that read the old table are
    /// `LAKESPACE_DEPENDENT_OBJECTS`; `LAKESPACE_OBJECT_NOT_FOUND` if there is no
    /// table of the name.
    async fn replace_table(
        &self,
        table: &TableReference,
        definition: &NewTable,
    ) -> Result<Created> {
        let _ = (table, definition);
        Err(unsupported("CREATE OR REPLACE TABLE"))
    }

    /// Replaces the live view `view` with `new` in one metadata commit: it
    /// keeps its object ID, so its grants, owner and the views that read
    /// it stay bound. `LAKESPACE_OBJECT_NOT_FOUND` if no view has the name.
    async fn replace_view(&self, view: &TableReference, new: &super::views::NewView) -> Result<()> {
        let _ = (view, new);
        Err(unsupported("CREATE OR REPLACE VIEW"))
    }

    /// The view named `name`, if there is one.
    async fn view(&self, name: &TableReference) -> Result<Option<super::views::ViewDefinition>> {
        let _ = name;
        Ok(None)
    }

    /// Drops `view` (`cascade`: and the views that read it).
    async fn drop_view(&self, view: &TableReference, cascade: bool) -> Result<()> {
        let _ = (view, cascade);
        Err(unsupported("DROP VIEW"))
    }

    /// Marks the view with object ID `id` invalid, for `reason`.
    async fn invalidate_view(&self, id: &str, reason: &str) -> Result<()> {
        let _ = (id, reason);
        Ok(())
    }

    /// Renames the live table `table` to `target`, in its own schema. It
    /// keeps its object ID, so its owner, grants, streams and history stay
    /// with it. `LAKESPACE_OBJECT_EXISTS` when `target` is taken, and
    /// `LAKESPACE_DEPENDENT_OBJECTS` while a view or dynamic table reads it.
    async fn rename_table(&self, table: &TableReference, target: &TableReference) -> Result<()> {
        let _ = target;
        Err(unsupported(&format!(
            "renaming table {table} in its database"
        )))
    }

    /// Restores the most recently dropped table named `table` as `target`
    /// (`table` itself without `RENAME TO`) while it is inside its retention
    /// window. `LAKESPACE_OBJECT_NOT_FOUND` when no dropped table of that name
    /// can be restored; `LAKESPACE_OBJECT_EXISTS` when `target` is taken.
    async fn undrop_table(&self, table: &TableReference, target: &TableReference) -> Result<()> {
        let _ = (table, target);
        Err(unsupported("UNDROP TABLE"))
    }

    /// Creates `target` as a zero-copy clone of the table `source`
    /// (grammar/ddl.md §3): the source's data files as of `new.point`,
    /// shared, not copied. `LAKESPACE_OBJECT_EXISTS` when `target` is taken
    /// (without `new.replace`); `LAKESPACE_SNAPSHOT_EXPIRED` for a point the
    /// source no longer holds.
    async fn clone_table(
        &self,
        source: &TableReference,
        target: &TableReference,
        new: &NewClone,
    ) -> Result<Created> {
        let _ = (source, target, new);
        Err(unsupported("CREATE TABLE ... CLONE"))
    }

    /// Restores the most recently dropped schema `schema` of `database`,
    /// with the tables and views dropped with it, while it is inside its
    /// retention. `LAKESPACE_OBJECT_NOT_FOUND` when no dropped schema of
    /// that name can be restored; `LAKESPACE_OBJECT_EXISTS` when a live
    /// schema holds the name.
    async fn undrop_schema(&self, database: &str, schema: &str) -> Result<()> {
        let _ = (database, schema);
        Err(unsupported("UNDROP SCHEMA"))
    }

    /// Creates schema `schema` of `database`; `LAKESPACE_OBJECT_EXISTS` if it
    /// exists.
    async fn create_schema(
        &self,
        database: &str,
        schema: &str,
        new: &NewSchema,
    ) -> Result<Created> {
        let _ = (database, schema, new);
        Err(unsupported("CREATE SCHEMA"))
    }

    /// Drops schema `schema` of `database`; `LAKESPACE_OBJECT_NOT_FOUND` if it
    /// does not exist. While it holds a table or view that is
    /// `LAKESPACE_DEPENDENT_OBJECTS`, unless `cascade`, which drops them (and the
    /// views elsewhere that read them) as `DROP TABLE` and `DROP VIEW` do.
    async fn drop_schema(&self, database: &str, schema: &str, cascade: bool) -> Result<()> {
        let _ = (database, schema, cascade);
        Err(unsupported("DROP SCHEMA"))
    }

    /// The full names of every live object in `database` other than its
    /// schemas: tables (also those the catalog holds without a record),
    /// views, streams, tasks, dynamic tables, stages, pipes and functions.
    /// `DROP DATABASE ... RESTRICT` drops only a database where this is
    /// empty.
    async fn database_contents(&self, database: &str) -> Result<Vec<String>> {
        let _ = database;
        Err(unsupported("DROP DATABASE"))
    }

    /// The recorded tables of `database`. A table without a record is
    /// absent; its owner, creation time and comment read as `NULL`.
    async fn objects(&self, database: &str) -> Result<Vec<ObjectInfo>> {
        let _ = database;
        Ok(vec![])
    }

    /// Records the stream `stream` on `new.source`, starting after the
    /// source's current snapshot or the one `new.at` names. With `replace`
    /// the live stream of the name is dropped in the same metadata commit.
    /// `LAKESPACE_OBJECT_EXISTS` if the name is taken (without `replace`).
    async fn create_stream(
        &self,
        stream: &TableReference,
        new: &super::streams::NewStream,
        replace: bool,
    ) -> Result<()> {
        let _ = (stream, new, replace);
        Err(unsupported("CREATE STREAM"))
    }

    /// The stream named `name`, if there is one.
    async fn stream(
        &self,
        name: &TableReference,
    ) -> Result<Option<super::streams::StreamDefinition>> {
        let _ = name;
        Ok(None)
    }

    /// The changes `stream` returns now, after its offset, with the source's
    /// columns then the `lakespace$` event columns, and the snapshot they run
    /// through. Reading never moves the offset. A stream whose history is
    /// gone or whose source was dropped is `LAKESPACE_STREAM_STALE`.
    async fn stream_rows(
        &self,
        stream: &super::streams::StreamDefinition,
    ) -> Result<super::streams::StreamRows> {
        let _ = stream;
        Err(unsupported("reading a stream"))
    }

    /// The state of the live streams of `database` (only `name` when
    /// given), for `SHOW STREAMS` and `DESCRIBE STREAM`.
    async fn stream_status(
        &self,
        database: &str,
        name: Option<&TableReference>,
    ) -> Result<Vec<super::streams::StreamStatus>> {
        let _ = (database, name);
        Ok(vec![])
    }

    /// Drops `stream`; `LAKESPACE_OBJECT_NOT_FOUND` if no stream has the name.
    async fn drop_stream(&self, stream: &TableReference) -> Result<()> {
        let _ = stream;
        Err(unsupported("DROP STREAM"))
    }

    /// Sets (`Some`) or unsets (`None`) the comment of `stream`.
    async fn comment_stream(&self, stream: &TableReference, comment: Option<String>) -> Result<()> {
        let _ = (stream, comment);
        Err(unsupported("ALTER STREAM"))
    }

    async fn dynamic_status(
        &self,
        _database: &str,
        _name: Option<&TableReference>,
    ) -> Result<Vec<super::dynamic::DynamicStatus>> {
        Ok(vec![])
    }
    /// The newest `limit` refreshes of the live dynamic tables and stream
    /// pipelines of `database` whose object IDs are `ids`, newest first.
    async fn dynamic_refreshes(
        &self,
        _database: &str,
        _ids: &[String],
        _limit: usize,
    ) -> Result<Vec<super::dynamic::RefreshEvent>> {
        Ok(vec![])
    }
    /// The freshness targets of the live tables of `database`.
    async fn freshness(&self, _database: &str) -> Result<Vec<super::freshness::FreshnessStatus>> {
        Ok(vec![])
    }
    async fn change_dynamic(
        &self,
        _name: &TableReference,
        _id: &str,
        _change: super::dynamic::DynamicChange,
        _actor: &str,
        _revision: &str,
    ) -> Result<()> {
        Err(unsupported("changing a dynamic table"))
    }

    /// The tests of the stream pipeline `pipeline` (object ID `id`), by
    /// name (grammar/pipelines.md §7a).
    async fn pipeline_tests(
        &self,
        pipeline: &TableReference,
        id: &str,
    ) -> Result<Vec<super::pipeline_tests::PipelineTestDefinition>> {
        let _ = (pipeline, id);
        Ok(vec![])
    }

    /// Records `test` on the live pipeline `id`; with `replace` a test of
    /// the name is replaced and its runs dropped. A test of the name
    /// otherwise is `LAKESPACE_OBJECT_EXISTS`.
    async fn create_pipeline_test(
        &self,
        pipeline: &TableReference,
        id: &str,
        test: &super::pipeline_tests::PipelineTestDefinition,
        replace: bool,
    ) -> Result<()> {
        let _ = (pipeline, id, test, replace);
        Err(unsupported("CREATE TEST"))
    }

    /// Drops the test `name` of the pipeline `id` and its runs; whether it
    /// existed.
    async fn drop_pipeline_test(
        &self,
        pipeline: &TableReference,
        id: &str,
        name: &str,
    ) -> Result<bool> {
        let _ = (pipeline, id, name);
        Err(unsupported("DROP TEST"))
    }

    /// Records the runs of tests of the pipeline `id`, keeping the newest
    /// [`RUNS_KEPT`](super::pipeline_tests::RUNS_KEPT) of each test.
    async fn record_pipeline_test_runs(
        &self,
        pipeline: &TableReference,
        id: &str,
        runs: &[super::pipeline_tests::PipelineTestRun],
    ) -> Result<()> {
        let _ = (pipeline, id, runs);
        Err(unsupported("EXECUTE TESTS"))
    }

    /// The newest `limit` test runs of the live pipelines of `database`
    /// whose object IDs are `ids`, newest first.
    async fn pipeline_test_runs(
        &self,
        database: &str,
        ids: &[String],
        limit: usize,
    ) -> Result<Vec<super::pipeline_tests::PipelineTestRun>> {
        let _ = (database, ids, limit);
        Ok(vec![])
    }

    /// Whether `PUBLISH BRANCH branch` on `table` would succeed now, without
    /// changing it (grammar/ddl.md §3 (environments)).
    async fn publishable(&self, table: &TableReference, branch: &str) -> Result<()> {
        let _ = (table, branch);
        Err(unsupported("PROMOTE ENVIRONMENT"))
    }

    /// The dynamic tables of `database` a query may be answered from
    /// ([`super::rewrite`]), by the definition's canonical text
    /// ([`super::rewrite::canonical_definition`]). It may lag the catalog by
    /// a few seconds: a listed table is verified before it is read.
    async fn materializations(
        &self,
        database: &str,
    ) -> Result<Arc<std::collections::HashMap<String, TableReference>>> {
        let _ = database;
        Ok(Arc::default())
    }

    /// The table snapshot `provider` reads, when it is a bound table read.
    fn bound_read(
        &self,
        provider: &dyn datafusion::catalog::TableProvider,
    ) -> Option<super::rewrite::BoundRead> {
        let _ = provider;
        None
    }

    async fn create_dynamic(
        &self,
        _name: &TableReference,
        _session: &super::LakeSpaceSession,
        _definition: super::dynamic::DynamicDefinition,
        _if_absent: bool,
    ) -> Result<()> {
        Err(unsupported("CREATE DYNAMIC TABLE"))
    }

    /// Records the task `task`, suspended. With `replace`, the live task of
    /// the name is replaced in place: suspended, its pending runs
    /// cancelled. A live object of the name otherwise is
    /// `LAKESPACE_OBJECT_EXISTS`.
    async fn create_task(
        &self,
        task: &TableReference,
        new: &super::tasks::NewTask,
        replace: Option<&str>,
    ) -> Result<()> {
        let _ = (task, new, replace);
        Err(unsupported("CREATE TASK"))
    }

    /// The tasks of `database` (its pipes with [`TaskKind::Pipe`]), or
    /// only `task` when given.
    ///
    /// [`TaskKind::Pipe`]: super::tasks::TaskKind::Pipe
    async fn task_status(
        &self,
        database: &str,
        task: Option<&TableReference>,
        kind: super::tasks::TaskKind,
    ) -> Result<Vec<super::tasks::TaskStatus>> {
        let _ = (database, task, kind);
        Ok(vec![])
    }

    /// The newest `limit` recorded runs of the tasks (or pipes, with
    /// [`TaskKind::Pipe`]) of `database` whose IDs are `tasks`, newest
    /// first. The session has already decided the active role may monitor
    /// or operate each of them.
    ///
    /// [`TaskKind::Pipe`]: super::tasks::TaskKind::Pipe
    async fn task_runs(
        &self,
        database: &str,
        tasks: &[String],
        kind: super::tasks::TaskKind,
        limit: usize,
    ) -> Result<Vec<super::tasks::TaskRun>> {
        let _ = (database, tasks, kind, limit);
        Ok(vec![])
    }

    /// The newest `limit` load records of `database` that `scope` covers,
    /// newest first, each with its pipe's current name when it was a pipe's
    /// load ([`super::loads`]).
    async fn loads(
        &self,
        database: &str,
        scope: super::loads::LoadScope<'_>,
        limit: usize,
    ) -> Result<Vec<super::loads::LoadRecord>> {
        let _ = (database, scope, limit);
        Ok(vec![])
    }

    /// Resumes, suspends or changes the settings of `task`.
    async fn alter_task(
        &self,
        task: &TableReference,
        id: &str,
        change: &super::tasks::TaskChange,
    ) -> Result<()> {
        let _ = (task, id, change);
        Err(unsupported("ALTER TASK"))
    }

    /// Drops `task`; pending runs are cancelled.
    /// Brings the next run of every started pipe of `database` that loads
    /// from the stage `stage_id` forward to now: a file was just written
    /// to the stage through LakeSpace. Returns how many pipes it woke.
    async fn wake_pipes(&self, database: &str, stage_id: &str) -> Result<u64> {
        let _ = (database, stage_id);
        Ok(0)
    }

    async fn drop_task(&self, task: &TableReference, id: &str) -> Result<()> {
        let _ = (task, id);
        Err(unsupported("DROP TASK"))
    }

    /// Records one run of `task` due now, as `request` says; returns its ID.
    async fn execute_task(
        &self,
        task: &TableReference,
        id: &str,
        request: &super::tasks::ManualRun,
    ) -> Result<String> {
        let _ = (task, id, request);
        Err(unsupported("EXECUTE TASK"))
    }
}

/// A table DDL statement, checked and ready for the hook.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Planned {
    Create {
        if_not_exists: bool,
        /// `OR REPLACE`: an existing table of the name is replaced.
        or_replace: bool,
        definition: NewTable,
    },
    Alter {
        if_exists: bool,
        change: TableChange,
    },
    Drop {
        if_exists: bool,
        cascade: bool,
        view: bool,
    },
}

/// `CREATE TABLE ... AS query`, checked. `definition` holds the declared
/// columns, if any; without them the session takes the columns from the
/// query.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CreateAs {
    pub if_not_exists: bool,
    pub definition: NewTable,
    pub query: Box<sqlparser::ast::Query>,
}

/// A checked `CREATE TABLE`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CreatePlan {
    Table(Planned),
    As(CreateAs),
}

/// `CREATE SCHEMA`'s properties: `COMMENT` and `RETENTION`.
pub(crate) fn schema_properties(properties: &[Property]) -> Result<NewSchema> {
    let p = table_properties(properties).map_err(|e| {
        if e.code == ErrorCode::FeatureUnsupported {
            unsupported(
                &e.message
                    .replace("the table property", "the schema property")
                    .replace(" is not served yet", ""),
            )
        } else {
            e
        }
    })?;
    Ok(NewSchema {
        owner_role: None,
        comment: p.comment.flatten(),
        retention_days: p.retention_days.flatten(),
    })
}

/// `COMMENT` and `RETENTION`, the object properties a table takes.
fn table_properties<'a>(
    properties: impl IntoIterator<Item = &'a Property>,
) -> Result<PropertyChanges> {
    let mut out = PropertyChanges::default();
    for p in properties {
        match (p.key.as_str(), &p.value) {
            ("COMMENT", PropertyValue::String(c)) => out.comment = Some(Some(c.clone())),
            ("RETENTION", PropertyValue::Duration(d)) => {
                let days = match d.unit {
                    DurationUnit::Day => Some(d.amount),
                    DurationUnit::Hour if d.amount % 24 == 0 => Some(d.amount / 24),
                    _ => None,
                }
                .filter(|_| !d.negative)
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| i32::try_from(*n).is_ok());
                let Some(days) = days else {
                    return Err(LakeSpaceError::new(
                        ErrorCode::InvalidProperty,
                        format!("RETENTION = {d} is not a whole number of days"),
                    )
                    .with_hint("write it in days, like RETENTION = 7 DAYS"));
                };
                out.retention_days = Some(Some(days));
            }
            ("FRESHNESS", PropertyValue::Duration(d)) => {
                let seconds = super::maintenance::seconds(d, "FRESHNESS")?.as_secs();
                if seconds == 0 || seconds > super::freshness::MAX_TARGET_SECONDS {
                    return Err(LakeSpaceError::new(
                        ErrorCode::InvalidProperty,
                        format!("FRESHNESS = {d} is not between 1 second and 365 days"),
                    )
                    .with_hint("write it like FRESHNESS = 1 HOUR"));
                }
                out.freshness = Some(Some(seconds));
            }
            ("FRESHNESS_INTEGRATION", PropertyValue::Name(n)) => {
                out.freshness_integration = Some(Some(super::notifications::integration_name(n)?));
            }
            (key, _) => return Err(unsupported(&format!("the table property {key}"))),
        }
    }
    Ok(out)
}

pub(super) fn unsupported(what: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::FeatureUnsupported,
        format!("{what} is not served yet"),
    )
}

/// A column name as the catalog keeps it: unquoted names fold to lower case.
pub(crate) fn column_name(id: &sqlparser::ast::Ident) -> String {
    if id.quote_style.is_some() {
        id.value.clone()
    } else {
        id.value.to_lowercase()
    }
}

/// The type a column may have in a table: LakeSpace types the table format holds
/// without losing part of them.
pub(super) fn storable(t: &LakeSpaceType) -> Result<()> {
    match t {
        LakeSpaceType::Array(i) => storable(i),
        LakeSpaceType::Map(k, v) => storable(k).and_then(|_| storable(v)),
        LakeSpaceType::Struct(fields) => fields.iter().try_for_each(|f| storable(&f.data_type)),
        _ => Ok(()),
    }
}

/// `ADD COLUMN ... NOT NULL` without a value for the rows already written.
pub(super) fn not_null_without_default() -> LakeSpaceError {
    unsupported("adding a NOT NULL column without a DEFAULT")
        .with_hint("give it a DEFAULT for the rows already written, or add it without NOT NULL")
}

/// A column of `CREATE TABLE` or `ADD COLUMN`. The session evaluates its
/// `DEFAULT` into [`NewColumn::default`].
fn column(c: &ColumnDef) -> Result<NewColumn> {
    if c.masking_policy.is_some() {
        return Err(unsupported("WITH MASKING POLICY"));
    }
    storable(&c.data_type)?;
    Ok(NewColumn {
        name: column_name(&c.name),
        data_type: c.data_type.clone(),
        nullable: !c.not_null,
        comment: c.comment.clone(),
        default: None,
    })
}

pub(super) fn partition(p: &PartitionTransform) -> Result<Partition> {
    let n = |c| u32::try_from(c).map_err(|_| unsupported("a transform width above 2^32"));
    Ok(match p {
        PartitionTransform::Identity(c) => Partition::Identity(column_name(c)),
        PartitionTransform::Year(c) => Partition::Year(column_name(c)),
        PartitionTransform::Month(c) => Partition::Month(column_name(c)),
        PartitionTransform::Day(c) => Partition::Day(column_name(c)),
        PartitionTransform::Hour(c) => Partition::Hour(column_name(c)),
        PartitionTransform::Bucket(k, c) => Partition::Bucket(n(*k)?, column_name(c)),
        PartitionTransform::Truncate(w, c) => Partition::Truncate(n(*w)?, column_name(c)),
    })
}

/// Checks `CREATE TABLE`.
pub(crate) fn plan_create(c: &Create) -> Result<CreatePlan> {
    if matches!(c.body, CreateBody::Model { .. }) {
        // The app trains models: its statement path reads the analysis's
        // `model` detail and asks `AuthorizeCreateModel` first.
        return Err(unsupported("CREATE MODEL on this connection").with_hint(
            "run CREATE MODEL in a LakeStudio worksheet or over the MySQL connection, \
             where LakeSpace trains the model",
        ));
    }
    let CreateBody::Table(t) = &c.body else {
        return Err(unsupported(&format!(
            "CREATE {}",
            c.kind().keywords().join(" ")
        )));
    };
    if t.as_query.is_some() && c.or_replace {
        return Err(unsupported("CREATE OR REPLACE TABLE ... AS SELECT")
            .with_hint("drop the table first, then CREATE TABLE ... AS SELECT"));
    }
    if t.as_query.is_some() && t.columns.iter().any(|c| c.default.is_some()) {
        return Err(unsupported("a column DEFAULT with AS SELECT")
            .with_hint("create the table with its columns, then INSERT ... SELECT"));
    }
    if t.primary_key.is_some() && t.as_query.is_some() {
        return Err(unsupported("PRIMARY KEY with AS SELECT")
            .with_hint("create the table with its columns, then INSERT ... SELECT"));
    }
    if !t.cluster_by.is_empty() && t.as_query.is_some() {
        return Err(unsupported("CLUSTER BY with AS SELECT").with_hint(
            "create the table, then ALTER TABLE ... CLUSTER BY, or create it with its columns",
        ));
    }
    let mut parquet_compression = None;
    for p in t
        .properties
        .iter()
        .filter(|p| p.key == "PARQUET_COMPRESSION")
    {
        if parquet_compression.is_some() {
            return Err(LakeSpaceError::new(
                ErrorCode::PropertyConflict,
                "duplicate PARQUET_COMPRESSION",
            ));
        }
        let invalid =
            || LakeSpaceError::new(ErrorCode::InvalidProperty, "invalid PARQUET_COMPRESSION");
        let PropertyValue::Name(name) = &p.value else {
            return Err(invalid());
        };
        parquet_compression = Some(match name.to_string().as_str() {
            "SNAPPY" => ParquetCompression::Snappy,
            "ZSTD" => ParquetCompression::Zstd,
            "UNCOMPRESSED" => ParquetCompression::Uncompressed,
            _ => return Err(invalid()),
        });
    }
    let properties = table_properties(
        t.properties
            .iter()
            .filter(|p| p.key != "PARQUET_COMPRESSION"),
    )?;
    if t.columns.is_empty() && t.as_query.is_none() {
        return Err(LakeSpaceError::new(
            ErrorCode::SyntaxError,
            "a table needs at least one column",
        ));
    }
    let mut columns = t.columns.iter().map(column).collect::<Result<Vec<_>>>()?;
    distinct_columns(&columns)?;
    let primary_key = match &t.primary_key {
        Some((_, key)) => primary_key(key, &mut columns)?,
        None => vec![],
    };
    let partition_by = t
        .partition_by
        .iter()
        .map(partition)
        .collect::<Result<Vec<_>>>()?;
    let definition = NewTable {
        columns,
        partition_by,
        owner_role: None,
        comment: properties.comment.flatten(),
        retention_days: properties.retention_days.flatten(),
        parquet_compression,
        primary_key,
        cluster_by: cluster_keys(&t.cluster_by)?,
        checks: vec![],
    };
    clustered_columns(&definition)?;
    let mut definition = definition;
    if !t.checks.is_empty() {
        if definition.columns.is_empty() {
            return Err(
                unsupported("CHECK in CREATE TABLE ... AS SELECT without columns").with_hint(
                    "write the columns, or add the constraint with ALTER TABLE ... ADD CONSTRAINT",
                ),
            );
        }
        let names: Vec<String> = definition.columns.iter().map(|c| c.name.clone()).collect();
        definition.checks = super::checks::create_checks(&t.checks, &names)?;
    }
    if let Some(query) = &t.as_query {
        // The query's columns are known once it is planned.
        if !definition.columns.is_empty() {
            partitioned_columns(&definition)?;
        }
        return Ok(CreatePlan::As(CreateAs {
            if_not_exists: c.if_not_exists,
            definition,
            query: query.clone(),
        }));
    }
    partitioned_columns(&definition)?;
    Ok(CreatePlan::Table(Planned::Create {
        if_not_exists: c.if_not_exists,
        or_replace: c.or_replace,
        definition,
    }))
}

/// The most clustering keys a table can have.
pub const MAX_CLUSTER_KEYS: usize = 4;

/// `CLUSTER BY` column names: one to [`MAX_CLUSTER_KEYS`], each once.
pub(crate) fn cluster_keys(keys: &[sqlparser::ast::Ident]) -> Result<Vec<String>> {
    if keys.len() > MAX_CLUSTER_KEYS {
        return Err(LakeSpaceError::new(
            ErrorCode::InvalidProperty,
            format!("a table clusters by at most {MAX_CLUSTER_KEYS} columns"),
        ));
    }
    let mut out: Vec<String> = vec![];
    for k in keys {
        let name = column_name(k);
        if out.contains(&name) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("CLUSTER BY names column {name} twice"),
            ));
        }
        out.push(name);
    }
    Ok(out)
}

/// Whether a column of type `t` can be a clustering key: a scalar with an
/// order.
pub(crate) fn clusterable(t: &LakeSpaceType) -> bool {
    !matches!(
        t,
        LakeSpaceType::Variant
            | LakeSpaceType::Binary
            | LakeSpaceType::Array(_)
            | LakeSpaceType::Map(..)
            | LakeSpaceType::Struct(_)
            | LakeSpaceType::Geometry
            | LakeSpaceType::Geography
            | LakeSpaceType::Vector { .. }
    )
}

/// Each clustering key is a column of the table with an ordered type.
fn clustered_columns(definition: &NewTable) -> Result<()> {
    for k in &definition.cluster_by {
        let Some(c) = definition.columns.iter().find(|c| &c.name == k) else {
            return Err(LakeSpaceError::new(
                ErrorCode::ColumnNotFound,
                format!("the table has no column {k} to cluster by"),
            ));
        };
        if !clusterable(&c.data_type) {
            return Err(LakeSpaceError::new(
                ErrorCode::TypeMismatch,
                format!("column {k} cannot be a clustering key"),
            )
            .with_hint("cluster by scalar columns: numbers, text, dates and timestamps"));
        }
    }
    Ok(())
}

/// The informational primary key over `key`: each column exists, appears
/// once and has a type an Iceberg identifier field may have; each becomes
/// `NOT NULL`.
fn primary_key(key: &[sqlparser::ast::Ident], columns: &mut [NewColumn]) -> Result<Vec<String>> {
    let mut out: Vec<String> = vec![];
    for name in key {
        let name = column_name(name);
        if out.contains(&name) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("the primary key names column {name} twice"),
            ));
        }
        let Some(c) = columns.iter_mut().find(|c| c.name == name) else {
            return Err(LakeSpaceError::new(
                ErrorCode::ColumnNotFound,
                format!("the table has no column {name} for its primary key"),
            ));
        };
        if matches!(
            c.data_type,
            LakeSpaceType::Real
                | LakeSpaceType::Double
                | LakeSpaceType::Variant
                | LakeSpaceType::Array(_)
                | LakeSpaceType::Map(..)
                | LakeSpaceType::Struct(_)
        ) {
            return Err(LakeSpaceError::new(
                ErrorCode::TypeMismatch,
                format!("column {name} cannot be part of a primary key"),
            )
            .with_hint(
                "a key column has an exact scalar type, not REAL, DOUBLE, VARIANT or a nested type",
            ));
        }
        c.nullable = false;
        out.push(name);
    }
    Ok(out)
}

/// `LAKESPACE_AMBIGUOUS_NAME` when two columns share a name.
pub(super) fn distinct_columns(columns: &[NewColumn]) -> Result<()> {
    for (i, c) in columns.iter().enumerate() {
        if columns[..i].iter().any(|d| d.name == c.name) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("column {} is defined twice", c.name),
            ));
        }
    }
    Ok(())
}

/// `LAKESPACE_COLUMN_NOT_FOUND` when a partition transform names a column the
/// table does not have.
pub(super) fn partitioned_columns(definition: &NewTable) -> Result<()> {
    for p in &definition.partition_by {
        let (Partition::Identity(c)
        | Partition::Year(c)
        | Partition::Month(c)
        | Partition::Day(c)
        | Partition::Hour(c)
        | Partition::Bucket(_, c)
        | Partition::Truncate(_, c)) = p;
        if !definition.columns.iter().any(|d| &d.name == c) {
            return Err(LakeSpaceError::new(
                ErrorCode::ColumnNotFound,
                format!("the table has no column {c} to partition by"),
            ));
        }
    }
    Ok(())
}

/// Checks `ALTER TABLE`. `current` is the column's type today, for type
/// changes.
pub(crate) fn plan_alter(a: &Alter, current: Option<&LakeSpaceType>) -> Result<Planned> {
    let change = match &a.action {
        AlterAction::Table(TableAction::AddColumn {
            if_not_exists: false,
            column: c,
        }) => {
            // The session evaluates the DEFAULT and checks it gives a value.
            if c.not_null && c.default.is_none() {
                return Err(not_null_without_default());
            }
            TableChange::AddColumn(column(c)?)
        }
        AlterAction::Table(TableAction::AddColumn { .. }) => {
            return Err(unsupported("ADD COLUMN IF NOT EXISTS"));
        }
        AlterAction::Table(TableAction::DropColumn {
            if_exists: false,
            name,
        }) => TableChange::DropColumn(column_name(name)),
        AlterAction::Table(TableAction::DropColumn { .. }) => {
            return Err(unsupported("DROP COLUMN IF EXISTS"));
        }
        AlterAction::Table(TableAction::RenameColumn { from, to }) => TableChange::RenameColumn {
            from: column_name(from),
            to: column_name(to),
        },
        AlterAction::Table(TableAction::AlterColumn { name, change }) => match change {
            ColumnChange::SetDataType(to) => {
                let column = column_name(name);
                if let Some(from) = current {
                    promotable(&column, from, to)?;
                }
                TableChange::SetDataType {
                    column,
                    to: to.clone(),
                }
            }
            ColumnChange::DropNotNull => TableChange::DropNotNull(column_name(name)),
            ColumnChange::SetNotNull => {
                return Err(unsupported("SET NOT NULL")
                    .with_hint("a column can only become nullable in place"));
            }
            _ => return Err(unsupported("this column change")),
        },
        AlterAction::Table(TableAction::AddCheck { name, expr }) => {
            let (sql, columns) = super::checks::condition(expr)?;
            TableChange::AddCheck(super::checks::NewCheck {
                name: column_name(name),
                sql,
                columns,
            })
        }
        AlterAction::Table(TableAction::DropConstraint { name, if_exists }) => {
            TableChange::DropConstraint {
                name: column_name(name),
                if_exists: *if_exists,
            }
        }
        AlterAction::Table(TableAction::PartitionBy(transforms)) => {
            if transforms.is_empty() {
                return Err(LakeSpaceError::new(
                    ErrorCode::SyntaxError,
                    "PARTITION BY names at least one transform",
                ));
            }
            TableChange::PartitionBy(
                transforms
                    .iter()
                    .map(partition)
                    .collect::<Result<Vec<_>>>()?,
            )
        }
        AlterAction::Table(TableAction::ClusterBy(keys)) => {
            let keys = cluster_keys(keys)?;
            if keys.is_empty() {
                return Err(LakeSpaceError::new(
                    ErrorCode::SyntaxError,
                    "CLUSTER BY names at least one column",
                ));
            }
            TableChange::ClusterBy(keys)
        }
        AlterAction::Table(TableAction::DropClusterBy) => TableChange::DropClusterBy,
        AlterAction::Table(TableAction::CreateRef {
            kind,
            or_replace,
            if_not_exists,
            name,
            at,
            retain,
        }) => {
            if *or_replace && *if_not_exists {
                return Err(LakeSpaceError::new(
                    ErrorCode::SyntaxError,
                    "OR REPLACE and IF NOT EXISTS cannot both be given",
                ));
            }
            if let Some(d) = retain
                && (d.negative || d.amount == 0)
            {
                return Err(LakeSpaceError::new(
                    ErrorCode::SyntaxError,
                    "RETAIN takes a positive duration",
                ));
            }
            // The session resolves the point.
            TableChange::CreateRef {
                kind: *kind,
                name: ref_name(name)?,
                replace: *or_replace,
                if_not_exists: *if_not_exists,
                at: None,
                before: at.as_ref().is_some_and(|(before, _)| *before),
                retain_ms: retain.as_ref().map(duration_ms),
            }
        }
        AlterAction::Table(TableAction::DropRef {
            kind,
            if_exists,
            name,
        }) => TableChange::DropRef {
            kind: *kind,
            name: ref_name(name)?,
            if_exists: *if_exists,
        },
        AlterAction::Table(TableAction::PublishBranch { name }) => TableChange::PublishBranch {
            name: ref_name(name)?,
        },

        AlterAction::RenameTo(_) => {
            return Err(LakeSpaceError::new(
                ErrorCode::Internal,
                "the session renames tables",
            ));
        }
        AlterAction::Set(properties) => TableChange::SetProperties(table_properties(properties)?),
        AlterAction::Unset(keys) => {
            let mut out = PropertyChanges::default();
            for key in keys {
                match key.to_uppercase().as_str() {
                    "COMMENT" => out.comment = Some(None),
                    "RETENTION" => out.retention_days = Some(None),
                    "FRESHNESS" => {
                        out.freshness = Some(None);
                        out.freshness_integration = Some(None);
                    }
                    "FRESHNESS_INTEGRATION" => out.freshness_integration = Some(None),
                    other => return Err(unsupported(&format!("the table property {other}"))),
                }
            }
            TableChange::SetProperties(out)
        }
        _ => return Err(unsupported("this ALTER TABLE action")),
    };
    Ok(Planned::Alter {
        if_exists: a.if_exists,
        change,
    })
}

/// Checks a type change: only the promotions the table format makes
/// without a rewrite.
pub(super) fn promotable(column: &str, from: &LakeSpaceType, to: &LakeSpaceType) -> Result<()> {
    let ok = match (from, to) {
        (LakeSpaceType::SmallInt, LakeSpaceType::Int | LakeSpaceType::BigInt)
        | (LakeSpaceType::Varchar(Some(_)), LakeSpaceType::Varchar(None))
        | (LakeSpaceType::Real, LakeSpaceType::Double) => true,
        (LakeSpaceType::Varchar(Some(n1)), LakeSpaceType::Varchar(Some(n2))) => n2 >= n1,
        (LakeSpaceType::Int, LakeSpaceType::BigInt) => true,
        (
            LakeSpaceType::Decimal {
                precision: p1,
                scale: s1,
            },
            LakeSpaceType::Decimal {
                precision: p2,
                scale: s2,
            },
        ) => s1 == s2 && p2 > p1,
        (LakeSpaceType::Date, LakeSpaceType::Timestamp { nanos: false }) => {
            return Err(unsupported("changing DATE to TIMESTAMP"));
        }
        _ => from == to,
    };
    if ok {
        return Ok(());
    }
    Err(LakeSpaceError::new(
        ErrorCode::TypeMismatch,
        format!("column {column} cannot change from {from} to {to} in place"),
    )
    .with_hint("use CREATE TABLE ... AS SELECT to convert the column to the new type"))
}

/// Checks `DROP TABLE | VIEW [CASCADE | RESTRICT]`; RESTRICT is the default.
pub(crate) fn plan_drop(d: &Drop) -> Result<Planned> {
    if !matches!(d.kind, ObjectKind::Table | ObjectKind::View) {
        return Err(unsupported(&format!(
            "DROP {}",
            d.kind.keywords().join(" ")
        )));
    }
    Ok(Planned::Drop {
        if_exists: d.if_exists,
        cascade: d.behavior == Some(DropBehavior::Cascade),
        view: d.kind == ObjectKind::View,
    })
}
