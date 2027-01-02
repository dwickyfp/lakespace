//! Table DDL in the session (grammar/ddl.md §1, §3): the privilege check
//! comes first, each statement reaches the hook in the checked form, and
//! what the table format cannot keep is refused, never dropped
//! (NSQL-DDL-003; the session half of NSQL-DDL-001, NSQL-DDL-005,
//! NSQL-DDL-011, NSQL-DDL-012 and NSQL-DDL-014, whose catalog half the
//! gateway's catalog-stack test checks). Discovery reads the owner,
//! creation time and comment the hook records.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use arrow::array::{
    Array, ArrayRef, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::pretty::pretty_format_batches;
use async_trait::async_trait;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::execution::SendableRecordBatchStream;
use futures::TryStreamExt;
use lakespace_sql::ErrorCode;
use lakespace_sql::error::{LakeSpaceError, Result};
use lakespace_sql::plan::ddl::{
    Created, NewClone, NewColumn, NewSchema, NewTable, ObjectInfo, Partition, PropertyChanges,
    RecordKind, TableChange, TableDdl,
};
use lakespace_sql::plan::maintenance::{
    HEALTH_COLUMNS, HealthRow, MaintenanceAction, MaintenanceOutcome, OptimizeStrategy,
    TableMaintenance,
};
use lakespace_sql::plan::policy::{
    Actor, GrantLookup, GrantOn, GrantRow, OwnerLookup, PolicyChange, PolicyProvider, PolicyTable,
    Privilege, PrivilegeChange, RoleChange, RoleDefined, RoleDefinition, RoleGrantee, RoleRow,
    Securable, TablePolicy,
};
use lakespace_sql::plan::views::{NewView, ViewDefinition, source_name};
use lakespace_sql::plan::{LakeSpaceSession, Output, engine_error};
use lakespace_sql::types::LakeSpaceType;

/// `builder` may create in `lakespace.public` and owns `lakespace.public.t` and
/// `lakespace.public.g`, whose column `n` a policy reads; `maker` may only
/// create in `lakespace.public`;
/// `janitor` may drop `lakespace.public.t`; `operator` holds `ALTER` and
/// `OPERATE` on the tables of `lakespace.public`, `tuner` only `ALTER`; `reader`
/// holds no DDL privilege; `steward` clones and restores (below).
#[derive(Debug)]
struct Grants;

impl PolicyProvider for Grants {
    /// Every role reads every table, but `maker`, which may create in
    /// lakespace.public, does not read `t`.
    fn table_policy(&self, table: &TableReference, role: &str) -> Result<TablePolicy> {
        if role == "maker" && table.table() == "t" {
            return Err(lakespace_sql::error::LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                format!("role {role} cannot read table {table}"),
            ));
        }
        Ok(TablePolicy::default())
    }

    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }

    fn may(&self, role: &str, privilege: Privilege, object: &Securable) -> Result<bool> {
        let schema = Securable::Schema {
            database: "lakespace".into(),
            schema: "public".into(),
        };
        let t = Securable::Table(TableReference::full("lakespace", "public", "t"));
        Ok(match (role, privilege) {
            ("builder" | "maker", Privilege::Create) => object == &schema,
            ("modeler", Privilege::CreateModel) => object == &schema,
            ("builder", Privilege::Ownership) => {
                object == &t
                    || object == &Securable::Table(TableReference::full("lakespace", "public", "g"))
            }
            ("janitor", Privilege::Drop) => object == &t,
            // `steward` clones and restores: CREATE on the database and on
            // lakespace.public, SELECT on every table, OWNERSHIP of t.
            ("steward", Privilege::Create) => {
                object == &schema || object == &Securable::Database("lakespace".into())
            }
            ("steward", Privilege::Select) => matches!(object, Securable::Table(_)),
            ("steward", Privilege::Ownership) => object == &t,
            ("steward", Privilege::CreateDatabase) => object == &Securable::Account,
            ("operator", Privilege::Alter | Privilege::Operate) | ("tuner", Privilege::Alter) => {
                matches!(object, Securable::Table(r) if r.schema() == Some("public"))
            }
            _ => false,
        })
    }

    fn bound_columns(&self, table: &TableReference) -> Result<Vec<String>> {
        Ok(if table.table() == "g" {
            vec!["n".into()]
        } else {
            vec![]
        })
    }
}

/// Records what reaches it. `lakespace.public.t` exists, with `n INT`.
#[derive(Debug, Default)]
struct Recorder {
    calls: Mutex<Vec<String>>,
    /// Records a schema `lakespace.src` too: tables `a` and `bad` (whose
    /// clone fails), view `v` reading `a`, and stream `st`.
    with_src: bool,
}

impl Recorder {
    fn record(&self, call: String) {
        self.calls.lock().unwrap().push(call);
    }
}

/// The object ID of `r` in the [`Recorder`]: `id-<table>` in `public`,
/// `id-<schema>-<table>` elsewhere.
fn recorded_id(r: &TableReference) -> String {
    match r.schema() {
        Some("public") | None => format!("id-{}", r.table()),
        Some(s) => format!("id-{s}-{}", r.table()),
    }
}

#[async_trait]
impl TableDdl for Recorder {
    async fn create_table(&self, table: &TableReference, d: &NewTable) -> Result<Created> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("create {table} {d:?}"));
        if table.table() == "t" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
        }
        Ok(pending(table.table()))
    }

    async fn create_table_as(
        &self,
        table: &TableReference,
        d: &NewTable,
        rows: SendableRecordBatchStream,
    ) -> Result<(Created, u64)> {
        // Like the store, the table is made only from every row.
        let batches: Vec<RecordBatch> = rows.try_collect().await.map_err(engine_error)?;
        let text = pretty_format_batches(&batches).unwrap().to_string();
        let count = batches.iter().map(|b| b.num_rows() as u64).sum();
        self.calls
            .lock()
            .unwrap()
            .push(format!("create {table} {d:?} as\n{text}"));
        if table.table() == "t" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
        }
        Ok((pending(table.table()), count))
    }

    async fn replace_table(&self, table: &TableReference, d: &NewTable) -> Result<Created> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("replace {table} {d:?}"));
        Ok(pending(table.table()))
    }

    async fn alter_table(&self, table: &TableReference, c: &TableChange) -> Result<()> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("alter {table} {c:?}"));
        if table.table() != "t" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing"));
        }
        Ok(())
    }

    async fn drop_table(&self, table: &TableReference, cascade: bool) -> Result<()> {
        let cascade = if cascade { " cascade" } else { "" };
        self.calls
            .lock()
            .unwrap()
            .push(format!("drop {table}{cascade}"));
        if table.table() != "t" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing"));
        }
        Ok(())
    }

    async fn undrop_table(&self, table: &TableReference, target: &TableReference) -> Result<()> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("undrop {table} as {target}"));
        Ok(())
    }

    async fn objects(&self, database: &str) -> Result<Vec<ObjectInfo>> {
        assert_eq!(database, "lakespace");
        let info = |schema: &str, name: &str, kind| ObjectInfo {
            schema: schema.into(),
            name: name.into(),
            owner_role: Some("builder".into()),
            created_at: Some(UNIX_EPOCH + Duration::from_secs(1_700_000_000)),
            comment: Some("one row".into()),
            kind,
        };
        let mut all = vec![info("public", "t", RecordKind::Table)];
        if self.with_src {
            all.extend([
                info("src", "src", RecordKind::Schema),
                info("src", "a", RecordKind::Table),
                info("src", "v", RecordKind::View),
                info("src", "st", RecordKind::Stream),
            ]);
        }
        Ok(all)
    }

    async fn clone_table(
        &self,
        source: &TableReference,
        target: &TableReference,
        new: &NewClone,
    ) -> Result<Created> {
        self.record(format!("clone {source} to {target} {new:?}"));
        if target.table() == "t" && !new.replace {
            return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
        }
        if source.table() == "bad" {
            return Err(LakeSpaceError::new(ErrorCode::StorageUnavailable, "down"));
        }
        Ok(Created { warning: None })
    }

    async fn undrop_schema(&self, database: &str, schema: &str) -> Result<()> {
        self.record(format!("undrop schema {database}.{schema}"));
        if schema == "taken" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
        }
        Ok(())
    }

    async fn create_schema(
        &self,
        database: &str,
        schema: &str,
        new: &NewSchema,
    ) -> Result<Created> {
        self.record(format!("create schema {database}.{schema} {new:?}"));
        Ok(Created { warning: None })
    }

    async fn drop_schema(&self, database: &str, schema: &str, cascade: bool) -> Result<()> {
        self.record(format!("drop schema {database}.{schema} cascade={cascade}"));
        Ok(())
    }

    async fn view(&self, name: &TableReference) -> Result<Option<ViewDefinition>> {
        if !(self.with_src && name.schema() == Some("src") && name.table() == "v") {
            return Ok(None);
        }
        let a = TableReference::full("lakespace", "src", "a");
        let read = source_name(&recorded_id(&a));
        Ok(Some(ViewDefinition {
            id: recorded_id(name),
            definition: format!("SELECT n FROM {read}"),
            columns: vec![],
            sources: HashMap::from([(recorded_id(&a), a)]),
            invalid_reason: None,
        }))
    }

    async fn object_ids(&self, objects: &[TableReference]) -> Result<Vec<String>> {
        Ok(objects.iter().map(recorded_id).collect())
    }

    async fn create_view(&self, view: &TableReference, new: &NewView) -> Result<()> {
        self.record(format!(
            "create view {view} {} {:?} {:?}",
            new.definition, new.sources, new.owner_role
        ));
        Ok(())
    }
}

/// A table named `late` is created without its owner yet: the hook
/// returns the store's warning.
fn pending(name: &str) -> Created {
    Created {
        warning: (name == "late").then(|| OWNERSHIP_PENDING.to_owned()),
    }
}

const OWNERSHIP_PENDING: &str = "ownership pending; reconciler will apply it";

fn session(role: &str, hook: Arc<Recorder>, tables: &[&str]) -> LakeSpaceSession {
    session_with(Arc::new(Grants), role, hook, tables)
}

fn session_with(
    policy: Arc<dyn PolicyProvider>,
    role: &str,
    hook: Arc<Recorder>,
    tables: &[&str],
) -> LakeSpaceSession {
    let mut s = LakeSpaceSession::new();
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
    let cols: Vec<ArrayRef> = vec![Arc::new(Int32Array::from(vec![1]))];
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    for &name in tables {
        s.context()
            .register_table(
                name,
                Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch.clone()]]).unwrap()),
            )
            .unwrap();
    }
    s.set_policy_provider(policy);
    s.set_role(role);
    s.set_table_ddl(hook);
    s
}

/// Runs `sql` as `role`; returns the outcome, the notice and the hook calls.
fn run(role: &str, sql: &str) -> (Result<()>, Option<String>, Vec<String>) {
    run_with(role, sql, &["t"])
}

/// [`run`] in a session with the tables `tables`.
fn run_with(
    role: &str,
    sql: &str,
    tables: &'static [&'static str],
) -> (Result<()>, Option<String>, Vec<String>) {
    run_in(Arc::new(Grants), role, sql, tables)
}

/// [`run`] under another policy provider.
fn run_as(
    policy: Arc<dyn PolicyProvider>,
    role: &str,
    sql: &str,
) -> (Result<()>, Option<String>, Vec<String>) {
    run_in(policy, role, sql, &["t"])
}

fn run_in(
    policy: Arc<dyn PolicyProvider>,
    role: &str,
    sql: &str,
    tables: &'static [&'static str],
) -> (Result<()>, Option<String>, Vec<String>) {
    let (role, sql) = (role.to_owned(), sql.to_owned());
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let hook = Arc::new(Recorder::default());
            let mut s = session_with(policy, &role, hook.clone(), tables);
            let out = rt.block_on(s.execute_stream(&sql)).map(|o| match o {
                Output::Done => (),
                Output::Rows { .. } => panic!("DDL returns no rows"),
            });
            let calls = hook.calls.lock().unwrap().clone();
            (out, s.notice(), calls)
        })
        .unwrap()
        .join()
        .unwrap()
}

fn code(r: &Result<()>) -> Option<ErrorCode> {
    r.as_ref().err().map(|e| e.code)
}

#[test]
fn create_table_reaches_the_hook_in_its_checked_form() {
    let (out, notice, calls) = run(
        "builder",
        "create table events (id BIGINT NOT NULL, at TIMESTAMPTZ, \
         kind VARCHAR COMMENT = 'what happened', Tags ARRAY(VARCHAR)) \
         partition by (day(at), bucket(16, id))",
    );
    out.unwrap();
    assert_eq!(notice, None);
    let expected = NewTable {
        columns: vec![
            NewColumn {
                name: "id".into(),
                data_type: LakeSpaceType::BigInt,
                nullable: false,
                comment: None,
                default: None,
            },
            NewColumn {
                name: "at".into(),
                data_type: LakeSpaceType::TimestampTz { nanos: false },
                nullable: true,
                comment: None,
                default: None,
            },
            NewColumn {
                name: "kind".into(),
                data_type: LakeSpaceType::Varchar(None),
                nullable: true,
                comment: Some("what happened".into()),
                default: None,
            },
            NewColumn {
                name: "tags".into(),
                data_type: LakeSpaceType::Array(Box::new(LakeSpaceType::Varchar(None))),
                nullable: true,
                comment: None,
                default: None,
            },
        ],
        partition_by: vec![
            Partition::Day("at".into()),
            Partition::Bucket(16, "id".into()),
        ],
        owner_role: Some("builder".into()),
        comment: None,
        retention_days: None,
        parquet_compression: None,
        primary_key: vec![],
        cluster_by: vec![],
        checks: vec![],
    };
    assert_eq!(
        calls,
        [format!("create lakespace.public.events {expected:?}")]
    );
}

#[test]
fn nsql_ddl_003_if_not_exists_on_an_existing_table_is_a_notice() {
    let (out, notice, calls) = run("builder", "create table if not exists t (n INT)");
    out.unwrap();
    assert_eq!(
        notice.as_deref(),
        Some("table lakespace.public.t already exists; nothing was created")
    );
    assert_eq!(calls.len(), 1);
    let (out, _, _) = run("builder", "create table t (n INT)");
    assert_eq!(code(&out), Some(ErrorCode::ObjectExists));

    // IF EXISTS on a missing table is a notice too.
    let (out, notice, _) = run("builder", "drop table if exists gone");
    // The builder does not own `gone`: the privilege is checked first.
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert_eq!(notice, None);
    let (out, _, _) = run("janitor", "drop table if exists t");
    out.unwrap();
}

#[test]
fn the_privilege_is_checked_before_the_hook_is_asked() {
    for (role, sql) in [
        ("reader", "create table x (n INT)"),
        ("builder", "create table other.public.x (n INT)"),
        ("reader", "alter table t add column m INT"),
        ("janitor", "alter table t add column m INT"),
        ("reader", "drop table t"),
        // Refused whether or not the table exists.
        ("reader", "drop table if exists missing"),
        ("reader", "alter table if exists missing drop column n"),
    ] {
        let (out, notice, calls) = run(role, sql);
        assert_eq!(
            code(&out),
            Some(ErrorCode::PermissionDenied),
            "{role}: {sql}"
        );
        assert!(calls.is_empty(), "{role}: {sql}: {calls:?}");
        assert_eq!(notice, None);
    }
    // OWNERSHIP allows ALTER and DROP; DROP alone allows DROP.
    run("builder", "alter table t rename column n to m")
        .0
        .unwrap();
    run("builder", "drop table t").0.unwrap();
    run("janitor", "drop table t").0.unwrap();
    // RESTRICT is the default; CASCADE reaches the hook (views.rs).
    for (sql, call) in [
        ("drop table t restrict", "drop lakespace.public.t"),
        ("drop table t cascade", "drop lakespace.public.t cascade"),
    ] {
        let (out, _, calls) = run("janitor", sql);
        out.unwrap();
        assert_eq!(calls, [call], "{sql}");
    }
}

#[test]
fn alter_table_changes_reach_the_hook() {
    for (sql, change) in [
        (
            "alter table t add column note VARCHAR",
            TableChange::AddColumn(NewColumn {
                name: "note".into(),
                data_type: LakeSpaceType::Varchar(None),
                nullable: true,
                comment: None,
                default: None,
            }),
        ),
        (
            "alter table t rename column n to m",
            TableChange::RenameColumn {
                from: "n".into(),
                to: "m".into(),
            },
        ),
        (
            "alter table t drop column n",
            TableChange::DropColumn("n".into()),
        ),
        (
            "alter table t alter column n drop not null",
            TableChange::DropNotNull("n".into()),
        ),
        (
            "alter table t alter column n set data type BIGINT",
            TableChange::SetDataType {
                column: "n".into(),
                to: LakeSpaceType::BigInt,
            },
        ),
        (
            "alter table t partition by (bucket(8, n), n)",
            TableChange::PartitionBy(vec![
                Partition::Bucket(8, "n".into()),
                Partition::Identity("n".into()),
            ]),
        ),
    ] {
        let (out, _, calls) = run("builder", sql);
        out.unwrap();
        assert_eq!(
            calls,
            [format!("alter lakespace.public.t {change:?}")],
            "{sql}"
        );
    }
}

#[test]
fn nsql_ddl_012_only_in_place_promotions_change_a_type() {
    let (out, _, calls) = run(
        "builder",
        "alter table t alter column n set data type VARCHAR",
    );
    let e = out.unwrap_err();
    assert_eq!(e.code, ErrorCode::TypeMismatch);
    assert!(e.hint.unwrap().contains("CREATE TABLE ... AS SELECT"));
    assert!(calls.is_empty());
    let (out, _, _) = run(
        "builder",
        "alter table t alter column n set data type SMALLINT",
    );
    assert_eq!(code(&out), Some(ErrorCode::TypeMismatch));
    let (out, _, _) = run(
        "builder",
        "alter table t alter column z set data type BIGINT",
    );
    assert_eq!(code(&out), Some(ErrorCode::ColumnNotFound));
    run(
        "builder",
        "alter table t alter column n set data type BIGINT",
    )
    .0
    .unwrap();
}

/// NSQL-TYPE-003/011: `SMALLINT` and `VARCHAR(n)` reach the table with the
/// declared type, which the writer enforces; `ALTER ... ADD COLUMN` too.
#[test]
fn declared_types_reach_the_table() {
    let (out, _, calls) = run(
        "builder",
        "create table x (n SMALLINT, s VARCHAR(10), l ARRAY(VARCHAR(3)))",
    );
    out.unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    for t in ["SmallInt", "Varchar(Some(10))", "Varchar(Some(3))"] {
        assert!(calls[0].contains(t), "{t}: {calls:?}");
    }
    let (out, _, calls) = run("builder", "alter table t add column c VARCHAR(4)");
    out.unwrap();
    assert!(calls[0].contains("Varchar(Some(4))"), "{calls:?}");
}

#[test]
fn a_variant_column_reaches_the_table_hook() {
    let (out, _, calls) = run("builder", "create table x (v VARIANT, l ARRAY(VARIANT))");
    out.unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains("Variant"), "{calls:?}");
}

/// CLUSTER BY keys reach the hook in order, on CREATE and ALTER; a key that
/// is not a column, is named twice, has no order, or a fifth key is refused
/// before the hook is called.
#[test]
fn cluster_by_keys_reach_the_table_hook() {
    let (out, _, calls) = run(
        "builder",
        "create table x (a INT, b VARCHAR, \"C\" DATE) cluster by (b, \"C\", a)",
    );
    out.unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        calls[0].contains(r#"cluster_by: ["b", "C", "a"]"#),
        "{calls:?}"
    );
    let (out, _, calls) = run("builder", "alter table t cluster by (n)");
    out.unwrap();
    assert_eq!(calls, vec![r#"alter lakespace.public.t ClusterBy(["n"])"#]);
    let (out, _, calls) = run("builder", "alter table t drop cluster by");
    out.unwrap();
    assert_eq!(calls, vec!["alter lakespace.public.t DropClusterBy"]);
    for (sql, expected) in [
        (
            "create table x (a INT) cluster by (z)",
            ErrorCode::ColumnNotFound,
        ),
        (
            "create table x (a INT) cluster by (a, a)",
            ErrorCode::AmbiguousName,
        ),
        (
            "create table x (a INT, v VARIANT) cluster by (v)",
            ErrorCode::TypeMismatch,
        ),
        (
            "create table x (a INT, b INT, c INT, d INT, e INT) cluster by (a, b, c, d, e)",
            ErrorCode::InvalidProperty,
        ),
        ("alter table t cluster by (n, n)", ErrorCode::AmbiguousName),
    ] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(expected), "{sql}");
        assert!(calls.is_empty(), "{sql}: {calls:?}");
    }
}

/// An informational PRIMARY KEY reaches the hook in key order, and its
/// columns become NOT NULL. It is not enforced.
#[test]
fn an_informational_primary_key_reaches_the_table_hook() {
    let (out, _, calls) = run(
        "builder",
        "create table x (a INT, b VARCHAR, c DOUBLE, constraint pk primary key (b, a))",
    );
    out.unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains(r#"primary_key: ["b", "a"]"#), "{calls:?}");
    for (name, nullable) in [("a", false), ("b", false), ("c", true)] {
        let column = format!("name: \"{name}\"");
        let at = calls[0].find(&column).unwrap();
        assert!(
            calls[0][at..].contains(&format!("nullable: {nullable}")),
            "{name}: {calls:?}"
        );
    }
    for (sql, expected) in [
        (
            "create table x (a INT, primary key (z))",
            ErrorCode::ColumnNotFound,
        ),
        (
            "create table x (a INT, primary key (a, A))",
            ErrorCode::AmbiguousName,
        ),
        (
            "create table x (a DOUBLE, primary key (a))",
            ErrorCode::TypeMismatch,
        ),
        (
            "create table x (a ARRAY(INT), primary key (a))",
            ErrorCode::TypeMismatch,
        ),
    ] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(expected), "{sql}");
        assert!(calls.is_empty(), "{sql}");
    }
}

#[test]
fn what_the_table_cannot_keep_is_refused() {
    for sql in [
        "create table x (n INT DEFAULT 1) as select 1 as n",
        "create table x (r DOUBLE DEFAULT random())",
        "create table x (n INT, primary key (n)) as select 1",
        "create table x (n INT) cluster by (n) as select 1 as n",
        "alter table t add column m INT NOT NULL",
        "alter table t alter column n set not null",
        "alter table t rename to u",
    ] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported), "{sql}");
        assert!(calls.is_empty(), "{sql}");
    }
    // A malformed table is refused with its own code.
    let (out, _, _) = run("builder", "create table x (n INT, N BIGINT)");
    assert_eq!(code(&out), Some(ErrorCode::AmbiguousName));
    let (out, _, _) = run("builder", "create table x (n INT) partition by (day(at))");
    assert_eq!(code(&out), Some(ErrorCode::ColumnNotFound));
    // Without a hook, DDL is unsupported, never ignored.
    let none = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
            rt.block_on(s.execute("create table x (n INT)"))
                .unwrap_err()
                .code
        })
        .unwrap()
        .join()
        .unwrap();
    assert_eq!(none, ErrorCode::FeatureUnsupported);
}

// ---------------------------------------------------------------------------
// Maintenance (grammar/maintenance.md)

/// Records what reaches it; maintains `lakespace.public.t` only.
#[derive(Debug, Default)]
struct Upkeep {
    calls: Mutex<Vec<String>>,
}

#[async_trait]
impl TableMaintenance for Upkeep {
    async fn maintain(
        &self,
        table: &TableReference,
        action: &MaintenanceAction,
        dry_run: bool,
    ) -> Result<MaintenanceOutcome> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("{table} {action:?} dry_run={dry_run}"));
        if table.table() != "t" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing"));
        }
        Ok(MaintenanceOutcome {
            status: if dry_run { "DRY_RUN" } else { "QUEUED" }.into(),
            job_id: (!dry_run).then(|| "job-1".into()),
            detail: dry_run.then(|| "{}".into()),
        })
    }

    async fn table_health(&self, tables: &[TableReference]) -> Result<Vec<HealthRow>> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("health {tables:?}"));
        Ok(tables
            .iter()
            .map(|t| HealthRow {
                table: t.clone(),
                snapshot_count: 8,
                data_file_count: 8,
                small_file_ratio: 1.0,
                delete_vector_ratio: 0.0,
                oldest_snapshot_at_ms: Some(1_800_000_000_000),
                last_optimize_at_ms: None,
                recommended_action: "OPTIMIZE".into(),
                cluster_by: vec!["d".into(), "n".into()],
                clustering_depth: Some(2.5),
            })
            .chain(std::iter::once(HealthRow {
                // Not asked for: the session drops it.
                table: TableReference::full("lakespace", "public", "secret"),
                snapshot_count: 1,
                data_file_count: 1,
                small_file_ratio: 0.0,
                delete_vector_ratio: 0.0,
                oldest_snapshot_at_ms: None,
                last_optimize_at_ms: None,
                recommended_action: "NONE".into(),
                cluster_by: vec![],
                clustering_depth: None,
            }))
            .collect())
    }

    /// `t` is partitioned by `d`; any other table is missing.
    async fn partition_columns(&self, table: &TableReference) -> Result<Vec<String>> {
        self.calls
            .lock()
            .unwrap()
            .push(format!("partitions {table}"));
        if table.table() != "t" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "missing"));
        }
        Ok(vec!["d".into()])
    }
}

/// Runs `sql` as `role` with the maintenance hook (or without); returns the
/// rows (or the error), the notice and the hook calls.
fn maintain(
    role: &str,
    sql: &str,
    hook: bool,
) -> (Result<Vec<RecordBatch>>, Option<String>, Vec<String>) {
    maintain_in(role, sql, hook, &[], None)
}

/// As [`maintain`], with more tables beside `t` and a server limit.
fn maintain_in(
    role: &str,
    sql: &str,
    hook: bool,
    more_tables: &[&str],
    show_limit: Option<usize>,
) -> (Result<Vec<RecordBatch>>, Option<String>, Vec<String>) {
    let (role, sql) = (role.to_owned(), sql.to_owned());
    let more: Vec<String> = more_tables.iter().map(|t| t.to_string()).collect();
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let upkeep = Arc::new(Upkeep::default());
            let mut s = session(&role, Arc::new(Recorder::default()), &["t"]);
            for t in &more {
                let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
                s.context()
                    .register_table(
                        t.as_str(),
                        Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
                    )
                    .unwrap();
            }
            if let Some(limit) = show_limit {
                s.set_show_limit(limit);
            }
            if hook {
                s.set_table_maintenance(upkeep.clone());
            }
            let out = rt.block_on(async {
                match s.execute_stream(&sql).await? {
                    Output::Done => Ok(vec![]),
                    Output::Rows { stream, .. } => {
                        futures::TryStreamExt::try_collect::<Vec<_>>(stream).await
                    }
                }
            });
            let calls = upkeep.calls.lock().unwrap().clone();
            (out, s.notice(), calls)
        })
        .unwrap()
        .join()
        .unwrap()
}

fn text(b: &RecordBatch, col: &str, row: usize) -> Option<String> {
    let a = b.column_by_name(col).unwrap();
    let a = a
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .unwrap();
    (!arrow::array::Array::is_null(a, row)).then(|| a.value(row).to_owned())
}

/// Destructive maintenance needs `OPERATE`; other actions and dry runs
/// need `ALTER`; `OWNERSHIP` covers both (grammar/maintenance.md §1).
#[test]
fn maintenance_privileges_follow_the_spec() {
    let alter = [
        "alter table t optimize",
        "alter table t rewrite manifests",
        "alter table t refresh statistics",
        "alter table t expire snapshots retain last 3 dry run",
        "alter table t remove orphan files dry run",
    ];
    let operate = [
        "alter table t expire snapshots retain last 3",
        "alter table t remove orphan files older than 7 days",
    ];
    for (sqls, needed) in [(&alter[..], "ALTER"), (&operate[..], "OPERATE")] {
        for sql in sqls {
            let (out, _, calls) = maintain("reader", sql, true);
            let e = out.unwrap_err();
            assert_eq!(e.code, ErrorCode::PermissionDenied, "{sql}");
            assert!(e.message.contains(needed), "{sql}: {e}");
            assert!(calls.is_empty(), "{sql}: {calls:?}");
            for role in ["operator", "builder"] {
                let (out, _, calls) = maintain(role, sql, true);
                out.unwrap_or_else(|e| panic!("{role} {sql}: {e}"));
                assert_eq!(calls.len(), 1, "{role} {sql}");
            }
            let (out, _, calls) = maintain("tuner", sql, true);
            if needed == "ALTER" {
                out.unwrap_or_else(|e| panic!("tuner {sql}: {e}"));
                assert_eq!(calls.len(), 1, "{sql}");
            } else {
                let e = out.unwrap_err();
                assert_eq!(e.code, ErrorCode::PermissionDenied, "{sql}");
                assert!(e.message.contains("OPERATE"), "{sql}: {e}");
                assert!(calls.is_empty(), "{sql}: {calls:?}");
            }
        }
    }
    // A refused role learns nothing from the option checks either.
    let (out, _, _) = maintain(
        "reader",
        "alter table t optimize target_file_size = 0",
        true,
    );
    assert_eq!(out.unwrap_err().code, ErrorCode::PermissionDenied);

    let sql = "alter table t optimize";
    for role in ["operator", "builder"] {
        let (out, _, calls) = maintain(role, sql, true);
        let rows = out.unwrap_or_else(|e| panic!("{role}: {e}"));
        assert_eq!(text(&rows[0], "status", 0).as_deref(), Some("QUEUED"));
        assert_eq!(text(&rows[0], "job_id", 0).as_deref(), Some("job-1"));
        assert_eq!(calls.len(), 1);
    }
    // Without the hook: unsupported, after the privilege check.
    let (out, _, _) = maintain("operator", sql, false);
    assert_eq!(out.unwrap_err().code, ErrorCode::FeatureUnsupported);
    let (out, _, _) = maintain("reader", sql, false);
    assert_eq!(out.unwrap_err().code, ErrorCode::PermissionDenied);
}

#[test]
fn maintenance_actions_reach_the_hook_checked() {
    let day = std::time::Duration::from_secs(86_400);
    for (sql, want) in [
        (
            "alter table t optimize strategy = sort target_file_size = 1048576",
            format!(
                "lakespace.public.t {:?} dry_run=false",
                MaintenanceAction::Optimize {
                    strategy: Some(OptimizeStrategy::Sort),
                    target_file_size: Some(1 << 20),
                }
            ),
        ),
        (
            "alter table t expire snapshots older than 7 days dry run",
            format!(
                "lakespace.public.t {:?} dry_run=true",
                MaintenanceAction::ExpireSnapshots {
                    older_than: Some(day * 7),
                    retain_last: None,
                }
            ),
        ),
        (
            "alter table t expire snapshots retain last 3",
            format!(
                "lakespace.public.t {:?} dry_run=false",
                MaintenanceAction::ExpireSnapshots {
                    older_than: None,
                    retain_last: Some(3),
                }
            ),
        ),
        (
            "alter table t remove orphan files older than 3 days dry run",
            format!(
                "lakespace.public.t {:?} dry_run=true",
                MaintenanceAction::RemoveOrphanFiles {
                    older_than: Some(day * 3),
                }
            ),
        ),
        (
            "alter table t rewrite manifests",
            format!(
                "lakespace.public.t {:?} dry_run=false",
                MaintenanceAction::RewriteManifests
            ),
        ),
        (
            "alter table t refresh statistics",
            format!(
                "lakespace.public.t {:?} dry_run=false",
                MaintenanceAction::RefreshStatistics
            ),
        ),
    ] {
        let (out, _, calls) = maintain("operator", sql, true);
        out.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(calls, vec![want], "{sql}");
    }
    let (out, _, _) = maintain(
        "operator",
        "alter table t expire snapshots older than 1 day dry run",
        true,
    );
    let rows = out.unwrap();
    assert_eq!(text(&rows[0], "status", 0).as_deref(), Some("DRY_RUN"));
    assert_eq!(text(&rows[0], "job_id", 0), None);

    // Refused before the hook, nothing dropped.
    for (sql, code) in [
        (
            "alter table t optimize strategy = zorder",
            ErrorCode::InvalidProperty,
        ),
        (
            "alter table t optimize target_file_size = 0",
            ErrorCode::InvalidProperty,
        ),
        (
            "alter table t expire snapshots retain last 0",
            ErrorCode::InvalidProperty,
        ),
    ] {
        let (out, _, calls) = maintain("operator", sql, true);
        assert_eq!(out.unwrap_err().code, code, "{sql}");
        assert!(calls.is_empty(), "{sql}: {calls:?}");
    }

    // NSQL-MNT-003: OPTIMIZE WHERE on a column that is not a partition
    // column (or on none) is refused with the partition columns as a hint;
    // on partition columns only it is not served yet. Nothing is queued.
    for (sql, code) in [
        (
            "alter table t optimize where n > 1",
            ErrorCode::InvalidProperty,
        ),
        (
            "alter table t optimize where d > 1 and n > 1",
            ErrorCode::InvalidProperty,
        ),
        (
            "alter table t optimize where true",
            ErrorCode::InvalidProperty,
        ),
        (
            "alter table t optimize where d > date '2026-01-01'",
            ErrorCode::FeatureUnsupported,
        ),
        (
            "alter table t optimize where t.D > 1",
            ErrorCode::FeatureUnsupported,
        ),
    ] {
        let (out, _, calls) = maintain("operator", sql, true);
        let e = out.unwrap_err();
        assert_eq!(e.code, code, "{sql}");
        if code == ErrorCode::InvalidProperty {
            assert!(
                e.hint
                    .as_deref()
                    .is_some_and(|h| h.contains("partition columns are d")),
                "{sql}: {e:?}"
            );
        }
        assert_eq!(calls, ["partitions lakespace.public.t"], "{sql}");
    }
    let (out, notice, _) = maintain(
        "operator",
        "alter table if exists gone optimize where n > 1",
        true,
    );
    assert!(out.unwrap().is_empty());
    assert!(notice.unwrap().contains("nothing was maintained"));

    // A missing table: not found; with IF EXISTS, a notice and no rows.
    let (out, _, _) = maintain("operator", "alter table gone optimize", true);
    assert_eq!(out.unwrap_err().code, ErrorCode::ObjectNotFound);
    let (out, notice, _) = maintain("operator", "alter table if exists gone optimize", true);
    assert!(out.unwrap().is_empty());
    assert!(notice.unwrap().contains("nothing was maintained"));
    // `builder` owns only `t`; elsewhere the privilege check refuses first.
    let (out, _, calls) = maintain("builder", "alter table if exists gone optimize", true);
    assert_eq!(out.unwrap_err().code, ErrorCode::PermissionDenied);
    assert!(calls.is_empty());
}

/// NSQL-MNT-009: `SHOW TABLE HEALTH` returns the documented columns, for the
/// readable tables in scope the hook maintains.
#[test]
fn nsql_mnt_009_show_table_health() {
    let (out, _, calls) = maintain("reader", "show table health", true);
    let rows = out.unwrap();
    let schema = rows[0].schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, HEALTH_COLUMNS);
    assert_eq!(rows[0].num_rows(), 1, "only what was asked for");
    assert_eq!(text(&rows[0], "name", 0).as_deref(), Some("t"));
    assert_eq!(
        text(&rows[0], "database_name", 0).as_deref(),
        Some("lakespace")
    );
    assert_eq!(text(&rows[0], "schema_name", 0).as_deref(), Some("public"));
    assert_eq!(
        text(&rows[0], "recommended_action", 0).as_deref(),
        Some("OPTIMIZE")
    );
    assert_eq!(text(&rows[0], "cluster_by", 0).as_deref(), Some("d, n"));
    let depth = rows[0]
        .column_by_name("clustering_depth")
        .unwrap()
        .as_any()
        .downcast_ref::<datafusion::arrow::array::Float64Array>()
        .unwrap()
        .value(0);
    assert_eq!(depth, 2.5);
    assert_eq!(calls.len(), 1);

    for sql in [
        "show table health like 'x%' in schema lakespace.public",
        "show table health in database other",
    ] {
        let (out, _, calls) = maintain("reader", sql, true);
        let rows = out.unwrap();
        assert_eq!(rows.iter().map(|b| b.num_rows()).sum::<usize>(), 0, "{sql}");
        assert!(calls.is_empty(), "{sql}: nothing in scope, no hook call");
    }
    let (out, _, _) = maintain("reader", "show table health", false);
    assert_eq!(out.unwrap_err().code, ErrorCode::FeatureUnsupported);
}

/// NSQL-SHOW-003 for `SHOW TABLE HEALTH`: a result the server limit cuts
/// says so in `lakespace.warning`; a `LIMIT` the user wrote cuts silently.
#[test]
fn show_table_health_warns_when_the_server_limit_cuts() {
    let more = ["u", "v"];
    let (out, _, _) = maintain_in("reader", "show table health", true, &more, Some(2));
    let rows = out.unwrap();
    assert_eq!(rows[0].num_rows(), 2);
    let warning = rows[0]
        .schema()
        .metadata()
        .get("lakespace.warning")
        .cloned();
    assert!(
        warning
            .as_deref()
            .is_some_and(|w| w.contains("server limit of 2")),
        "{warning:?}"
    );
    let (out, _, _) = maintain_in("reader", "show table health limit 1", true, &more, Some(2));
    let rows = out.unwrap();
    assert_eq!(rows[0].num_rows(), 1);
    assert!(
        rows[0]
            .schema()
            .metadata()
            .get("lakespace.warning")
            .is_none()
    );
    let (out, _, _) = maintain_in("reader", "show table health", true, &more, None);
    let rows = out.unwrap();
    assert_eq!(rows[0].num_rows(), 3);
    assert!(
        rows[0]
            .schema()
            .metadata()
            .get("lakespace.warning")
            .is_none()
    );
}

#[test]
fn nsql_ddl_005_comment_and_retention_are_set_and_unset() {
    // CREATE records them with the creating role as owner.
    let (out, _, calls) = run(
        "builder",
        "create table x (n INT) comment = 'daily load' retention = 48 hours",
    );
    out.unwrap();
    assert!(
        calls[0].contains(
            r#"owner_role: Some("builder"), comment: Some("daily load"), retention_days: Some(2)"#
        ),
        "{calls:?}"
    );
    // SET changes only what it names; UNSET returns it to the default.
    let (out, _, calls) = run(
        "builder",
        "alter table t set comment = 'c' retention = 7 days",
    );
    out.unwrap();
    let set = PropertyChanges {
        comment: Some(Some("c".into())),
        retention_days: Some(Some(7)),
        ..Default::default()
    };
    assert_eq!(
        calls,
        [format!(
            "alter lakespace.public.t {:?}",
            TableChange::SetProperties(set)
        )]
    );
    let (out, _, calls) = run("builder", "alter table t unset comment, retention");
    out.unwrap();
    let unset = PropertyChanges {
        comment: Some(None),
        retention_days: Some(None),
        ..Default::default()
    };
    assert_eq!(
        calls,
        [format!(
            "alter lakespace.public.t {:?}",
            TableChange::SetProperties(unset)
        )]
    );
    // FRESHNESS is set and unset with ALTER TABLE, as the active role; the
    // role is what a late table's message is sent as.
    let (out, _, calls) = run("builder", "alter table t set freshness = 2 hours");
    out.unwrap();
    let fresh = PropertyChanges {
        freshness: Some(Some(7200)),
        freshness_role: Some("builder".into()),
        ..Default::default()
    };
    assert_eq!(
        calls,
        [format!(
            "alter lakespace.public.t {:?}",
            TableChange::SetProperties(fresh)
        )]
    );
    let (out, _, calls) = run("builder", "alter table t unset freshness");
    out.unwrap();
    let stale = PropertyChanges {
        freshness: Some(None),
        freshness_integration: Some(None),
        freshness_role: Some("builder".into()),
        ..Default::default()
    };
    assert_eq!(
        calls,
        [format!(
            "alter lakespace.public.t {:?}",
            TableChange::SetProperties(stale)
        )]
    );
    // A target out of range, one on CREATE TABLE, or an integration the
    // session cannot find is refused before the hook.
    for (sql, want) in [
        (
            "alter table t set freshness = 0 seconds",
            ErrorCode::InvalidProperty,
        ),
        (
            "alter table t set freshness = 400 days",
            ErrorCode::InvalidProperty,
        ),
        (
            "create table x (n INT) freshness = 1 hour",
            ErrorCode::InvalidProperty,
        ),
    ] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(want), "{sql}: {out:?}");
        assert!(calls.is_empty(), "{sql}");
    }
    let (out, _, calls) = run("builder", "alter table t set freshness_integration = ops");
    assert!(out.is_err());
    assert!(calls.is_empty());
    let (out, _, calls) = run("reader", "alter table t set freshness = 1 hour");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    // A retention that is not whole days is refused before the hook.
    for sql in [
        "create table x (n INT) retention = 90 minutes",
        "alter table t set retention = 25 hours",
    ] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(ErrorCode::InvalidProperty), "{sql}");
        assert!(calls.is_empty(), "{sql}");
    }
    // Setting a property is an ALTER: a role without it learns nothing.
    let (out, _, calls) = run("reader", "alter table t set comment = 'c'");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
}

#[test]
fn show_tables_reads_what_the_object_catalog_recorded() {
    let batch = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = session("builder", Arc::new(Recorder::default()), &["t"]);
            rt.block_on(s.execute("show tables")).unwrap().remove(0)
        })
        .unwrap()
        .join()
        .unwrap();
    let text = |n: &str| {
        let c = batch.column_by_name(n).unwrap();
        c.as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_owned()
    };
    assert_eq!(
        (text("name"), text("owner_role"), text("comment")),
        ("t".into(), "builder".into(), "one row".into())
    );
    let at = batch.column_by_name("created_at").unwrap();
    let at = at
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(at.value(0), 1_700_000_000_000_000);
}

/// The session half of NSQL-DDL-009 and NSQL-DDL-010: `UNDROP TABLE [RENAME
/// TO]` reaches the hook after a `CREATE` check on its own schema.
#[test]
fn undrop_needs_create_on_its_schema_and_stays_in_it() {
    let (out, _, calls) = run("builder", "undrop table gone");
    out.unwrap();
    assert_eq!(
        calls,
        ["undrop lakespace.public.gone as lakespace.public.gone"]
    );
    let (out, _, calls) = run("builder", "undrop table gone rename to back");
    out.unwrap();
    assert_eq!(
        calls,
        ["undrop lakespace.public.gone as lakespace.public.back"]
    );
    // A one-part new name stays in the table's own schema, not the
    // session's: `other.gone` is restored as `other.back`, so the check is
    // CREATE on `other` (which builder lacks), not a cross-schema refusal.
    let (out, _, calls) = run("builder", "undrop table other.gone rename to back");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    // A role without CREATE learns nothing.
    let (out, _, calls) = run("reader", "undrop table gone");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    for sql in ["undrop table gone rename to other.back", "undrop view gone"] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported), "{sql}");
        assert!(calls.is_empty(), "{sql}");
    }
}

/// An ML model is created in the current schema only with `CREATE MODEL`
/// on it (governance.md, `CREATE <kind>`): `CREATE` (tables) or read access
/// is not enough, and the check names the schema it allowed.
#[test]
fn creating_a_model_needs_create_model_on_the_current_schema() {
    let decide = |role: &'static str| {
        std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let s = session(role, Arc::new(Recorder::default()), &["t"]);
                rt.block_on(s.authorize_create_model())
            })
            .unwrap()
            .join()
            .unwrap()
    };
    assert_eq!(
        decide("modeler").unwrap(),
        ("lakespace".to_owned(), "public".to_owned())
    );
    for role in ["builder", "reader", "janitor"] {
        let refused = decide(role).unwrap_err();
        assert_eq!(refused.code, ErrorCode::PermissionDenied, "{role}");
        assert!(refused.message.contains("CREATE MODEL"), "{role}");
    }
}

/// NSQL-DDL-002, table half (ddl.md §3): `CREATE OR REPLACE TABLE` on an
/// existing table needs `CREATE` on the schema and `OWNERSHIP` of the
/// table, and the new table is owned by the role that replaced it; on a
/// missing table it is a plain `CREATE`. A table a row access or masking
/// policy reads is not replaced, so no policy is left on a dropped column.
#[test]
fn nsql_ddl_002_create_or_replace_table() {
    let (out, notice, calls) = run("builder", "create or replace table t (m VARCHAR)");
    out.unwrap();
    assert_eq!(notice, None);
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        calls[0].starts_with("replace lakespace.public.t NewTable"),
        "{calls:?}"
    );
    assert!(calls[0].contains(r#"name: "m""#), "{calls:?}");
    assert!(
        calls[0].contains(r#"owner_role: Some("builder")"#),
        "{calls:?}"
    );

    // CREATE alone is not enough to replace a table someone owns.
    let (out, _, calls) = run("maker", "create or replace table t (m VARCHAR)");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty(), "{calls:?}");
    // Nor OWNERSHIP without CREATE on the schema.
    let (out, _, calls) = run("reader", "create or replace table t (m VARCHAR)");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty(), "{calls:?}");

    // A missing table is created.
    let (out, _, calls) = run("maker", "create or replace table fresh (m VARCHAR)");
    out.unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        calls[0].starts_with("create lakespace.public.fresh"),
        "{calls:?}"
    );

    // A table a policy reads stays.
    let (out, _, calls) = run_with(
        "builder",
        "create or replace table g (m VARCHAR)",
        &["t", "g"],
    );
    let e = out.unwrap_err();
    assert_eq!(e.code, ErrorCode::DependentObjects, "{e}");
    assert!(calls.is_empty(), "{calls:?}");
}

/// A `CREATE` whose hook returns a warning (its ownership grant is pending)
/// succeeds and leaves the warning as the statement's notice; without one
/// there is no notice.
#[test]
fn a_create_leaves_the_warning_its_hook_returns() {
    let (out, notice, _) = run("builder", "create table late (n INT)");
    out.unwrap();
    assert_eq!(notice.as_deref(), Some(OWNERSHIP_PENDING));
    let (out, notice, _) = run("builder", "create or replace table late (n INT)");
    out.unwrap();
    assert_eq!(notice.as_deref(), Some(OWNERSHIP_PENDING));
    let (out, notice, _) = run("builder", "create table early (n INT)");
    out.unwrap();
    assert_eq!(notice, None);
}

/// Grants no DDL privilege, except `USAGE` on database `lakespace` to `owner`
/// when the flag is set; ownership comes from [`Owners`].
#[derive(Debug)]
struct OwnedElsewhere(Arc<Owners>, bool);

impl PolicyProvider for OwnedElsewhere {
    fn table_policy(&self, _: &TableReference, _: &str) -> Result<TablePolicy> {
        Ok(TablePolicy::default())
    }

    fn may(&self, role: &str, privilege: Privilege, object: &Securable) -> Result<bool> {
        Ok(self.1
            && role == "owner"
            && privilege == Privilege::Usage
            && *object == Securable::Database("lakespace".into()))
    }

    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }

    fn owners(&self) -> Option<Arc<dyn OwnerLookup>> {
        Some(self.0.clone())
    }
}

/// `owner` owns `lakespace.public.t` and schema `lakespace.public`; `lakespace.public.x`
/// has no owner. With `broken`, every lookup fails.
#[derive(Debug, Default)]
struct Owners {
    broken: bool,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl OwnerLookup for Owners {
    async fn owner(&self, object: &Securable) -> Result<Option<String>> {
        self.asked.lock().unwrap().push(object.to_string());
        if self.broken {
            return Err(LakeSpaceError::new(
                ErrorCode::StorageUnavailable,
                "the policy store cannot be reached",
            ));
        }
        let owned = [
            Securable::Table(TableReference::full("lakespace", "public", "t")),
            Securable::Schema {
                database: "lakespace".into(),
                schema: "public".into(),
            },
        ];
        Ok(owned.contains(object).then(|| "owner".to_owned()))
    }
}

#[test]
fn the_owner_in_the_policy_store_holds_ownership() {
    let owners = Arc::new(Owners::default());
    let policy: Arc<dyn PolicyProvider> = Arc::new(OwnedElsewhere(owners.clone(), true));
    // OWNERSHIP allows ALTER and DROP on the owned table, which reach the
    // hook, and OPERATE (no maintenance hook here, so it stops after the
    // privilege check).
    for (sql, call) in [
        ("alter table t add column m INT", "alter lakespace.public.t"),
        ("drop table t", "drop lakespace.public.t"),
    ] {
        let (out, _, calls) = run_as(policy.clone(), "owner", sql);
        out.unwrap();
        assert!(
            calls.len() == 1 && calls[0].starts_with(call),
            "{sql}: {calls:?}"
        );
    }
    let (out, _, _) = run_as(
        policy.clone(),
        "owner",
        "alter table t expire snapshots retain last 3",
    );
    assert_ne!(code(&out), Some(ErrorCode::PermissionDenied), "{out:?}");
    // Another role is refused before the hook is asked.
    for (role, sql) in [
        ("reader", "alter table t add column m INT"),
        ("reader", "drop table t"),
    ] {
        let (out, _, calls) = run_as(policy.clone(), role, sql);
        assert_eq!(
            code(&out),
            Some(ErrorCode::PermissionDenied),
            "{role}: {sql}"
        );
        assert!(calls.is_empty(), "{role}: {sql}: {calls:?}");
    }
    // IF EXISTS on a table that does not exist drops nothing for a role
    // that uses its schema: no refusal, and the hook is not asked.
    let (out, notice, calls) = run_as(policy.clone(), "owner", "drop table if exists x");
    out.unwrap();
    assert!(notice.unwrap().contains("does not exist"));
    assert!(calls.is_empty(), "{calls:?}");
    // The schema's owner creates in it (grammar/governance.md section 2),
    // with USAGE on its database; another role does not.
    let (out, _, calls) = run_as(policy.clone(), "owner", "create table y (n INT)");
    out.unwrap();
    assert!(
        calls.len() == 1 && calls[0].contains("lakespace.public.y"),
        "{calls:?}"
    );
    let (out, _, calls) = run_as(policy.clone(), "reader", "create table y (n INT)");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty(), "{calls:?}");
    // Owning the schema is not USAGE on its database.
    let without_usage: Arc<dyn PolicyProvider> = Arc::new(OwnedElsewhere(owners.clone(), false));
    let (out, _, calls) = run_as(without_usage, "owner", "create table y (n INT)");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty(), "{calls:?}");
}

#[test]
fn an_unreachable_policy_store_grants_nothing() {
    let policy: Arc<dyn PolicyProvider> = Arc::new(OwnedElsewhere(
        Arc::new(Owners {
            broken: true,
            ..Owners::default()
        }),
        true,
    ));
    let (out, _, calls) = run_as(policy.clone(), "owner", "drop table t");
    assert_eq!(code(&out), Some(ErrorCode::StorageUnavailable));
    assert!(calls.is_empty(), "{calls:?}");
    // A role the policy grants is not held up by the store.
    let granted: Arc<dyn PolicyProvider> = Arc::new(Grants);
    run_as(granted, "janitor", "drop table t").0.unwrap();
}

/// Grants no DDL privilege itself; privileges come from [`StoreGrants`].
#[derive(Debug)]
struct GrantedElsewhere(Arc<StoreGrants>);

impl PolicyProvider for GrantedElsewhere {
    fn table_policy(&self, _: &TableReference, _: &str) -> Result<TablePolicy> {
        Ok(TablePolicy::default())
    }

    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }

    fn grants(&self) -> Option<Arc<dyn GrantLookup>> {
        Some(self.0.clone())
    }
}

/// `builder` holds `CREATE` on schema `lakespace.public` and `DROP` on
/// `lakespace.public.t`. With `broken`, every lookup fails.
#[derive(Debug, Default)]
struct StoreGrants {
    broken: bool,
    asked: Mutex<Vec<String>>,
}

#[async_trait]
impl GrantLookup for StoreGrants {
    async fn may(&self, role: &str, privilege: Privilege, object: &Securable) -> Result<bool> {
        self.asked
            .lock()
            .unwrap()
            .push(format!("{role} {} {object}", privilege.as_str()));
        if self.broken {
            return Err(LakeSpaceError::new(
                ErrorCode::StorageUnavailable,
                "the policy store cannot be reached",
            ));
        }
        let schema = Securable::Schema {
            database: "lakespace".into(),
            schema: "public".into(),
        };
        let table = Securable::Table(TableReference::full("lakespace", "public", "t"));
        Ok(role == "builder"
            && ((privilege == Privilege::Create && *object == schema)
                || (privilege == Privilege::Drop && *object == table)))
    }
}

/// A privilege the policy store grants is honoured as a granted one: the
/// store is asked only once the provider refuses, and a role it does not
/// grant is refused before the hook is asked.
#[test]
fn a_privilege_granted_in_the_policy_store_is_held() {
    let grants = Arc::new(StoreGrants::default());
    let policy: Arc<dyn PolicyProvider> = Arc::new(GrantedElsewhere(grants.clone()));
    let (out, _, calls) = run_as(policy.clone(), "builder", "create table y (n INT)");
    out.unwrap();
    assert!(
        calls.len() == 1 && calls[0].starts_with("create lakespace.public.y"),
        "{calls:?}"
    );
    let (out, _, calls) = run_as(policy.clone(), "builder", "drop table t");
    out.unwrap();
    assert!(
        calls.len() == 1 && calls[0].starts_with("drop lakespace.public.t"),
        "{calls:?}"
    );
    assert!(
        grants
            .asked
            .lock()
            .unwrap()
            .contains(&"builder CREATE schema lakespace.public".to_owned()),
        "{:?}",
        grants.asked.lock().unwrap()
    );
    for (role, sql) in [
        ("reader", "create table z (n INT)"),
        ("reader", "drop table t"),
        ("builder", "alter table t add column m INT"),
    ] {
        let (out, _, calls) = run_as(policy.clone(), role, sql);
        assert_eq!(
            code(&out),
            Some(ErrorCode::PermissionDenied),
            "{role}: {sql}"
        );
        assert!(calls.is_empty(), "{role}: {sql}: {calls:?}");
    }
}

#[test]
fn a_policy_store_that_cannot_answer_grants_nothing() {
    let policy: Arc<dyn PolicyProvider> = Arc::new(GrantedElsewhere(Arc::new(StoreGrants {
        broken: true,
        ..StoreGrants::default()
    })));
    let (out, _, calls) = run_as(policy, "builder", "create table y (n INT)");
    assert_eq!(code(&out), Some(ErrorCode::StorageUnavailable));
    assert!(calls.is_empty(), "{calls:?}");
}

/// NSQL-DDL-013 (session half): `ADD COLUMN ... DEFAULT` reaches the hook
/// with the default evaluated to one constant of the column's type, which
/// the table records as the column's `initial-default` (what rows written
/// before the column read) and `write-default`. A default that is not a
/// constant is refused before the hook is asked; `DEFAULT NULL` is no
/// default.
#[test]
fn nsql_ddl_013_add_column_default_is_one_constant() {
    use datafusion::common::ScalarValue;
    let added = |sql: &str| {
        let (out, _, calls) = run("operator", sql);
        out.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(calls.len(), 1, "{sql}: {calls:?}");
        calls[0].clone()
    };
    for (sql, value) in [
        (
            "alter table t add column qty INT DEFAULT 1 + 2",
            ScalarValue::Int32(Some(3)),
        ),
        (
            "alter table t add column delta BIGINT DEFAULT -5",
            ScalarValue::Int64(Some(-5)),
        ),
        (
            "alter table t add column on_day DATE DEFAULT DATE '2026-01-02'",
            ScalarValue::Date32(Some(20455)),
        ),
        (
            "alter table t add column ok BOOLEAN DEFAULT true",
            ScalarValue::Boolean(Some(true)),
        ),
        (
            "alter table t add column price DECIMAL(10, 2) DEFAULT 1.5",
            ScalarValue::Decimal128(Some(150), 10, 2),
        ),
    ] {
        let call = added(sql);
        assert!(
            call.contains(&format!("default: Some({value:?})")),
            "{sql}: {call}"
        );
    }
    // NSQL-DDL-026: a DEFAULT in CREATE TABLE reaches the hook the same
    // way, on NOT NULL columns too.
    let (out, _, calls) = run(
        "builder",
        "create table x (id BIGINT NOT NULL DEFAULT 7, n INT DEFAULT 1 + 2, note VARCHAR)",
    );
    out.unwrap();
    assert_eq!(calls.len(), 1, "{calls:?}");
    for value in [ScalarValue::Int64(Some(7)), ScalarValue::Int32(Some(3))] {
        assert!(
            calls[0].contains(&format!("default: Some({value:?})")),
            "{}",
            calls[0]
        );
    }
    let call = added("alter table t add column region VARCHAR DEFAULT 'nor' || 'th'");
    assert!(call.contains(r#""north""#), "{call}");
    let call = added("alter table t add column gone INT DEFAULT NULL");
    assert!(call.contains("default: None"), "{call}");

    for sql in [
        "alter table t add column r DOUBLE DEFAULT random()",
        "alter table t add column at TIMESTAMPTZ DEFAULT current_timestamp",
        "alter table t add column m INT DEFAULT (select max(n) from t)",
        "alter table t add column m INT DEFAULT n",
    ] {
        let (out, _, calls) = run("operator", sql);
        let e = out.unwrap_err();
        assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{sql}: {e}");
        assert!(e.message.contains("not a constant"), "{sql}: {e}");
        assert!(calls.is_empty(), "{sql}: {calls:?}");
    }
    // NSQL-DDL-028: a NOT NULL column is added with its default, which the
    // rows already written read.
    let call = added("alter table t add column m INT NOT NULL DEFAULT 1");
    assert!(
        call.contains("nullable: false") && call.contains("default: Some(Int32(1))"),
        "{call}"
    );
    // A value the column's type cannot hold, and NOT NULL without a value
    // for the rows already written, are refused before the hook is asked.
    for (sql, code) in [
        (
            "alter table t add column m INT DEFAULT 'many'",
            "LAKESPACE_INVALID_CAST",
        ),
        (
            "alter table t add column m INT NOT NULL",
            "LAKESPACE_FEATURE_UNSUPPORTED",
        ),
        (
            "alter table t add column m INT NOT NULL DEFAULT NULL",
            "LAKESPACE_FEATURE_UNSUPPORTED",
        ),
    ] {
        let (out, _, calls) = run("operator", sql);
        let err = out.expect_err(sql).to_string();
        assert!(err.starts_with(code), "{sql}: {err}");
        assert!(calls.is_empty(), "{sql}: {calls:?}");
    }
}

/// The table and rows a CTAS hands the hook, in one call.
fn ctas(sql: &str) -> (Result<()>, Option<String>, Vec<String>) {
    run("builder", sql)
}

/// A `VARIANT` column of a CTAS, from the query or declared, takes its
/// values as variants, as an `INSERT` into it would.
#[test]
fn ctas_writes_variant_columns() {
    for sql in [
        "create table v as select n, parse_json('{\"a\":1}') as doc from t",
        "create table v (n INT, doc VARIANT) as select n, 'text' from t",
    ] {
        let (out, _, calls) = ctas(sql);
        out.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let [call] = calls.as_slice() else {
            panic!("{sql}: {calls:?}")
        };
        assert!(call.contains("data_type: Variant"), "{sql}: {call}");
    }
}

/// NSQL-DDL-015 (session half): `CREATE TABLE ... AS query` takes its
/// columns from the query and hands the hook the table and its rows in
/// one call, so the store can commit them together.
#[test]
fn nsql_ddl_015_ctas_takes_its_columns_from_the_query() {
    let (out, notice, calls) = ctas(
        "create table c partition by (n) comment = 'copy' retention = 3 days \
         as select n, n * 2 as twice, 'x' as label from t",
    );
    out.unwrap();
    assert_eq!(notice, None);
    let definition = NewTable {
        columns: vec![
            NewColumn {
                name: "n".into(),
                data_type: LakeSpaceType::Int,
                nullable: true,
                comment: None,
                default: None,
            },
            NewColumn {
                name: "twice".into(),
                // The literal is a BIGINT: so is the product.
                data_type: LakeSpaceType::BigInt,
                nullable: true,
                comment: None,
                default: None,
            },
            NewColumn {
                name: "label".into(),
                data_type: LakeSpaceType::Varchar(None),
                nullable: false,
                comment: None,
                default: None,
            },
        ],
        partition_by: vec![Partition::Identity("n".into())],
        owner_role: Some("builder".into()),
        comment: Some("copy".into()),
        retention_days: Some(3),
        parquet_compression: None,
        primary_key: vec![],
        cluster_by: vec![],
        checks: vec![],
    };
    let [call] = calls.as_slice() else {
        panic!("{calls:?}")
    };
    let (head, rows) = call.split_once(" as\n").unwrap();
    assert_eq!(head, format!("create lakespace.public.c {definition:?}"));
    assert!(rows.contains("| n | twice | label |"), "{rows}");
    assert!(rows.contains("| 1 | 2     | x     |"), "{rows}");
}

/// Declared columns name and type the table; the query's columns are cast
/// to them by position.
#[test]
fn ctas_casts_the_query_to_its_declared_columns() {
    let (out, _, calls) = ctas(
        "create table c (id BIGINT NOT NULL COMMENT = 'key', label VARCHAR) \
         as select n, 'x' from t",
    );
    out.unwrap();
    let [call] = calls.as_slice() else {
        panic!("{calls:?}")
    };
    assert!(
        call.starts_with(
            "create lakespace.public.c NewTable { columns: [NewColumn { name: \"id\", \
             data_type: BigInt, nullable: false, comment: Some(\"key\")"
        ),
        "{call}"
    );
    assert!(call.contains("| id | label |"), "{call}");
    assert!(call.contains("| 1  | x     |"), "{call}");
}

/// A CTAS that cannot be kept is refused before the hook sees it, and the
/// query does not run.
#[test]
fn ctas_refusals_reach_no_hook() {
    for (role, sql, expected) in [
        // No CREATE on the schema.
        (
            "reader",
            "create table c as select n from t",
            ErrorCode::PermissionDenied,
        ),
        // An existing name.
        (
            "builder",
            "create table t as select n from t",
            ErrorCode::ObjectExists,
        ),
        // Declared columns that do not match the query.
        (
            "builder",
            "create table c (a INT, b INT) as select n from t",
            ErrorCode::TypeMismatch,
        ),
        // A column without a type a table can hold.
        (
            "builder",
            "create table c as select null as x from t",
            ErrorCode::TypeMismatch,
        ),
        // A partition on a column the query does not return.
        (
            "builder",
            "create table c partition by (z) as select n from t",
            ErrorCode::ColumnNotFound,
        ),
        // Two columns of one name.
        (
            "builder",
            "create table c as select n as a, n + 1 as a from t",
            ErrorCode::AmbiguousName,
        ),
        // Not served yet.
        (
            "builder",
            "create or replace table c as select n from t",
            ErrorCode::FeatureUnsupported,
        ),
    ] {
        let (out, _, calls) = run(role, sql);
        assert_eq!(code(&out), Some(expected), "{sql}: {out:?}");
        assert!(calls.is_empty(), "{sql}: {calls:?}");
    }
    // IF NOT EXISTS on an existing table runs nothing and says so.
    let (out, notice, calls) = ctas("create table if not exists t as select n from t");
    out.unwrap();
    assert_eq!(
        notice.as_deref(),
        Some("table lakespace.public.t already exists; nothing was created")
    );
    assert!(calls.is_empty(), "{calls:?}");
}

/// A row the table cannot take fails the statement: the hook gets the
/// error from the rows and creates nothing.
#[test]
fn ctas_fails_on_a_row_its_table_cannot_take() {
    let (out, _, calls) =
        ctas("create table c (id INT NOT NULL) as select cast(null as int) from t");
    assert_eq!(code(&out), Some(ErrorCode::ConstraintViolation), "{out:?}");
    assert!(calls.is_empty(), "{calls:?}");
}

/// Records each `GRANT` and `REVOKE` of privileges with its actor; refuses
/// role `refused`, as the store refuses a role that may not grant.
#[derive(Debug, Default)]
struct ChangeRecorder {
    changes: Mutex<Vec<(PrivilegeChange, String, String)>>,
    policies: Mutex<Vec<(PolicyChange, String, String)>>,
    roles: Mutex<Vec<(RoleChange, String, String)>>,
    defined: Mutex<Vec<(RoleDefinition, String, String)>>,
}

#[async_trait]
impl GrantLookup for ChangeRecorder {
    async fn may(&self, _: &str, _: Privilege, _: &Securable) -> Result<bool> {
        Ok(false)
    }

    async fn change(&self, change: &PrivilegeChange, actor: &Actor) -> Result<()> {
        if actor.role == "refused" {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the active role cannot change these privileges",
            ));
        }
        self.changes
            .lock()
            .unwrap()
            .push((change.clone(), actor.user.clone(), actor.role.clone()));
        Ok(())
    }

    async fn change_role(&self, change: &RoleChange, actor: &Actor) -> Result<()> {
        if actor.role == "refused" {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the active role cannot grant or revoke roles",
            ));
        }
        self.roles
            .lock()
            .unwrap()
            .push((change.clone(), actor.user.clone(), actor.role.clone()));
        Ok(())
    }

    /// `taken` exists, `held` is granted to a user, `gone` does not exist.
    async fn define_role(&self, change: &RoleDefinition, actor: &Actor) -> Result<RoleDefined> {
        if actor.role == "refused" {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the active role cannot create or drop roles",
            ));
        }
        let outcome = match change {
            RoleDefinition::Create { role, .. } if role == "taken" => RoleDefined::Exists,
            RoleDefinition::Create { .. } => RoleDefined::Created,
            RoleDefinition::Drop { role } if role == "gone" => RoleDefined::Missing,
            RoleDefinition::Drop { role } if role == "held" => {
                return Err(LakeSpaceError::new(
                    ErrorCode::DependentObjects,
                    "the role is granted to a user",
                ));
            }
            RoleDefinition::Drop { .. } => RoleDefined::Dropped,
        };
        self.defined
            .lock()
            .unwrap()
            .push((change.clone(), actor.user.clone(), actor.role.clone()));
        Ok(outcome)
    }

    async fn change_policy(&self, change: &PolicyChange, actor: &Actor) -> Result<()> {
        if actor.role == "refused" {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the active role cannot change row access or masking policies",
            ));
        }
        self.policies.lock().unwrap().push((
            change.clone(),
            actor.user.clone(),
            actor.role.clone(),
        ));
        Ok(())
    }

    /// Unsorted, as a store might answer; `refused` may not list roles.
    async fn roles(&self, actor: &Actor) -> Result<Vec<RoleRow>> {
        if actor.role == "refused" {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the active role cannot list roles",
            ));
        }
        let row = |name: &str, comment: Option<&str>, built_in, inherits: &[&str]| RoleRow {
            name: name.into(),
            comment: comment.map(Into::into),
            built_in,
            inherits: inherits.iter().map(|r| (*r).to_owned()).collect(),
        };
        Ok(vec![
            row("reader", None, false, &[]),
            row(
                "analyst",
                Some("Reads sales"),
                false,
                &["auditor", "reader"],
            ),
            row("accountadmin", None, true, &[]),
        ])
    }

    async fn grants_to(&self, role: &str, actor: &Actor) -> Result<Vec<GrantRow>> {
        if actor.role == "refused" {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the active role cannot see these grants",
            ));
        }
        Ok(vec![
            GrantRow {
                privilege: "SELECT".into(),
                granted_on: "table".into(),
                database: Some("lakespace".into()),
                schema: Some("public".into()),
                name: Some("t".into()),
                grant_option: true,
                grantee: role.into(),
            },
            GrantRow {
                privilege: "USAGE".into(),
                granted_on: "database".into(),
                database: Some("lakespace".into()),
                schema: None,
                name: None,
                grant_option: false,
                grantee: role.into(),
            },
        ])
    }
}

/// `SHOW ROLES` lists the roles the store shows the signed-in user, sorted,
/// with `LIKE` and `LIMIT`; the store's refusal is the statement's, and a
/// session without the store refuses.
#[test]
fn show_roles_lists_the_policy_store_roles() {
    let shown = |role: &str, sql: &str| -> Result<String> {
        let policy: Arc<dyn PolicyProvider> = Arc::new(Recording(Arc::default()));
        let (role, sql) = (role.to_owned(), sql.to_owned());
        std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                let mut s = LakeSpaceSession::new();
                s.set_policy_provider(policy);
                s.set_user("ana");
                s.set_role(&role);
                rt.block_on(async {
                    let batches = s.execute(&sql).await?;
                    Ok(pretty_format_batches(&batches).unwrap().to_string())
                })
            })
            .unwrap()
            .join()
            .unwrap()
    };
    let expected = "\
+--------------+-------------+----------+-----------------+
| name         | comment     | built_in | inherits        |
+--------------+-------------+----------+-----------------+
| accountadmin |             | true     |                 |
| analyst      | Reads sales | false    | auditor, reader |
| reader       |             | false    |                 |
+--------------+-------------+----------+-----------------+";
    assert_eq!(shown("securityadmin", "show roles").unwrap(), expected);
    let liked = shown("securityadmin", "show roles like 'ANAL%'").unwrap();
    assert!(
        liked.contains("analyst") && !liked.contains("| reader "),
        "{liked}"
    );
    let limited = shown("securityadmin", "show roles limit 1").unwrap();
    assert!(
        limited.contains("accountadmin") && !limited.contains("analyst"),
        "{limited}"
    );
    let e = shown("refused", "show roles").unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut s = LakeSpaceSession::new();
    s.set_policy_provider(Arc::new(NoStore));
    s.set_user("ana");
    s.set_role("securityadmin");
    let e = rt.block_on(s.execute("show roles")).unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported);
    assert!(e.message.contains("policy store"), "{e}");
}

/// `SHOW GRANTS TO ROLE r` lists the store's rows for the folded role name,
/// as the signed-in user; the store's refusal is the statement's.
#[test]
fn show_grants_to_role_lists_the_policy_store_rows() {
    let policy: Arc<dyn PolicyProvider> = Arc::new(Recording(Arc::default()));
    let (role, sql) = (
        "securityadmin".to_owned(),
        "show grants to role Reader".to_owned(),
    );
    let shown = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
            s.set_policy_provider(policy);
            s.set_user("ana");
            s.set_role(&role);
            rt.block_on(async {
                let batches = s.execute(&sql).await.unwrap();
                pretty_format_batches(&batches).unwrap().to_string()
            })
        })
        .unwrap()
        .join()
        .unwrap();
    let expected = "\
+-----------+------------+-----------+--------+------+--------------+---------+
| privilege | granted_on | database  | schema | name | grant_option | grantee |
+-----------+------------+-----------+--------+------+--------------+---------+
| SELECT    | table      | lakespace | public | t    | true         | reader  |
| USAGE     | database   | lakespace |        |      | false        | reader  |
+-----------+------------+-----------+--------+------+--------------+---------+";
    assert_eq!(shown, expected);
    let e = grant_as(
        Arc::new(Recording(Arc::default())),
        "refused",
        "show grants to role reader",
    )
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
}

/// Runs `sql` as user `ana` with `role` under `policy`.
fn grant_as(policy: Arc<dyn PolicyProvider>, role: &str, sql: &str) -> Result<()> {
    let (role, sql) = (role.to_owned(), sql.to_owned());
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
            s.set_policy_provider(policy);
            s.set_user("ana");
            s.set_role(&role);
            rt.block_on(s.execute_stream(&sql)).map(|_| ())
        })
        .unwrap()
        .join()
        .unwrap()
}

/// statement, grant, grant option, privileges, target, role.
type Case = (
    &'static str,
    bool,
    bool,
    Vec<&'static str>,
    GrantOn,
    &'static str,
);

/// `GRANT` and `REVOKE` of privileges reach the policy store's grants as
/// the store records them, as the signed-in user and its active role:
/// names resolved against the current database and schema, roles folded,
/// `ALL` when no privilege is listed. The store decides who may.
#[test]
fn grant_and_revoke_of_privileges_reach_the_policy_store() {
    let recorder = Arc::new(ChangeRecorder::default());
    let policy: Arc<dyn PolicyProvider> = Arc::new(GrantedElsewhere(Arc::default()));
    let with =
        |grants: Arc<ChangeRecorder>| -> Arc<dyn PolicyProvider> { Arc::new(Recording(grants)) };
    let table = |t: &str| GrantOn::Object {
        kind: "table",
        object: Securable::Table(TableReference::full("lakespace", "public", t)),
    };
    let cases: Vec<Case> = vec![
        (
            "grant select, insert on table t to role Analyst with grant option",
            true,
            true,
            vec!["SELECT", "INSERT"],
            table("t"),
            "analyst",
        ),
        (
            "revoke grant option for select on table lakespace.public.t from role analyst",
            false,
            true,
            vec!["SELECT"],
            table("t"),
            "analyst",
        ),
        (
            "grant all on schema sales.s to role \"Ops\"",
            true,
            false,
            vec!["ALL"],
            GrantOn::Object {
                kind: "schema",
                object: Securable::Schema {
                    database: "sales".into(),
                    schema: "s".into(),
                },
            },
            "Ops",
        ),
        (
            "grant create table on schema s to role builder",
            true,
            false,
            vec!["CREATE TABLE"],
            GrantOn::Object {
                kind: "schema",
                object: Securable::Schema {
                    database: "lakespace".into(),
                    schema: "s".into(),
                },
            },
            "builder",
        ),
        (
            "grant usage on database sales to role analyst",
            true,
            false,
            vec!["USAGE"],
            GrantOn::Database("sales".into()),
            "analyst",
        ),
        (
            "grant select on future tables in schema sales.s to role analyst",
            true,
            false,
            vec!["SELECT"],
            GrantOn::Scope {
                future: true,
                kind: "table",
                database: "sales".into(),
                schema: Some("s".into()),
            },
            "analyst",
        ),
        (
            "revoke select on all views in database sales from role analyst",
            false,
            false,
            vec!["SELECT"],
            GrantOn::Scope {
                future: false,
                kind: "view",
                database: "sales".into(),
                schema: None,
            },
            "analyst",
        ),
        (
            "grant monitor on future alerts in schema sales.s to role ops",
            true,
            false,
            vec!["MONITOR"],
            GrantOn::Scope {
                future: true,
                kind: "alert",
                database: "sales".into(),
                schema: Some("s".into()),
            },
            "ops",
        ),
        (
            "grant operate on all alerts in database sales to role ops",
            true,
            false,
            vec!["OPERATE"],
            GrantOn::Scope {
                future: false,
                kind: "alert",
                database: "sales".into(),
                schema: None,
            },
            "ops",
        ),
        (
            "grant monitor on account to role ops",
            true,
            false,
            vec!["MONITOR"],
            GrantOn::Account,
            "ops",
        ),
    ];
    for (sql, grant, option, privileges, on, role) in &cases {
        grant_as(with(recorder.clone()), "securityadmin", sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let (change, user, active) = recorder.changes.lock().unwrap().pop().unwrap();
        assert_eq!(
            change,
            PrivilegeChange {
                grant: *grant,
                grant_option: *option,
                privileges: privileges.iter().map(|p| (*p).to_owned()).collect(),
                on: on.clone(),
                role: (*role).to_owned(),
            },
            "{sql}"
        );
        assert_eq!((user.as_str(), active.as_str()), ("ana", "securityadmin"));
    }

    // The store's refusal is the statement's.
    let e = grant_as(
        with(recorder.clone()),
        "refused",
        "grant select on table t to role analyst",
    )
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
    // Kinds the store does not hold, and a provider without a writable store.
    for sql in [
        "grant usage on connection c to role analyst",
        "grant usage on function f to role analyst",
        "grant usage on all schemas in database sales to role analyst",
    ] {
        let e = grant_as(with(recorder.clone()), "securityadmin", sql).unwrap_err();
        assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{sql}: {e}");
    }
    let e = grant_as(
        policy,
        "securityadmin",
        "grant select on table t to role analyst",
    )
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{e}");
    assert!(recorder.changes.lock().unwrap().is_empty());
}

/// NSQL-GOV-004 (the frontend and planner half; the store half is the
/// gateway's `policy_store.rs`): `GRANT ROLE` and `REVOKE ROLE` reach the
/// policy store as the signed-in user and its active role, with names folded
/// as the session folds them. The hierarchy around `accountadmin`, and
/// revoking `accountadmin` from a user, are refused before the store is
/// asked; granting it to a user is the store's to decide. The store's
/// refusal is the statement's, and a provider without the store refuses.
#[test]
fn grant_and_revoke_of_roles_reach_the_policy_store() {
    let recorder = Arc::new(ChangeRecorder::default());
    let with =
        |grants: Arc<ChangeRecorder>| -> Arc<dyn PolicyProvider> { Arc::new(Recording(grants)) };
    let role = |name: &str| RoleGrantee::Role(name.into());
    let user = |name: &str| RoleGrantee::User(name.into());
    let cases = [
        (
            "grant role Analyst to role heir",
            true,
            "analyst",
            role("heir"),
        ),
        (
            "grant role analyst to role \"Heir\"",
            true,
            "analyst",
            role("Heir"),
        ),
        (
            "revoke role analyst from role HEIR",
            false,
            "analyst",
            role("heir"),
        ),
        (
            "grant role analyst to user Bob",
            true,
            "analyst",
            user("bob"),
        ),
        (
            "grant role analyst to user \"Bob\"",
            true,
            "analyst",
            user("Bob"),
        ),
        (
            "revoke role analyst from user bob",
            false,
            "analyst",
            user("bob"),
        ),
        (
            "grant role accountadmin to user bob",
            true,
            "accountadmin",
            user("bob"),
        ),
    ];
    for (sql, grant, granted, grantee) in cases {
        grant_as(with(recorder.clone()), "securityadmin", sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let (change, by, active) = recorder.roles.lock().unwrap().pop().unwrap();
        assert_eq!(
            change,
            RoleChange {
                grant,
                role: granted.into(),
                grantee,
            },
            "{sql}"
        );
        assert_eq!((by.as_str(), active.as_str()), ("ana", "securityadmin"));
    }
    for sql in [
        "grant role accountadmin to role heir",
        "grant role analyst to role ACCOUNTADMIN",
        "revoke role analyst from role accountadmin",
        "revoke role accountadmin from role heir",
        "revoke role accountadmin from user bob",
    ] {
        let e = grant_as(with(recorder.clone()), "accountadmin", sql).unwrap_err();
        assert_eq!(e.code, ErrorCode::PermissionDenied, "{sql}: {e}");
        assert!(e.message.contains("protected role"), "{sql}: {e}");
    }
    let e = grant_as(
        with(recorder.clone()),
        "refused",
        "grant role analyst to role heir",
    )
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
    let e = grant_as(
        Arc::new(GrantedElsewhere(Arc::default())),
        "securityadmin",
        "grant role analyst to user bob",
    )
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{e}");
    assert!(recorder.roles.lock().unwrap().is_empty());
}

/// `CREATE ROLE` and `DROP ROLE` reach the policy store as the signed-in
/// user and its active role, with the name folded to lower case and the
/// comment as written. A role that exists is `LAKESPACE_OBJECT_EXISTS` (a
/// notice with `IF NOT EXISTS`), a missing one `LAKESPACE_OBJECT_NOT_FOUND`
/// (a notice with `IF EXISTS`). Names that are not plain, `OR REPLACE`,
/// other properties, `CASCADE` and dropping `ACCOUNTADMIN` are refused
/// before the store is asked; the store's refusals are the statement's, and
/// a provider without the store refuses.
#[test]
fn create_and_drop_role_reach_the_policy_store() {
    let recorder = Arc::new(ChangeRecorder::default());
    let with =
        |grants: Arc<ChangeRecorder>| -> Arc<dyn PolicyProvider> { Arc::new(Recording(grants)) };
    let cases = [
        (
            "create role QA_Viewer",
            RoleDefinition::Create {
                role: "qa_viewer".into(),
                comment: None,
            },
        ),
        (
            "create role if not exists docs_qa comment = 'Reads the QA tables'",
            RoleDefinition::Create {
                role: "docs_qa".into(),
                comment: Some("Reads the QA tables".into()),
            },
        ),
        (
            "create role \"Mixed_1$\"",
            RoleDefinition::Create {
                role: "mixed_1$".into(),
                comment: None,
            },
        ),
        (
            "drop role QA_VIEWER",
            RoleDefinition::Drop {
                role: "qa_viewer".into(),
            },
        ),
        (
            "drop role if exists _staging",
            RoleDefinition::Drop {
                role: "_staging".into(),
            },
        ),
    ];
    for (sql, expected) in cases {
        grant_as(with(recorder.clone()), "securityadmin", sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let (change, by, active) = recorder.defined.lock().unwrap().pop().unwrap();
        assert_eq!(change, expected, "{sql}");
        assert_eq!((by.as_str(), active.as_str()), ("ana", "securityadmin"));
    }

    // What exists, or does not: an error, or a notice with IF [NOT] EXISTS.
    let e = grant_as(with(recorder.clone()), "securityadmin", "create role taken").unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectExists, "{e}");
    let e = grant_as(with(recorder.clone()), "securityadmin", "drop role gone").unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound, "{e}");
    for sql in [
        "create role if not exists taken",
        "drop role if exists gone",
    ] {
        let notice = notice_as(with(recorder.clone()), "securityadmin", sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert!(
            notice.as_deref().is_some_and(|n| n.contains("nothing was")),
            "{sql}: {notice:?}"
        );
    }
    recorder.defined.lock().unwrap().clear();

    // Refused before the store is asked.
    for (sql, code) in [
        ("drop role accountadmin", ErrorCode::PermissionDenied),
        (
            "drop role if exists ACCOUNTADMIN",
            ErrorCode::PermissionDenied,
        ),
        ("create role \"two words\"", ErrorCode::SyntaxError),
        ("create role \"9lives\"", ErrorCode::SyntaxError),
        ("create role \"semi;colon\"", ErrorCode::SyntaxError),
        ("create role a.b", ErrorCode::SyntaxError),
        ("create role \"all\"", ErrorCode::SyntaxError),
        ("drop role \"none\"", ErrorCode::SyntaxError),
        ("create or replace role r", ErrorCode::FeatureUnsupported),
        ("drop role r cascade", ErrorCode::FeatureUnsupported),
        ("drop role r restrict", ErrorCode::FeatureUnsupported),
    ] {
        let e = grant_as(with(recorder.clone()), "accountadmin", sql).unwrap_err();
        assert_eq!(e.code, code, "{sql}: {e}");
    }
    let e = grant_as(
        with(recorder.clone()),
        "accountadmin",
        "drop role accountadmin",
    )
    .unwrap_err();
    assert!(
        e.message
            .to_lowercase()
            .contains("accountadmin is a protected role"),
        "{e}"
    );
    let long = format!("create role r{}", "x".repeat(128));
    let e = grant_as(with(recorder.clone()), "accountadmin", &long).unwrap_err();
    assert_eq!(e.code, ErrorCode::SyntaxError, "{e}");
    let comment = format!("create role r comment = '{}'", "c".repeat(1025));
    let e = grant_as(with(recorder.clone()), "accountadmin", &comment).unwrap_err();
    assert_eq!(e.code, ErrorCode::InvalidProperty, "{e}");
    assert!(recorder.defined.lock().unwrap().is_empty());

    // The store's refusals: who may, and a role a user holds.
    let e = grant_as(with(recorder.clone()), "refused", "create role r").unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
    let e = grant_as(with(recorder.clone()), "refused", "drop role r").unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
    let e = grant_as(with(recorder.clone()), "securityadmin", "drop role held").unwrap_err();
    assert_eq!(e.code, ErrorCode::DependentObjects, "{e}");
    // A provider whose grants cannot record changes.
    for sql in ["create role r", "drop role r"] {
        let e = grant_as(
            Arc::new(GrantedElsewhere(Arc::default())),
            "securityadmin",
            sql,
        )
        .unwrap_err();
        assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{sql}: {e}");
    }
    // Without a policy store at all.
    let e = grant_as(Arc::new(NoStore), "securityadmin", "create role r").unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{e}");
    assert!(e.message.contains("policy store"), "{e}");
    assert!(recorder.defined.lock().unwrap().is_empty());
}

/// Runs `sql` as `ana` under `role`; returns the notice it left.
fn notice_as(policy: Arc<dyn PolicyProvider>, role: &str, sql: &str) -> Result<Option<String>> {
    let (role, sql) = (role.to_owned(), sql.to_owned());
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
            s.set_policy_provider(policy);
            s.set_user("ana");
            s.set_role(&role);
            rt.block_on(s.execute(&sql))?;
            Ok(s.notice())
        })
        .unwrap()
        .join()
        .unwrap()
}

/// A policy provider without the policy store's grants.
#[derive(Debug)]
struct NoStore;

impl PolicyProvider for NoStore {
    fn table_policy(&self, _: &TableReference, _: &str) -> Result<TablePolicy> {
        Ok(TablePolicy::default())
    }

    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }
}

/// Grants every read; its grants record changes.
#[derive(Debug)]
struct Recording(Arc<ChangeRecorder>);

impl PolicyProvider for Recording {
    fn table_policy(&self, _: &TableReference, _: &str) -> Result<TablePolicy> {
        Ok(TablePolicy::default())
    }

    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }

    fn grants(&self) -> Option<Arc<dyn GrantLookup>> {
        Some(self.0.clone())
    }
}

/// Row access and masking policy statements reach the policy store as it
/// records them, as the signed-in user and its active role: names in full
/// and folded, a policy stored as its `CREATE` with its full quoted name.
/// The store decides who may.
#[test]
fn policy_statements_reach_the_policy_store() {
    let recorder = Arc::new(ChangeRecorder::default());
    let with =
        |grants: Arc<ChangeRecorder>| -> Arc<dyn PolicyProvider> { Arc::new(Recording(grants)) };
    let table = |t: &str| PolicyTable {
        database: "lakespace".into(),
        schema: "public".into(),
        table: t.into(),
    };
    let statements = [
        "create row access policy Rap_T on (region varchar) as case \
         when current_role() in (analyst) then region = 'north' else true end",
        "create masking policy if not exists sales.s.mask_email on (val varchar) as case \
         when current_role() = reader then null else val end",
        "alter table T add row access policy rap_t on (Region)",
        "alter table t alter column Email set masking policy sales.s.mask_email",
        "alter table t alter column email unset masking policy",
        "alter table t drop row access policy rap_t",
        "drop masking policy if exists sales.s.mask_email",
        "drop row access policy rap_t",
    ];
    for sql in statements {
        grant_as(with(recorder.clone()), "securityadmin", sql).unwrap();
    }
    let changes = recorder.policies.lock().unwrap().clone();
    assert!(
        changes
            .iter()
            .all(|(_, user, role)| user == "ana" && role == "securityadmin")
    );
    let changes: Vec<PolicyChange> = changes.into_iter().map(|(c, _, _)| c).collect();
    let PolicyChange::Create {
        name,
        masking,
        definition,
        if_not_exists,
    } = &changes[0]
    else {
        panic!("{:?}", changes[0]);
    };
    assert_eq!(
        (name.as_str(), *masking, *if_not_exists),
        ("lakespace.public.rap_t", false, false)
    );
    assert!(
        definition.starts_with("CREATE ROW ACCESS POLICY \"lakespace\".\"public\".\"rap_t\""),
        "{definition}"
    );
    // The stored definition parses again as the same policy.
    assert_eq!(lakespace_sql::parse(definition).unwrap().len(), 1);
    let PolicyChange::Create {
        name,
        masking,
        if_not_exists,
        definition,
    } = &changes[1]
    else {
        panic!("{:?}", changes[1]);
    };
    assert_eq!(
        (name.as_str(), *masking, *if_not_exists),
        ("sales.s.mask_email", true, true)
    );
    assert!(!definition.contains("IF NOT EXISTS"), "{definition}");
    assert_eq!(
        changes[2..],
        [
            PolicyChange::Attach {
                table: table("t"),
                column: None,
                name: "lakespace.public.rap_t".into(),
                bound: vec!["region".into()],
            },
            PolicyChange::Attach {
                table: table("t"),
                column: Some("email".into()),
                name: "sales.s.mask_email".into(),
                bound: vec!["email".into()],
            },
            PolicyChange::Detach {
                table: table("t"),
                column: Some("email".into()),
                name: None,
            },
            PolicyChange::Detach {
                table: table("t"),
                column: None,
                name: Some("lakespace.public.rap_t".into()),
            },
            PolicyChange::Drop {
                name: "sales.s.mask_email".into(),
                masking: true,
                if_exists: true,
            },
            PolicyChange::Drop {
                name: "lakespace.public.rap_t".into(),
                masking: false,
                if_exists: false,
            },
        ]
    );
    // The store's refusal is the statement's.
    let refused = grant_as(with(recorder.clone()), "refused", statements[0]).unwrap_err();
    assert_eq!(refused.code, ErrorCode::PermissionDenied);
}

/// `CREATE OR REPLACE` of a policy reaches the store as one replacement,
/// stored as a plain `CREATE` with its full name and carrying the number of
/// parameters every attachment must still bind; never as a drop and a create.
#[test]
fn a_policy_replacement_reaches_the_store_in_one_change() {
    let recorder = Arc::new(ChangeRecorder::default());
    let policy: Arc<dyn PolicyProvider> = Arc::new(Recording(recorder.clone()));
    grant_as(
        policy.clone(),
        "securityadmin",
        "create or replace row access policy sales.s.Rap_T on (region varchar, team varchar) \
         as case when current_role() in (analyst) then region = team else true end",
    )
    .unwrap();
    grant_as(
        policy.clone(),
        "securityadmin",
        "create or replace masking policy m on (v varchar) as case when current_role() = r \
         then null else v end",
    )
    .unwrap();
    let changes: Vec<PolicyChange> = recorder
        .policies
        .lock()
        .unwrap()
        .iter()
        .map(|(c, _, _)| c.clone())
        .collect();
    let [
        PolicyChange::Replace {
            name,
            masking: false,
            definition,
            arity: 2,
        },
        PolicyChange::Replace {
            name: mask,
            masking: true,
            definition: mask_definition,
            arity: 1,
        },
    ] = changes.as_slice()
    else {
        panic!("{changes:?}");
    };
    assert_eq!(
        (name.as_str(), mask.as_str()),
        ("sales.s.rap_t", "lakespace.public.m")
    );
    for stored in [definition, mask_definition] {
        assert!(
            stored.starts_with("CREATE ") && !stored.contains("REPLACE"),
            "{stored}"
        );
        assert_eq!(lakespace_sql::parse(stored).unwrap().len(), 1);
    }
    assert!(
        definition.starts_with("CREATE ROW ACCESS POLICY \"sales\".\"s\".\"rap_t\""),
        "{definition}"
    );
    // OR REPLACE with IF NOT EXISTS is refused before the store.
    let both = grant_as(
        policy,
        "securityadmin",
        "create or replace masking policy if not exists m on (v varchar) as case \
         when current_role() = r then null else v end",
    )
    .unwrap_err();
    assert_eq!(both.code, ErrorCode::PropertyConflict);
    assert_eq!(recorder.policies.lock().unwrap().len(), 2);
}

/// Without the policy store, policy statements are refused.
#[test]
fn policy_statements_need_the_policy_store() {
    let policy: Arc<dyn PolicyProvider> = Arc::new(GrantedElsewhere(Arc::default()));
    let e = grant_as(policy, "securityadmin", "drop masking policy m").unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported);
}

/// Runs `sql` as `role` in a session that also holds schema `lakespace.src`
/// (tables `a` and `bad`) and the given internal databases; returns the
/// outcome, the notice and the hook calls.
fn run_with_src(
    role: &str,
    sql: &str,
    internal: Option<Arc<dyn lakespace_sql::plan::internal::InternalDatabases>>,
) -> (Result<()>, Option<String>, Vec<String>) {
    run_with_src_tables(role, sql, internal, &["a", "bad"])
}

/// [`run_with_src`] with the tables `src` in `lakespace.src`.
fn run_with_src_tables(
    role: &str,
    sql: &str,
    internal: Option<Arc<dyn lakespace_sql::plan::internal::InternalDatabases>>,
    src: &'static [&'static str],
) -> (Result<()>, Option<String>, Vec<String>) {
    let (role, sql) = (role.to_owned(), sql.to_owned());
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let hook = Arc::new(Recorder {
                with_src: true,
                ..Default::default()
            });
            let mut s = session_with(Arc::new(Grants), &role, hook.clone(), &["t"]);
            let catalog = s.context().catalog("lakespace").unwrap();
            let tables = Arc::new(datafusion::catalog::MemorySchemaProvider::new());
            let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, true)]));
            for name in src {
                datafusion::catalog::SchemaProvider::register_table(
                    &*tables,
                    (*name).into(),
                    Arc::new(MemTable::try_new(schema.clone(), vec![vec![]]).unwrap()),
                )
                .unwrap();
            }
            catalog.register_schema("src", tables).unwrap();
            if let Some(internal) = internal {
                s.set_internal_databases(internal);
            }
            let out = rt.block_on(s.execute_stream(&sql)).map(|o| match o {
                Output::Done => (),
                Output::Rows { .. } => panic!("DDL returns no rows"),
            });
            let calls = hook.calls.lock().unwrap().clone();
            (out, s.notice(), calls)
        })
        .unwrap()
        .join()
        .unwrap()
}

/// NSQL-DDL-029: `CREATE TABLE ... CLONE` reaches the hook with the creating
/// role as owner after SELECT on the source and CREATE on the target schema.
#[test]
fn nsql_ddl_029_clone_table_needs_select_and_create() {
    let (out, notice, calls) = run("steward", "create table t2 clone t");
    out.unwrap();
    assert_eq!(notice, None);
    assert_eq!(
        calls,
        [format!(
            "clone lakespace.public.t to lakespace.public.t2 {:?}",
            NewClone {
                point: None,
                owner_role: Some("steward".into()),
                replace: false,
            }
        )]
    );
    // maker may create in the schema but not read t: nothing reaches the hook.
    let (out, _, calls) = run("maker", "create table t2 clone t");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    // reader may not create in the schema.
    let (out, _, calls) = run("reader", "create table t2 clone t");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
}

/// A table a row access or masking policy governs is not cloned: its clone
/// would be read without the policy.
#[test]
fn nsql_ddl_029_a_governed_table_is_not_cloned() {
    let (out, _, calls) = run("steward", "create table g2 clone g");
    let e = out.unwrap_err();
    assert_eq!(e.code, ErrorCode::DependentObjects);
    assert!(e.hint.unwrap_or_default().contains("AS SELECT"));
    assert!(calls.is_empty());
}

/// `IF NOT EXISTS` leaves a notice for a taken name; `OR REPLACE` needs
/// OWNERSHIP of the table it replaces; a clone takes no properties.
#[test]
fn nsql_ddl_029_clone_names_and_replacement() {
    let (out, _, _) = run("steward", "create table t clone t9");
    assert_eq!(code(&out), Some(ErrorCode::ObjectExists));
    let (out, notice, _) = run("steward", "create table if not exists t clone t9");
    out.unwrap();
    assert!(notice.unwrap_or_default().contains("already exists"));
    let (out, _, calls) = run("steward", "create or replace table t clone t9");
    out.unwrap();
    assert!(calls[0].contains("replace: true"), "{calls:?}");
    let (out, _, calls) = run("steward", "create table t2 clone t comment = 'x'");
    assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported));
    assert!(calls.is_empty());
    // A view is cloned with its schema, not on its own.
    let (out, _, calls) = run_with_src(
        "steward",
        "create table lakespace.public.v2 clone src.v",
        None,
    );
    assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported));
    assert!(calls.is_empty());
}

/// `CLONE ... AT | BEFORE` passes the point and whether it is the snapshot
/// before it; a schema clone refuses a snapshot ID, which names one table.
#[test]
fn nsql_ddl_029_clone_at_and_before_a_point() {
    let (out, _, calls) = run("steward", "create table t2 clone t at (snapshot => 42)");
    out.unwrap();
    assert!(
        calls[0].contains("point: Some((Snapshot(42), false))"),
        "{calls:?}"
    );
    let (out, _, calls) = run(
        "steward",
        "create table t2 clone t before (timestamp => timestamptz '2026-01-02 03:04:05+00')",
    );
    out.unwrap();
    assert!(
        calls[0].contains("point: Some((Instant(1767323045000), true))"),
        "{calls:?}"
    );
    let (out, _, calls) = run_with_src(
        "steward",
        "create schema src2 clone src at (snapshot => 42)",
        None,
    );
    assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported));
    assert!(calls.is_empty());
}

/// NSQL-DDL-030: `CREATE SCHEMA ... CLONE` makes the schema, clones each table, and makes
/// each view again reading the clones; it names what it did not clone.
#[test]
fn nsql_ddl_030_clone_schema_clones_tables_and_views() {
    // `bad` fails: everything made is dropped again.
    let (out, _, calls) = run_with_src("steward", "create schema src2 clone src", None);
    assert_eq!(code(&out), Some(ErrorCode::StorageUnavailable));
    assert_eq!(
        calls.last().map(String::as_str),
        Some("drop schema lakespace.src2 cascade=true"),
        "{calls:?}"
    );
    assert!(
        calls[0].starts_with("create schema lakespace.src2 "),
        "{calls:?}"
    );
    assert!(
        calls[0].contains("owner_role: Some(\"steward\")"),
        "{calls:?}"
    );
    assert!(
        calls[1].starts_with("clone lakespace.src.a to lakespace.src2.a "),
        "{calls:?}"
    );
    // Without SELECT nothing is made.
    let (out, _, calls) = run_with_src("builder", "create schema src2 clone src", None);
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    // Into another database: refused.
    let (out, _, calls) = run_with_src("steward", "create schema other.src2 clone src", None);
    assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported));
    assert!(calls.is_empty());
}

/// NSQL-DDL-016: `CREATE DATABASE ... CLONE` is refused before anything is
/// made; a schema is cloned within its database instead.
#[test]
fn nsql_ddl_016_a_database_is_not_cloned() {
    let (out, _, calls) = run_with_src("steward", "create database d2 clone lakespace", None);
    let e = out.unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported);
    assert!(
        e.hint.unwrap_or_default().contains("CREATE SCHEMA"),
        "{}",
        e.message
    );
    assert!(calls.is_empty());
}

/// The view of a cloned schema reads the clone of its source, by object ID;
/// the stream is named as not cloned.
#[test]
fn nsql_ddl_030_cloned_views_read_the_clones() {
    let (out, notice, calls) =
        run_with_src_tables("steward", "create schema src2 clone src", None, &["a"]);
    out.unwrap();
    let clone = TableReference::full("lakespace", "src2", "a");
    let read = source_name(&recorded_id(&clone));
    assert_eq!(calls.len(), 3, "{calls:?}");
    assert!(
        calls[1].starts_with("clone lakespace.src.a to lakespace.src2.a "),
        "{calls:?}"
    );
    assert_eq!(
        calls[2],
        format!(
            "create view lakespace.src2.v SELECT n FROM {read} [\"id-src2-a\"] Some(\"steward\")"
        )
    );
    assert!(notice.unwrap_or_default().contains("not cloned: st"));
}

/// NSQL-DDL-032 (session half): UNDROP SCHEMA needs CREATE on the database.
#[test]
fn nsql_ddl_032_undrop_schema_needs_create_on_its_database() {
    let (out, _, calls) = run("steward", "undrop schema gone");
    out.unwrap();
    assert_eq!(calls, ["undrop schema lakespace.gone"]);
    let (out, _, calls) = run("builder", "undrop schema gone");
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    let (out, _, calls) = run("steward", "undrop schema gone rename to back");
    assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported));
    assert!(calls.is_empty());
}

/// Internal databases where `old` was dropped with schemas `public`, `s2`
/// and `taken` (made again since).
struct Dropped;

#[async_trait]
impl lakespace_sql::plan::internal::InternalDatabases for Dropped {
    async fn create(&self, _: &str, _: &str) -> Result<()> {
        unreachable!("UNDROP does not create")
    }

    fn served(&self) -> Vec<(String, Arc<dyn datafusion::catalog::CatalogProvider>)> {
        vec![]
    }

    async fn undrop(
        &self,
        database: &str,
    ) -> Result<lakespace_sql::plan::internal::UndroppedDatabase> {
        if database != "old" {
            return Err(LakeSpaceError::new(ErrorCode::ObjectNotFound, "gone"));
        }
        Ok(lakespace_sql::plan::internal::UndroppedDatabase {
            owner_role: "builder".into(),
            schemas: vec!["public".into(), "s2".into(), "taken".into()],
        })
    }
}

/// NSQL-DDL-031 (session half): UNDROP DATABASE needs CREATE DATABASE on the account; the database is made again,
/// then each schema its drop removed restored; one that cannot be is named.
#[test]
fn nsql_ddl_031_undrop_database_restores_its_schemas() {
    let (out, notice, calls) =
        run_with_src("steward", "undrop database old", Some(Arc::new(Dropped)));
    out.unwrap();
    assert_eq!(
        calls,
        [
            "undrop schema old.public",
            "undrop schema old.s2",
            "undrop schema old.taken"
        ]
    );
    assert!(notice.unwrap_or_default().contains("taken"));
    let (out, _, calls) = run_with_src("builder", "undrop database old", Some(Arc::new(Dropped)));
    assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
    assert!(calls.is_empty());
    let (out, _, _) = run_with_src("steward", "undrop database never", Some(Arc::new(Dropped)));
    assert_eq!(code(&out), Some(ErrorCode::ObjectNotFound));
    // The name is taken by a database served now.
    let (out, _, calls) = run_with_src(
        "steward",
        "undrop database lakespace",
        Some(Arc::new(Dropped)),
    );
    assert_eq!(code(&out), Some(ErrorCode::ObjectExists));
    assert!(calls.is_empty());
    // Without an internal catalog it is not served.
    let (out, _, _) = run_with_src("steward", "undrop database old", None);
    assert_eq!(code(&out), Some(ErrorCode::FeatureUnsupported));
}

/// A clone's TIMESTAMP point is checked as a query's is: a type LakeSpace
/// does not have is refused by name, before anything runs.
#[test]
fn nsql_ddl_029_a_clone_point_takes_lakespace_types() {
    let (out, _, calls) = run(
        "steward",
        "create table t2 clone t at (timestamp => '2026-01-02 03:04:05'::timestamp_ltz)",
    );
    assert_eq!(code(&out), Some(ErrorCode::SynonymNotAllowed));
    assert!(calls.is_empty());
    let (out, _, calls) = run(
        "steward",
        "create table t2 clone t at (timestamp => '2026-01-02 03:04:05'::timestamptz)",
    );
    out.unwrap();
    assert!(
        calls[0].contains("Instant(1767323045000), false"),
        "{calls:?}"
    );
}

#[test]
fn parquet_compression_is_create_only_and_checked_before_the_hook() {
    for (sql, expected) in [
        (
            "create table c (n int) parquet_compression = snappy",
            "Snappy",
        ),
        (
            "create table c comment = 'copy' parquet_compression = ZsTd retention = 3 days as select n from t",
            "Zstd",
        ),
        (
            "create table c parquet_compression = uncompressed as select n from t",
            "Uncompressed",
        ),
    ] {
        let (out, _, calls) = run("builder", sql);
        out.unwrap();
        assert_eq!(calls.len(), 1);
        assert!(calls[0].contains(&format!("parquet_compression: Some({expected})")));
        let (out, _, calls) = run("reader", sql);
        assert_eq!(code(&out), Some(ErrorCode::PermissionDenied));
        assert!(calls.is_empty());
    }
    for sql in [
        "create table c (n int) parquet_compression = gzip",
        "create table c parquet_compression = x.zstd as select n from t",
        "create table c (n int) parquet_compression = \"ZSTD\"",
        "create table c (n int) parquet_compression = snappy PARQUET_COMPRESSION = zstd",
        "create table c clone t parquet_compression = zstd",
        "create schema c parquet_compression = zstd",
        "alter table t set parquet_compression = zstd",
    ] {
        let (out, _, calls) = run("builder", sql);
        assert!(out.is_err() && calls.is_empty(), "{sql}: {out:?} {calls:?}");
    }
}

#[test]
fn check_constraints_reach_the_hook_with_quoted_columns() {
    let (out, _, calls) = run(
        "builder",
        "create table orders (id BIGINT NOT NULL, amount DECIMAL(12,2), \"Code\" VARCHAR, \
         CONSTRAINT positive CHECK (amount > 0), CHECK (LENGTH(\"Code\") <= 3))",
    );
    out.unwrap();
    assert_eq!(calls.len(), 1);
    assert!(
        calls[0].contains(
            r#"checks: [NewCheck { name: "positive", sql: "\"amount\" > 0", columns: ["amount"] }, NewCheck { name: "check_2", sql: "LENGTH(\"Code\") <= 3", columns: ["Code"] }]"#
        ),
        "{calls:?}"
    );
    let (out, _, calls) = run(
        "builder",
        "alter table t add constraint Small check (n < 100)",
    );
    out.unwrap();
    assert_eq!(
        calls,
        [format!(
            "alter lakespace.public.t {:?}",
            TableChange::AddCheck(lakespace_sql::plan::checks::NewCheck {
                name: "small".into(),
                sql: r#""n" < 100"#.into(),
                columns: vec!["n".into()],
            })
        )]
    );
    let (out, _, calls) = run("builder", "alter table t drop constraint if exists small");
    out.unwrap();
    assert_eq!(
        calls,
        [format!(
            "alter lakespace.public.t {:?}",
            TableChange::DropConstraint {
                name: "small".into(),
                if_exists: true
            }
        )]
    );
}

#[test]
fn check_constraints_refuse_what_the_writer_cannot_evaluate() {
    for (sql, want) in [
        (
            "create table x (n INT, CHECK (n > (SELECT 1)))",
            ErrorCode::FeatureUnsupported,
        ),
        (
            "create table x (n INT, CHECK (RANDOM() > 0))",
            ErrorCode::FeatureUnsupported,
        ),
        (
            "create table x (n INT, CHECK (m > 0))",
            ErrorCode::ColumnNotFound,
        ),
        (
            "create table x (n INT, CONSTRAINT c CHECK (n > 0), CONSTRAINT c CHECK (n < 9))",
            ErrorCode::AmbiguousName,
        ),
        (
            "create table x (CHECK (n > 0)) as select 1 as n",
            ErrorCode::SyntaxError,
        ),
        (
            "alter table t add constraint c check (t.n > 0)",
            ErrorCode::FeatureUnsupported,
        ),
    ] {
        let (out, _, calls) = run("builder", sql);
        assert_eq!(code(&out), Some(want), "{sql}: {out:?}");
        assert!(calls.is_empty(), "{sql}: {calls:?}");
    }
}

/// NSQL-DDL-033: the branch and tag forms of `ALTER TABLE` parse to their
/// canonical text and plan to their table changes; malformed ones are
/// refused before the store is asked.
#[test]
fn nsql_ddl_033_branch_and_tag_forms() {
    use lakespace_sql::parser::LakeSpaceParser;
    let canonical = |sql: &str| LakeSpaceParser::new().parse_one(sql).unwrap().to_sql();
    assert_eq!(
        canonical("alter table t create branch audit at (tag => 'v1') retain 7 days"),
        "ALTER TABLE t CREATE BRANCH audit AT (TAG => 'v1') RETAIN 7 DAYS"
    );
    assert_eq!(
        canonical("alter table t create or replace tag v1 before (snapshot => 5)"),
        "ALTER TABLE t CREATE OR REPLACE TAG v1 BEFORE (SNAPSHOT => 5)"
    );
    assert_eq!(
        canonical("alter table t drop tag if exists v1"),
        "ALTER TABLE t DROP TAG IF EXISTS v1"
    );
    assert_eq!(
        canonical("show branches like 'a%' in table t"),
        "SHOW BRANCHES LIKE 'a%' IN TABLE t"
    );
    for bad in [
        "alter table t create view v",
        "alter table t create branch",
        "alter table t create branch b at (branch => 1)",
    ] {
        assert_eq!(
            LakeSpaceParser::new().parse_one(bad).unwrap_err().code,
            ErrorCode::SyntaxError,
            "{bad}"
        );
    }
}

#[test]
fn nsql_ddl_034_write_to_a_branch_and_publish_it() {
    use lakespace_sql::parser::LakeSpaceParser;
    let parse = |sql: &str| LakeSpaceParser::new().parse_one(sql);
    let s = parse("insert into db.s.t at (branch => 'audit') values (1), (2)").unwrap();
    assert_eq!(s.write_branch.as_deref(), Some("audit"));
    assert_eq!(
        s.to_sql(),
        "INSERT INTO db.s.t AT (BRANCH => 'audit') VALUES (1), (2)"
    );
    let s = parse("insert into t at (branch => 'audit') by name select 1 as a").unwrap();
    assert_eq!(s.write_branch.as_deref(), Some("audit"));
    assert!(
        s.to_sql()
            .starts_with("INSERT INTO t AT (BRANCH => 'audit') BY NAME"),
        "{}",
        s.to_sql()
    );
    // The branch belongs to its own statement in a script.
    let all = LakeSpaceParser::new()
        .parse("insert into t values (1); insert into t at (branch => 'b') values (2)")
        .unwrap();
    assert_eq!(all[0].write_branch, None);
    assert_eq!(all[1].write_branch.as_deref(), Some("b"));
    assert_eq!(
        parse("alter table t publish branch audit")
            .unwrap()
            .to_sql(),
        "ALTER TABLE t PUBLISH BRANCH audit"
    );
    assert_eq!(
        parse("insert into t at (tag => 'v1') values (1)")
            .unwrap_err()
            .code,
        ErrorCode::FeatureUnsupported
    );
    for bad in [
        "insert into t at (branch => audit) values (1)",
        "insert into t at (snapshot => 1) values (1)",
        "alter table t publish tag v1",
    ] {
        assert_eq!(
            parse(bad).unwrap_err().code,
            ErrorCode::SyntaxError,
            "{bad}"
        );
    }
}

#[test]
fn nsql_ddl_035_environment_statements_parse_and_print() {
    use lakespace_sql::parser::LakeSpaceParser;
    let parse = |sql: &str| LakeSpaceParser::new().parse_one(sql);
    for (written, printed) in [
        (
            "create environment dev in schema db.s",
            "CREATE ENVIRONMENT dev IN SCHEMA db.s",
        ),
        (
            "create environment if not exists dev",
            "CREATE ENVIRONMENT IF NOT EXISTS dev",
        ),
        (
            "drop environment if exists dev in schema s",
            "DROP ENVIRONMENT IF EXISTS dev IN SCHEMA s",
        ),
        (
            "promote environment dev in schema s",
            "PROMOTE ENVIRONMENT dev IN SCHEMA s",
        ),
        ("use environment dev", "USE ENVIRONMENT dev"),
        ("use environment none", "USE ENVIRONMENT NONE"),
    ] {
        assert_eq!(parse(written).unwrap().to_sql(), printed, "{written}");
    }
    assert_eq!(
        parse("show environments in schema s").unwrap().to_sql(),
        "SHOW ENVIRONMENTS IN SCHEMA s"
    );
    for bad in [
        "promote dev",
        "promote environment",
        "create environment dev in database d",
    ] {
        assert_eq!(
            parse(bad).unwrap_err().code,
            ErrorCode::SyntaxError,
            "{bad}"
        );
    }
}

#[test]
fn nsql_task_011_pipeline_test_statements_parse_and_print() {
    use lakespace_sql::parser::LakeSpaceParser;
    let parse = |sql: &str| LakeSpaceParser::new().parse_one(sql);
    for (written, printed) in [
        (
            "create test positive for stream pipeline db.s.p as select * from db.s.p where amount < 0",
            "CREATE TEST positive FOR STREAM PIPELINE db.s.p AS SELECT * FROM db.s.p WHERE amount < 0",
        ),
        (
            "create or replace test t for stream pipeline p as select 1",
            "CREATE OR REPLACE TEST t FOR STREAM PIPELINE p AS SELECT 1",
        ),
        (
            "create test if not exists t for stream pipeline p as select 1",
            "CREATE TEST IF NOT EXISTS t FOR STREAM PIPELINE p AS SELECT 1",
        ),
        (
            "drop test if exists t for stream pipeline p",
            "DROP TEST IF EXISTS t FOR STREAM PIPELINE p",
        ),
        (
            "execute tests for stream pipeline p",
            "EXECUTE TESTS FOR STREAM PIPELINE p",
        ),
        (
            "show tests for stream pipeline p",
            "SHOW TESTS FOR STREAM PIPELINE p",
        ),
        (
            "call system$pipeline_test_report('db.s.p')",
            "CALL SYSTEM$PIPELINE_TEST_REPORT('db.s.p')",
        ),
    ] {
        assert_eq!(parse(written).unwrap().to_sql(), printed, "{written}");
    }
    for bad in [
        "create test t as select 1",
        "create test t for stream pipeline p as insert into x values (1)",
        "create or replace test if not exists t for stream pipeline p as select 1",
        "drop test t",
        "execute tests p",
        "show tests",
        "call system$pipeline_test_report()",
    ] {
        assert!(parse(bad).is_err(), "{bad}");
    }
}
