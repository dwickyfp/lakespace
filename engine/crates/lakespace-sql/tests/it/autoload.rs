//! Auto Loader in the session (grammar/pipelines.md §2, "Auto Loader
//! options"): `COPY INTO` with `SCHEMA_EVOLUTION_MODE` creates a missing
//! table from the files, adds new file columns, keeps what does not fit in
//! the rescued data column, fills file metadata, and loads a backlog
//! `MAX_FILES_PER_RUN` files at a time; a pipe with it creates its table
//! at `CREATE` and takes a `SCHEDULE`.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use arrow::array::RecordBatch;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use async_trait::async_trait;
use datafusion::common::TableReference;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::object_store::memory::InMemory;
use datafusion::object_store::path::Path;
use datafusion::object_store::{ObjectStoreExt, PutPayload};
use futures::TryStreamExt;
use lakespace_sql::ErrorCode;
use lakespace_sql::error::{LakeSpaceError, Result};
use lakespace_sql::plan::copy::{CopyTarget, LoadedFiles};
use lakespace_sql::plan::ddl::{Created, NewTable, TableChange, TableDdl};
use lakespace_sql::plan::dml::{InsertColumn, TableWrite};
use lakespace_sql::plan::loads::LoadRecord;
use lakespace_sql::plan::merge::MergeBase;
use lakespace_sql::plan::policy::{PolicyProvider, Privilege, Securable, TablePolicy};
use lakespace_sql::plan::schedule::Schedule;
use lakespace_sql::plan::stages::{
    NewStage, ResolvedStage, StageCatalog, StageChange, StageInfo, StageLocation, StageStorage,
    StageStore, StagedFile,
};
use lakespace_sql::plan::tasks::{NewTask, TaskChange, TaskKind, TaskState, TaskStatus};
use lakespace_sql::plan::types::arrow_field;
use lakespace_sql::plan::{LakeSpaceSession, engine_error};

/// `loader` may create tables and pipes in `sales.public`, insert into and
/// alter its tables and read the stage; `inserter` may only insert and read
/// the stage.
#[derive(Debug)]
struct Grants;

impl PolicyProvider for Grants {
    fn table_policy(&self, _: &TableReference, _: &str) -> Result<TablePolicy> {
        Ok(TablePolicy::default())
    }

    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }

    fn revision(&self) -> Result<String> {
        Ok("r".into())
    }

    fn may(&self, role: &str, privilege: Privilege, object: &Securable) -> Result<bool> {
        let loader = role == "loader";
        Ok(match (privilege, object) {
            (Privilege::Insert, Securable::Table(_)) => loader || role == "inserter",
            (Privilege::Read, Securable::Stage(_)) => loader || role == "inserter",
            (Privilege::Create | Privilege::CreatePipe, Securable::Schema { .. }) => loader,
            (Privilege::Alter, Securable::Table(_)) => loader,
            (Privilege::Ownership, Securable::Pipe(_)) => loader,
            (Privilege::Write, Securable::Stage(_)) => loader,
            _ => false,
        })
    }
}

#[derive(Debug)]
struct Stages;

#[async_trait]
impl StageCatalog for Stages {
    async fn create_stage(
        &self,
        _: &TableReference,
        _: &NewStage,
        _: Option<&StageInfo>,
    ) -> Result<()> {
        unreachable!()
    }
    async fn alter_stage(&self, _: &StageInfo, _: &StageChange) -> Result<()> {
        unreachable!()
    }
    async fn drop_stage(&self, _: &StageInfo) -> Result<()> {
        unreachable!()
    }
    async fn stages(&self, _: &str, _: Option<&TableReference>) -> Result<Vec<StageInfo>> {
        Ok(vec![StageInfo {
            name: TableReference::full("sales", "public", "landing"),
            id: "stage-1".into(),
            revision: 1,
            location: StageLocation::Internal {
                prefix: "memory://lake/stages/stage-1/".into(),
                profile: "lake".into(),
            },
            path: None,
            format: None,
            owner_role: Some("loader".into()),
            comment: None,
            created_at: None,
        }])
    }
}

/// The stage's files, in memory.
#[derive(Debug, Default)]
struct Files {
    store: Arc<InMemory>,
    files: Mutex<Vec<StagedFile>>,
}

impl Files {
    async fn put(&self, path: &str, body: &str, minute: u64) {
        self.store
            .put(
                &Path::from(format!("stages/stage-1/{path}")),
                PutPayload::from(body.as_bytes().to_vec()),
            )
            .await
            .unwrap();
        let mut files = self.files.lock().unwrap();
        files.retain(|f| f.path != path);
        files.push(StagedFile {
            path: path.into(),
            size: body.len() as u64,
            last_modified: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(60 * minute)),
            etag: Some(format!("{:x}", body.len() * 31 + path.len())),
        });
    }
}

#[async_trait]
impl StageStorage for Files {
    async fn list(&self, stage: &ResolvedStage) -> Result<Vec<StagedFile>> {
        let prefix = stage.path.as_ref().map(|p| format!("{p}/"));
        Ok(self
            .files
            .lock()
            .unwrap()
            .iter()
            .filter(|f| prefix.as_ref().is_none_or(|p| f.path.starts_with(p)))
            .cloned()
            .collect())
    }

    async fn remove(&self, _: &ResolvedStage, paths: &[String]) -> Result<u64> {
        for p in paths {
            self.store
                .delete(&Path::from(format!("stages/stage-1/{p}")))
                .await
                .unwrap();
        }
        let mut files = self.files.lock().unwrap();
        let before = files.len();
        files.retain(|f| !paths.contains(&f.path));
        Ok((before - files.len()) as u64)
    }

    async fn store(&self, _: &ResolvedStage) -> Result<StageStore> {
        Ok(StageStore {
            store: self.store.clone(),
            root: Path::from("stages/stage-1"),
        })
    }
}

/// One table, `sales.public.events`, made by the load (or `with_table`),
/// with its rows, loaded files and DDL; and the pipes.
#[derive(Debug, Default)]
struct Store {
    columns: Mutex<Option<Vec<InsertColumn>>>,
    created: Mutex<Option<NewTable>>,
    added: Mutex<Vec<String>>,
    rows: Mutex<Vec<RecordBatch>>,
    loaded: Mutex<BTreeSet<String>>,
    loaded_at: Mutex<std::collections::BTreeMap<String, SystemTime>>,
    commits: Mutex<i64>,
    pipes: Mutex<Vec<(String, NewTask)>>,
    changes: Mutex<Vec<TaskChange>>,
    woken: Mutex<Vec<(String, String)>>,
}

fn insert_column(name: &str, t: &lakespace_sql::types::LakeSpaceType) -> InsertColumn {
    let field = arrow_field(name, t);
    InsertColumn {
        name: name.to_owned(),
        data_type: field.data_type().clone(),
        nullable: true,
        has_default: false,
        write_default: None,
        extension: Default::default(),
    }
}

impl Store {
    fn with_table(columns: &[(&str, &str)]) -> Self {
        let s = Self::default();
        *s.columns.lock().unwrap() = Some(
            columns
                .iter()
                .map(|(n, t)| {
                    let t = lakespace_sql::types::parse_type(
                        &mut sqlparser::parser::Parser::new(
                            &lakespace_sql::dialect::LakeSpaceDialect::new(),
                        )
                        .try_with_sql(t)
                        .unwrap(),
                    )
                    .unwrap();
                    insert_column(n, &t)
                })
                .collect(),
        );
        s
    }

    fn column_names(&self) -> Vec<String> {
        self.columns
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .map(|c| c.name.clone())
            .collect()
    }

    /// Each row, its columns joined by `|`, in table order of today.
    fn rows(&self) -> Vec<String> {
        let mut rows = text(&self.rows.lock().unwrap());
        rows.sort();
        rows
    }
}

#[async_trait]
impl TableWrite for Store {
    async fn record_load(&self, _: &str, _: &LoadRecord) -> Result<()> {
        Ok(())
    }

    async fn copy_target(&self, table: &TableReference) -> Result<Option<CopyTarget>> {
        assert_eq!(table.table(), "events");
        let Some(columns) = self.columns.lock().unwrap().clone() else {
            return Ok(None);
        };
        Ok(Some(CopyTarget {
            base: MergeBase {
                table_uuid: "u".into(),
                schema_id: columns.len() as i32,
                snapshot_id: Some(*self.commits.lock().unwrap()),
            },
            columns,
            loaded: self.loaded.lock().unwrap().clone(),
            loaded_at: self.loaded_at.lock().unwrap().clone(),
            complete: true,
            since: None,
        }))
    }

    async fn copy(
        &self,
        _: &TableReference,
        base: &MergeBase,
        rows: SendableRecordBatchStream,
        files: &LoadedFiles,
    ) -> Result<u64> {
        let batches: Vec<RecordBatch> = rows.try_collect().await.map_err(engine_error)?;
        // The rows are shaped to the table as it is now.
        let width = self.columns.lock().unwrap().as_ref().unwrap().len();
        assert_eq!(base.schema_id as usize, width);
        assert!(batches.iter().all(|b| b.num_columns() == width));
        *self.commits.lock().unwrap() += 1;
        let count = batches.iter().map(|b| b.num_rows() as u64).sum();
        self.rows.lock().unwrap().extend(batches);
        self.loaded_at.lock().unwrap().extend(
            files
                .keys()
                .into_iter()
                .map(|k| (k, SystemTime::UNIX_EPOCH)),
        );
        self.loaded.lock().unwrap().extend(files.keys());
        Ok(count)
    }

    async fn insert_target(&self, _: &TableReference) -> Result<Option<Vec<InsertColumn>>> {
        unreachable!()
    }

    async fn insert(
        &self,
        _: &TableReference,
        _: bool,
        _: SendableRecordBatchStream,
        _: &[lakespace_sql::plan::streams::ConsumedStream],
    ) -> Result<u64> {
        unreachable!()
    }
}

#[async_trait]
impl TableDdl for Store {
    async fn create_table(&self, table: &TableReference, definition: &NewTable) -> Result<Created> {
        assert_eq!(table.table(), "events");
        let mut columns = self.columns.lock().unwrap();
        if columns.is_some() {
            return Err(LakeSpaceError::new(ErrorCode::ObjectExists, "exists"));
        }
        *columns = Some(
            definition
                .columns
                .iter()
                .map(|c| insert_column(&c.name, &c.data_type))
                .collect(),
        );
        *self.created.lock().unwrap() = Some(definition.clone());
        Ok(Created::default())
    }

    async fn alter_table(&self, _: &TableReference, change: &TableChange) -> Result<()> {
        if let TableChange::SetDataType { column, to } = change {
            let mut columns = self.columns.lock().unwrap();
            let columns = columns.as_mut().unwrap();
            let i = columns.iter().position(|c| &c.name == column).unwrap();
            columns[i] = insert_column(column, to);
            let schema = Arc::new(arrow::datatypes::Schema::new(
                columns.iter().map(InsertColumn::field).collect::<Vec<_>>(),
            ));
            let rows = std::mem::take(&mut *self.rows.lock().unwrap());
            *self.rows.lock().unwrap() = rows
                .into_iter()
                .map(|b| {
                    let mut cols = b.columns().to_vec();
                    cols[i] = arrow::compute::cast(&cols[i], schema.field(i).data_type()).unwrap();
                    RecordBatch::try_new(schema.clone(), cols).unwrap()
                })
                .collect();
            self.added.lock().unwrap().push(format!("{column} {to}"));
            return Ok(());
        }
        let TableChange::AddColumn(c) = change else {
            unreachable!("{change:?}")
        };
        assert!(c.nullable && c.default.is_none());
        let mut columns = self.columns.lock().unwrap();
        let columns = columns.as_mut().unwrap();
        assert!(!columns.iter().any(|t| t.name.eq_ignore_ascii_case(&c.name)));
        columns.push(insert_column(&c.name, &c.data_type));
        // Rows written before read NULL there.
        let rows = std::mem::take(&mut *self.rows.lock().unwrap());
        let widened = rows
            .into_iter()
            .map(|b| {
                let mut cols = b.columns().to_vec();
                cols.push(arrow::array::new_null_array(
                    &arrow_field(&c.name, &c.data_type).data_type().clone(),
                    b.num_rows(),
                ));
                RecordBatch::try_new(
                    Arc::new(arrow::datatypes::Schema::new(
                        columns.iter().map(InsertColumn::field).collect::<Vec<_>>(),
                    )),
                    cols,
                )
                .unwrap()
            })
            .collect();
        *self.rows.lock().unwrap() = widened;
        self.added.lock().unwrap().push(c.name.clone());
        Ok(())
    }

    async fn drop_table(&self, _: &TableReference, _: bool) -> Result<()> {
        unreachable!()
    }

    async fn object_ids(&self, objects: &[TableReference]) -> Result<Vec<String>> {
        Ok(objects
            .iter()
            .map(|o| format!("id-{}", o.table()))
            .collect())
    }

    async fn create_task(
        &self,
        task: &TableReference,
        new: &NewTask,
        _: Option<&str>,
    ) -> Result<()> {
        self.pipes
            .lock()
            .unwrap()
            .push((task.to_string(), new.clone()));
        Ok(())
    }

    async fn task_status(
        &self,
        _: &str,
        task: Option<&TableReference>,
        kind: TaskKind,
    ) -> Result<Vec<TaskStatus>> {
        Ok(self
            .pipes
            .lock()
            .unwrap()
            .iter()
            .filter(|(name, new)| new.kind == kind && task.is_none_or(|t| t.to_string() == *name))
            .map(|(_, new)| TaskStatus {
                id: "pipe-1".into(),
                name: TableReference::full("sales", "public", "p"),
                owner_role: Some(new.run_role.clone()),
                owner_principal: new.owner_principal.clone(),
                run_role: new.run_role.clone(),
                state: TaskState::Suspended,
                schedule: None,
                condition: None,
                after: None,
                finalizer_of: None,
                overlap: new.overlap,
                retries: new.retries,
                timeout_seconds: None,
                definition: new.body[0].clone(),
                comment: new.comment.clone(),
                error_integration: None,
                created_at: None,
                next_run_at: None,
                last_run_state: None,
                last_run_at: None,
                last_scheduled_at: None,
            })
            .collect())
    }

    async fn wake_pipes(&self, database: &str, stage_id: &str) -> Result<u64> {
        self.woken
            .lock()
            .unwrap()
            .push((database.to_owned(), stage_id.to_owned()));
        Ok(1)
    }

    async fn alter_task(&self, _: &TableReference, id: &str, change: &TaskChange) -> Result<()> {
        assert_eq!(id, "pipe-1");
        self.changes.lock().unwrap().push(change.clone());
        Ok(())
    }
}

struct Fixture {
    store: Arc<Store>,
    files: Arc<Files>,
}

impl Fixture {
    fn new(store: Store) -> Self {
        Self {
            store: Arc::new(store),
            files: Arc::new(Files::default()),
        }
    }

    fn session(&self, role: &str) -> LakeSpaceSession {
        let mut s = LakeSpaceSession::new();
        s.set_policy_provider(Arc::new(Grants));
        s.set_user("alice");
        s.set_role(role);
        s.set_stages(Arc::new(Stages));
        s.set_stage_storage(self.files.clone());
        s.set_table_write(self.store.clone());
        s.set_table_ddl(self.store.clone());
        s
    }

    /// Runs `sql` as `loader`: the load's result rows and its notice. A
    /// statement that runs a query plans deeper than a test thread's stack
    /// in a debug build, so it runs on a thread of its own.
    async fn run(&self, sql: &str) -> Result<(Vec<String>, Option<String>)> {
        let mut s = self.session("loader");
        std::thread::scope(|scope| {
            std::thread::Builder::new()
                .stack_size(16 << 20)
                .spawn_scoped(scope, move || {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap();
                    let out = rt.block_on(s.execute(sql))?;
                    Ok((text(&out), s.notice()))
                })
                .unwrap()
                .join()
                .unwrap()
        })
    }
}

fn text(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = vec![];
    for b in batches {
        let formatters: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for row in 0..b.num_rows() {
            out.push(
                formatters
                    .iter()
                    .map(|f| f.value(row).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    out
}

const JSON_LOAD: &str = "copy into sales.public.events from @sales.public.landing/events \
                         format = (type = json) schema_evolution_mode = add_new_columns";

/// A missing table is made from the files: JSON columns as `VARCHAR` with
/// the rescued data column, owned by the creating role; a later file with
/// a new column adds it and loads in the same statement.
#[tokio::test]
async fn inference_creates_the_table_and_new_columns_are_added() {
    let f = Fixture::new(Store::default());
    f.files
        .put(
            "events/a.json",
            "{\"id\": 1, \"kind\": \"click\"}\n{\"id\": 2, \"kind\": \"view\"}\n",
            1,
        )
        .await;
    let (out, notice) = f.run(JSON_LOAD).await.unwrap();
    assert_eq!(out, ["events/a.json|LOADED|2|0|NULL"]);
    assert_eq!(
        notice.as_deref(),
        Some("table sales.public.events was created with 3 columns inferred from the files")
    );
    let created = f.store.created.lock().unwrap().clone().unwrap();
    assert_eq!(created.owner_role.as_deref(), Some("loader"));
    assert_eq!(
        created
            .columns
            .iter()
            .map(|c| format!("{} {}", c.name, c.data_type))
            .collect::<Vec<_>>(),
        ["id VARCHAR", "kind VARCHAR", "_rescued_data VARCHAR"]
    );
    assert_eq!(f.store.rows(), ["1|click|NULL", "2|view|NULL"]);

    // A new file with a new column: the table gains it, the file loads,
    // the loaded file is skipped.
    f.files
        .put(
            "events/b.json",
            "{\"id\": 3, \"kind\": \"click\", \"country\": \"ID\"}\n",
            2,
        )
        .await;
    let (out, notice) = f.run(JSON_LOAD).await.unwrap();
    assert_eq!(
        out,
        [
            "events/a.json|SKIPPED|0|0|already loaded",
            "events/b.json|LOADED|1|0|NULL"
        ]
    );
    assert_eq!(
        notice.as_deref(),
        Some("table sales.public.events gained 1 column: country")
    );
    assert_eq!(
        f.store.column_names(),
        ["id", "kind", "_rescued_data", "country"]
    );
    assert_eq!(
        f.store.rows(),
        ["1|click|NULL|NULL", "2|view|NULL|NULL", "3|click|NULL|ID"]
    );
}

/// `INFER_COLUMN_TYPES` and `SCHEMA_HINTS` type the columns; a value that
/// does not cast is kept in the rescued data column with its file, and
/// the row loads.
#[tokio::test]
async fn typed_inference_hints_and_rescued_values() {
    let f = Fixture::new(Store::default());
    f.files
        .put(
            "orders/a.csv",
            "order_id,amount,status\n1,10.50,open\n2,7.25,paid\n",
            1,
        )
        .await;
    f.files
        .put("orders/b.csv", "order_id,amount,status\nx,3.00,open\n", 2)
        .await;
    let sql = "copy into sales.public.events from @sales.public.landing/orders \
               format = (type = csv header = true) \
               schema_evolution_mode = add_new_columns infer_column_types = true \
               schema_hints = 'amount DECIMAL(10,2), note VARCHAR'";
    let (out, _) = f.run(sql).await.unwrap();
    assert_eq!(
        out,
        [
            "orders/a.csv|LOADED|2|0|NULL",
            "orders/b.csv|LOADED|1|0|NULL"
        ]
    );
    let created = f.store.created.lock().unwrap().clone().unwrap();
    assert_eq!(
        created
            .columns
            .iter()
            .map(|c| format!("{} {}", c.name, c.data_type))
            .collect::<Vec<_>>(),
        [
            "order_id BIGINT",
            "amount DECIMAL(10,2)",
            "status VARCHAR",
            "note VARCHAR",
            "_rescued_data VARCHAR"
        ]
    );
    assert_eq!(
        f.store.rows(),
        [
            "1|10.50|open|NULL|NULL",
            "2|7.25|paid|NULL|NULL",
            "NULL|3.00|open|NULL|{\"_file_path\":\"orders/b.csv\",\"order_id\":\"x\"}"
        ]
    );
}

/// `RESCUE` keeps a column the table lacks in the rescued data column and
/// adds the rescued data column itself; `NONE` leaves the column out.
#[tokio::test]
async fn rescue_and_none_leave_the_table_as_it_is() {
    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.files
        .put("events/a.json", "{\"id\": 1, \"extra\": 5}\n", 1)
        .await;
    let (out, notice) = f
        .run(
            "copy into sales.public.events from @sales.public.landing/events \
             format = (type = json) schema_evolution_mode = rescue",
        )
        .await
        .unwrap();
    assert_eq!(out, ["events/a.json|LOADED|1|0|NULL"]);
    assert_eq!(
        notice.as_deref(),
        Some("table sales.public.events gained 1 column: _rescued_data")
    );
    assert_eq!(f.store.column_names(), ["id", "_rescued_data"]);
    assert_eq!(
        f.store.rows(),
        ["1|{\"_file_path\":\"events/a.json\",\"extra\":5}"]
    );

    f.files
        .put("events/b.json", "{\"id\": 2, \"extra\": 6}\n", 2)
        .await;
    f.run(
        "copy into sales.public.events from @sales.public.landing/events \
         format = (type = json) schema_evolution_mode = none",
    )
    .await
    .unwrap();
    // NONE without RESCUED_DATA_COLUMN rescues nothing.
    assert_eq!(
        f.store.rows(),
        ["1|{\"_file_path\":\"events/a.json\",\"extra\":5}", "2|NULL"]
    );
}

/// `FAIL_ON_NEW_COLUMNS` fails a file with a column the table lacks: the
/// statement under `ON_ERROR = ABORT`, the file alone under `SKIP_FILE`,
/// which a later load tries again.
#[tokio::test]
async fn fail_on_new_columns_fails_the_file() {
    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.files.put("events/a.json", "{\"id\": 1}\n", 1).await;
    f.files
        .put("events/b.json", "{\"id\": 2, \"extra\": 6}\n", 2)
        .await;
    let sql = "copy into sales.public.events from @sales.public.landing/events \
               format = (type = json) schema_evolution_mode = fail_on_new_columns";
    let e = f.run(sql).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::TypeMismatch, "{e:?}");
    assert!(e.message.contains("extra"), "{}", e.message);
    assert!(f.store.rows().is_empty());

    let (out, _) = f.run(&format!("{sql} on_error = skip_file")).await.unwrap();
    assert_eq!(out[0], "events/a.json|LOADED|1|0|NULL");
    assert!(
        out[1].starts_with("events/b.json|LOAD_FAILED|0|0|file events/b.json has columns"),
        "{out:?}"
    );
    assert_eq!(f.store.rows(), ["1"]);
    assert!(f.store.added.lock().unwrap().is_empty());
}

/// `INCLUDE_METADATA` fills the file's path and modification time; a
/// backlog loads `MAX_FILES_PER_RUN` files at a time, oldest first.
#[tokio::test]
async fn metadata_and_a_backlog_over_several_loads() {
    let f = Fixture::new(Store::default());
    f.files.put("events/c.json", "{\"id\": 3}\n", 3).await;
    f.files.put("events/a.json", "{\"id\": 1}\n", 1).await;
    f.files.put("events/b.json", "{\"id\": 2}\n", 2).await;
    let sql = "copy into sales.public.events from @sales.public.landing/events \
               format = (type = json) schema_evolution_mode = none \
               infer_column_types = true include_metadata = true max_files_per_run = 2";
    let (out, notice) = f.run(sql).await.unwrap();
    assert_eq!(
        out,
        [
            "events/a.json|LOADED|1|0|NULL",
            "events/b.json|LOADED|1|0|NULL"
        ]
    );
    assert_eq!(
        notice.as_deref(),
        Some("1 more file wait for the next load (MAX_FILES_PER_RUN = 2)")
    );
    assert_eq!(
        f.store.column_names(),
        ["id", "_file_path", "_file_modified"]
    );
    assert_eq!(
        f.store.rows(),
        [
            "1|events/a.json|1970-01-01T00:01:00Z",
            "2|events/b.json|1970-01-01T00:02:00Z"
        ]
    );
    let (out, _) = f.run(sql).await.unwrap();
    assert_eq!(out.last().unwrap(), "events/c.json|LOADED|1|0|NULL");
    assert_eq!(f.store.rows().len(), 3);
}

/// Options that do not go together, and Auto Loader options without
/// `SCHEMA_EVOLUTION_MODE`, are refused before any file is read.
#[tokio::test]
async fn options_that_do_not_go_together_are_refused() {
    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.files.put("events/a.csv", "id\n1\n", 1).await;
    let base = "copy into sales.public.events from @sales.public.landing/events \
                format = (type = json)";
    for (extra, code, text) in [
        (
            "schema_hints = 'id BIGINT'",
            ErrorCode::InvalidProperty,
            "SCHEMA_HINTS needs SCHEMA_EVOLUTION_MODE",
        ),
        (
            "schema_evolution_mode = rescue match_by_name = false",
            ErrorCode::PropertyConflict,
            "MATCH_BY_NAME = FALSE",
        ),
        (
            "schema_evolution_mode = rescue schema_hints = 'id BIGINT, id INT'",
            ErrorCode::PropertyConflict,
            "names column id twice",
        ),
        (
            "schema_evolution_mode = rescue schema_hints = 'id'",
            ErrorCode::InvalidProperty,
            "",
        ),
        (
            "max_files_per_run = 0",
            ErrorCode::InvalidProperty,
            "MAX_FILES_PER_RUN is a number from 1 to 1000",
        ),
    ] {
        let e = f.run(&format!("{base} {extra}")).await.unwrap_err();
        assert_eq!(e.code, code, "{extra}: {e:?}");
        assert!(e.message.contains(text), "{extra}: {}", e.message);
    }
    let e = f
        .run(
            "copy into sales.public.events from @sales.public.landing/events \
             format = (type = csv) schema_evolution_mode = rescue",
        )
        .await
        .unwrap_err();
    assert!(e.message.contains("HEADER = TRUE"), "{}", e.message);
    let e = f
        .run(
            "copy into sales.public.events (id) from @sales.public.landing/events \
             format = (type = json) schema_evolution_mode = rescue",
        )
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{e:?}");
}

/// Creating the table needs `CREATE` on the schema, and adding columns
/// `ALTER` on the table; a role without them loads nothing.
#[tokio::test]
async fn creating_and_evolving_need_their_privileges() {
    let f = Fixture::new(Store::default());
    f.files.put("events/a.json", "{\"id\": 1}\n", 1).await;
    let mut s = f.session("inserter");
    let e = s.execute(JSON_LOAD).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e:?}");
    assert!(f.store.columns.lock().unwrap().is_none());

    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.files
        .put("events/a.json", "{\"id\": 1, \"extra\": 2}\n", 1)
        .await;
    let mut s = f.session("inserter");
    let e = s.execute(JSON_LOAD).await.unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e:?}");
    assert!(f.store.rows().is_empty());
}

/// A pipe with Auto Loader options creates its table at `CREATE`, loads a
/// backlog 1000 files at a time unless told otherwise, and takes a
/// `SCHEDULE`, which `ALTER PIPE ... SET` changes.
#[tokio::test]
async fn an_auto_loader_pipe_creates_its_table_and_takes_a_schedule() {
    let f = Fixture::new(Store::default());
    f.files
        .put("events/a.json", "{\"id\": 1, \"kind\": \"click\"}\n", 1)
        .await;
    let mut s = f.session("loader");
    s.execute(
        "create pipe sales.public.p schedule = every 30 seconds \
         as copy into sales.public.events from @sales.public.landing/events \
         format = (type = json) schema_evolution_mode = add_new_columns",
    )
    .await
    .unwrap();
    assert_eq!(f.store.column_names(), ["id", "kind", "_rescued_data"]);
    let (_, new) = f.store.pipes.lock().unwrap()[0].clone();
    assert_eq!(
        new.schedule,
        Some(Schedule::every(Duration::from_secs(30)).unwrap())
    );
    let body = new.body[0].to_ascii_lowercase();
    assert!(
        body.contains("schema_evolution_mode = add_new_columns"),
        "{body}"
    );
    assert!(body.contains("max_files_per_run = 1000"), "{body}");
    assert!(body.contains("on_error = skip_file"), "{body}");

    // The recorded load runs as written.
    let (out, _) = f.run(&new.body[0]).await.unwrap();
    assert_eq!(out, ["events/a.json|LOADED|1|0|NULL"]);

    s.execute("alter pipe sales.public.p set schedule = every 5 minutes comment = 'events'")
        .await
        .unwrap();
    let changes = f.store.changes.lock().unwrap().clone();
    let [TaskChange::Set(set)] = changes.as_slice() else {
        panic!("{changes:?}")
    };
    assert_eq!(
        set.schedule,
        Some(Some(Schedule::every(Duration::from_secs(300)).unwrap()))
    );
    assert_eq!(set.comment, Some(Some("events".into())));

    // Without files or hints there is nothing to infer from.
    let empty = Fixture::new(Store::default());
    let e = empty
        .session("loader")
        .execute(
            "create pipe sales.public.p as copy into sales.public.events \
             from @sales.public.landing/events format = (type = json) \
             schema_evolution_mode = add_new_columns",
        )
        .await
        .unwrap_err();
    assert_eq!(e.code, ErrorCode::ObjectNotFound, "{e:?}");
    assert!(e.message.contains("no file to infer"), "{}", e.message);
}

impl Files {
    fn paths(&self) -> Vec<String> {
        let mut p: Vec<String> = self
            .files
            .lock()
            .unwrap()
            .iter()
            .map(|f| f.path.clone())
            .collect();
        p.sort();
        p
    }
}

const NONE_LOAD: &str = "copy into sales.public.events from @sales.public.landing/events \
                         format = (type = json) schema_evolution_mode = none";

/// `CLEAN_SOURCE = DELETE` removes the files the table loaded once their
/// retention has passed, at the next load, and says so in their note; a
/// file still within its retention stays.
#[tokio::test]
async fn clean_source_deletes_loaded_files_after_their_retention() {
    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.files.put("events/a.json", "{\"id\": 1}\n", 1).await;
    f.files.put("other/keep.json", "{\"id\": 9}\n", 1).await;
    let clean = format!("{NONE_LOAD} clean_source = delete");
    // The first load loads a.json; nothing was loaded before, so nothing goes.
    let (out, _) = f.run(&clean).await.unwrap();
    assert_eq!(out, ["events/a.json|LOADED|1|0|NULL"]);
    assert_eq!(f.files.paths(), ["events/a.json", "other/keep.json"]);

    // Within a long retention it stays.
    f.run(&format!("{clean} clean_source_retention = 100000 days"))
        .await
        .unwrap();
    assert_eq!(f.files.paths(), ["events/a.json", "other/keep.json"]);

    // Its retention has passed (the store dates every load at 1970).
    f.files.put("events/b.json", "{\"id\": 2}\n", 2).await;
    let (out, _) = f.run(&clean).await.unwrap();
    assert_eq!(
        out,
        [
            "events/a.json|SKIPPED|0|0|already loaded; deleted",
            "events/b.json|LOADED|1|0|NULL"
        ]
    );
    // b.json loaded in this statement waits for the next one.
    assert_eq!(f.files.paths(), ["events/b.json", "other/keep.json"]);
    assert_eq!(f.store.rows(), ["1", "2"]);
}

/// `CLEAN_SOURCE = MOVE` moves a loaded file to a folder outside the one
/// the load reads, keeping its path below the folder; the options are
/// checked before any file is read, and need `WRITE` on the stage.
#[tokio::test]
async fn clean_source_moves_files_out_of_the_load() {
    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.files.put("events/2026/a.json", "{\"id\": 1}\n", 1).await;
    f.run(NONE_LOAD).await.unwrap();
    let (out, _) = f
        .run(&format!(
            "{NONE_LOAD} clean_source = move clean_source_move_to = 'archive/events'"
        ))
        .await
        .unwrap();
    assert_eq!(
        out,
        ["events/2026/a.json|SKIPPED|0|0|already loaded; moved to archive/events/2026/a.json"]
    );
    // The move wrote the file's bytes under the new path.
    let moved = f
        .files
        .store
        .get(&Path::from("stages/stage-1/archive/events/2026/a.json"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(moved.as_ref(), b"{\"id\": 1}\n");
    assert!(
        f.files
            .store
            .get(&Path::from("stages/stage-1/events/2026/a.json"))
            .await
            .is_err()
    );

    let base = "copy into sales.public.events from @sales.public.landing/events \
                format = (type = json)";
    for (extra, text) in [
        ("clean_source = move", "needs CLEAN_SOURCE_MOVE_TO"),
        (
            "clean_source_move_to = 'x'",
            "goes with CLEAN_SOURCE = MOVE",
        ),
        (
            "clean_source_retention = 1 days",
            "goes with CLEAN_SOURCE = DELETE or MOVE",
        ),
        (
            "clean_source = move clean_source_move_to = 'events/done'",
            "is inside the folder events",
        ),
    ] {
        let e = f.run(&format!("{base} {extra}")).await.unwrap_err();
        assert_eq!(e.code, ErrorCode::InvalidProperty, "{extra}: {e:?}");
        assert!(e.message.contains(text), "{extra}: {}", e.message);
    }
    let e = f
        .run(
            "copy into sales.public.events from @sales.public.landing format = (type = json) \
             clean_source = move clean_source_move_to = 'archive'",
        )
        .await
        .unwrap_err();
    assert!(
        e.message.contains("needs the load to read a folder"),
        "{}",
        e.message
    );
    // A role that may only read the stage cannot clean it.
    let e = f
        .session("inserter")
        .execute(&format!("{base} clean_source = delete"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            e.code,
            ErrorCode::PermissionDenied | ErrorCode::ObjectNotFound
        ),
        "{e:?}"
    );
}

/// `ADD_NEW_COLUMNS_WITH_TYPE_WIDENING` promotes a column whose files give
/// a wider type in place, and the file loads in the same statement.
#[tokio::test]
async fn type_widening_promotes_a_column_in_place() {
    let f = Fixture::new(Store::with_table(&[("id", "INT"), ("price", "REAL")]));
    f.files
        .put("events/a.json", "{\"id\": 5000000000, \"price\": 1.5}\n", 1)
        .await;
    let (out, notice) = f
        .run(
            "copy into sales.public.events from @sales.public.landing/events \
             format = (type = json) infer_column_types = true \
             schema_evolution_mode = add_new_columns_with_type_widening",
        )
        .await
        .unwrap();
    assert_eq!(out, ["events/a.json|LOADED|1|0|NULL"]);
    let notice = notice.unwrap();
    assert!(
        notice.contains("widened id to BIGINT, price to DOUBLE"),
        "{notice}"
    );
    assert_eq!(f.store.rows(), ["5000000000|1.5|NULL"]);
}

/// Hive-style folders (`name=value`) below the load's folder become
/// columns of a table made from the files, typed with
/// `INFER_COLUMN_TYPES`; a later load fills the ones the table has, and
/// `PARTITION_COLUMNS` adds a new one.
#[tokio::test]
async fn partition_columns_come_from_the_path() {
    let f = Fixture::new(Store::default());
    f.files
        .put(
            "events/event_date=2026-12-28/region=ID/a.json",
            "{\"id\": 1}\n",
            1,
        )
        .await;
    let load = "copy into sales.public.events from @sales.public.landing/events \
                format = (type = json) infer_column_types = true \
                schema_evolution_mode = add_new_columns";
    f.run(load).await.unwrap();
    let created = f.store.created.lock().unwrap().clone().unwrap();
    assert_eq!(
        created
            .columns
            .iter()
            .map(|c| format!("{} {}", c.name, c.data_type))
            .collect::<Vec<_>>(),
        [
            "id BIGINT",
            "event_date DATE",
            "region VARCHAR",
            "_rescued_data VARCHAR"
        ]
    );
    assert_eq!(f.store.rows(), ["1|2026-12-28|ID|NULL"]);

    // A new folder level is filled only when PARTITION_COLUMNS names it.
    f.files
        .put(
            "events/event_date=2026-12-29/region=SG/hour=07/b.json",
            "{\"id\": 2}\n",
            2,
        )
        .await;
    f.run(load).await.unwrap();
    assert_eq!(
        f.store.column_names(),
        ["id", "event_date", "region", "_rescued_data"]
    );
    f.files
        .put(
            "events/event_date=2026-12-29/region=SG/hour=08/c.json",
            "{\"id\": 3}\n",
            3,
        )
        .await;
    f.run(&format!("{load} partition_columns = ('hour')"))
        .await
        .unwrap();
    assert_eq!(
        f.store.column_names(),
        ["id", "event_date", "region", "_rescued_data", "hour"]
    );
    assert_eq!(
        f.store.rows(),
        [
            "1|2026-12-28|ID|NULL|NULL",
            "2|2026-12-29|SG|NULL|NULL",
            "3|2026-12-29|SG|NULL|08"
        ]
    );
}

/// File notification: a file written to a stage through LakeSpace wakes
/// the pipes that load from it.
#[tokio::test]
async fn writing_to_a_stage_wakes_its_pipes() {
    let f = Fixture::new(Store::with_table(&[("id", "BIGINT")]));
    f.run("copy into @sales.public.landing/events/ from (select 1 as id) format = (type = json)")
        .await
        .unwrap();
    assert_eq!(
        *f.store.woken.lock().unwrap(),
        [("sales".to_owned(), "stage-1".to_owned())]
    );
    // A Hive-style folder in the stage path, as the docs write one.
    use datafusion::object_store::ObjectStore as _;
    f.run(
        "copy into @sales.public.landing/sales/region=ID/ from (select 1 as id) \
         format = (type = json)",
    )
    .await
    .unwrap();
    let written = f
        .files
        .store
        .list(Some(&Path::from("stages/stage-1/sales")));
    let written: Vec<_> = futures::StreamExt::collect::<Vec<_>>(written).await;
    assert_eq!(written.len(), 1);
    assert!(
        written[0]
            .as_ref()
            .unwrap()
            .location
            .as_ref()
            .starts_with("stages/stage-1/sales/region=ID/"),
        "{written:?}"
    );
    f.store.woken.lock().unwrap().pop();
    // A query without rows writes no file and wakes nothing.
    f.run(
        "copy into @sales.public.landing/events/ from (select 1 as id where false) \
         format = (type = json)",
    )
    .await
    .unwrap();
    assert_eq!(f.store.woken.lock().unwrap().len(), 1);
}
