//! `MERGE WITH SCHEMA EVOLUTION` (grammar/dml.md §4): the source columns an
//! `ALL BY NAME` clause names and the target lacks are added, as `ALTER
//! TABLE ... ADD COLUMN` adds them, before the write binds.

use lakespace_sql::LakeSpaceParser;
use lakespace_sql::plan::ddl::{Created, NewTable, TableChange, TableDdl};

use super::{
    Arc, DataType, Grants, InsertColumn, LakeSpaceSession, MergeBase, MergeTarget, Mutex, Result,
    TableReference, TableWrite, async_trait, src, t_columns, t_read,
};
use lakespace_sql::ErrorCode;
use lakespace_sql::plan::merge::BoundMerge;

const EVOLVING: &str = "merge with schema evolution into t dst using (
    select cast(1 as bigint) as id, name, salary, dept from src
) s on dst.id = s.id
when matched then update all by name
when not matched then insert all by name";

/// `t` whose columns grow as `ALTER TABLE ... ADD COLUMN` adds them.
#[derive(Debug)]
struct Evolving {
    columns: Mutex<Vec<InsertColumn>>,
    altered: Mutex<Vec<String>>,
    merges: Mutex<Vec<BoundMerge>>,
}

impl Default for Evolving {
    fn default() -> Self {
        Self {
            columns: Mutex::new(t_columns()),
            altered: Mutex::default(),
            merges: Mutex::default(),
        }
    }
}

#[async_trait]
impl TableWrite for Evolving {
    async fn insert_target(&self, table: &TableReference) -> Result<Option<Vec<InsertColumn>>> {
        Ok((table.table() == "t").then(|| self.columns.lock().unwrap().clone()))
    }

    async fn merge_target(&self, table: &TableReference) -> Result<Option<MergeTarget>> {
        Ok(self.insert_target(table).await?.map(|columns| MergeTarget {
            columns,
            base: MergeBase {
                table_uuid: "t-uuid".into(),
                schema_id: 3,
                snapshot_id: Some(7),
            },
        }))
    }

    async fn insert(
        &self,
        _: &TableReference,
        _: bool,
        _: datafusion::execution::SendableRecordBatchStream,
        _: &[lakespace_sql::plan::streams::ConsumedStream],
    ) -> Result<u64> {
        unreachable!("MERGE inserts through merge")
    }

    async fn merge(&self, _: &TableReference, merge: BoundMerge) -> Result<u64> {
        self.merges.lock().unwrap().push(merge);
        Ok(3)
    }
}

#[async_trait]
impl TableDdl for Evolving {
    async fn create_table(&self, _: &TableReference, _: &NewTable) -> Result<Created> {
        unreachable!("MERGE creates no table")
    }

    async fn alter_table(&self, table: &TableReference, change: &TableChange) -> Result<()> {
        let TableChange::AddColumn(column) = change else {
            panic!("unexpected change {change:?}")
        };
        self.altered
            .lock()
            .unwrap()
            .push(format!("{table} {} {:?}", column.name, column.data_type));
        let data_type = match column.name.as_str() {
            "salary" => DataType::Int32,
            _ => DataType::Utf8,
        };
        self.columns.lock().unwrap().push(InsertColumn {
            name: column.name.clone(),
            data_type,
            nullable: column.nullable,
            has_default: false,
            write_default: None,
            extension: Default::default(),
        });
        Ok(())
    }

    async fn drop_table(&self, _: &TableReference, _: bool) -> Result<()> {
        unreachable!("MERGE drops no table")
    }
}

fn run(store: &Arc<Evolving>, role: &str, sqls: &[&str]) -> Result<()> {
    let (store, role) = (store.clone(), role.to_owned());
    let sqls: Vec<String> = sqls.iter().map(|s| s.to_string()).collect();
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut s = LakeSpaceSession::new();
            s.context().register_table("src", src()).unwrap();
            s.context().register_table("t", t_read()).unwrap();
            s.set_policy_provider(Arc::new(Grants));
            s.set_role(&role);
            s.set_table_write(store.clone());
            s.set_table_ddl(store);
            for sql in &sqls {
                rt.block_on(s.execute(sql))?;
            }
            Ok(())
        })
        .unwrap()
        .join()
        .unwrap()
}

#[test]
fn schema_evolution_parses_and_writes_back_as_written() {
    let parser = LakeSpaceParser::new();
    let parsed = parser.parse_one(EVOLVING).unwrap();
    assert!(parsed.evolves_schema());
    let sql = parsed.to_sql();
    assert!(
        sql.starts_with("MERGE WITH SCHEMA EVOLUTION INTO t"),
        "{sql}"
    );
    let again = parser.parse_one(&sql).unwrap();
    assert!(again.evolves_schema());
    assert_eq!(again.statement, parsed.statement);
    assert!(
        !parser
            .parse_one("merge into t using s on t.k = s.k when matched then delete")
            .unwrap()
            .evolves_schema()
    );
}

#[test]
fn the_missing_source_columns_are_added_before_the_write() {
    let store = Arc::new(Evolving::default());
    run(&store, "owner", &[EVOLVING]).unwrap();
    assert_eq!(
        *store.altered.lock().unwrap(),
        [
            "lakespace.public.t salary Int",
            "lakespace.public.t dept Varchar(None)"
        ]
    );
    let merges = store.merges.lock().unwrap();
    let [request] = merges.as_slice() else {
        panic!("expected one write, got {}", merges.len())
    };
    let names: Vec<String> = request.source[0]
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    for column in ["id", "name", "qty", "salary", "dept"] {
        assert!(names.iter().any(|n| n == column), "{column}: {names:?}");
    }
    // A second run finds the columns and adds nothing.
    drop(merges);
    run(&store, "owner", &[EVOLVING]).unwrap();
    assert_eq!(store.altered.lock().unwrap().len(), 2);
}

#[test]
fn schema_evolution_refusals_change_nothing() {
    // Adding a column takes the ALTER privilege: a role that may only
    // merge is refused before any column is added.
    let store = Arc::new(Evolving::default());
    let e = run(&store, "merger", &[EVOLVING]).unwrap_err();
    assert_eq!(e.code, ErrorCode::PermissionDenied, "{e}");
    assert!(store.altered.lock().unwrap().is_empty());
    assert!(store.merges.lock().unwrap().is_empty());
    // Without an ALL BY NAME clause there is nothing to evolve.
    let e = run(
        &store,
        "owner",
        &[
            "merge with schema evolution into t using src s on t.name = s.name \
           when matched then delete",
        ],
    )
    .unwrap_err();
    assert_eq!(e.code, ErrorCode::SyntaxError, "{e}");
    assert!(store.altered.lock().unwrap().is_empty());
}
