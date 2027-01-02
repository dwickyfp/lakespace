//! Queries answered from a dynamic table (grammar/query.md §2.8,
//! NSQL-QRY-021).
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use datafusion::catalog::TableProvider;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::prelude::{col, lit};
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::ddl::{Created, NewTable, TableDdl};
use lakespace_sql::plan::materialized::{PublishedTable, SourceAccess, SourceRead};
use lakespace_sql::plan::policy::{PolicyProvider, TablePolicy};
use lakespace_sql::plan::rewrite::{BoundRead, canonical_definition};
use lakespace_sql::{ErrorCode, LakeSpaceError};

const DEFINITION: &str = "SELECT region, SUM(amount) AS total FROM orders GROUP BY region";

#[derive(Debug)]
struct Policies;

impl PolicyProvider for Policies {
    fn table_policy(
        &self,
        _table: &TableReference,
        role: &str,
    ) -> lakespace_sql::error::Result<TablePolicy> {
        Ok(TablePolicy {
            row_filter: (role == "filtered").then(|| col("amount").gt(lit(10i64))),
            ..Default::default()
        })
    }
    fn dynamic_table_policy(
        &self,
        _table: &TableReference,
        role: &str,
    ) -> lakespace_sql::error::Result<TablePolicy> {
        match role {
            "no_grant" => Err(LakeSpaceError::new(ErrorCode::PermissionDenied, "no grant")),
            "masked" => Ok(TablePolicy {
                column_masks: vec![("total".into(), lit(0i64))],
                ..Default::default()
            }),
            _ => Ok(TablePolicy::default()),
        }
    }
    fn may_activate(&self, _: &str, _: &str) -> lakespace_sql::error::Result<bool> {
        Ok(true)
    }
    fn revision(&self) -> lakespace_sql::error::Result<String> {
        Ok("1".into())
    }
}

/// `orders` is bound to snapshot `snapshot` of table `u1`.
#[derive(Debug)]
struct Catalog {
    orders: Arc<MemTable>,
    snapshot: AtomicI64,
}

#[async_trait]
impl TableDdl for Catalog {
    async fn create_table(
        &self,
        _: &TableReference,
        _: &NewTable,
    ) -> lakespace_sql::error::Result<Created> {
        Err(LakeSpaceError::new(
            ErrorCode::FeatureUnsupported,
            "no DDL here",
        ))
    }
    async fn alter_table(
        &self,
        _: &TableReference,
        _: &lakespace_sql::plan::ddl::TableChange,
    ) -> lakespace_sql::error::Result<()> {
        Err(LakeSpaceError::new(
            ErrorCode::FeatureUnsupported,
            "no DDL here",
        ))
    }
    async fn drop_table(&self, _: &TableReference, _: bool) -> lakespace_sql::error::Result<()> {
        Err(LakeSpaceError::new(
            ErrorCode::FeatureUnsupported,
            "no DDL here",
        ))
    }
    async fn materializations(
        &self,
        _database: &str,
    ) -> lakespace_sql::error::Result<Arc<HashMap<String, TableReference>>> {
        let sources = BTreeMap::from([("orders".to_owned(), full("orders"))]);
        let key = canonical_definition(DEFINITION, &sources).unwrap();
        Ok(Arc::new(HashMap::from([(key, full("totals"))])))
    }
    fn bound_read(&self, provider: &dyn TableProvider) -> Option<BoundRead> {
        let table = provider.downcast_ref::<MemTable>()?;
        std::ptr::eq(table, self.orders.as_ref()).then(|| BoundRead {
            table_uuid: "u1".into(),
            snapshot_id: self.snapshot.load(Ordering::Acquire),
            data_snapshot_id: 0,
            schema_id: 0,
        })
    }
}

fn full(name: &str) -> TableReference {
    TableReference::full("lakespace", "public", name)
}

async fn rows(session: &mut LakeSpaceSession, sql: &str) -> Vec<String> {
    let batches = session.execute(sql).await.unwrap();
    let mut out = vec![];
    for b in &batches {
        for i in 0..b.num_rows() {
            let cell = |c: usize| array_value_to_string(b.column(c), i).unwrap();
            out.push(format!("{}|{}", cell(0), cell(1)));
        }
    }
    out.sort();
    out
}

/// Runs `body` on a thread with enough stack for unoptimized DataFusion.
fn on_large_stack<F>(body: impl FnOnce() -> F + Send + 'static)
where
    F: std::future::Future<Output = ()>,
{
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(body());
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn nsql_qry_021_a_definition_is_answered_from_its_current_dynamic_table() {
    on_large_stack(answered);
}

async fn answered() {
    let mut session = LakeSpaceSession::new();
    session.set_user("alice");
    session.set_role("builder");
    session.set_policy_provider(Arc::new(Policies));
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, true),
        Field::new("amount", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["north", "north", "south"])),
            Arc::new(Int64Array::from(vec![10, 20, 5])),
        ],
    )
    .unwrap();
    let orders = Arc::new(MemTable::try_new(schema.clone(), vec![vec![batch]]).unwrap());
    session
        .context()
        .register_table("orders", orders.clone())
        .unwrap();
    let digest = session
        .source_policy_digest(&full("orders"), &schema, false)
        .await
        .unwrap();
    // The stored rows differ from the source's answer, so a read of them shows.
    let stored = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, true),
        Field::new("total", DataType::Int64, true),
    ]));
    let kept = RecordBatch::try_new(
        stored.clone(),
        vec![
            Arc::new(StringArray::from(vec!["stored"])),
            Arc::new(Int64Array::from(vec![999])),
        ],
    )
    .unwrap();
    let published = PublishedTable::new(
        Arc::new(MemTable::try_new(stored, vec![vec![kept]]).unwrap()),
        vec![SourceAccess {
            name: full("orders"),
            schema: schema.clone(),
            digest,
            dynamic: false,
            read: Some(SourceRead {
                table_uuid: "u1".into(),
                snapshot_id: Some(7),
                schema_id: 0,
            }),
        }],
    );
    session
        .context()
        .register_table("totals", Arc::new(published))
        .unwrap();
    let catalog = Arc::new(Catalog {
        orders,
        snapshot: AtomicI64::new(7),
    });
    session.set_table_ddl(catalog.clone());

    let answer = ["stored|999"];
    let source = ["north|30", "south|5"];
    assert_eq!(rows(&mut session, DEFINITION).await, answer);
    // Written in other case and spacing, and with the table's schema.
    assert_eq!(
        rows(
            &mut session,
            "select region,sum(amount) as total\nfrom public.orders group by region"
        )
        .await,
        answer
    );
    // Another query, an ordered one, and one limited: the source.
    let other = "SELECT region, SUM(amount) AS total FROM orders WHERE amount > 0 GROUP BY region";
    assert_eq!(rows(&mut session, other).await, source);
    assert_eq!(
        rows(&mut session, &format!("{DEFINITION} ORDER BY region")).await,
        source
    );
    // A newer snapshot of the source than the one the table was computed from.
    catalog.snapshot.store(8, Ordering::Release);
    assert_eq!(rows(&mut session, DEFINITION).await, source);
    catalog.snapshot.store(7, Ordering::Release);
    assert_eq!(rows(&mut session, DEFINITION).await, answer);
    // Another row filter on the source, no grant on the table, or a mask of
    // the table's own: the source, under the role's policy.
    session.set_role("filtered");
    assert_eq!(rows(&mut session, DEFINITION).await, ["north|20"]);
    session.set_role("no_grant");
    assert_eq!(rows(&mut session, DEFINITION).await, source);
    session.set_role("masked");
    assert_eq!(rows(&mut session, DEFINITION).await, source);
    session.set_role("builder");
    assert_eq!(rows(&mut session, DEFINITION).await, answer);
}
