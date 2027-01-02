//! NSQL-QRY-019 Semantic model binding, relational expansion and invoker policies.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Instant;

use arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow::util::display::array_value_to_string;
use async_trait::async_trait;
use datafusion::common::TableReference;
use datafusion::datasource::MemTable;
use datafusion::prelude::{col, lit};
use lakespace_sql::error::Result;
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::ddl::{Created, NewTable, TableChange, TableDdl};
use lakespace_sql::plan::policy::{PolicyProvider, Privilege, Securable, TablePolicy};
use lakespace_sql::plan::semantic::{SemanticModel, SemanticResolver};
use lakespace_sql::{ErrorCode, LakeSpaceError, LakeSpaceParser};
use serde_json::json;

struct Resolver {
    model: Mutex<SemanticModel>,
    calls: AtomicUsize,
}

#[async_trait]
impl SemanticResolver for Resolver {
    async fn resolve(
        &self,
        user: &str,
        role: &str,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Result<SemanticModel> {
        assert_eq!(
            (user, database, schema, name),
            ("alice", "lakespace", "public", "sales")
        );
        assert!(matches!(role, "analyst" | "masked" | "denied"));
        self.calls.fetch_add(1, Ordering::Relaxed);
        Ok(self.model.lock().unwrap().clone())
    }
}

#[derive(Debug)]
struct Catalog;

#[async_trait]
impl TableDdl for Catalog {
    async fn create_table(&self, _: &TableReference, _: &NewTable) -> Result<Created> {
        unreachable!()
    }
    async fn alter_table(&self, _: &TableReference, _: &TableChange) -> Result<()> {
        unreachable!()
    }
    async fn drop_table(&self, _: &TableReference, _: bool) -> Result<()> {
        unreachable!()
    }
    async fn object_ids(&self, sources: &[TableReference]) -> Result<Vec<String>> {
        Ok(sources
            .iter()
            .map(|t| format!("id-{}", t.table()))
            .collect())
    }
}

impl PolicyProvider for Catalog {
    fn table_policy(&self, table: &TableReference, role: &str) -> Result<TablePolicy> {
        match (table.table(), role) {
            ("customers", "denied") => Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "access denied",
            )),
            ("orders", "masked") => Ok(TablePolicy {
                row_filter: Some(col("cust_id").eq(lit(1_i32))),
                column_masks: vec![("amount".into(), lit(7_i32))],
                bound: vec![],
            }),
            _ => Ok(TablePolicy::default()),
        }
    }
    fn may(&self, _: &str, privilege: Privilege, object: &Securable) -> Result<bool> {
        Ok(privilege == Privilege::Usage
            && !matches!(object, Securable::Schema {schema, ..} if schema == "closed"))
    }
    fn may_activate(&self, _: &str, _: &str) -> Result<bool> {
        Ok(false)
    }
    fn revision(&self) -> Result<String> {
        Ok("revision".into())
    }
}

fn session() -> (LakeSpaceSession, Arc<Resolver>) {
    let model = serde_json::from_value(json!({
        "view_id": "sales-id", "version": 1, "fingerprint": "a".repeat(64),
        "datasets": [
            {"name":"orders", "source":"lakespace.public.orders", "object_id":"id-orders",
                "dimensions":[{"name":"customer_id","expression":"orders.cust_id"}]},
            {"name":"customer","source":"lakespace.public.customers", "object_id":"id-customers",
                "dimensions":[{"name":"Segment","expression":"Category"}]}
        ],
        "metrics": [
            {"name":"total","expression":"SUM(orders.amount)","base_dataset":"orders","allowed_dimensions":[],"non_additive_dimensions":[]},
            {"name":"num_orders","expression":"COUNT(*)","base_dataset":"orders","allowed_dimensions":[],"non_additive_dimensions":[]},
            {"name":"buyers","expression":"COUNT(DISTINCT cust_id)","base_dataset":"orders","allowed_dimensions":[],"non_additive_dimensions":[]}
        ],
        "relationships": [
            {"from_dataset":"orders","to_dataset":"customer","from_columns":["orders.cust_id + 0"],"to_columns":["id"],"cardinality":"many_to_one"}
        ]
    })).unwrap();
    let resolver = Arc::new(Resolver {
        model: Mutex::new(model),
        calls: AtomicUsize::new(0),
    });
    let mut s = LakeSpaceSession::new();
    s.set_user("alice");
    s.set_role("analyst");
    s.set_policy_provider(Arc::new(Catalog));
    s.set_table_ddl(Arc::new(Catalog));
    s.set_semantic_resolver(resolver.clone());
    let ints = |values| Arc::new(Int32Array::from(values)) as ArrayRef;
    let orders = RecordBatch::try_from_iter([
        ("cust_id", ints(vec![1, 1, 2, 3])),
        ("amount", ints(vec![10, 20, 40, 80])),
    ])
    .unwrap();
    let customers = RecordBatch::try_from_iter([
        ("id", ints(vec![1, 2, 3])),
        (
            "category",
            Arc::new(StringArray::from(vec!["A", "A", "B"])) as ArrayRef,
        ),
    ])
    .unwrap();
    for (name, batch) in [("orders", orders), ("customers", customers)] {
        let table = MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap();
        s.context().register_table(name, Arc::new(table)).unwrap();
    }
    (s, resolver)
}

fn run<F: Future<Output = ()>>(f: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(f())
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn rows(s: &mut LakeSpaceSession, sql: &str) -> Vec<String> {
    let mut rows = vec![];
    for b in s
        .execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
    {
        for r in 0..b.num_rows() {
            rows.push(
                b.columns()
                    .iter()
                    .map(|c| array_value_to_string(c, r).unwrap())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    rows
}

const GROUPED: &str = "SELECT * FROM SEMANTIC_VIEW(sales DIMENSIONS customer.segment METRICS orders.total) ORDER BY segment";
const TOTAL: &str = "SELECT * FROM SEMANTIC_VIEW(sales METRICS total)";

#[test]
fn expands_as_a_relation_and_filters_before_grouping() {
    run(|| async {
        let (mut s, _) = session();
        assert_eq!(rows(&mut s, GROUPED).await, ["A|70", "B|80"]);
        assert_eq!(rows(&mut s, "SELECT V.segment FROM SEMANTIC_VIEW(Public.SALES DIMENSIONS Customer.SEGMENT) AS v ORDER BY v.Segment").await, ["A","B"]);
        assert_eq!(rows(&mut s, "SELECT * FROM SEMANTIC_VIEW(sales METRICS Orders.ToTAL, num_orders, buyers WHERE CUSTOMER.Segment = 'A')").await, ["70|3|2"]);
        assert_eq!(rows(&mut s, "SELECT * FROM SEMANTIC_VIEW(sales DIMENSIONS segment METRICS total WHERE customer_id IN (1,3)) ORDER BY segment").await, ["A|30","B|80"]);
        assert_eq!(rows(&mut s, "SELECT total FROM SEMANTIC_VIEW(sales DIMENSIONS segment METRICS total) WHERE total > 75").await, ["80"]);
    });
}

#[test]
fn resolves_once_per_statement_and_rechecks_version_and_identity() {
    run(|| async {
        let (mut s, resolver) = session();
        let sql = "WITH a AS (SELECT * FROM SEMANTIC_VIEW(sales METRICS total))
                   SELECT a.total, b.total FROM a CROSS JOIN
                   (SELECT * FROM SEMANTIC_VIEW(lakespace.public.sales METRICS total)) b";
        assert_eq!(rows(&mut s, sql).await, ["150|150"]);
        assert_eq!(resolver.calls.load(Ordering::Relaxed), 1);
        {
            let mut model = resolver.model.lock().unwrap();
            model.version += 1;
            model.fingerprint = "d".repeat(64);
            model.metrics[0].expression = "MAX(amount) - MIN(amount)".into();
        }
        assert_eq!(rows(&mut s, sql).await, ["70|70"]);
        assert_eq!(resolver.calls.load(Ordering::Relaxed), 2);
        resolver.model.lock().unwrap().datasets[1].object_id = "old-id".into();
        assert_eq!(
            s.execute(TOTAL).await.unwrap_err().code,
            ErrorCode::ObjectNotFound
        );
    });
}

#[test]
fn applies_caller_row_filters_and_masks_and_checks_unused_sources() {
    run(|| async {
        let (mut s, _) = session();
        assert_eq!(
            s.execute("SELECT * FROM SEMANTIC_VIEW(closed.sales METRICS total)")
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        s.set_role("masked");
        assert_eq!(rows(&mut s, GROUPED).await, ["A|14"]);
        s.set_role("denied");
        assert_eq!(
            s.execute(TOTAL).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
    });
}

#[test]
fn rejects_unsafe_or_ambiguous_definitions_and_undeclared_members() {
    run(|| async {
        let (mut s, resolver) = session();
        for clause in [
            "DIMENSIONS category",
            "METRICS customer.total",
            "METRICS total WHERE amount > 0",
            "METRICS total WHERE total > 5",
        ] {
            assert_eq!(
                s.execute(&format!("SELECT * FROM SEMANTIC_VIEW(sales {clause})"))
                    .await
                    .unwrap_err()
                    .code,
                ErrorCode::ColumnNotFound
            );
        }
        for expr in [
            "amount",
            "SUM(customer.id)",
            "SUM(amount) OVER ()",
            "SUM((SELECT 1))",
            "SUM(amount); SELECT 1",
            "SUM(hidden(amount))",
        ] {
            resolver.model.lock().unwrap().metrics[0].expression = expr.into();
            assert_eq!(
                s.execute(TOTAL).await.unwrap_err().code,
                ErrorCode::FeatureUnsupported,
                "{expr}"
            );
        }
        {
            let mut m = resolver.model.lock().unwrap();
            m.metrics[0].expression = "SUM(amount)".into();
            m.metrics[0]
                .non_additive_dimensions
                .push("customer.segment".into());
        }
        assert_eq!(
            s.execute(GROUPED).await.unwrap_err().code,
            ErrorCode::FeatureUnsupported
        );
        {
            let mut m = resolver.model.lock().unwrap();
            m.metrics[0].non_additive_dimensions.clear();
            m.relationships[0].cardinality = "one_to_many".into();
        }
        assert_eq!(
            s.execute(GROUPED).await.unwrap_err().code,
            ErrorCode::FeatureUnsupported
        );
        {
            let mut m = resolver.model.lock().unwrap();
            m.relationships[0].cardinality = "one_to_one".into();
            let duplicate = m.relationships[0].clone();
            m.relationships.push(duplicate);
        }
        assert_eq!(
            s.execute(GROUPED).await.unwrap_err().code,
            ErrorCode::AmbiguousName
        );
    });
}

#[test]
fn joins_a_shared_path_once_and_rejects_conflicting_grains() {
    run(|| async {
        let (mut s, resolver) = session();
        {
            let mut model = resolver.model.lock().unwrap();
            let mut market = model.datasets[1].clone();
            market.name = "market".into();
            model.datasets.push(market);
            let mut edge = model.relationships[0].clone();
            edge.from_dataset = "customer".into();
            edge.from_columns = vec!["id".into()];
            edge.to_dataset = "market".into();
            edge.cardinality = "one_to_one".into();
            model.relationships.push(edge);
            model.metrics[0].allowed_dimensions =
                vec!["market.segment".into(), "customer.segment".into()];
            model.metrics[1].base_dataset = "market".into();
        }
        let query = "SELECT * FROM SEMANTIC_VIEW(sales DIMENSIONS market.segment METRICS total
                     WHERE customer.segment = 'B')";
        assert_eq!(rows(&mut s, query).await, ["B|80"]);
        for (clause, code) in [
            ("DIMENSIONS segment", ErrorCode::AmbiguousName),
            (
                "DIMENSIONS customer_id METRICS total",
                ErrorCode::FeatureUnsupported,
            ),
            (
                "METRICS total, num_orders WHERE customer.segment = 'B'",
                ErrorCode::FeatureUnsupported,
            ),
        ] {
            let sql = format!("SELECT * FROM SEMANTIC_VIEW(sales {clause})");
            assert_eq!(s.execute(&sql).await.unwrap_err().code, code);
        }
        // Metrics of two facts are aggregated on their own and then joined
        // (drill-across), so neither repeats the other's rows.
        assert_eq!(
            rows(
                &mut s,
                "SELECT * FROM SEMANTIC_VIEW(sales METRICS total, num_orders)"
            )
            .await,
            ["150|3"]
        );
    });
}

#[test]
fn follows_relationships_to_the_one_side_whichever_way_they_are_declared() {
    run(|| async {
        let (mut s, resolver) = session();
        {
            // The same key, declared from the customer side.
            let mut m = resolver.model.lock().unwrap();
            let edge = &mut m.relationships[0];
            std::mem::swap(&mut edge.from_dataset, &mut edge.to_dataset);
            std::mem::swap(&mut edge.from_columns, &mut edge.to_columns);
            edge.cardinality = "one_to_many".into();
        }
        assert_eq!(rows(&mut s, GROUPED).await, ["A|70", "B|80"]);
    });
}

#[test]
fn refuses_two_safe_paths_of_any_length_to_one_dataset() {
    run(|| async {
        let (mut s, resolver) = session();
        {
            // orders -> customer directly, and orders -> market -> customer.
            let mut m = resolver.model.lock().unwrap();
            let mut market = m.datasets[1].clone();
            market.name = "market".into();
            market.dimensions.clear();
            m.datasets.push(market);
            let mut to_market = m.relationships[0].clone();
            to_market.to_dataset = "market".into();
            m.relationships.push(to_market);
            let mut market_to_customer = m.relationships[0].clone();
            market_to_customer.from_dataset = "market".into();
            market_to_customer.from_columns = vec!["id".into()];
            m.relationships.push(market_to_customer);
        }
        assert_eq!(
            s.execute(GROUPED).await.unwrap_err().code,
            ErrorCode::AmbiguousName
        );
    });
}

#[test]
fn local_planning_benchmark() {
    run(|| async {
        let (s, _) = session();
        for sql in [
            GROUPED,
            "SELECT category AS segment, SUM(amount) AS total FROM orders LEFT JOIN customers ON cust_id = id GROUP BY category ORDER BY segment",
        ] {
            let stmt = LakeSpaceParser::new().parse_one(sql).unwrap();
            let mut times = vec![];
            for i in 0..55 {
                let start = Instant::now();
                let plan = s.plan(&stmt).await.unwrap();
                if i >= 5 {
                    times.push(start.elapsed());
                }
                assert_eq!(plan.schema().fields().len(), 2);
            }
            times.sort();
            eprintln!(
                "local logical planning n=50 p50={:?} p95={:?} {sql}",
                times[24], times[47]
            );
        }
    });
}
