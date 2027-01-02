//! The plan cache: a read's physical plan is reused only for the same
//! governed plan, snapshot, principal, role, policy revision and settings,
//! and a reused plan answers as a fresh one does.

use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use arrow::array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::{ScalarValue, TableReference};
use datafusion::datasource::{MemTable, TableType};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{col, lit};
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use futures::StreamExt;
use lakespace_sql::plan::policy::{PolicyProvider, TablePolicy};
use lakespace_sql::plan::result_cache::{Pinned, ResultCache};
use lakespace_sql::plan::{LakeSpaceSession, Output};

/// A table at one snapshot: `version` stands for its metadata file.
#[derive(Debug)]
struct Snapshot {
    rows: MemTable,
    version: u64,
}

#[async_trait]
impl TableProvider for Snapshot {
    fn schema(&self) -> SchemaRef {
        self.rows.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        self.rows.scan(state, projection, filters, limit).await
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<TableProviderFilterPushDown>> {
        self.rows.supports_filters_pushdown(filters)
    }
}

/// Encodes a pinned table by its snapshot, as the gateway's codec encodes an
/// Iceberg binding by its metadata file.
#[derive(Debug)]
struct SnapshotCodec;

impl LogicalExtensionCodec for SnapshotCodec {
    fn try_decode(
        &self,
        _: &[u8],
        _: &[LogicalPlan],
        _: &TaskContext,
    ) -> datafusion::error::Result<datafusion::logical_expr::Extension> {
        datafusion::common::not_impl_err!("decode")
    }
    fn try_encode(
        &self,
        _: &datafusion::logical_expr::Extension,
        _: &mut Vec<u8>,
    ) -> datafusion::error::Result<()> {
        datafusion::common::not_impl_err!("encode")
    }
    fn try_decode_table_provider(
        &self,
        _: &[u8],
        _: &TableReference,
        _: SchemaRef,
        _: &TaskContext,
    ) -> datafusion::error::Result<Arc<dyn TableProvider>> {
        datafusion::common::not_impl_err!("decode")
    }
    fn try_encode_table_provider(
        &self,
        table: &TableReference,
        node: Arc<dyn TableProvider>,
        buf: &mut Vec<u8>,
    ) -> datafusion::error::Result<()> {
        let snapshot = node
            .downcast_ref::<Snapshot>()
            .ok_or_else(|| datafusion::common::DataFusionError::Plan("unpinned".into()))?;
        buf.extend(format!("{table}@{}", snapshot.version).into_bytes());
        Ok(())
    }
}

fn pin(provider: Arc<dyn TableProvider>, _: usize) -> Option<Pinned> {
    provider.downcast_ref::<Snapshot>()?;
    Some(Pinned {
        read: provider.clone(),
        key: provider,
    })
}

/// analyst sees eng rows with salaries masked; auditor sees every row with
/// names masked. `filter` replaces analyst's row filter; each change is a
/// new revision.
#[derive(Debug, Default)]
struct Policies {
    filter: Mutex<Option<String>>,
    revision: AtomicU64,
}

impl PolicyProvider for Policies {
    fn table_policy(
        &self,
        table: &TableReference,
        role: &str,
    ) -> lakespace_sql::error::Result<TablePolicy> {
        if table.table() != "emp" {
            return Ok(TablePolicy::default());
        }
        let dept = self
            .filter
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "eng".into());
        Ok(match role {
            "analyst" => TablePolicy {
                row_filter: Some(col("dept").eq(lit(dept))),
                column_masks: vec![("salary".into(), lit(ScalarValue::Int32(None)))],
                bound: vec![],
            },
            "auditor" => TablePolicy {
                row_filter: None,
                column_masks: vec![("name".into(), lit("***"))],
                bound: vec![],
            },
            _ => TablePolicy {
                row_filter: Some(lit(false)),
                column_masks: vec![],
                bound: vec![],
            },
        })
    }
    fn may_activate(&self, user: &str, role: &str) -> lakespace_sql::error::Result<bool> {
        Ok(matches!(user, "alice" | "bob") && matches!(role, "analyst" | "auditor"))
    }
    fn revision(&self) -> lakespace_sql::error::Result<String> {
        Ok(self.revision.load(Ordering::Acquire).to_string())
    }
}

fn emp(version: u64, depts: &[&str]) -> Arc<Snapshot> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("dept", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("salary", DataType::Int32, true),
    ]));
    let n = depts.len();
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(depts.to_vec())),
        Arc::new(StringArray::from(
            (0..n)
                .map(|i| format!("p{i}v{version}"))
                .collect::<Vec<_>>(),
        )),
        Arc::new(Int32Array::from(
            (0..n).map(|i| 100 * (i as i32 + 1)).collect::<Vec<_>>(),
        )),
    ];
    let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
    Arc::new(Snapshot {
        rows: MemTable::try_new(schema, vec![vec![batch]]).unwrap(),
        version,
    })
}

struct Fixture {
    cache: Arc<ResultCache>,
    policies: Arc<Policies>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            cache: Arc::new(ResultCache::new(Arc::new(SnapshotCodec), pin)),
            policies: Arc::new(Policies::default()),
        }
    }

    async fn session(&self, user: &str, role: &str, table: Arc<Snapshot>) -> LakeSpaceSession {
        let mut s = LakeSpaceSession::new();
        s.context().register_table("emp", table).unwrap();
        s.set_policy_provider(self.policies.clone());
        s.set_user(user);
        s.set_role(role);
        s.set_result_cache(self.cache.clone(), format!("{user}-{role}"));
        // Results are not reused: every read runs, so the plan cache is
        // what serves it.
        s.execute("alter session set use_cached_result = false")
            .await
            .unwrap();
        s
    }

    fn hits(&self) -> u64 {
        self.cache.plan_stats().hits
    }
}

fn formatted(batches: &[RecordBatch]) -> Vec<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    for b in batches {
        let fmts: Vec<_> = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
            .collect();
        for r in 0..b.num_rows() {
            rows.push(
                fmts.iter()
                    .map(|f| f.value(r).to_string())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    rows.sort();
    rows
}

async fn rows(s: &mut LakeSpaceSession, sql: &str) -> Vec<String> {
    formatted(&s.execute(sql).await.unwrap())
}

fn run<F: Future<Output = ()>>(f: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
                .block_on(f())
        })
        .unwrap()
        .join()
        .unwrap();
}

const QUERY: &str = "select dept, name, salary from emp where dept <> 'zzz'";

impl fmt::Debug for Fixture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fixture").finish_non_exhaustive()
    }
}

#[test]
fn a_kept_plan_is_reused_only_by_the_same_role_user_policy_and_snapshot() {
    run(|| async {
        let f = Fixture::new();
        let v1 = emp(1, &["eng", "eng", "ops"]);
        let mut alice = f.session("alice", "analyst", v1.clone()).await;
        let first = rows(&mut alice, QUERY).await;
        assert_eq!(first, ["eng|p0v1|NULL", "eng|p1v1|NULL"]);
        assert_eq!(f.hits(), 0);
        // The same read again: the kept plan answers as the first did.
        assert_eq!(rows(&mut alice, QUERY).await, first);
        assert_eq!(f.hits(), 1);
        // Another session of the same principal and role: reused.
        let mut again = f.session("alice", "analyst", v1.clone()).await;
        assert_eq!(rows(&mut again, QUERY).await, first);
        assert_eq!(f.hits(), 2);

        // Another role: its own masks, never the analyst's plan.
        alice.execute("use role auditor").await.unwrap();
        let audited = rows(&mut alice, QUERY).await;
        assert_eq!(
            audited,
            ["eng|***|100", "eng|***|200", "ops|***|300"],
            "auditor sees every row, names masked"
        );
        assert_eq!(f.hits(), 2);
        // Back to analyst: the analyst's plan again.
        alice.execute("use role analyst").await.unwrap();
        assert_eq!(rows(&mut alice, QUERY).await, first);
        assert_eq!(f.hits(), 3);

        // Another principal under the same role: planned again.
        let mut bob = f.session("bob", "analyst", v1.clone()).await;
        assert_eq!(rows(&mut bob, QUERY).await, first);
        assert_eq!(f.hits(), 3);

        // A changed row filter (a new policy revision): planned again, and
        // the new filter applies.
        *f.policies.filter.lock().unwrap() = Some("ops".into());
        f.policies.revision.fetch_add(1, Ordering::Release);
        assert_eq!(rows(&mut alice, QUERY).await, ["ops|p2v1|NULL"]);
        assert_eq!(f.hits(), 3);
        // The same filter under yet another revision: the plan carries the
        // revision, so it is planned again too.
        f.policies.revision.fetch_add(1, Ordering::Release);
        assert_eq!(rows(&mut alice, QUERY).await, ["ops|p2v1|NULL"]);
        assert_eq!(f.hits(), 3);
        assert_eq!(rows(&mut alice, QUERY).await, ["ops|p2v1|NULL"]);
        assert_eq!(f.hits(), 4);

        // A new snapshot of the table: its rows, not the kept plan's.
        let mut fresh = f.session("alice", "analyst", emp(2, &["ops", "ops"])).await;
        assert_eq!(
            rows(&mut fresh, QUERY).await,
            ["ops|p0v2|NULL", "ops|p1v2|NULL"]
        );
        assert_eq!(f.hits(), 4);

        // Another setting changes the key.
        alice
            .execute("alter session set timezone = 'Asia/Jakarta'")
            .await
            .unwrap();
        rows(&mut alice, QUERY).await;
        assert_eq!(f.hits(), 4);
    });
}

#[test]
fn a_kept_plan_serves_one_statement_at_a_time() {
    run(|| async {
        let f = Fixture::new();
        let v1 = emp(1, &["eng", "eng", "ops"]);
        let mut a = f.session("alice", "analyst", v1.clone()).await;
        let mut b = f.session("alice", "analyst", v1.clone()).await;
        let expected = rows(&mut a, QUERY).await;
        // a takes the kept plan; b, at the same time, plans its own.
        let Output::Rows { stream: first, .. } = a.execute_stream(QUERY).await.unwrap() else {
            panic!("expected rows")
        };
        assert_eq!(f.hits(), 1);
        let Output::Rows { stream: second, .. } = b.execute_stream(QUERY).await.unwrap() else {
            panic!("expected rows")
        };
        assert_eq!(f.hits(), 1, "the only kept plan was in use");
        let collect = |s: lakespace_sql::plan::RowStream| async move {
            let batches: Vec<RecordBatch> = s.map(|r| r.unwrap()).collect().await;
            formatted(&batches)
        };
        let (x, y) = futures::join!(collect(second), collect(first));
        assert_eq!(x, expected);
        assert_eq!(y, expected);
        // Both put their plans back: the next run reuses one.
        assert_eq!(rows(&mut a, QUERY).await, expected);
        assert_eq!(f.hits(), 2);
        // Run many times in a row, it keeps answering the same.
        for _ in 0..5 {
            assert_eq!(rows(&mut b, QUERY).await, expected);
        }
        assert_eq!(f.hits(), 7);
    });
}

#[test]
fn reads_that_may_answer_differently_keep_no_plan() {
    run(|| async {
        let f = Fixture::new();
        let mut s = f.session("alice", "analyst", emp(1, &["eng"])).await;
        for sql in [
            "select random() from emp",
            "select current_timestamp() from emp",
            "select uuid_random() from emp",
        ] {
            for _ in 0..2 {
                s.execute(sql).await.unwrap();
            }
        }
        assert_eq!(f.hits(), 0);
        assert!(f.cache.plan_stats().ineligible >= 6);
        // Reads with subqueries, correlated too, keep their plans and
        // answer the same.
        let mut s = f
            .session("alice", "auditor", emp(1, &["eng", "eng", "ops"]))
            .await;
        let reads = [
            "select name from emp where salary = (select max(salary) from emp)",
            "select dept, salary from emp e where salary >= (select avg(salary) from emp i where i.dept = e.dept)",
            "select dept from emp e where exists (select 1 from emp i where i.dept = e.dept and i.salary > 150)",
            "select dept from emp where dept in (select dept from emp where salary < 250)",
        ];
        for (n, sql) in reads.iter().enumerate() {
            let first = rows(&mut s, sql).await;
            assert!(!first.is_empty(), "{sql}");
            assert_eq!(rows(&mut s, sql).await, first, "{sql}");
            assert_eq!(f.hits(), n as u64 + 1, "{sql}");
        }
    });
}

#[test]
fn dropping_an_unfinished_stream_discards_its_plan() {
    run(|| async {
        let f = Fixture::new();
        let mut s = f.session("alice", "analyst", emp(1, &["eng", "ops"])).await;
        let expected = rows(&mut s, QUERY).await;
        let Output::Rows { stream, .. } = s.execute_stream(QUERY).await.unwrap() else {
            panic!("expected rows")
        };
        assert_eq!(f.hits(), 1);
        drop(stream);
        assert_eq!(rows(&mut s, QUERY).await, expected);
        assert_eq!(f.hits(), 1);
        assert_eq!(rows(&mut s, QUERY).await, expected);
        assert_eq!(f.hits(), 2);
    });
}

#[test]
fn a_kept_plan_holds_no_memory_between_runs() {
    run(|| async {
        let f = Fixture::new();
        let mut s = f.session("alice", "analyst", emp(1, &["eng", "ops"])).await;
        let join = "select a.name, b.salary from emp a join emp b on a.dept = b.dept";
        let pool = s.context().runtime_env().memory_pool.clone();
        let expected = rows(&mut s, join).await;
        assert_eq!(pool.reserved(), 0, "the first run's kept plan");
        assert_eq!(rows(&mut s, join).await, expected);
        assert_eq!(f.hits(), 1);
        assert_eq!(pool.reserved(), 0, "the reused plan, kept again");
    });
}
