//! Test-only Q21 association after governance, pinning and logical optimization.
use super::*;
use arrow::array::{Array, Int64Array, RecordBatch};
use arrow_flight::{
    flight_service_server::FlightServiceServer, sql::client::FlightSqlServiceClient,
};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan as LP, Projection};
use datafusion::physical_plan::joins::HashJoinExec;
use futures::TryStreamExt;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use lakespace_iceberg::exec::LakeSpaceDistributedIcebergScanExec as Scan;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;
use std::sync::atomic::AtomicBool;
use tonic::transport::Channel;

fn sql([s, l, o, n]: &[String; 4]) -> String {
    format!("SELECT s_name, COUNT(*) AS numwait FROM {s}, {l} l1, {o}, {n}
    WHERE s_suppkey=l1.l_suppkey AND o_orderkey=l1.l_orderkey AND o_orderstatus='F'
    AND l1.l_receiptdate>l1.l_commitdate
    AND EXISTS(SELECT * FROM {l} l2 WHERE l2.l_orderkey=l1.l_orderkey AND l2.l_suppkey<>l1.l_suppkey)
    AND NOT EXISTS(SELECT * FROM {l} l3 WHERE l3.l_orderkey=l1.l_orderkey
    AND l3.l_suppkey<>l1.l_suppkey AND l3.l_receiptdate>l3.l_commitdate)
    AND s_nationkey=n_nationkey AND n_name='SAUDI ARABIA'
    GROUP BY s_name ORDER BY numwait DESC,s_name LIMIT 100")
}

// Cross only pass-through projections. Preserve every original leaf, filter,
// equality and semi/anti subtree. Reject unexpected shapes in this fixed query.
fn inner(p: &LP, a: &str, b: &str) -> Join {
    let mut p = p;
    while let LP::Projection(v) = p {
        assert!(v.expr.iter().all(|e| matches!(e, Expr::Column(_))));
        p = &v.input;
    }
    let LP::Join(j) = p else {
        panic!("expected inner join")
    };
    assert_eq!(j.join_type, JoinType::Inner);
    assert!(
        j.filter.is_none()
            && !j.null_aware
            && j.null_equality == datafusion::common::NullEquality::NullEqualsNothing
    );
    let [(Expr::Column(x), Expr::Column(y))] = j.on.as_slice() else {
        panic!("expected a single column equality")
    };
    assert!(x.name == a && y.name == b);
    j.clone()
}

fn join(left: Arc<LP>, right: Arc<LP>, j: &Join) -> Arc<LP> {
    Arc::new(LP::Join(
        Join::try_new(
            left,
            right,
            j.on.clone(),
            None,
            j.join_type,
            j.join_constraint,
            j.null_equality,
            false,
        )
        .unwrap(),
    ))
}

fn associate(plan: &LP) -> LP {
    let mut changed = 0;
    let out = plan
        .clone()
        .transform_down(|p| {
            if let LP::Join(j) = &p
                && j.join_type == JoinType::Inner
            {
                let n = inner(&p, "s_nationkey", "n_nationkey");
                let o = inner(&n.left, "l_orderkey", "o_orderkey");
                let s = inner(&o.left, "s_suppkey", "l_suppkey");
                let sn = join(s.left.clone(), n.right.clone(), &n);
                let snl = join(sn, s.right.clone(), &s);
                let all = join(snl, o.right.clone(), &o);
                let projected = LP::Projection(Projection::try_new(
                    p.schema().columns().into_iter().map(Expr::Column).collect(),
                    all,
                )?);
                assert_eq!(projected.schema().fields(), p.schema().fields());
                assert_eq!(projected.schema().columns(), p.schema().columns());
                changed += 1;
                return Ok(Transformed::new(projected, true, TreeNodeRecursion::Jump));
            }
            Ok(Transformed::no(p))
        })
        .unwrap()
        .data;
    assert_eq!(changed, 1);
    out
}

#[derive(Debug)]
struct Trial {
    owner: Weak<Coordinator>,
    early: Arc<AtomicBool>,
    original: Arc<dyn QueryPlanner + Send + Sync>,
}

#[async_trait::async_trait]
impl QueryPlanner for Trial {
    async fn create_physical_plan(
        &self,
        p: &LP,
        session: &dyn Session,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let c = self.owner.upgrade().unwrap();
        let active = matches!(*c.probe.0.lock().unwrap(),State::Begun(id) if admitted(&c,id));
        if !active {
            return self.original.create_physical_plan(p, session).await;
        }
        let receipts = crate::query_history::pinned_sources().unwrap();
        assert_eq!(receipts.len(), 4);
        let mut scans = 0;
        p.apply(|node| {
            if let LP::TableScan(scan) = node {
                let provider = datafusion::datasource::source_as_provider(&scan.source)?;
                let b = provider
                    .downcast_ref::<lakespace_iceberg::provider::LakeSpaceIcebergTableProvider>()
                    .unwrap()
                    .binding();
                assert_eq!(receipts[&b.table_uuid].as_ref().unwrap().id, b.snapshot_id);
                scans += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(scans, 6);
        let changed;
        let plan = if self.early.load(Ordering::SeqCst) {
            changed = associate(p);
            &changed
        } else {
            p
        };
        let root = self.original.create_physical_plan(plan, session).await?;
        Capture(self.owner.clone()).optimize(root, &ConfigOptions::default())
    }
}

fn graph(root: &Arc<dyn ExecutionPlan>, early: bool) -> Vec<(String, i64)> {
    let mut joins = Vec::new();
    let mut scans = Vec::new();
    root.apply(|p| {
        if let Some(s) = p.downcast_ref::<Scan>() {
            let table = s.descriptor().table.as_ref().unwrap();
            assert!(s.metrics().and_then(|m| m.output_rows()).is_some());
            scans.push((table.table_uuid.clone(), table.snapshot_id));
        }
        if let Some(j) = p.downcast_ref::<HashJoinExec>() {
            let kind = match j.join_type() {
                JoinType::LeftAnti | JoinType::RightAnti => "anti",
                JoinType::LeftSemi | JoinType::RightSemi => "semi",
                JoinType::Inner => {
                    let key = &j.on()[0].0;
                    let col = key
                        .downcast_ref::<datafusion::physical_expr::expressions::Column>()
                        .unwrap();
                    col.name().split_once('_').unwrap().1
                }
                _ => panic!("unexpected join"),
            };
            assert_eq!(j.on().len(), 1);
            assert_eq!(j.filter().is_some(), matches!(kind, "anti" | "semi"));
            assert!(j.metrics().and_then(|m| m.output_rows()).is_some());
            joins.push(kind.to_owned());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert_eq!(
        joins,
        if early {
            ["anti", "semi", "orderkey", "suppkey", "nationkey"]
        } else {
            ["anti", "semi", "nationkey", "orderkey", "suppkey"]
        }
    );
    scans.sort();
    scans
}

type Client = FlightSqlServiceClient<Channel>;

async fn fetch(client: &mut Client, info: arrow_flight::FlightInfo) -> Vec<RecordBatch> {
    client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

async fn run(client: &mut Client, query: &str) -> Vec<RecordBatch> {
    let info = client.execute(query.into(), None).await.unwrap();
    fetch(client, info).await
}

async fn login(channel: &Channel, user: &str) -> Client {
    let mut client = Client::new(channel.clone());
    client.handshake(user, "pw").await.unwrap();
    run(&mut client, "ALTER SESSION SET USE_CACHED_RESULT = FALSE").await;
    client
}

fn answers(rows: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut result = vec![];
    for b in rows {
        assert_eq!(b.num_columns(), 2);
        assert!(b.columns().iter().all(|a| a.null_count() == 0));
        let counts = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        let names = arrow::compute::cast(b.column(0), &arrow::datatypes::DataType::Utf8).unwrap();
        let names = names
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .unwrap();
        for i in 0..b.num_rows() {
            result.push((names.value(i).to_owned(), counts.value(i)));
        }
    }
    result
}

async fn trial(
    c: &Coordinator,
    client: &mut Client,
    query: &str,
    early: bool,
    pins: &[(String, i64)],
) -> arrow::datatypes::SchemaRef {
    *c.probe.0.lock().unwrap() = State::Armed;
    let info = client.execute(query.into(), None).await.unwrap();
    let id = Uuid::try_parse_ascii(&info.app_metadata).unwrap();
    let root = match &*c.probe.0.lock().unwrap() {
        State::Planned(key, weak) if *key == id => weak.upgrade().unwrap(),
        _ => panic!("missing admitted local root"),
    };
    let rows = fetch(client, info).await;
    // Order 1 has two late copies and two matching supplier rows. Order 3
    // contributes one. Both late (2), deleted witness (4), foreign nation
    // (5), NULL witness (6) and open order (7) contribute nothing.
    assert_eq!(answers(&rows), [("A".into(), 4), ("B".into(), 1)]);
    assert!(matches!(*c.probe.0.lock().unwrap(), State::Complete(key,2) if key==id));
    *c.probe.0.lock().unwrap() = State::Off;
    assert!(graph(&root, early) == pins);
    let record = c.record(id).await.unwrap().unwrap();
    assert_eq!(record.query_id, id.to_string());
    assert_eq!(record.user, "alice");
    assert_eq!(record.role, "builder");
    assert_eq!(record.state, "succeeded");
    assert_eq!(record.statistics.unwrap().rows_produced, Some(2));
    for (uuid, snapshot) in pins {
        assert_eq!(
            c.snapshot(id, uuid, Some("alice")).await.unwrap().id,
            *snapshot
        );
    }
    rows[0].schema()
}

#[test]
#[ignore = "requires engine/catalog-stack"]
fn authenticated_q21() {
    on_large_stack(|| async {
        tokio::time::timeout(Duration::from_secs(90), fixture())
            .await
            .expect("Q21 timeout");
    });
}

async fn fixture() {
    use crate::{FlightSqlGateway, Sessions, config::GatewayConfig, static_policy};
    use sha2::{Digest, Sha256};
    let stack = CatalogStack::load();
    let read = stack.catalog_config(PLANNER);
    let write = stack.catalog_config(WRITER);
    let catalog = lakespace_iceberg::catalog::connect(&write).await.unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !catalog.namespace_exists(&ns).await.unwrap() {
        catalog
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    let suffix = Uuid::now_v7().simple();
    let db = format!("q21_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let names = ["supplier", "lineitem", "orders", "nation"].map(|name| format!("{name}_{suffix}"));
    let tables = names.each_ref().map(|name| format!("{schema}.{name}"));
    let [s, l, o, n] = &tables;
    let query = sql(&tables);
    let users=[("alice","builder"),("rita","regional"),("bob","blocked")].map(|(user,role)|
        json!({"name":user,"salt":"0a0b","password_sha256":format!("{:x}",Sha256::digest(b"\x0a\x0bpw")),"default_role":role,"roles":[role]}));
    let mut privileges = vec![json!({"privilege":"create","on":schema})];
    privileges.extend(
        tables
            .iter()
            .map(|table| json!({"privilege":"ownership","on":table})),
    );
    let text=json!({
        "listen":"127.0.0.1:0","users":users,
        "coordinator":{"db":stack.engine_db_config(),"name":db,"heartbeat_secs":1},
        "databases":[{"name":db,"iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,
            "scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},
            "ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "roles":[{"name":"builder","grants":tables.each_ref().map(|t|json!({"table":t})),"privileges":privileges},
            {"name":"regional","grants":[{"table":s,"masks":{"s_name":"'hidden'"}},{"table":l,"row_filter":"l_orderkey = 1"},{"table":o},{"table":n}]},
            {"name":"blocked","grants":[{"table":s},{"table":l},{"table":o}]}]
    }).to_string();
    let config = GatewayConfig::parse(&text).unwrap_or_else(|_| panic!("fixture configuration"));
    let built = static_policy::build(&config, &text)
        .await
        .unwrap_or_else(|_| panic!("fixture catalog"));
    let (log, _) = QueryLog::start(&stack.engine_db_config(), "lakespace_engine", &db)
        .await
        .unwrap();
    let c = Coordinator::new(
        Some(log),
        Duration::from_secs(1),
        Duration::from_secs(86400),
    );
    let owner = Arc::downgrade(&c);
    let early = Arc::new(AtomicBool::new(false));
    let arm = early.clone();
    let factory = Arc::new(move |principal: &crate::Principal| {
        let mut session = (built.factory)(principal);
        session
            .with_state(|state| {
                let planner = Trial {
                    owner: owner.clone(),
                    early: arm.clone(),
                    original: state.query_planner().clone(),
                };
                Ok(SessionStateBuilder::new_from_existing(state)
                    .with_query_planner(Arc::new(planner))
                    .build())
            })
            .unwrap();
        session
    });
    let gateway = FlightSqlGateway::new(
        built.auth,
        factory,
        Arc::new(Sessions::new(Duration::from_secs(120))),
    )
    .with_coordinator(c.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(FlightServiceServer::new(gateway))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    c.listening();
    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut alice = login(&channel, "alice").await;
    for ddl in [
        format!("CREATE TABLE {s} (s_suppkey INT, s_name VARCHAR, s_nationkey INT)"),
        format!(
            "CREATE TABLE {l} (l_orderkey INT, l_suppkey INT, l_receiptdate DATE, l_commitdate DATE)"
        ),
        format!("CREATE TABLE {o} (o_orderkey INT, o_orderstatus VARCHAR)"),
        format!("CREATE TABLE {n} (n_nationkey INT, n_name VARCHAR)"),
        format!("INSERT INTO {s} VALUES (1,'A',10),(1,'A',10),(2,'B',10),(3,'C',20)"),
        format!("INSERT INTO {n} VALUES (10,'SAUDI ARABIA'),(20,'OTHER')"),
        format!("INSERT INTO {o} VALUES (1,'F'),(2,'F'),(3,'F'),(4,'F'),(5,'F'),(6,'F'),(7,'O')"),
    ] {
        run(&mut alice, &ddl).await;
    }
    let lines = [
        (1, 1, 2),
        (1, 1, 2),
        (1, 2, 1),
        (2, 1, 2),
        (2, 2, 2),
        (3, 2, 2),
        (3, 1, 1),
        (4, 1, 2),
        (4, 2, 1),
        (5, 3, 2),
        (5, 1, 1),
        (6, 1, 2),
        (7, 1, 2),
        (7, 2, 1),
    ];
    let values = lines
        .map(|(k, v, d)| format!("({k},{v},DATE '1994-01-0{d}',DATE '1994-01-01')"))
        .join(",");
    run(
        &mut alice,
        &format!("INSERT INTO {l} VALUES {values},(6,NULL,DATE '1994-01-01',DATE '1994-01-01')"),
    )
    .await;
    let ids = names.map(|name| TableIdent::new(ns.clone(), name));
    let original = catalog.load_table(&ids[1]).await.unwrap();
    let tx = Transaction::new(&original);
    tx.update_table_properties()
        .set("write.delete.mode".into(), "merge-on-read".into())
        .apply(tx)
        .unwrap()
        .commit(catalog.as_ref())
        .await
        .unwrap();
    run(
        &mut alice,
        &format!("DELETE FROM {l} WHERE l_orderkey=4 AND l_suppkey=2"),
    )
    .await;
    let mut pins = vec![];
    for (i, id) in ids.iter().enumerate() {
        let t = catalog.load_table(id).await.unwrap();
        let snapshot = t.metadata().current_snapshot().unwrap();
        if i == 1 {
            assert_eq!(
                snapshot.parent_snapshot_id(),
                original.metadata().current_snapshot_id()
            );
            assert!(
                snapshot.summary().additional_properties["added-delete-files"]
                    .parse::<u64>()
                    .unwrap()
                    > 0
            );
        }
        let pin = (t.metadata().uuid().to_string(), snapshot.snapshot_id());
        pins.push(pin.clone());
        if i == 1 {
            pins.extend([pin.clone(), pin]);
        }
    }
    pins.sort();
    let mut rita = login(&channel, "rita").await;
    assert_eq!(
        answers(&run(&mut rita, &query).await),
        [("hidden".into(), 4)]
    );
    let mut bob = login(&channel, "bob").await;
    assert!(
        matches!(bob.execute(query.clone(),None).await,Err(arrow_flight::error::FlightError::Tonic(e)) if e.code()==tonic::Code::PermissionDenied)
    );
    let baseline = trial(&c, &mut alice, &query, false, &pins).await;
    early.store(true, Ordering::SeqCst);
    assert_eq!(baseline, trial(&c, &mut alice, &query, true, &pins).await);
    for id in ids {
        catalog.purge_table(&id).await.unwrap();
    }
    server.abort();
    c.stop().await.unwrap();
}

// Local control exercises only the SQL, rewrite and physical shape. It cannot
// satisfy the authenticated test's Iceberg scan or persisted receipt checks.
#[test]
fn association_preserves_q21_residuals() {
    on_large_stack(|| async {
        let s = LakeSpaceSession::new();
        let tables = ["supplier", "lineitem", "orders", "nation"].map(str::to_owned);
        for (name, values) in tables.iter().zip([
            "SELECT 1 AS s_suppkey, 'A' AS s_name, 10 AS s_nationkey",
            "SELECT * FROM (VALUES (1,1,2,1),(1,2,1,1)) AS l(l_orderkey,l_suppkey,l_receiptdate,l_commitdate)",
            "SELECT 1 AS o_orderkey, 'F' AS o_orderstatus",
            "SELECT 10 AS n_nationkey, 'SAUDI ARABIA' AS n_name",
        ]) {
            let mut rows=s.context().sql(values).await.unwrap().collect().await.unwrap();
            assert_eq!(rows.len(),1);
            s.context().register_batch(name.as_str(),rows.remove(0)).unwrap();
        }
        let (state, plan) = s.sql(&sql(&tables)).await.unwrap().into_parts();
        let stock = state.optimize(&plan).unwrap();
        for (early, plan) in [(false, stock.clone()), (true, associate(&stock))] {
            let root = state
                .query_planner()
                .create_physical_plan(&plan, &state)
                .await
                .unwrap();
            let rows = datafusion::physical_plan::collect(root.clone(), state.task_ctx())
                .await
                .unwrap();
            assert_eq!(answers(&rows), [("A".into(), 1)]);
            assert!(graph(&root, early).is_empty());
        }
    });
}
