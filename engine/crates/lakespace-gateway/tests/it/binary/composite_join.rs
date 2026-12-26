use super::row_change::error_code;
use super::transactions::{client, sql_status};
use super::*;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use lakespace_sql::ErrorCode;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;

// For these bounded integer quantities, 2 * available > shipped is
// exactly the Q20 half-sum test. Crossed pairs pass that test, (3,30)
// ties it, and duplicate allowed keys must not multiply the sum.
fn grouped(lines: &str, pairs: &str, extra: &str) -> String {
    format!(
        "SELECT g.partkey, g.suppkey, g.total FROM (
        SELECT partkey, suppkey, CAST(SUM(qty) AS BIGINT) AS total FROM {lines}
        WHERE shipdate >= DATE '1994-01-01' AND shipdate < DATE '1994-01-02' {extra}
        GROUP BY partkey, suppkey
    ) g WHERE EXISTS (
        SELECT 1 FROM {pairs} p WHERE p.partkey = g.partkey
        AND p.suppkey = g.suppkey AND 2 * CAST(p.avail AS BIGINT) > g.total
    ) ORDER BY g.partkey, g.suppkey"
    )
}

const FORMS: [&str; 2] = ["", "AND shipdate = DATE '1994-01-01'"];

fn triples(batches: &[RecordBatch]) -> Vec<(i32, i32, i64)> {
    use arrow::array::{Array, Int64Array};
    let mut out = Vec::new();
    for batch in batches {
        assert_eq!(batch.num_columns(), 3);
        assert!(batch.columns().iter().all(|c| c.null_count() == 0));
        let part = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let supp = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        let qty = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        out.extend((0..batch.num_rows()).map(|i| (part.value(i), supp.value(i), qty.value(i))));
    }
    out
}

async fn probe(c: &mut FlightSqlServiceClient<Channel>, sql: String) -> Vec<(i32, i32, i64)> {
    let info = c.execute(sql, None).await.unwrap();
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let batches: Vec<RecordBatch> = c.do_get(ticket).await.unwrap().try_collect().await.unwrap();
    triples(&batches)
}

#[test]
fn grouped_membership_executes_above_the_aggregate() {
    // As in the SQL integration suite, allow stack space for debug planning.
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(check_plan());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn check_plan() {
    use datafusion::common::JoinType;
    use datafusion::physical_plan::{
        ExecutionPlan, aggregates::AggregateExec, collect, joins::HashJoinExec,
    };
    use lakespace_sql::plan::LakeSpaceSession;

    fn shape(node: &dyn ExecutionPlan) -> bool {
        if let Some(join) = node.downcast_ref::<HashJoinExec>() {
            return join.on().len() == 2
                && *join.join_type() == JoinType::RightSemi
                && aggregate(join.right().as_ref());
        }
        node.children().iter().any(|child| shape(child.as_ref()))
    }
    fn aggregate(node: &dyn ExecutionPlan) -> bool {
        node.downcast_ref::<AggregateExec>().is_some()
            || node
                .children()
                .iter()
                .any(|child| aggregate(child.as_ref()))
    }

    let session = LakeSpaceSession::new();
    let ctx = session.context();
    for (name, sql) in [
        (
            "pairs",
            "SELECT CAST(partkey AS INT) AS partkey, CAST(suppkey AS INT) AS suppkey, CAST(avail AS INT) AS avail FROM (VALUES (1,10,4),(2,20,4),(3,30,4),(1,10,4)) p(partkey,suppkey,avail)",
        ),
        (
            "lines",
            "SELECT CAST(partkey AS INT) AS partkey, CAST(suppkey AS INT) AS suppkey, DATE '1994-01-01' AS shipdate, CAST(qty AS INT) AS qty FROM (VALUES (1,10,3),(1,10,3),(2,20,7),(2,20,NULL),(3,30,8),(1,20,1),(2,10,1),(NULL,10,1),(1,NULL,1)) l(partkey,suppkey,qty)",
        ),
    ] {
        let batch = ctx
            .sql(sql)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap()
            .remove(0);
        ctx.register_batch(name, batch).unwrap();
    }
    for extra in FORMS {
        let sql = grouped("lines", "pairs", extra);
        let stmt = lakespace_sql::parser::parse(&sql).unwrap().remove(0);
        let logical = session.plan(&stmt).await.unwrap();
        let plan = ctx.state().create_physical_plan(&logical).await.unwrap();
        assert!(shape(plan.as_ref()));
        let batches = collect(plan, ctx.task_ctx()).await.unwrap();
        assert_eq!(triples(&batches), [(1, 10, 6), (2, 20, 7)]);
    }
}

/// Authenticated local result control for the two-column supplier join.
/// No distributed scheduler is configured. Results alone cannot identify
/// which rows the decoder tested before the residual predicate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn local_supplier_join_respects_policy_and_snapshot() {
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
    let suffix = uuid::Uuid::now_v7().simple();
    let db = format!("pairs_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let name = format!("lines_{suffix}");
    let target = format!("{schema}.{name}");
    let source = format!("{schema}.pairs_{suffix}");
    let dir = dir();
    let settings = json!({
        "listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("pairs_{suffix}"),"heartbeat_secs":1},
        "databases":[{"name":db,"iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,"scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},"ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "users":[{"name":"alice","salt":"0a0b","password_sha256":password_hash("0a0b","pw"),"default_role":"builder","roles":["builder"]},
                 {"name":"rita","salt":"0c0d","password_sha256":password_hash("0c0d","pw"),"default_role":"regional","roles":["regional"]}],
        "roles":[{"name":"builder","grants":[{"table":target},{"table":source}],
            "privileges":[{"privilege":"create","on":schema},{"privilege":"ownership","on":target},{"privilege":"ownership","on":source}]},
            {"name":"regional","grants":[{"table":source},{"table":target,"row_filter":"partkey = 1"}],
             "privileges":[{"privilege":"delete","on":target}]}]
    });
    let path = dir.join("gateway.json");
    let mut config = std::fs::OpenOptions::new();
    config.create_new(true).write(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut config, 0o600);
    std::io::Write::write_all(
        &mut config.open(&path).unwrap(),
        settings.to_string().as_bytes(),
    )
    .unwrap();
    let (gateway, address) = start(&path);
    let mut alice = client(&address).await;
    alice.handshake("alice", "pw").await.unwrap();
    let mut rita = client(&address).await;
    rita.handshake("rita", "pw").await.unwrap();
    for session in [&mut alice, &mut rita] {
        query(session, "ALTER SESSION SET USE_CACHED_RESULT = FALSE")
            .await
            .unwrap();
    }
    for sql in [
        format!("CREATE TABLE {source} (partkey INT, suppkey INT, avail INT)"),
        format!("CREATE TABLE {target} (partkey INT, suppkey INT, shipdate DATE, qty INT)"),
        format!(
            "INSERT INTO {source} VALUES (1,10,4),(2,20,4),(NULL,10,100),(1,NULL,100),(3,30,4)"
        ),
        format!(
            "INSERT INTO {target} VALUES
            (1,10,DATE '1994-01-01',3),(1,10,DATE '1994-01-01',3),
            (2,20,DATE '1994-01-01',7),(2,20,DATE '1994-01-01',NULL),
            (1,20,DATE '1994-01-01',1),(2,10,DATE '1994-01-01',1),
            (NULL,10,DATE '1994-01-01',1),(1,NULL,DATE '1994-01-01',1),
            (1,10,DATE '1993-12-31',100),(1,10,DATE '1994-01-02',100),
            (1,10,NULL,100),(3,30,DATE '1994-01-01',8)"
        ),
    ] {
        query(&mut alice, &sql).await.unwrap();
    }

    let ident = TableIdent::new(ns, name);
    let original = catalog.load_table(&ident).await.unwrap();
    let snapshot = original.metadata().current_snapshot_id().unwrap();
    // A one-day half-open DATE range makes the equality redundant for every row.
    let select = |at: &str, extra: &str| {
        format!(
            "SELECT l.partkey, l.suppkey, COUNT(*), SUM(l.qty)
         FROM {target} {at} l JOIN {source} p
           ON l.partkey = p.partkey AND l.suppkey = p.suppkey
         WHERE l.shipdate >= DATE '1994-01-01' AND l.shipdate < DATE '1994-01-02' {extra}
         GROUP BY l.partkey, l.suppkey ORDER BY l.partkey, l.suppkey"
        )
    };
    let both = ["1|10|2|6", "2|20|2|7", "3|30|1|8"];
    let forms = ["", "AND l.shipdate = DATE '1994-01-01'"];
    for extra in forms {
        let sql = select("", extra);
        assert_eq!(query(&mut alice, &sql).await.unwrap(), both);
        assert_eq!(query(&mut rita, &sql).await.unwrap(), ["1|10|2|6"]);
    }
    for extra in FORMS {
        let sql = grouped(&target, &source, extra);
        assert_eq!(
            probe(&mut alice, sql.clone()).await,
            [(1, 10, 6), (2, 20, 7)]
        );
        assert_eq!(probe(&mut rita, sql).await, [(1, 10, 6)]);
    }
    let delete = format!("DELETE FROM {target} WHERE partkey = 1 AND qty = 3");
    assert_eq!(
        error_code(&sql_status(&mut rita, &delete).await),
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        catalog
            .load_table(&ident)
            .await
            .unwrap()
            .metadata()
            .current_snapshot_id(),
        Some(snapshot)
    );

    let tx = Transaction::new(&original);
    let tx = tx
        .update_table_properties()
        .set("write.delete.mode".into(), "merge-on-read".into())
        .apply(tx)
        .unwrap();
    tx.commit(catalog.as_ref()).await.unwrap();
    assert_eq!(query(&mut alice, &delete).await.unwrap(), ["2"]);
    let deleted = catalog.load_table(&ident).await.unwrap();
    let head = deleted.metadata().current_snapshot().unwrap();
    assert_eq!(head.parent_snapshot_id(), Some(snapshot));
    assert!(
        head.summary().additional_properties["added-delete-files"]
            .parse::<u64>()
            .unwrap()
            > 0
    );
    for extra in forms {
        let sql = select("", extra);
        assert_eq!(
            query(&mut alice, &sql).await.unwrap(),
            ["2|20|2|7", "3|30|1|8"]
        );
        assert!(query(&mut rita, &sql).await.unwrap().is_empty());
        let old = select(&format!("AT (SNAPSHOT => {snapshot})"), extra);
        assert_eq!(query(&mut alice, &old).await.unwrap(), both);
    }
    for extra in FORMS {
        let sql = grouped(&target, &source, extra);
        assert_eq!(probe(&mut alice, sql.clone()).await, [(2, 20, 7)]);
        assert!(probe(&mut rita, sql).await.is_empty());
        let old = format!("{target} AT (SNAPSHOT => {snapshot})");
        assert_eq!(
            probe(&mut alice, grouped(&old, &source, extra)).await,
            [(1, 10, 6), (2, 20, 7)]
        );
    }
    for table in [&target, &source] {
        query(&mut alice, &format!("DROP TABLE {table}"))
            .await
            .unwrap();
    }
    drop(gateway);
    std::fs::remove_dir_all(dir).unwrap();
}
