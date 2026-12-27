use super::*;
use arrow::array::{Array, Decimal128Array, Int64Array, RecordBatch, StringArray};
use futures::TryStreamExt;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use serde_json::json;
use std::io::Write as _;
use tonic::transport::Channel;
type Client = arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>;
const SQL: &str = include_str!("q17.sql");

async fn denied(c: &Coordinator, bob: &mut Client) {
    assert!(matches!(*c.probe.0.lock().unwrap(), State::Off));
    let Err(arrow_flight::error::FlightError::Tonic(status)) = bob.execute(SQL.into(), None).await
    else {
        panic!("expected Flight denial");
    };
    let code = lakespace_sql::error::ErrorCode::PermissionDenied;
    assert_eq!(status.code(), tonic::Code::PermissionDenied);
    assert_eq!(
        status.metadata().get("lakespace-code").unwrap(),
        code.as_str()
    );
    assert_eq!(
        status.metadata().get("lakespace-sqlstate").unwrap(),
        code.sqlstate()
    );
    assert!(matches!(*c.probe.0.lock().unwrap(), State::Off));
}

// Entry point for a single isolated, serial statement. Return numeric evidence only.
async fn trial(
    c: &Coordinator,
    gate: &Gate,
    alice: &mut Client,
    pins: &Pins,
    arm: Arm,
    oracle: i128,
) -> (
    arrow::datatypes::SchemaRef,
    Statistics,
    Vec<serde_json::Value>,
    u128,
) {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::physical_plan::{
        ExecutionPlanProperties,
        aggregates::{AggregateExec, AggregateMode as Mode},
        joins::HashJoinExec,
        repartition::RepartitionExec,
    };
    use lakespace_iceberg::LakeSpaceDistributedIcebergScanExec as Scan;
    gate.arm(c, pins.clone(), arm);
    let started = std::time::Instant::now();
    let info = alice
        .execute(SQL.into(), None)
        .await
        .unwrap_or_else(|_| panic!("Q17 admission"));
    let id = Uuid::try_parse_ascii(&info.app_metadata).expect("statement ID");
    let root = match &*c.probe.0.lock().unwrap() {
        State::Planned(key, w) if *key == id => w.upgrade().expect("live root"),
        _ => panic!("missing eligible local statement"),
    };
    assert_eq!(info.endpoint.len(), 1);
    let batches: Vec<arrow::record_batch::RecordBatch> = alice
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap_or_else(|_| panic!("Q17 fetch"))
        .try_collect()
        .await
        .unwrap_or_else(|_| panic!("Q17 stream"));
    let wall_us = started.elapsed().as_micros();
    assert!(matches!(*c.probe.0.lock().unwrap(),State::Complete(key,1) if key==id));
    assert!(gate.0.lock().unwrap().is_none());
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let row = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    assert!(row.schema() == root.schema());
    let a = row
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert!(a.is_valid(0) && a.value(0) == oracle);
    let mut evidence = Vec::new();
    let mut modes = Vec::new();
    let (mut scans, mut joins, mut exchanges) = (0, 0, 0);
    root.apply(|p| {
        let kind = if p.is::<Scan>() {
            scans += 1;
            1
        } else if p.is::<HashJoinExec>() {
            joins += 1;
            2
        } else if p.is::<RepartitionExec>() {
            exchanges += 1;
            3
        } else if let Some(g) = p.downcast_ref::<AggregateExec>() {
            if g.group_expr().is_empty() {
                return Ok(TreeNodeRecursion::Continue);
            }
            modes.push(*g.mode());
            match g.mode() {
                Mode::Partial => 4,
                Mode::FinalPartitioned => 5,
                Mode::SinglePartitioned => 6,
                _ => panic!("AVG mode"),
            }
        } else {
            return Ok(TreeNodeRecursion::Continue);
        };
        let m = p.metrics().expect("executed metrics");
        let n = p.output_partitioning().partition_count();
        assert!((1..=64).contains(&n));
        let parts = (0..n)
            .map(|i| m.for_partition(i).output_rows())
            .collect::<Vec<_>>();
        evidence.push(json!({
            "node": kind, "rows": m.output_rows().expect("rows"), "partitions": parts,
            "bypass": m.sum_by_name("skipped_aggregation_rows").map(|v| v.as_usize()),
            "spill_bytes": m.spilled_bytes(),
        }));
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("graph");
    assert_eq!((scans, joins, exchanges), (3, 2, 2));
    match arm {
        Arm::Stock => assert_eq!(modes, [Mode::FinalPartitioned, Mode::Partial]),
        Arm::Single => assert_eq!(modes, [Mode::SinglePartitioned]),
    }
    let r = c.record(id).await.ok().flatten().expect("persisted record");
    assert!(
        r.query_id == id.to_string()
            && r.state == "succeeded"
            && r.kind == "read"
            && r.user == "alice"
            && r.role == "builder"
            && r.finished_at_ms.is_some()
            && r.error_code.is_none()
    );
    let stats = r.statistics.expect("statistics");
    assert_eq!(stats.rows_produced, Some(1));
    for (uuid, snapshot) in pins {
        let t = c
            .snapshot(id, uuid, Some("alice"))
            .await
            .unwrap_or_else(|_| panic!("persisted pin"));
        assert!(t.id == *snapshot && t.transaction.is_none());
    }
    *c.probe.0.lock().unwrap() = State::Off;
    (row.schema(), stats, evidence, wall_us)
}

// Four whole files per input. Each fact file has distinct keys, so the
// ordinary partial AVG can cross DF56's 100,000-row bypass threshold.
const KEYS: i64 = 196_608;
const FILES: i64 = 4;

fn batch(fact: bool, file: i64) -> RecordBatch {
    use arrow::array::ArrayRef;
    // At 49,152 PART rows DF56 chose CollectLeft for the semi join.
    // Keep four files and extend the same key sequence to 262,144 rows.
    // All added keys exceed the largest fact key. Let DF choose the plan.
    let n = if fact { KEYS } else { 65_536 };
    let range = file * n..(file + 1) * n;
    let ids = Int64Array::from_iter_values(
        range
            .clone()
            .map(|i| if fact { i % n + 1 } else { i * 16 + 1 }),
    );
    let cols: Vec<(&str, ArrayRef)> = if fact {
        // Only key 1 has two low quantities (1,1,100,100). Each contributes
        // 70.00. Singleton-value groups and all-NULL groups cannot qualify.
        let qty = Decimal128Array::from_iter(range.clone().map(|i| match i % n {
            0 if file < 2 => Some(100),
            0 => Some(10000),
            16 => None,
            _ => Some(1000),
        }))
        .with_precision_and_scale(15, 2)
        .unwrap();
        let price = Decimal128Array::from_iter_values((0..n).map(|_| 7000))
            .with_precision_and_scale(15, 2)
            .unwrap();
        vec![
            ("l_orderkey", Arc::new(Int64Array::from_iter_values(range))),
            ("l_partkey", Arc::new(ids)),
            ("l_quantity", Arc::new(qty)),
            ("l_extendedprice", Arc::new(price)),
        ]
    } else {
        let brand = StringArray::from_iter_values(
            range
                .clone()
                .map(|i| if i % 3 == 2 { "Other" } else { "Brand#23" }),
        );
        let container = StringArray::from_iter_values(
            range.map(|i| if i % 3 == 1 { "Other" } else { "MED BOX" }),
        );
        vec![
            ("p_partkey", Arc::new(ids)),
            ("p_brand", Arc::new(brand)),
            ("p_container", Arc::new(container)),
        ]
    };
    RecordBatch::try_from_iter(cols).unwrap()
}

async fn seed(stack: &CatalogStack, ns: &str) {
    use lakespace_iceberg::StorageProfiles;
    use lakespace_iceberg_write::{
        intent::{IntentStore, TxnState},
        producer::Change,
        rest::RestCommitPort,
    };
    let writer = lakespace_iceberg_write::txn::Coordinator {
        port: Arc::new(
            RestCommitPort::connect(&stack.catalog_config(WRITER))
                .await
                .unwrap(),
        ),
        store: IntentStore::postgres(&stack.engine_db_config())
            .await
            .unwrap(),
        profiles: StorageProfiles::new().with_profile("write", stack.vended_profile(WRITER, None)),
        profile: "write".into(),
    };
    for name in ["lineitem", "part"] {
        let mut txn = writer
            .begin(&format!("{ns}.{name}"), "append")
            .await
            .unwrap();
        let mut files = vec![];
        for i in 0..FILES {
            let written = writer
                .write_local(
                    &txn,
                    &format!("batch{i}"),
                    false,
                    vec![batch(name == "lineitem", i)],
                )
                .await
                .unwrap();
            assert_eq!(written.len(), 1);
            files.extend(written);
        }
        let report = writer
            .commit(
                &mut txn,
                Change {
                    added_data: files,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(report.state, TxnState::Done);
    }
}

async fn run(client: &mut Client, sql: &str) -> Vec<RecordBatch> {
    let info = client
        .execute(sql.into(), None)
        .await
        .unwrap_or_else(|_| panic!("statement admission"));
    client
        .do_get(info.endpoint[0].ticket.clone().unwrap())
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

async fn login(channel: &Channel, user: &str, schema: &str) -> Client {
    let mut client = Client::new(channel.clone());
    client.handshake(user, "pw").await.unwrap();
    run(&mut client, &format!("USE SCHEMA {schema}")).await;
    run(&mut client, "ALTER SESSION SET USE_CACHED_RESULT = FALSE").await;
    client
}

async fn rejected(c: &Coordinator, gate: &Gate, client: &mut Client, pins: &Pins, value: i128) {
    gate.arm(c, pins.clone(), Arm::Single);
    let rows = run(client, SQL).await;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let a = rows
        .iter()
        .find(|b| b.num_rows() == 1)
        .unwrap()
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .unwrap();
    assert!(a.is_valid(0) && a.value(0) == value);
    assert!(gate.0.lock().unwrap().is_none());
    let mut state = c.probe.0.lock().unwrap();
    assert!(matches!(*state, State::Rejected));
    *state = State::Off;
}

#[test]
#[ignore = "requires engine/catalog-stack"]
fn authenticated_q17() {
    on_large_stack(|| async {
        tokio::time::timeout(Duration::from_secs(120), fixture())
            .await
            .expect("Q17 timeout");
    });
}

async fn fixture() {
    use crate::{FlightSqlGateway, Sessions, config::GatewayConfig, static_policy};
    use arrow_flight::flight_service_server::FlightServiceServer;
    use iceberg::transaction::{ApplyTransactionAction, Transaction};
    use sha2::{Digest, Sha256};

    let stack = CatalogStack::load();
    let read = stack.catalog_config(PLANNER);
    let write = stack.catalog_config(WRITER);
    let catalog = lakespace_iceberg::catalog::connect(&write).await.unwrap();
    let ns = format!("q17_{}", Uuid::now_v7().simple());
    let namespace = NamespaceIdent::new(ns.clone());
    catalog
        .create_namespace(&namespace, Default::default())
        .await
        .unwrap();
    let schema = format!("bench.{ns}");
    let l = format!("{schema}.lineitem");
    let p = format!("{schema}.part");
    let users=[("alice","builder"),("bob","blocked"),("rita","masked")].map(|(name,role)|{
        json!({"name":name,"salt":"0a0b","password_sha256":format!("{:x}",Sha256::digest(b"\x0a\x0bpw")),
            "default_role":role,"roles":[role]})
    });
    let text=json!({
        "listen":"127.0.0.1:0","users":users,
        "coordinator":{"db":stack.engine_db_config(),"name":ns,"heartbeat_secs":1},
        "databases":[{"name":"bench","iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,
            "scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},
            "ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "roles":[{"name":"builder","grants":[{"table":l},{"table":p}],
            "privileges":[{"privilege":"create","on":schema},{"privilege":"ownership","on":l},{"privilege":"ownership","on":p}]},
            {"name":"masked","grants":[{"table":l,"masks":{"l_extendedprice":"CAST(0 AS DECIMAL(15,2))"}},{"table":p}]},
            {"name":"blocked","grants":[{"table":l}]}]
    }).to_string();
    let config = GatewayConfig::parse(&text).unwrap_or_else(|_| panic!("fixture configuration"));
    let built = static_policy::build(&config, &text)
        .await
        .unwrap_or_else(|_| panic!("fixture catalog"));
    let (log, _) = QueryLog::start(&stack.engine_db_config(), "lakespace_engine", &ns)
        .await
        .unwrap();
    let c = Coordinator::new(
        Some(log),
        Duration::from_secs(1),
        Duration::from_secs(86400),
    );
    let gate = Gate::default();
    let shared = gate.clone();
    let owner = Arc::downgrade(&c);
    let factory = Arc::new(move |principal: &crate::Principal| {
        let mut s = (built.factory)(principal);
        s.context()
            .state_ref()
            .write()
            .config_mut()
            .options_mut()
            .execution
            .target_partitions = 4;
        shared.install(&mut s, owner.clone());
        s
    });
    let gateway = FlightSqlGateway::new(
        built.auth,
        factory,
        Arc::new(Sessions::new(Duration::from_secs(180))),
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
    let mut alice = login(&channel, "alice", &schema).await;
    run(&mut alice,&format!("CREATE TABLE {l} (l_orderkey BIGINT,l_partkey BIGINT,l_suppkey INT,l_linenumber INT,l_quantity DECIMAL(15,2),l_extendedprice DECIMAL(15,2))")).await;
    run(&mut alice,&format!("CREATE TABLE {p} (p_partkey BIGINT,p_name VARCHAR,p_mfgr VARCHAR,p_brand VARCHAR,p_type VARCHAR,p_size INT,p_container VARCHAR)")).await;
    seed(&stack, &ns).await;
    let ids = ["lineitem", "part"].map(|name| TableIdent::new(namespace.clone(), name.into()));
    let original = catalog.load_table(&ids[0]).await.unwrap();
    let part = catalog.load_table(&ids[1]).await.unwrap();
    let pins = [&original, &part].map(|t| {
        (
            t.metadata().uuid().to_string(),
            t.metadata().current_snapshot_id().unwrap(),
        )
    });
    denied(&c, &mut login(&channel, "bob", &schema).await).await;
    rejected(
        &c,
        &gate,
        &mut login(&channel, "rita", &schema).await,
        &pins,
        0,
    )
    .await;
    // 2 * 70.00 / 7.0 = 20.000000, independently of the physical plan.
    // Pair zero warms both arms. Alternate first position on the same pins.
    for pair in 0..=6 {
        let stock_first = pair % 2 == 0;
        let (first, second) = if stock_first {
            (Arm::Stock, Arm::Single)
        } else {
            (Arm::Single, Arm::Stock)
        };
        let a = trial(&c, &gate, &mut alice, &pins, first, 20_000_000).await;
        let b = trial(&c, &gate, &mut alice, &pins, second, 20_000_000).await;
        let (stock, single) = if stock_first { (a, b) } else { (b, a) };
        assert_eq!(stock.0, single.0);
        let counts = |metrics: &[serde_json::Value], node: u64| {
            metrics
                .iter()
                .filter(|m| m["node"] == node)
                .map(|m| m["rows"].as_u64().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(counts(&stock.2, 1), counts(&single.2, 1));
        assert_eq!(counts(&stock.2, 2), counts(&single.2, 2));
        assert_eq!(counts(&stock.2, 5), counts(&single.2, 6));
        let bypass = stock.2.iter().find(|m| m["node"] == 4).unwrap()["bypass"].as_u64();
        let avg_rows = *counts(&stock.2, 1).last().unwrap();
        let high_bypass = bypass.map(|n| n > avg_rows / 2);
        // Flight execute through stream drain includes test instrumentation.
        // Operator elapsed_compute and tracked pool reservations exclude process RSS.
        for (arm, (_, stats, nodes, wall_us)) in [("stock", stock), ("single", single)] {
            writeln!(
                std::io::stderr().lock(),
                "q17_pair {}",
                json!({
                    "pair":pair, "warmup":pair==0, "stock_first":stock_first, "arm":arm,
                    "flight_wall_us":wall_us, "operator_compute_ms":stats.cpu_time_ms,
                    "pool_peak_bytes":stats.peak_memory_bytes, "rows_scanned":stats.rows_scanned,
                    "bytes_read":stats.bytes_read, "typed_oracle":true, "nodes":nodes,
                    "stock_majority_bypass":high_bypass,
                })
            )
            .unwrap();
        }
    }
    let tx = Transaction::new(&original);
    tx.update_table_properties()
        .set("write.delete.mode".into(), "merge-on-read".into())
        .apply(tx)
        .unwrap()
        .commit(catalog.as_ref())
        .await
        .unwrap();
    run(&mut alice, "DELETE FROM lineitem WHERE l_orderkey=0").await;
    let after = catalog.load_table(&ids[0]).await.unwrap();
    let head = after.metadata().current_snapshot().unwrap();
    assert_eq!(head.parent_snapshot_id(), Some(pins[0].1));
    assert!(
        head.summary().additional_properties["added-delete-files"]
            .parse::<u64>()
            .unwrap()
            > 0
    );
    rejected(&c, &gate, &mut alice, &pins, 10_000_000).await;
    let mut latest = pins;
    latest[0].1 = head.snapshot_id();
    rejected(&c, &gate, &mut alice, &latest, 10_000_000).await;
    for id in ids {
        catalog.drop_table(&id).await.unwrap();
    }
    catalog.drop_namespace(&namespace).await.unwrap();
    server.abort();
    c.stop().await.unwrap();
}
