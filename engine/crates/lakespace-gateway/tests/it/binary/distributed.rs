//! The gateway runs reads on a cluster of `lakespace-worker` processes.
//!
//! Against the catalog stack: a scheduler process (planner principal) and
//! executor processes (executor principal) from the `lakespace-worker`
//! binary, and a gateway configured with `distributed`. Through Flight SQL:
//! - an aggregation over a managed Iceberg table returns the expected rows
//!   and its scan tasks run on the executors, not the gateway;
//! - a role's row filter and mask still apply (they are part of the plan the
//!   cluster receives);
//! - an executor started while the cluster serves queries takes tasks of
//!   the next ones, and no running process restarts (a query here finishes
//!   in well under the 200 ms before the executor starts, so joining in the
//!   middle of one is covered by `lakespace-iceberg-write`'s
//!   `ballista_scaling`, not here);
//! - with the scheduler stopped, the same query runs on the gateway. The
//!   original executors resume serving the same Flight SQL session when a
//!   replacement scheduler takes over the address;
//! - scheduler loss during a blocked scan returns the complete aggregate
//!   locally before the executor is released, then the session rejoins;
//! - a disconnected client and a statement timeout each free the only
//!   executor slot while a catalog read is still blocked;
//! - timings against a gateway without `distributed`, same table and host.
//!
//! Build the worker first: `cargo build --release -p lakespace-worker`, then
//! `cargo test --release -p lakespace-gateway --test it -- --ignored --nocapture binary::distributed::`.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use super::transactions::client;
use super::*;
use iceberg::spec::FormatVersion;
use iceberg::{Catalog, NamespaceIdent};
use lakespace_iceberg::StorageProfiles;
use lakespace_iceberg_write::intent::{IntentStore, TxnState};
use lakespace_iceberg_write::producer::Change;
use lakespace_iceberg_write::rest::RestCommitPort;
use lakespace_iceberg_write::txn::Coordinator;
use lakespace_testkit::catalog_stack::{CatalogStack, EXECUTOR, PLANNER, WRITER};
use lakespace_testkit::write_support::{WRITE_NS, fresh_table, orders};
use serde_json::json;
use tokio::time::timeout;

const FILES: i64 = 32;
const ROWS: i64 = 8_000_000;
const REPS: usize = 3;

/// Worker processes, stopped however the test ends.
struct Workers(Vec<(String, Child)>);

impl Drop for Workers {
    fn drop(&mut self) {
        for (_, c) in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Workers {
    fn running(&mut self, name: &str) -> bool {
        self.0
            .iter_mut()
            .find(|(n, _)| n == name)
            .is_some_and(|(_, c)| matches!(c.try_wait(), Ok(None)))
    }

    fn start_replacement(&mut self, dir: &Path) {
        self.0.push((
            "replacement".into(),
            spawn_worker(
                "scheduler",
                &dir.join("scheduler.json"),
                &dir.join("replacement.log"),
            ),
        ));
    }

    fn stop(&mut self, name: &str) {
        if let Some((_, c)) = self.0.iter_mut().find(|(n, _)| n == name) {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

fn worker_binary() -> PathBuf {
    let path =
        Path::new(env!("CARGO_BIN_EXE_lakespace-gateway")).with_file_name("lakespace-worker");
    assert!(
        path.exists(),
        "build the worker first: cargo build -p lakespace-worker (same profile)"
    );
    path
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Mode 600: a worker configuration holds a catalog credential.
fn write_private(path: &Path, text: &str) {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    std::io::Write::write_all(&mut f, text.as_bytes()).unwrap();
}

fn spawn_worker(role: &str, config: &Path, log: &Path) -> Child {
    let mut child = Command::new(worker_binary())
        .args([role, "--config", config.to_str().unwrap()])
        .stdout(Stdio::piped())
        .stderr(std::fs::File::create(log).unwrap())
        .spawn()
        .unwrap();
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .unwrap();
    assert!(line.starts_with("lakespace-worker"), "{role} did not start");
    child
}

fn scans_in(dir: &Path) -> impl Iterator<Item = serde_json::Value> {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|x| x == "jsonl"))
        .flat_map(|e| {
            std::fs::read_to_string(e.path())
                .unwrap_or_default()
                .lines()
                .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
                .collect::<Vec<_>>()
        })
}

fn executors_in(dir: &Path) -> BTreeSet<String> {
    scans_in(dir)
        .filter_map(|v| v["executor"].as_str().map(str::to_string))
        .collect()
}

fn clear_evidence(dir: &Path) {
    for e in std::fs::read_dir(dir).unwrap().filter_map(|e| e.ok()) {
        if e.path().extension().is_some_and(|x| x == "jsonl") {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

/// `region|count|sum(id)|sum(qty)` per region of `orders(0..ROWS)`, for the
/// regions `keep` selects, with qty read as `qty_as`.
fn expected(keep: impl Fn(&str) -> bool, qty_masked: bool) -> Vec<String> {
    let regions = ["north", "south", "east", "west"];
    let mut out: Vec<(String, i64, i128, i64)> =
        regions.iter().map(|r| (r.to_string(), 0, 0, 0)).collect();
    for id in 0..ROWS {
        let e = &mut out[(id % 4) as usize];
        e.1 += 1;
        e.2 += id as i128;
        if !qty_masked {
            e.3 += id % 100;
        }
    }
    let mut rows: Vec<String> = out
        .into_iter()
        .filter(|(r, ..)| keep(r))
        .map(|(r, n, s, q)| format!("{r}|{n}|{s}|{q}"))
        .collect();
    rows.sort();
    rows
}

async fn timed(c: &mut FlightSqlServiceClient<Channel>, sql: &str) -> (f64, Vec<String>) {
    let started = Instant::now();
    let rows = query(c, sql).await.unwrap();
    (started.elapsed().as_secs_f64() * 1000.0, rows)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

async fn write_fixture(
    stack: &CatalogStack,
) -> (Arc<iceberg_catalog_rest::RestCatalog>, Coordinator) {
    let writer = lakespace_iceberg::catalog::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !writer.namespace_exists(&ns).await.unwrap() {
        writer
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    let c = Coordinator {
        port: Arc::new(
            RestCommitPort::connect(&stack.catalog_config(WRITER))
                .await
                .unwrap(),
        ),
        store: IntentStore::postgres(&stack.engine_db_config())
            .await
            .unwrap(),
        profiles: StorageProfiles::new()
            .with_profile("lake_write", stack.vended_profile(WRITER, None)),
        profile: "lake_write".into(),
    };
    (writer, c)
}

fn profile(stack: &CatalogStack, db: &str, principal: &str) -> serde_json::Value {
    let rest = stack.catalog_config(principal);
    json!({ format!("lake.{db}"): {
        "uri": rest.uri, "warehouse": rest.warehouse, "credential": rest.credential,
        "scope": rest.scope, "lake_root": stack.lake_root(),
        "storage": {"s3.region": "us-east-1", "s3.path-style-access": "true"},
    }})
}

fn start_scheduler(dir: &Path, stack: &CatalogStack, db: &str) -> (Workers, u16) {
    let scheduler_port = free_port();
    let scheduler_config = dir.join("scheduler.json");
    write_private(
        &scheduler_config,
        &json!({"bind_host": "127.0.0.1", "external_host": "127.0.0.1",
                "port": scheduler_port, "profiles": profile(stack, db, PLANNER)})
        .to_string(),
    );
    let workers = Workers(vec![(
        "scheduler".into(),
        spawn_worker("scheduler", &scheduler_config, &dir.join("scheduler.log")),
    )]);
    (workers, scheduler_port)
}

fn start_executor(
    workers: &mut Workers,
    dir: &Path,
    scheduler_port: u16,
    profiles: serde_json::Value,
    i: usize,
    vcores: usize,
) {
    let path = dir.join(format!("exec-{i}.json"));
    let work = dir.join(format!("work-{i}"));
    std::fs::create_dir_all(&work).unwrap();
    write_private(
        &path,
        &json!({"bind_host": "127.0.0.1", "external_host": "127.0.0.1",
                "port": free_port(), "grpc_port": free_port(),
                "scheduler": format!("127.0.0.1:{scheduler_port}"),
                "executor_id": format!("exec-{i}"), "vcores": vcores, "work_dir": work,
                "evidence_file": dir.join("evidence").join(format!("exec-{i}.jsonl")),
                "profiles": profiles})
        .to_string(),
    );
    let child = spawn_worker("executor", &path, &dir.join(format!("exec-{i}.log")));
    workers.0.push((format!("exec-{i}"), child));
}

struct SingleSlot {
    workers: Workers,
    relay: super::merge_recovery::Relay,
    _gateway: Gateway,
    address: String,
    tables: [String; 2],
    evidence: PathBuf,
}

async fn single_slot(dir: &Path, cases: [&str; 2]) -> SingleSlot {
    use super::merge_recovery::Relay;

    let stack = CatalogStack::load();
    let (writer, coordinator) = write_fixture(&stack).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let db = format!("dist_{suffix}");
    // Each case needs a cold executor credential cache.
    let names = cases.map(|case| format!("{case}_{suffix}"));
    for name in &names {
        fresh_table(&writer, name, FormatVersion::V2).await;
        super::iceberg_stack::append(&coordinator, &format!("{WRITE_NS}.{name}"), 0..10).await;
    }

    let evidence = dir.join("evidence");
    std::fs::create_dir_all(&evidence).unwrap();
    let (mut workers, port) = start_scheduler(dir, &stack, &db);
    // Only the executor uses this relay. Reaching its barrier means the
    // scheduler dispatched a real scan and the only slot is occupied.
    let relay = Relay::new(&stack.catalog_config(EXECUTOR).uri, dir);
    let mut executor = profile(&stack, &db, EXECUTOR);
    executor[format!("lake.{db}")]["uri"] = json!(relay.uri);
    start_executor(&mut workers, dir, port, executor, 0, 1);

    let path = dir.join("gateway.json");
    let tables = names.map(|name| format!("{db}.{WRITE_NS}.{name}"));
    let planner = profile(&stack, &db, PLANNER);
    let settings = json!({
        "listen": "127.0.0.1:0",
        "distributed": {"scheduler": format!("127.0.0.1:{port}"), "partitions": 1, "databases": [db]},
        "databases": [{"name": db, "iceberg": planner[format!("lake.{db}")]}],
        "pools": [
            {"name": "default", "max_concurrent": 2, "memory_bytes": 268435456},
            {"name": "timed", "max_concurrent": 1, "memory_bytes": 268435456, "statement_timeout_ms": 7000}
        ],
        "users": [
            {"name":"reader", "salt":"0a0b", "password_sha256":password_hash("0a0b","pw"),
             "roles":["analyst"], "default_role":"analyst"},
            {"name":"limited", "salt":"0a0c", "password_sha256":password_hash("0a0c","pw"),
             "roles":["analyst"], "default_role":"analyst", "pool":"timed"}
        ],
        "roles": [{"name":"analyst", "grants":[{"table":tables[0]}, {"table":tables[1]}]}]
    });
    write_private(&path, &settings.to_string());
    let (_gateway, address) = start(&path);
    SingleSlot {
        workers,
        relay,
        _gateway,
        address,
        tables,
        evidence,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack) and the lakespace-worker binary"]
async fn timeout_and_disconnect_each_free_the_only_running_executor_slot() {
    let dir = dir();
    let SingleSlot {
        mut workers,
        relay,
        _gateway,
        address,
        tables,
        evidence,
    } = single_slot(&dir, ["disconnect", "timeout"]).await;
    let mut probe = client(&address).await;
    probe.handshake("reader", "pw").await.unwrap();

    for (user, table) in ["reader", "limited"].into_iter().zip(tables) {
        clear_evidence(&evidence);
        let mut c = client(&address).await;
        c.handshake(user, "pw").await.unwrap();
        relay.arm("GET", table.rsplit('.').next().unwrap());
        let sql = format!("SELECT SUM(id) FROM {table}");
        let call = tokio::spawn(async move { c.execute(sql, None).await });
        relay.reached().await;
        if user == "reader" {
            call.abort();
            assert!(call.await.unwrap_err().is_cancelled());
        } else {
            let result = timeout(Duration::from_secs(15), call)
                .await
                .expect("the workload pool did not stop the query")
                .unwrap();
            let Err(arrow_flight::error::FlightError::Tonic(status)) = result else {
                panic!("expected a statement timeout");
            };
            assert_eq!(
                status.metadata().get("lakespace-code").unwrap(),
                "LAKESPACE_QUERY_CANCELLED"
            );
        }

        // Keep the first response blocked. The next scan of this same
        // table needs both the slot and the per-table credential lock.
        let held = relay.disarm();
        let next = format!("SELECT SUM(id) FROM {table} WHERE id >= 2");
        let result = timeout(Duration::from_secs(12), query(&mut probe, &next)).await;
        assert_eq!(
            result.expect("the only executor slot stayed busy").unwrap(),
            ["44"]
        );
        assert!(
            executors_in(&evidence).contains("exec-0"),
            "the probe must execute on the worker"
        );
        assert!(workers.running("exec-0"));
        std::fs::write(held, []).unwrap();
    }
    drop(workers);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack) and the lakespace-worker binary"]
async fn scheduler_loss_during_a_blocked_scan_returns_one_complete_result_and_rejoins() {
    let dir = dir();
    let SingleSlot {
        mut workers,
        relay,
        _gateway,
        address,
        tables: [blocked, probe],
        evidence,
    } = single_slot(&dir, ["interrupted", "rejoined"]).await;
    let mut reader = client(&address).await;
    reader.handshake("reader", "pw").await.unwrap();

    // Only the executor uses the relay. Hold it before the first batch so
    // the gateway can safely run this read locally. Submit it exactly once.
    relay.arm("GET", blocked.rsplit('.').next().unwrap());
    let sql = format!("SELECT COUNT(*), SUM(id) FROM {blocked}");
    {
        let read = query(&mut reader, &sql);
        tokio::pin!(read);
        tokio::select! {
            biased;
            _ = &mut read => panic!("the read finished before scheduler loss"),
            () = relay.reached() => {}
        }
        assert!(workers.running("scheduler"));
        workers.stop("scheduler");
        assert!(!workers.running("scheduler"));
        let result = timeout(Duration::from_secs(15), read)
            .await
            .expect("scheduler loss stalled a blocked read");
        assert_eq!(result.unwrap(), ["10|45"]);
    }
    assert!(executors_in(&evidence).is_empty());
    assert!(workers.running("exec-0"));
    relay.release();

    // A late completion of the abandoned scan must not count as recovery.
    // Require executor evidence for a different table on the same session.
    workers.start_replacement(&dir);
    let table = probe.split_once('.').unwrap().1;
    // Keep each probe out of the session result cache during re-registration.
    let mut limit = 10_u64;
    timeout(Duration::from_secs(45), async {
        loop {
            assert!(workers.running("replacement"));
            assert!(workers.running("exec-0"));
            limit += 1;
            let next = format!("SELECT SUM(id) FROM {probe} WHERE id >= 2 AND id < {limit}");
            assert_eq!(query(&mut reader, &next).await.unwrap(), ["44"]);
            if scans_in(&evidence).any(|row| {
                row["executor"] == "exec-0"
                    && row["table"] == table
                    && row["rows"].as_u64().is_some_and(|n| n > 0)
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the original executor did not scan the second table after scheduler loss");
    drop(workers);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Compare visible Flight rows and require scan evidence so a gateway
/// fallback or a cached result cannot masquerade as distributed parity.
async fn governed_reads(remote_config: &Path, local_address: &str, table: &str, evidence: &Path) {
    // Isolate these requests from the deliberate scheduler-loss fallback
    // below. A worker can scan successfully before a later stage fails.
    let (mut gateway, address) = start(remote_config);
    let mut remote = client(&address).await;
    remote.handshake("ana", "pw").await.unwrap();
    let mut local = client(local_address).await;
    local.handshake("ana", "pw").await.unwrap();
    let top = format!(
        "select * exclude (region) replace (qty + 1 as qty) from {table} where id < 10 \
         qualify row_number() over (order by qty desc, id) = 1"
    );
    let union = format!(
        "select id, qty from {table} where id between 3 and 5 \
         union all by name select qty, try_cast(region as int) as code from {table} where id = 8"
    );
    for (sql, expected) in [(top, vec!["0|1"]), (union, vec!["4|0|NULL", "NULL|0|NULL"])] {
        clear_evidence(evidence);
        for c in [&mut local, &mut remote] {
            let mut rows = query(c, &sql).await.unwrap();
            rows.sort();
            assert_eq!(rows, expected, "{sql}");
        }
        assert!(!executors_in(evidence).is_empty(), "no worker scan: {sql}");
    }

    // Each file contains a north row with a nonzero quantity and a south
    // row. Only the masked north row and its two children should survive.
    let stride = ROWS / FILES;
    let input = format!("(select id, qty from {table} where id % {stride} in (4, 5)) s");
    let call = "flatten(input => array_construct(s.qty, s.qty + 1))";
    let mut expected = Vec::new();
    for i in 0..FILES {
        for index in 0..2 {
            expected.push(format!("{}|{index}|{index}", i * stride + 4));
        }
    }
    expected.sort();
    for (source, seq) in [
        (format!("lateral {call}"), ""),
        (format!("table({call})"), ", f.seq"),
    ] {
        let sql = format!("select s.id, f.index, to_json(f.value){seq} from {input}, {source} f");
        clear_evidence(evidence);
        for c in [&mut local, &mut remote] {
            let mut actual = query(c, &sql).await.unwrap();
            if !seq.is_empty() {
                let mut parents = std::collections::BTreeMap::new();
                for row in &mut actual {
                    let (values, seq) = row.rsplit_once('|').unwrap();
                    let id = values.split_once('|').unwrap().0.to_owned();
                    let number = seq.parse::<i64>().unwrap();
                    assert_eq!(*parents.entry(id).or_insert(number), number);
                    row.truncate(values.len());
                }
                assert_eq!(
                    parents.values().collect::<BTreeSet<_>>().len(),
                    FILES as usize
                );
            }
            actual.sort();
            assert_eq!(actual, expected, "{sql}");
        }
        assert_eq!(
            executors_in(evidence).len(),
            2,
            "expected both workers: {sql}"
        );
    }
    gateway.kill().unwrap();
    gateway.wait().unwrap();
    assert!(
        !gateway
            .take_stderr()
            .contains("a query runs on the gateway instead"),
        "a governed query fell back to the gateway after dispatch"
    );
}

/// Serve only the model definition. Source identity, caller policies,
/// planning, worker scans and results all go through the real gateway.
async fn semantic_read(dir: &Path, stack: &CatalogStack, table: &str, evidence: &Path) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let token = uuid::Uuid::new_v4().simple().to_string();
    let secret = dir.join("semantic-token");
    write_private(&secret, &token);
    let db = table.split_once('.').unwrap().0;
    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("distributed.json")).unwrap()).unwrap();
    config["roles"][1]["privileges"] = json!([
        {"privilege":"usage", "on":db},
        {"privilege":"usage", "on":format!("{db}.{WRITE_NS}")}
    ]);
    config["semantic_views"] = json!({
        "endpoint": format!("http://{}", listener.local_addr().unwrap()),
        "token": {"file": secret}
    });
    config["coordinator"] = json!({"db":stack.engine_db_config(), "name":db, "heartbeat_secs":1});
    let catalog = &mut config["databases"][0]["iceberg"];
    catalog["ddl_credential"] = json!(stack.catalog_config(WRITER).credential);
    catalog["engine_db"] = json!(stack.engine_db_config());
    let path = dir.join("semantic.json");
    write_private(&path, &config.to_string());
    let (mut gateway, address) = start(&path);
    let mut session = client(&address).await;
    session.handshake("ana", "pw").await.unwrap();
    let mut action = session
        .do_action(arrow_flight::Action::new(
            "BindSemanticSources",
            json!([table]).to_string().into_bytes(),
        ))
        .await
        .unwrap();
    let ids: serde_json::Value =
        serde_json::from_slice(&action.message().await.unwrap().unwrap().body).unwrap();
    assert!(ids[table].as_str().is_some_and(|id| !id.is_empty()));
    let metric = |name: &str, expression: &str| {
        json!({
            "name": name, "expression":expression, "base_dataset":"orders",
            "allowed_dimensions":[], "non_additive_dimensions":[]
        })
    };
    let model = json!({
        "view_id": uuid::Uuid::new_v4().to_string(), "version":1, "fingerprint":"a".repeat(64),
        "datasets":[{"name":"orders", "source":table, "object_id":ids[table],
                     "dimensions":[{"name":"region", "expression":"orders.region"}]}],
        "metrics":[metric("num_orders","count(*)"), metric("total_id","sum(id)"), metric("units","sum(orders.qty)")],
        "relationships":[]
    }).to_string();

    let resolve = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut reader = tokio::io::BufReader::new(socket);
        let mut length = None;
        let mut authorized = false;
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).await.unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            if let Some((key, value)) = line.split_once(':') {
                if key.eq_ignore_ascii_case("content-length") {
                    length = Some(value.trim().parse::<usize>().unwrap());
                }
                if key.eq_ignore_ascii_case("x-lakespace-internal-token") {
                    authorized = value.trim() == token;
                }
            }
        }
        assert!(authorized);
        let mut body = vec![0; length.unwrap()];
        reader.read_exact(&mut body).await.unwrap();
        let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(
            request,
            json!({"user":"ana", "role":"north", "database":db, "schema":WRITE_NS, "name":"sales"})
        );
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{model}",
            model.len()
        );
        reader
            .get_mut()
            .write_all(response.as_bytes())
            .await
            .unwrap();
    };
    let sql = format!(
        "SELECT * FROM SEMANTIC_VIEW({db}.{WRITE_NS}.sales DIMENSIONS orders.region \
         METRICS num_orders, total_id, units WHERE region IN ('north','south'))"
    );
    clear_evidence(evidence);
    let (_, rows) = timeout(Duration::from_secs(45), async {
        tokio::join!(resolve, query(&mut session, &sql))
    })
    .await
    .expect("semantic view lookup or distributed query stalled");
    assert_eq!(rows.unwrap(), expected(|r| r == "north", true));
    assert_eq!(
        executors_in(evidence).len(),
        2,
        "both workers must scan the semantic source"
    );
    gateway.kill().unwrap();
    gateway.wait().unwrap();
    let log = gateway.take_stderr();
    assert!(!log.contains("a query runs on the gateway instead"));
    assert!(!log.contains(&token));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack) and the lakespace-worker binary"]
async fn reads_run_on_a_cluster_of_worker_processes() {
    let stack = CatalogStack::load();
    let (writer, c) = write_fixture(&stack).await;
    let suffix = uuid::Uuid::now_v7().simple();
    let name = format!("distributed_{suffix}");
    fresh_table(&writer, &name, FormatVersion::V2).await;
    let ident = format!("{WRITE_NS}.{name}");
    let mut txn = c.begin(&ident, "append").await.unwrap();
    let mut files = Vec::new();
    let per_file = ROWS / FILES;
    for f in 0..FILES {
        let from = f * per_file;
        let batches: Vec<_> = (from..from + per_file)
            .step_by(50_000)
            .map(|b| orders(b..(b + 50_000).min(from + per_file)))
            .collect();
        files.extend(
            c.write_local(&txn, &format!("f{f}"), false, batches)
                .await
                .unwrap(),
        );
    }
    let r = c
        .commit(
            &mut txn,
            Change {
                added_data: files,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(r.state, TxnState::Done);

    // Workers: the scheduler as the planner principal, executors as the
    // executor principal, under the gateway's profile name for the database.
    let db = format!("dist_{suffix}");
    let table = format!("{db}.{ident}");
    let dir = dir();
    let evidence = dir.join("evidence");
    std::fs::create_dir_all(&evidence).unwrap();
    let (mut workers, scheduler_port) = start_scheduler(&dir, &stack, &db);
    let start_executor = |workers: &mut Workers, i: usize| {
        start_executor(
            workers,
            &dir,
            scheduler_port,
            profile(&stack, &db, EXECUTOR),
            i,
            2,
        );
    };
    start_executor(&mut workers, 0);
    start_executor(&mut workers, 1);

    // Two gateways on the same table: one with the cluster, one without.
    let read = stack.catalog_config(PLANNER);
    let gateway_config = |distributed: bool, file: &str| {
        let mut settings = json!({
            "listen": "127.0.0.1:0",
            "databases": [{"name": db, "iceberg": {
                "uri": read.uri, "warehouse": read.warehouse, "credential": read.credential,
                "scope": read.scope, "lake_root": stack.lake_root(),
                "storage": {"s3.region": "us-east-1", "s3.path-style-access": "true"}}}],
            "users": [
                {"name": "full", "salt": "0a0b", "password_sha256": password_hash("0a0b", "pw"),
                 "default_role": "everything", "roles": ["everything"]},
                {"name": "ana", "salt": "0c0d", "password_sha256": password_hash("0c0d", "pw"),
                 "default_role": "north", "roles": ["north"]}],
            "roles": [
                {"name": "everything", "grants": [{"table": table}]},
                {"name": "north", "grants": [{"table": table,
                  "row_filter": "region = 'north'", "masks": {"qty": "0"}}]}]
        });
        if distributed {
            settings["distributed"] = json!({"scheduler": format!("127.0.0.1:{scheduler_port}"), "partitions": 8,
                       "databases": [db]});
        }
        let path = dir.join(file);
        write_private(&path, &settings.to_string());
        path
    };
    let (mut gateway, address) = start(&gateway_config(true, "distributed.json"));
    let (_local_gateway, local_address) = start(&gateway_config(false, "local.json"));
    let mut full = client(&address).await;
    full.handshake("full", "pw").await.unwrap();
    let mut ana = client(&address).await;
    ana.handshake("ana", "pw").await.unwrap();
    let mut local = client(&local_address).await;
    local.handshake("full", "pw").await.unwrap();

    // Each statement has its own text (`id > -n` keeps every row), so the
    // gateway's result cache never answers one: every run reads the table.
    let runs = std::sync::atomic::AtomicI64::new(1);
    let sql = || {
        let n = runs.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        format!(
            "SELECT region, COUNT(*), SUM(id), SUM(qty) FROM {table} WHERE id > -{n} \
             GROUP BY region ORDER BY region"
        )
    };
    let all = expected(|_| true, false);

    // The cluster runs the read.
    clear_evidence(&evidence);
    assert_eq!(query(&mut full, &sql()).await.unwrap(), all);
    let ran = executors_in(&evidence);
    assert!(
        ran.contains("exec-0") || ran.contains("exec-1"),
        "the executors ran the scan: {ran:?}"
    );

    // Row filter and mask apply on the cluster too.
    clear_evidence(&evidence);
    assert_eq!(
        query(&mut ana, &sql()).await.unwrap(),
        expected(|r| r == "north", true)
    );
    assert!(
        !executors_in(&evidence).is_empty(),
        "the filtered read ran on the cluster"
    );

    governed_reads(
        &dir.join("distributed.json"),
        &local_address,
        &table,
        &evidence,
    )
    .await;

    semantic_read(&dir, &stack, &table, &evidence).await;

    // Timings: the same query on the gateway alone and on two executors.
    assert_eq!(query(&mut local, &sql()).await.unwrap(), all);
    let (mut local_ms, mut two_ms) = (vec![], vec![]);
    for _ in 0..REPS {
        let (ms, rows) = timed(&mut local, &sql()).await;
        assert_eq!(rows, all);
        local_ms.push(ms);
        let (ms, rows) = timed(&mut full, &sql()).await;
        assert_eq!(rows, all);
        two_ms.push(ms);
    }

    // A third executor starts while a query is submitted; later queries use it.
    let running = {
        let address = address.clone();
        let sql = sql();
        tokio::spawn(async move {
            let mut c = client(&address).await;
            c.handshake("full", "pw").await.unwrap();
            query(&mut c, &sql).await.unwrap()
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    start_executor(&mut workers, 2);
    assert_eq!(
        running.await.unwrap(),
        all,
        "the query submitted as exec-2 started"
    );
    // A joining executor registers on its own schedule (process start, then
    // its first heartbeat). Ballista's default task distribution (bias) binds
    // tasks to the executors with the most free slots, ties in the order of
    // its executor map, which is fixed for the scheduler's life: one query
    // whose stages fit in exec-0 and exec-1's four slots may never reach
    // exec-2. Three queries at once need more slots than the first two
    // executors have, so a registered exec-2 must take tasks; they run until
    // it does, within a bound.
    let mut more = [client(&address).await, client(&address).await];
    for c in &mut more {
        c.handshake("full", "pw").await.unwrap();
    }
    let joined = Instant::now();
    let mut ran = BTreeSet::new();
    while !ran.contains("exec-2") && joined.elapsed() < Duration::from_secs(60) {
        clear_evidence(&evidence);
        let (a, b, c) = (sql(), sql(), sql());
        let [m1, m2] = &mut more;
        let (r0, r1, r2) = tokio::join!(query(&mut full, &a), query(m1, &b), query(m2, &c));
        for rows in [r0, r1, r2] {
            assert_eq!(rows.unwrap(), all);
        }
        ran = executors_in(&evidence);
    }
    if !ran.contains("exec-2") {
        // Name the cause: the joining executor's and the scheduler's own logs.
        let tail = |name: &str| {
            let log = std::fs::read_to_string(dir.join(name)).unwrap_or_default();
            let lines: Vec<&str> = log.lines().collect();
            lines[lines.len().saturating_sub(40)..].join("\n")
        };
        let alive = workers
            .0
            .iter_mut()
            .find(|(name, _)| name == "exec-2")
            .map(|(_, child)| format!("{:?}", child.try_wait()));
        panic!(
            "the new executor took tasks within 60 s: {ran:?}; exec-2 exit status: {alive:?}\n--- exec-2.log\n{}\n--- scheduler.log\n{}",
            tail("exec-2.log"),
            tail("scheduler.log")
        );
    }
    let mut three_ms = vec![];
    for _ in 0..REPS {
        let (ms, rows) = timed(&mut full, &sql()).await;
        assert_eq!(rows, all);
        three_ms.push(ms);
    }
    for name in ["scheduler", "exec-0", "exec-1", "exec-2"] {
        assert!(workers.running(name), "{name} kept running");
    }
    assert!(
        matches!(gateway.try_wait(), Ok(None)),
        "the gateway kept running"
    );

    // Without the scheduler the gateway runs the read itself.
    workers.stop("scheduler");
    clear_evidence(&evidence);
    let fallback = timeout(Duration::from_secs(15), query(&mut full, &sql())).await;
    assert_eq!(
        fallback.expect("scheduler loss stalled a read").unwrap(),
        all
    );
    assert!(
        executors_in(&evidence).is_empty(),
        "no executor ran it after the scheduler stopped"
    );

    // Ballista re-registers surviving executors on their next heartbeat.
    // The scheduler starts empty. Keep the gateway and Flight SQL session
    // open and require a new scan, so continued local fallback cannot pass.
    workers.start_replacement(&dir);
    timeout(Duration::from_secs(45), async {
        loop {
            assert!(workers.running("replacement"));
            assert_eq!(query(&mut full, &sql()).await.unwrap(), all);
            if !executors_in(&evidence).is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("the gateway and executors did not rejoin the replacement scheduler");
    for name in ["exec-0", "exec-1", "exec-2"] {
        assert!(
            workers.running(name),
            "{name} survived scheduler replacement"
        );
    }

    println!(
        "{}",
        json!({"measurement": "gateway_cluster", "rows": ROWS, "files": FILES, "reps": REPS,
               "gateway_only_ms": {"runs": local_ms, "median": median(local_ms.clone())},
               "two_executors_ms": {"runs": two_ms, "median": median(two_ms.clone())},
               "three_executors_ms": {"runs": three_ms, "median": median(three_ms.clone())},
               "executors_after_join": ran})
    );
    drop(workers);
    // The configurations hold credentials.
    let _ = std::fs::remove_dir_all(&dir);
}
