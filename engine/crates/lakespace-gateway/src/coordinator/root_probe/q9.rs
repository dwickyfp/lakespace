//! Explicit, single-process, serial vended-catalog test. No rule changes the plan.
//! Only numeric evidence from the owned fixture may leave this module.
mod join_metrics;
mod workload;
use super::*;
use crate::Sessions;
use arrow::array::{Array, Decimal128Array, Int64Array, RecordBatch, StringArray};
use arrow_flight::{
    HandshakeRequest, flight_service_client::FlightServiceClient,
    sql::client::FlightSqlServiceClient,
};
use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use futures::TryStreamExt;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use lakespace_iceberg::{
    cache_observation::{Observe, Receipt},
    io_cache,
    io_stats::{self, Counter},
};
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use serde_json::json;
use tonic::Code;
use tonic::transport::Channel;
use workload::*;
type Client = FlightSqlServiceClient<Channel>;
type Pin = (String, i64);
fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// A compact EdDSA JWS over `claims` with the contract's header.
fn sign(key: &Ed25519KeyPair, kid: &str, claims: &serde_json::Value) -> String {
    let header = serde_json::json!({"alg": "EdDSA", "typ": "lakespace-assertion+jwt", "kid": kid});
    let input = format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(header.to_string()),
        URL_SAFE_NO_PAD.encode(claims.to_string())
    );
    let signature = URL_SAFE_NO_PAD.encode(key.sign(input.as_bytes()).as_ref());
    format!("{input}.{signature}")
}

fn claims(sub: &str, kind: &str, role: &str, jti: &str) -> serde_json::Value {
    let iat = now();
    serde_json::json!({
        "iss": "lakespace-app", "aud": "lakespace-gateway", "sub": sub, "kind": kind,
        "role": role, "scv": 7, "sid": Uuid::new_v4().to_string(), "iat": iat, "exp": iat + 30, "jti": jti,
    })
}

/// Return the authenticated client or the refusal code.
async fn sign_in(
    channel: &Channel,
    token: &str,
) -> std::result::Result<FlightSqlServiceClient<Channel>, Code> {
    let mut request = tonic::Request::new(futures::stream::iter([HandshakeRequest::default()]));
    request.metadata_mut().insert(
        "authorization",
        format!("LakeSpace-Assertion {token}").parse().unwrap(),
    );
    let mut response = FlightServiceClient::new(channel.clone())
        .handshake(request)
        .await
        .map_err(|s| s.code())?
        .into_inner();
    let reply = response.message().await.map_err(|s| s.code())?.unwrap();
    let mut client = FlightSqlServiceClient::new(channel.clone());
    client.set_token(String::from_utf8(reply.payload.to_vec()).unwrap());
    Ok(client)
}

async fn run(client: &mut Client, sql: &str) -> Vec<RecordBatch> {
    let info = client
        .execute(sql.into(), None)
        .await
        .unwrap_or_else(|_| panic!("statement admission"));
    client
        .do_get(info.endpoint[0].ticket.clone().expect("fixture stream"))
        .await
        .unwrap_or_else(|_| panic!("fixture stream"))
        .try_collect()
        .await
        .unwrap_or_else(|_| panic!("fixture stream"))
}
async fn login(channel: &Channel, key: &Ed25519KeyPair, schema: &str, bob: bool) -> Client {
    let (user, role) = if bob {
        ("bob", "blocked")
    } else {
        ("alice", "builder")
    };
    let claim = claims(user, "user", role, &Uuid::new_v4().to_string());
    let mut client = sign_in(channel, &sign(key, "k1", &claim))
        .await
        .expect("assertion login");
    run(&mut client, &format!("USE SCHEMA {schema}")).await;
    run(&mut client, "ALTER SESSION SET USE_CACHED_RESULT = FALSE").await;
    client
}

// Ordered by the fixture's pin list. Exactly one local scan per table.
#[derive(Default, PartialEq, serde::Serialize)]
struct Scan {
    partitions: u64,
    ranges: u64,
    planned: u64,
    rows: u64,
    bytes: u64,
}
fn scans(
    root: &Arc<dyn ExecutionPlan>,
    pins: &[Pin],
    metadata: &[(String, i32)],
    case: &Case,
) -> Vec<Scan> {
    use datafusion::physical_plan::ExecutionPlanProperties;
    use lakespace_iceberg::LakeSpaceDistributedIcebergScanExec as Ice;
    let mut found: Vec<Option<Scan>> = (0..pins.len()).map(|_| None).collect();
    let mut stack = vec![root];
    while let Some(node) = stack.pop() {
        let children = node.children();
        if !children.is_empty() {
            assert!(!node.is::<Ice>());
            stack.extend(children);
            continue;
        }
        let d = node
            .downcast_ref::<Ice>()
            .expect("unsupported scan")
            .descriptor();
        let b = d.table.as_ref().unwrap();
        let i = pins
            .iter()
            .position(|(id, s)| *id == b.table_uuid && *s == b.snapshot_id)
            .expect("unbound scan");
        let (location, schema) = &metadata[case.tables[i]];
        assert!(
            *location == b.metadata_location
                && *schema == b.schema_id
                && !b.storage_profile.is_empty()
        );
        let n = d.partitions.len();
        assert!(d.names_stable && !b.row_lineage && !d.for_write && d.delete_files.is_empty());
        assert!(
            (1..=64).contains(&n)
                && n == d.total_partitions as usize
                && n == node.output_partitioning().partition_count()
        );
        let metrics = node.metrics().expect("scan metrics");
        let mut scan = Scan::default();
        for (j, p) in d.partitions.iter().enumerate() {
            assert!(
                p.partition_id as usize == j
                    && p.global_partition_id as usize == j
                    && !p.work.is_empty()
            );
            let part = metrics.for_partition(j);
            scan.partitions |= 1 << j;
            scan.rows += part.output_rows().expect("partition output") as u64;
            scan.bytes += part
                .sum_by_name("bytes_scanned")
                .expect("partition bytes")
                .as_usize() as u64;
            for w in &p.work {
                assert!(
                    w.delete_indexes.is_empty()
                        && w.delete_file_count == 0
                        && w.row_group_count > 0
                );
                scan.ranges += 1;
                scan.planned += u64::from(w.row_group_count);
            }
        }
        assert!(found[i].replace(scan).is_none());
    }
    found
        .into_iter()
        .map(|s| s.expect("missing scan"))
        .collect()
}

use Counter::*;
const COUNTERS: [Counter; 16] = [
    PlainRanges,
    RowGroupsPlanned,
    RowGroupsPruned,
    RowGroupsPrunedDynamic,
    DecodedColdGroups,
    DecodedFullGroups,
    DecodedPartialGroups,
    DecodedCacheMisses,
    DecodedCacheHits,
    DecodedWidenBytes,
    DataCacheMisses,
    ParquetReads,
    FooterReads,
    ParquetBytes,
    FooterBytes,
    DataDiskHits,
];
#[derive(serde::Serialize)]
struct Evidence {
    q: u8,
    tables: &'static [usize],
    scans: Vec<Scan>,
    joins: Vec<[usize; 3]>,
    counters: [u64; 16],
    observed: Option<Receipt>,
}
impl Evidence {
    fn check(&self, attempt: u8) {
        let [
            ranges,
            planned,
            pruned,
            dynamic,
            cold,
            full,
            partial,
            misses,
            hits,
            widen,
            blocks,
            reads,
            footers,
            bytes,
            footer_bytes,
            disk,
        ] = self.counters;
        assert_eq!(disk, 0);
        assert_eq!(self.scans.iter().map(|s| s.ranges).sum::<u64>(), ranges);
        assert_eq!(self.scans.iter().map(|s| s.planned).sum::<u64>(), planned);
        assert_eq!(self.scans.iter().map(|s| s.bytes).sum::<u64>(), bytes);
        assert_eq!(planned, pruned + dynamic + cold + full + partial);
        let Some(o) = &self.observed else { return };
        assert_eq!(o.attempt, attempt);
        assert_eq!(o.tables.len(), self.scans.len());
        for (t, s) in o.tables.iter().zip(&self.scans) {
            assert_eq!(
                (
                    t.partitions,
                    t.ranges,
                    t.planned,
                    t.read_bytes + t.footer_bytes
                ),
                (s.partitions, s.ranges, s.planned, s.bytes)
            );
        }
        let total = |f: fn(&lakespace_iceberg::cache_observation::Volume) -> u64| {
            o.tables.iter().map(f).sum::<u64>()
        };
        assert_eq!(
            [
                total(|t| t.widened_bytes),
                total(|t| t.blocks),
                total(|t| t.reads + t.footers),
                total(|t| t.footers),
                total(|t| t.footer_bytes)
            ],
            [widen, blocks, reads, footers, footer_bytes]
        );
        let mut counts = [0u64; 5];
        for g in &o.groups {
            counts[if g.projected == g.missing {
                0
            } else if g.missing == 0 {
                1
            } else {
                2
            }] += 1;
            counts[3] += u64::from(g.missing.count_ones());
            counts[4] += u64::from((g.projected ^ g.missing).count_ones());
            assert_eq!(g.decoded_buffer_bytes == 0, g.missing == 0);
        }
        assert_eq!(counts, [cold, full, partial, misses, hits]);
    }
}

struct Harness {
    channel: Channel,
    key: Ed25519KeyPair,
    schema: String,
    sessions: Arc<Sessions>,
    c: Arc<Coordinator>,
    pins: Vec<Pin>,
    metadata: Vec<(String, i32)>,
}
#[derive(PartialEq, Clone, Copy)]
enum Mode {
    Read,
    Deny,
    Cancel,
    WrongPin,
}
impl Harness {
    async fn attempt(
        &self,
        case: &Case,
        attempt: u8,
        on: bool,
        mode: Mode,
    ) -> Option<(arrow::datatypes::SchemaRef, Evidence)> {
        let c = &self.c;
        let mut client = login(&self.channel, &self.key, &self.schema, mode == Mode::Deny).await;
        let token = client.token().unwrap().clone();
        let pins: Vec<_> = case.tables.iter().map(|&i| self.pins[i].clone()).collect();
        let mut supplied = pins.clone();
        if mode == Mode::WrongPin {
            supplied[0].1 = if supplied[0].1 == 1 { 2 } else { 1 };
        }
        let observer = on.then(|| Observe::new(attempt, &supplied).unwrap());
        {
            let session = self.sessions.find(&token).unwrap();
            assert!(session.asserted.as_ref().is_some_and(|a| a.scv == 7));
            let mut sql = session
                .sql_session(None, case.sql)
                .await
                .unwrap_or_else(|_| panic!("fixture session"));
            sql.with_state(|state| {
                let mut config = state.config().clone();
                assert!(config.get_extension::<Observe>().is_none());
                if let Some(o) = &observer {
                    config.set_extension(o.clone())
                }
                Ok(SessionStateBuilder::new_from_existing(state)
                    .with_config(config)
                    .with_physical_optimizer_rule(Arc::new(Capture(Arc::downgrade(c))))
                    .build())
            })
            .unwrap_or_else(|_| panic!("fixture probe"));
        }
        let before = COUNTERS.map(io_stats::get);
        let cache = self.sessions.result_cache_stats();
        assert!(matches!(*c.probe.0.lock().unwrap(), State::Off));
        *c.probe.0.lock().unwrap() = State::Armed;
        let result = client.execute(case.sql.into(), None).await;
        if mode == Mode::Deny {
            assert!(self.sessions.result_cache_stats().hits == cache.hits);
            let Err(arrow_flight::error::FlightError::Tonic(status)) = result else {
                panic!("expected denial")
            };
            let code = lakespace_sql::error::ErrorCode::PermissionDenied;
            assert!(
                status.code() == Code::PermissionDenied
                    && status.metadata().get("lakespace-code").unwrap() == code.as_str()
                    && status.metadata().get("lakespace-sqlstate").unwrap() == code.sqlstate()
            );
            assert!(matches!(*c.probe.0.lock().unwrap(), State::Rejected));
            assert_eq!(before, COUNTERS.map(io_stats::get));
            *c.probe.0.lock().unwrap() = State::Off;
            drop(self.sessions.close(&token).unwrap());
            assert!(observer.and_then(Observe::finish).is_none());
            return None;
        }
        let info = result.unwrap_or_else(|_| panic!("admit read"));
        let id = Uuid::try_parse_ascii(&info.app_metadata).expect("statement");
        let root = match &*c.probe.0.lock().unwrap() {
            State::Planned(key, w) if *key == id => w.upgrade().expect("live local root"),
            _ => panic!("no identity witness"),
        };
        assert_eq!(info.endpoint.len(), 1);
        // Before DoGet only. This does not exercise active storage I/O cancellation.
        if mode == Mode::Cancel {
            assert!(
                self.sessions
                    .cancel_query(&id.to_string(), Some("alice"), "alice", None)
            );
        }
        let stream = client
            .do_get(info.endpoint[0].ticket.clone().unwrap())
            .await;
        let rows: std::result::Result<Vec<RecordBatch>, _> = match stream {
            Ok(s) => s.try_collect().await,
            Err(e) => Err(e),
        };
        let record = c.record(id).await.ok().flatten().expect("persisted read");
        assert!(
            record.query_id == id.to_string()
                && record.user == "alice"
                && record.role == "builder"
                && record.kind == "read"
        );
        assert!(record.finished_at_ms.is_some());
        let mut expected = cache;
        expected.disabled += 1;
        assert!(self.sessions.result_cache_stats() == expected);
        if mode == Mode::Cancel {
            assert!(
                rows.is_err()
                    && record.state == "cancelled"
                    && matches!(*c.probe.0.lock().unwrap(), State::Rejected)
            );
            *c.probe.0.lock().unwrap() = State::Off;
            drop(root);
            drop(self.sessions.close(&token).unwrap());
            assert!(observer.and_then(Observe::finish).is_none());
            return None;
        }
        let rows = rows.unwrap_or_else(|_| panic!("complete drain"));
        assert!(matches!(*c.probe.0.lock().unwrap(),State::Complete(k,1) if k==id));
        assert!(record.state == "succeeded" && record.error_code.is_none());
        let stats = record.statistics.expect("statistics");
        assert_eq!(stats.rows_produced, Some(1));
        for (uuid, pin) in &pins {
            assert!(
                c.snapshot(id, uuid, Some("alice"))
                    .await
                    .ok()
                    .is_some_and(|s| s.id == *pin)
            );
        }
        oracle(&rows, case.q);
        let schema = root.schema();
        assert!(rows.iter().all(|r| r.schema() == schema));
        let joins =
            join_metrics::inner_joins(&root, pins.len() - 1).expect("unsupported join graph");
        assert!(joins.iter().flatten().all(|&v| v > 0));
        let scans = scans(&root, &pins, &self.metadata, case);
        let counters: [u64; 16] =
            std::array::from_fn(|i| io_stats::get(COUNTERS[i]).checked_sub(before[i]).unwrap());
        assert_eq!(stats.bytes_read as u64, counters[13]);
        assert_eq!(
            stats.rows_scanned as u64,
            scans.iter().map(|s| s.rows).sum::<u64>()
        );
        drop(root);
        drop(self.sessions.close(&token).unwrap());
        *c.probe.0.lock().unwrap() = State::Off;
        if mode == Mode::WrongPin {
            let partitions = scans.iter().map(|s| s.partitions).collect::<Vec<_>>();
            assert!(observer.is_some_and(|o| o.rejected_wrong_snapshot(&partitions)));
            return None;
        }
        let observed = observer.and_then(Observe::finish);
        assert_eq!(observed.is_some(), on);
        let e = Evidence {
            q: case.q,
            tables: case.tables,
            scans,
            joins,
            counters,
            observed,
        };
        e.check(attempt);
        Some((schema, e))
    }
}

#[test]
#[ignore = "requires dedicated serial engine/catalog-stack"]
fn mixed() {
    on_large_stack(|| async {
        tokio::time::timeout(Duration::from_secs(240), fixture())
            .await
            .expect("mixed fixture timeout");
    });
}

async fn fixture() {
    use crate::{FlightSqlGateway, config::GatewayConfig, static_policy};
    use arrow_flight::flight_service_server::FlightServiceServer;

    use sha2::{Digest, Sha256};

    // Explicit test process only. No disk tier or cache admission changes.
    io_cache::configure(
        io_cache::CacheBudget::for_memory(Some(2 << 20), Some(512 << 20))
            .with_decoded(Some(96 << 10)),
        600,
    )
    .unwrap();
    let stack = CatalogStack::load();
    let read = stack.catalog_config(PLANNER);
    let write = stack.catalog_config(WRITER);
    let catalog = lakespace_iceberg::catalog::connect(&write)
        .await
        .unwrap_or_else(|_| panic!("fixture setup"));
    let ns = format!("q9_{}", Uuid::now_v7().simple());
    let namespace = NamespaceIdent::new(ns.clone());
    catalog
        .create_namespace(&namespace, Default::default())
        .await
        .unwrap_or_else(|_| panic!("fixture setup"));
    let schema = format!("bench.{ns}");
    let key = Ed25519KeyPair::generate().unwrap();
    let tables = TABLES.map(|(t, _)| format!("{schema}.{t}"));
    let grants = tables
        .iter()
        .map(|t| json!({"table":t}))
        .collect::<Vec<_>>();
    let mut privileges = vec![json!({"privilege":"create","on":schema})];
    privileges.extend(
        tables
            .iter()
            .map(|t| json!({"privilege":"ownership","on":t})),
    );
    let users=[("alice","builder"),("bob","blocked")].map(|(name,role)|{
        json!({"name":name,"salt":"0a0b","password_sha256":format!("{:x}",Sha256::digest(b"\x0a\x0bpw")),
            "default_role":role,"roles":[role]})
    });
    let text=json!({
        "listen":"127.0.0.1:0","users":users,"assertion_keys":{"k1":STANDARD.encode(key.public_key().as_ref())},
        "coordinator":{"db":stack.engine_db_config(),"name":ns,"heartbeat_secs":1},
        "databases":[{"name":"bench","iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,
            "scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},
            "ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "roles":[{"name":"builder","grants":grants,"privileges":privileges},
        {"name":"blocked","grants":[{"table":tables[0]}]}]
    }).to_string();
    let config = GatewayConfig::parse(&text).unwrap_or_else(|_| panic!("fixture configuration"));
    let built = static_policy::build(&config, &text)
        .await
        .unwrap_or_else(|_| panic!("fixture catalog"));
    let (log, _) = QueryLog::start(&stack.engine_db_config(), "lakespace_engine", &ns)
        .await
        .unwrap_or_else(|_| panic!("fixture setup"));
    let c = Coordinator::new(
        Some(log),
        Duration::from_secs(1),
        Duration::from_secs(86400),
    );
    assert!(c.has_records());
    let verifier = crate::assertion::AssertionVerifier::new(
        &config.assertion_keys,
        now(),
        built.principals.clone(),
        built.policy.clone(),
        built.impersonations.clone(),
    )
    .unwrap_or_else(|_| panic!("verifier"));
    let sessions = Arc::new(Sessions::new(Duration::from_secs(180)));
    let gateway = FlightSqlGateway::new(built.auth, built.factory, sessions.clone())
        .with_assertions(Arc::new(verifier))
        .with_coordinator(c.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|_| panic!("fixture setup"));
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
        .unwrap_or_else(|_| panic!("fixture setup"));
    let mut alice = login(&channel, &key, &schema, false).await;
    seed(&mut alice).await;
    drop(sessions.close(alice.token().unwrap()).unwrap());
    let ids = TABLES.map(|(name, _)| TableIdent::new(namespace.clone(), name.into()));
    let mut pins = vec![];
    let mut locations = vec![];
    let mut metadata = vec![];
    for id in &ids {
        let t = catalog
            .load_table(id)
            .await
            .unwrap_or_else(|_| panic!("pin"));
        pins.push((
            t.metadata().uuid().to_string(),
            t.metadata().current_snapshot_id().unwrap(),
        ));
        locations.push(t.metadata().location().to_owned());
        metadata.push((
            t.metadata_location().unwrap().to_owned(),
            t.metadata().current_schema_id(),
        ));
    }
    let h = Harness {
        channel,
        key,
        schema,
        sessions,
        c: c.clone(),
        pins,
        metadata,
    };
    for enabled in [false, true] {
        for mode in [Mode::Deny, Mode::Cancel] {
            assert!(h.attempt(&CASES[0], 0, enabled, mode).await.is_none());
        }
    }
    assert!(
        h.attempt(&CASES[0], 0, true, Mode::WrongPin)
            .await
            .is_none()
    );
    let mut evidence: Vec<(arrow::datatypes::SchemaRef, Evidence)> = vec![];
    // Evict only owned fixture tables between sequences. Never reset between queries.
    for enabled in [false, true] {
        for location in &locations {
            io_cache::evict_location(location);
        }
        for (i, case) in CASES.iter().enumerate() {
            let attempt = evidence.len() as u8 + 1;
            let (schema, item) = h.attempt(case, attempt, enabled, Mode::Read).await.unwrap();
            if i == 0 {
                assert_eq!(item.counters[8], 0);
                assert!(item.counters[10] > 0);
            }
            if enabled {
                let (old_schema, old) = &evidence[i];
                assert!(*old_schema == schema && old.q == item.q && old.joins == item.joins);
                assert!(old.scans.iter().zip(&item.scans).all(|(a, b)| (
                    a.rows,
                    a.ranges,
                    a.planned,
                    a.partitions
                ) == (
                    b.rows,
                    b.ranges,
                    b.planned,
                    b.partitions
                )));
                // Replacement and dynamic pruning may vary. A cold comparison
                // must agree, including actual provider bytes and mask totals.
                if i == 0 {
                    assert!(old.counters == item.counters && old.scans == item.scans);
                }
            }
            evidence.push((schema, item));
        }
    }
    let measured = &evidence[CASES.len()..];
    // Descriptive pressure only. These masks cannot establish eviction of
    // the same column chunk or attribute a miss to the interleaved queries.
    let line = |i: usize| {
        measured[i]
            .1
            .observed
            .as_ref()
            .unwrap()
            .groups
            .iter()
            .filter(|g| g.table == 0)
    };
    assert!(line(1).any(|g| g.missing != g.projected));
    assert!([3, 5].into_iter().any(|i| line(i).any(|g| g.missing != 0)));
    for (i, (id, (uuid, snapshot))) in ids.iter().zip(&h.pins).enumerate() {
        let t = catalog
            .load_table(id)
            .await
            .unwrap_or_else(|_| panic!("verify pin"));
        assert!(
            t.metadata().uuid().to_string() == *uuid
                && t.metadata().current_snapshot_id() == Some(*snapshot)
                && t.metadata_location() == Some(h.metadata[i].0.as_str())
                && t.metadata().current_schema_id() == h.metadata[i].1
        );
    }
    assert_eq!(h.sessions.active(), 0);
    server.abort();
    c.stop().await.unwrap_or_else(|_| panic!("stop"));
    for id in ids {
        catalog
            .purge_table(&id)
            .await
            .unwrap_or_else(|_| panic!("owned table cleanup"));
    }
    catalog
        .drop_namespace(&namespace)
        .await
        .unwrap_or_else(|_| panic!("owned namespace cleanup"));
    for (i, (_, item)) in evidence.iter().enumerate() {
        println!("Q9_MIXED {}", json!({"attempt":i+1,"evidence":item}));
    }
}
