//! Vended credential loads of different tables overlap (no catalog needed).
//!
//! A loopback Iceberg REST catalog answers every table load after a fixed
//! delay and serves requests at the same time, so the time measured here is
//! LakeSpace's own: a lock in the credential cache that made one table's
//! load wait for another's would make the concurrent loads take as long as
//! the serial ones. The production-shaped check against Polaris
//! (`lakespace-iceberg-write` `vended_contention::`) reports the same
//! numbers for the real catalog, whose own capacity on a small runner sets
//! its ratio.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::future::join_all;
use iceberg::spec::{
    FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder,
    TableMetadataBuilder, Type,
};
use lakespace_iceberg::catalog::RestCatalogConfig;
use lakespace_iceberg::{StorageProfile, StorageProfiles};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const LAKE: &str = "lake";
const ROOT: &str = "s3://lake/wh";
const TABLES: usize = 8;
const SAME_TABLE_CALLERS: usize = 16;
/// The catalog's time per table load: long enough that scheduling noise on
/// a shared runner is small beside it.
const DELAY: Duration = Duration::from_millis(150);

#[derive(Default)]
struct Counts {
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    loads: AtomicUsize,
}

/// A minimal REST catalog: config, token, and table loads that take `DELAY`.
async fn serve(listener: TcpListener, counts: Arc<Counts>) {
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            return;
        };
        tokio::spawn(connection(stream, counts.clone()));
    }
}

async fn connection(mut stream: TcpStream, counts: Arc<Counts>) {
    let mut buf = Vec::new();
    loop {
        // One request: headers, then a body of Content-Length bytes.
        let head_end = loop {
            if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break i + 4;
            }
            let mut chunk = [0u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
        let length = head
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                k.eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())?
            })
            .unwrap_or(0);
        while buf.len() < head_end + length {
            let mut chunk = [0u8; 4096];
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
            }
        }
        buf.drain(..head_end + length);
        let path = head.split_whitespace().nth(1).unwrap_or("").to_string();
        let body = respond(&path, &counts).await;
        let reply = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
            body.len()
        );
        if stream.write_all(reply.as_bytes()).await.is_err() {
            return;
        }
    }
}

async fn respond(path: &str, counts: &Counts) -> String {
    if path.starts_with("/v1/config") {
        return r#"{"defaults":{},"overrides":{"prefix":"wh"}}"#.into();
    }
    if path.starts_with("/v1/oauth/tokens") {
        return r#"{"access_token":"t","token_type":"bearer","expires_in":3600}"#.into();
    }
    let table = path.rsplit('/').next().unwrap_or("").to_string();
    let now = counts.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    counts.max_in_flight.fetch_max(now, Ordering::SeqCst);
    tokio::time::sleep(DELAY).await;
    counts.in_flight.fetch_sub(1, Ordering::SeqCst);
    counts.loads.fetch_add(1, Ordering::SeqCst);
    let location = format!("{ROOT}/ns/{table}");
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "n", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap();
    let metadata = TableMetadataBuilder::new(
        schema,
        PartitionSpec::unpartition_spec(),
        SortOrder::unsorted_order(),
        location.clone(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata;
    let expires = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        + 3_600_000;
    serde_json::json!({
        "metadata-location": format!("{location}/metadata/v1.metadata.json"),
        "metadata": metadata,
        "config": {"s3.endpoint": "http://127.0.0.1:9", "s3.region": "us-east-1"},
        "storage-credentials": [{
            "prefix": location,
            "config": {
                "s3.access-key-id": "test-key",
                "s3.secret-access-key": "test-secret",
                "s3.session-token": "test-session",
                "s3.session-token-expires-at-ms": expires.to_string(),
            },
        }],
    })
    .to_string()
}

async fn catalog() -> (RestCatalogConfig, Arc<Counts>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let counts = Arc::new(Counts::default());
    tokio::spawn(serve(listener, counts.clone()));
    let config = RestCatalogConfig {
        uri,
        warehouse: "lakespace".into(),
        credential: "id:secret".into(),
        scope: "PRINCIPAL_ROLE:ALL".into(),
    };
    (config, counts)
}

fn profiles(config: &RestCatalogConfig) -> StorageProfiles {
    StorageProfiles::new().with_profile(LAKE, StorageProfile::vended(ROOT, config.clone()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn loads_of_different_tables_overlap() {
    let (config, counts) = catalog().await;
    let tables: Vec<String> = (0..TABLES).map(|i| format!("ns.t{i}")).collect();

    // Connected (config and token) before timing, on both sides.
    let p = profiles(&config);
    p.table_io(LAKE, "ns.warm").await.unwrap();
    counts.max_in_flight.store(0, Ordering::SeqCst);
    let started = Instant::now();
    join_all(tables.iter().map(|t| p.table_io(LAKE, t)))
        .await
        .into_iter()
        .for_each(|r| {
            r.unwrap();
        });
    let concurrent = started.elapsed();
    let overlap = counts.max_in_flight.load(Ordering::SeqCst);

    let p = profiles(&config);
    p.table_io(LAKE, "ns.warm").await.unwrap();
    let started = Instant::now();
    for t in &tables {
        p.table_io(LAKE, t).await.unwrap();
    }
    let serial = started.elapsed();

    println!(
        "{}",
        serde_json::json!({
            "tables": TABLES,
            "catalog_delay_ms": DELAY.as_millis(),
            "concurrent_ms": concurrent.as_secs_f64() * 1000.0,
            "serial_ms": serial.as_secs_f64() * 1000.0,
            "max_loads_in_flight": overlap,
        })
    );
    // Every table's load was at the catalog at once: none waited for another.
    assert_eq!(overlap, TABLES, "loads in flight together");
    // And the wall time is one load's, not the sum (serial is TABLES x DELAY).
    assert!(
        concurrent < DELAY * 3,
        "loads of different tables waited for each other: {concurrent:?} at once vs {serial:?} one after another"
    );
    assert!(serial >= DELAY * TABLES as u32, "{serial:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_misses_on_one_table_load_once() {
    let (config, counts) = catalog().await;
    let p = profiles(&config);
    p.table_io(LAKE, "ns.warm").await.unwrap();
    let before = counts.loads.load(Ordering::SeqCst);
    join_all((0..SAME_TABLE_CALLERS).map(|_| p.table_io(LAKE, "ns.one")))
        .await
        .into_iter()
        .for_each(|r| {
            r.unwrap();
        });
    assert_eq!(counts.loads.load(Ordering::SeqCst) - before, 1);
    assert_eq!(p.vended_loads(LAKE).unwrap(), 2);
}
