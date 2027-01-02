use super::row_change::error_code;
use super::transactions::client;
use super::*;
use iceberg::{Catalog, NamespaceIdent};
use lakespace_sql::ErrorCode;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;

/// The LakeSpace code and message of a statement that fails.
async fn refused(c: &mut FlightSqlServiceClient<Channel>, sql: &str) -> (ErrorCode, String) {
    match c.execute(sql.to_string(), None).await {
        Err(arrow_flight::error::FlightError::Tonic(status)) => {
            (error_code(&status), status.message().to_string())
        }
        other => panic!("{sql}: expected a LakeSpace error, got {other:?}"),
    }
}

/// `GEOGRAPHY` columns through Flight SQL (NSQL-FN-009): a table keeps WKB
/// the functions write, `DESCRIBE` shows the type, the functions read it
/// back and bytes that are not a geography are refused before the commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn geography_columns_keep_wkb_and_refuse_other_bytes() {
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
    let db = format!("geo_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let o = format!("{schema}.places_{suffix}");
    let dir = dir();
    let settings = json!({
        "listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("gg_{suffix}"),"heartbeat_secs":1},
        "databases":[{"name":db,"iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,"scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},"ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "users":[
            {"name":"cy","salt":"0a0b","password_sha256":password_hash("0a0b","pw"),"default_role":"builder","roles":["builder"]},
            {"name":"alice","salt":"0c0d","password_sha256":password_hash("0c0d","pw"),"default_role":"analyst","roles":["analyst"]}],
        "roles":[
            {"name":"builder",
             "grants":[{"table":o}],
             "privileges":[{"privilege":"create","on":schema},{"privilege":"ownership","on":o}]},
            {"name":"analyst",
             "grants":[{"table":o,"row_filter":"id <> 1"}]}]
    });
    let path = dir.join("gateway.json");
    std::fs::write(&path, settings.to_string()).unwrap();
    let (_gateway, address) = start(&path);
    let mut cy = client(&address).await;
    cy.handshake("cy", "pw").await.unwrap();
    let mut alice = client(&address).await;
    alice.handshake("alice", "pw").await.unwrap();

    query(
        &mut cy,
        &format!("CREATE TABLE {o} (id BIGINT NOT NULL, name VARCHAR, at GEOGRAPHY)"),
    )
    .await
    .unwrap();
    query(
        &mut cy,
        &format!(
            "INSERT INTO {o} VALUES (1, 'Jakarta', ST_MAKEPOINT(106.8456, -6.2088)), \
             (2, 'Bandung', TO_GEOGRAPHY('POINT(107.6191 -6.9175)')), (3, 'nowhere', NULL)"
        ),
    )
    .await
    .unwrap();
    let described = query(&mut cy, &format!("DESCRIBE TABLE {o}"))
        .await
        .unwrap();
    assert!(
        described.iter().any(|r| r.starts_with("at|GEOGRAPHY")),
        "{described:?}"
    );
    assert_eq!(
        query(
            &mut cy,
            &format!(
                "SELECT b.name, ROUND(ST_DISTANCE(a.at, b.at) / 1000) FROM {o} a, {o} b \
                 WHERE a.id = 1 AND b.id <> 1 AND b.at IS NOT NULL"
            )
        )
        .await
        .unwrap(),
        ["Bandung|116.0"]
    );
    // The role's row filter (id <> 1) applies as to any column.
    assert_eq!(
        query(
            &mut alice,
            &format!("SELECT ST_ASWKT(at) FROM {o} ORDER BY id")
        )
        .await
        .unwrap(),
        ["POINT(107.6191 -6.9175)", "NULL"]
    );
    let (code, message) = refused(
        &mut cy,
        &format!("INSERT INTO {o} VALUES (4, 'bytes', TO_BINARY('0102', 'HEX'))"),
    )
    .await;
    assert_eq!(code, ErrorCode::InvalidCast, "{message}");
    assert_eq!(
        query(&mut cy, &format!("SELECT count(*) FROM {o}"))
            .await
            .unwrap(),
        ["3"]
    );
}
