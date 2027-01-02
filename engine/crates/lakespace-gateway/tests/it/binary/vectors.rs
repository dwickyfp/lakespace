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

/// `VECTOR` columns through Flight SQL (NSQL-TYPE-015): `DESCRIBE` shows the
/// type, a similarity search ranks under the role's row filter, and a value
/// of the wrong length or with a `NULL` element is refused before the
/// commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn vector_columns_keep_their_length_and_rank_by_similarity() {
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
    let db = format!("vec_{suffix}");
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
        &format!("CREATE TABLE {o} (id BIGINT NOT NULL, body VARCHAR, e VECTOR(FLOAT, 3))"),
    )
    .await
    .unwrap();
    query(
        &mut cy,
        &format!(
            "INSERT INTO {o} VALUES (1, 'apples', '[1, 0, 0]'::VECTOR(FLOAT, 3)), \
             (2, 'pears', ARRAY_CONSTRUCT(0.9, 0.1, 0)), (3, 'trains', '[0, 0, 1]'::VECTOR(FLOAT, 3)), \
             (4, 'none', NULL)"
        ),
    )
    .await
    .unwrap();
    let described = query(&mut cy, &format!("DESCRIBE TABLE {o}"))
        .await
        .unwrap();
    assert!(
        described
            .iter()
            .any(|r| r.starts_with("e|VECTOR(FLOAT, 3)")),
        "{described:?}"
    );
    let nearest = format!(
        "SELECT id FROM {o} WHERE e IS NOT NULL \
         ORDER BY VECTOR_COSINE_SIMILARITY(e, '[1, 0.05, 0]'::VECTOR(FLOAT, 3)) DESC LIMIT 2"
    );
    assert_eq!(query(&mut cy, &nearest).await.unwrap(), ["1", "2"]);
    // The role's row filter (id <> 1) applies before the ranking.
    assert_eq!(query(&mut alice, &nearest).await.unwrap(), ["2", "3"]);
    for bad in [
        format!("INSERT INTO {o} VALUES (5, 'short', ARRAY_CONSTRUCT(1, 2))"),
        format!("INSERT INTO {o} VALUES (6, 'hole', ARRAY_CONSTRUCT(1, NULL, 2))"),
    ] {
        let (code, message) = refused(&mut cy, &bad).await;
        assert_eq!(code, ErrorCode::InvalidCast, "{bad}: {message}");
    }
    assert_eq!(
        query(&mut cy, &format!("SELECT count(*) FROM {o}"))
            .await
            .unwrap(),
        ["4"]
    );
}
