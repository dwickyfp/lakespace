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

/// Write-audit-publish through Flight SQL (grammar/dml.md §1, ddl.md §3,
/// NSQL-DDL-034): an `INSERT ... AT (BRANCH => ...)` commits to the branch
/// and leaves `main`; `PUBLISH BRANCH` moves `main` to the branch's head;
/// a branch whose history no longer holds `main` is refused, and so are a
/// tag as a write target and a role that may not insert.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn a_write_to_a_branch_is_published_to_main() {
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
    let db = format!("wap_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let o = format!("{schema}.orders_{suffix}");
    let dir = dir();
    let settings = json!({
        "listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("wp_{suffix}"),"heartbeat_secs":1},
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
        &format!("CREATE TABLE {o} (id BIGINT NOT NULL, v INT)"),
    )
    .await
    .unwrap();
    query(&mut cy, &format!("INSERT INTO {o} VALUES (1, 10), (2, 20)"))
        .await
        .unwrap();
    query(&mut cy, &format!("ALTER TABLE {o} CREATE BRANCH audit"))
        .await
        .unwrap();
    query(
        &mut cy,
        &format!("INSERT INTO {o} AT (BRANCH => 'audit') VALUES (3, 30)"),
    )
    .await
    .unwrap();
    let count = |point: &str| format!("SELECT count(*), sum(v) FROM {o} {point}");
    // Audit: the branch has the new row, main does not.
    assert_eq!(query(&mut cy, &count("")).await.unwrap(), ["2|30"]);
    assert_eq!(
        query(&mut cy, &count("AT (BRANCH => 'audit')"))
            .await
            .unwrap(),
        ["3|60"]
    );
    // The row policy applies to a branch read.
    assert_eq!(
        query(&mut alice, &count("AT (BRANCH => 'audit')"))
            .await
            .unwrap(),
        ["2|50"]
    );
    let (code, _) = refused(&mut alice, &format!("ALTER TABLE {o} PUBLISH BRANCH audit")).await;
    assert_eq!(code, ErrorCode::PermissionDenied);
    // Publish: main moves to the branch's head.
    query(&mut cy, &format!("ALTER TABLE {o} PUBLISH BRANCH audit"))
        .await
        .unwrap();
    assert_eq!(query(&mut cy, &count("")).await.unwrap(), ["3|60"]);
    // Publishing again changes nothing.
    query(&mut cy, &format!("ALTER TABLE {o} PUBLISH BRANCH audit"))
        .await
        .unwrap();
    // main moves on, the branch too: the branch no longer holds main.
    query(&mut cy, &format!("INSERT INTO {o} VALUES (4, 40)"))
        .await
        .unwrap();
    query(
        &mut cy,
        &format!("INSERT INTO {o} AT (BRANCH => 'audit') VALUES (5, 50)"),
    )
    .await
    .unwrap();
    let (code, _) = refused(&mut cy, &format!("ALTER TABLE {o} PUBLISH BRANCH audit")).await;
    assert_eq!(code, ErrorCode::SerializationConflict);
    assert_eq!(query(&mut cy, &count("")).await.unwrap(), ["4|100"]);
    // A tag takes no writes; a missing branch is not found.
    query(&mut cy, &format!("ALTER TABLE {o} CREATE TAG v1"))
        .await
        .unwrap();
    let (code, _) = refused(
        &mut cy,
        &format!("INSERT INTO {o} AT (BRANCH => 'v1') VALUES (6, 60)"),
    )
    .await;
    assert_eq!(code, ErrorCode::FeatureUnsupported);
    let (code, _) = refused(
        &mut cy,
        &format!("INSERT INTO {o} AT (BRANCH => 'nope') VALUES (6, 60)"),
    )
    .await;
    assert_eq!(code, ErrorCode::ObjectNotFound);
}
