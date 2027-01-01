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

/// Branches and tags through Flight SQL (grammar/ddl.md §3 (branches and tags), NSQL-DDL-033):
///
/// - `ALTER TABLE ... CREATE TAG | BRANCH [AT (...)]` names a snapshot, and
///   `AT (TAG => ...)`, `AT (BRANCH => ...)` read it after `main` moved on;
/// - `SHOW BRANCHES IN TABLE` lists them; `DIFF` compares one with `main`;
/// - a reference of that name already there, a missing one, the other kind
///   and `main` are refused; `IF NOT EXISTS`, `OR REPLACE`, `IF EXISTS` work;
/// - the role's row filter applies to a branch read, and a role that cannot
///   alter the table cannot create one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn branches_and_tags_name_snapshots_read_under_the_role_policy() {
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
    let db = format!("refs_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let o = format!("{schema}.orders_{suffix}");
    let dir = dir();
    let settings = json!({
        "listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("rf_{suffix}"),"heartbeat_secs":1},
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
    query(&mut cy, &format!("ALTER TABLE {o} CREATE TAG v1"))
        .await
        .unwrap();
    query(&mut cy, &format!("INSERT INTO {o} VALUES (3, 30)"))
        .await
        .unwrap();
    query(&mut cy, &format!("UPDATE {o} SET v = 21 WHERE id = 2"))
        .await
        .unwrap();
    // A branch at the tag, and one at main's current snapshot.
    query(
        &mut cy,
        &format!("ALTER TABLE {o} CREATE BRANCH audit AT (TAG => 'v1') RETAIN 7 DAYS"),
    )
    .await
    .unwrap();
    query(&mut cy, &format!("ALTER TABLE {o} CREATE BRANCH now"))
        .await
        .unwrap();

    let count = |point: &str| format!("SELECT count(*), sum(v) FROM {o} {point}");
    assert_eq!(query(&mut cy, &count("")).await.unwrap(), ["3|61"]);
    assert_eq!(
        query(&mut cy, &count("AT (TAG => 'v1')")).await.unwrap(),
        ["2|30"]
    );
    assert_eq!(
        query(&mut cy, &count("AT (BRANCH => 'audit')"))
            .await
            .unwrap(),
        ["2|30"]
    );
    assert_eq!(
        query(&mut cy, &count("AT (BRANCH => 'now')"))
            .await
            .unwrap(),
        ["3|61"]
    );
    // DIFF of the tag and main.
    assert_eq!(
        query(
            &mut cy,
            &format!(
                "SELECT diff$action, id, v FROM DIFF({o} AT (TAG => 'v1'), {o}) KEY (id) ORDER BY id"
            )
        )
        .await
        .unwrap(),
        ["UPDATE|2|21", "INSERT|3|30"]
    );
    // SHOW BRANCHES lists both kinds by name; main is the table itself.
    let listed: Vec<String> = query(&mut cy, &format!("SHOW BRANCHES IN TABLE {o}"))
        .await
        .unwrap()
        .iter()
        .map(|r| {
            let c: Vec<&str> = r.split('|').collect();
            format!("{}|{}|{}", c[0], c[1], c[4])
        })
        .collect();
    assert_eq!(
        listed,
        ["audit|BRANCH|604800", "now|BRANCH|NULL", "v1|TAG|NULL"]
    );
    assert_eq!(
        query(&mut cy, &format!("SHOW BRANCHES LIKE 'v%' IN TABLE {o}"))
            .await
            .unwrap()
            .len(),
        1
    );

    // The role's row filter applies to a branch read too.
    assert_eq!(
        query(&mut alice, &count("AT (BRANCH => 'audit')"))
            .await
            .unwrap(),
        ["1|20"]
    );
    // A role that cannot alter the table cannot name its snapshots.
    let (code, _) = refused(&mut alice, &format!("ALTER TABLE {o} CREATE TAG t2")).await;
    assert_eq!(code, ErrorCode::PermissionDenied);

    // Names: taken, missing, the other kind and main.
    for (sql, want) in [
        (
            format!("ALTER TABLE {o} CREATE TAG v1"),
            ErrorCode::ObjectExists,
        ),
        (
            format!("ALTER TABLE {o} DROP BRANCH v1"),
            ErrorCode::FeatureUnsupported,
        ),
        (
            format!("ALTER TABLE {o} DROP TAG nope"),
            ErrorCode::ObjectNotFound,
        ),
        (
            format!("ALTER TABLE {o} CREATE BRANCH main"),
            ErrorCode::SyntaxError,
        ),
        (count("AT (BRANCH => 'v1')"), ErrorCode::FeatureUnsupported),
        (count("AT (TAG => 'nope')"), ErrorCode::ObjectNotFound),
    ] {
        let (code, message) = refused(&mut cy, &sql).await;
        assert_eq!(code, want, "{sql}: {message}");
    }
    query(
        &mut cy,
        &format!("ALTER TABLE {o} CREATE TAG IF NOT EXISTS v1"),
    )
    .await
    .unwrap();
    // OR REPLACE moves a tag; IF EXISTS drops nothing quietly.
    query(
        &mut cy,
        &format!("ALTER TABLE {o} CREATE OR REPLACE TAG v1"),
    )
    .await
    .unwrap();
    assert_eq!(
        query(&mut cy, &count("AT (TAG => 'v1')")).await.unwrap(),
        ["3|61"]
    );
    query(&mut cy, &format!("ALTER TABLE {o} DROP BRANCH now"))
        .await
        .unwrap();
    query(
        &mut cy,
        &format!("ALTER TABLE {o} DROP BRANCH IF EXISTS now"),
    )
    .await
    .unwrap();
    let (code, _) = refused(&mut cy, &count("AT (BRANCH => 'now')")).await;
    assert_eq!(code, ErrorCode::ObjectNotFound);
    // Expiry keeps the snapshot a branch names.
    query(
        &mut cy,
        &format!("ALTER TABLE {o} EXPIRE SNAPSHOTS RETAIN LAST 1"),
    )
    .await
    .unwrap();
    assert_eq!(
        query(&mut cy, &count("AT (BRANCH => 'audit')"))
            .await
            .unwrap(),
        ["2|30"]
    );
}
