use super::row_change::error_code;
use super::transactions::client;
use super::*;
use iceberg::{Catalog, NamespaceIdent};
use lakespace_sql::ErrorCode;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use serde_json::json;

/// The LakeSpace code of a statement that fails.
async fn refused(c: &mut FlightSqlServiceClient<Channel>, sql: &str) -> ErrorCode {
    match c.execute(sql.to_string(), None).await {
        Err(arrow_flight::error::FlightError::Tonic(status)) => error_code(&status),
        other => panic!("{sql}: expected a LakeSpace error, got {other:?}"),
    }
}

/// Development environments through Flight SQL (grammar/ddl.md §3
/// (environments), NSQL-DDL-035): `CREATE ENVIRONMENT` branches every table
/// of a schema; under `USE ENVIRONMENT` reads and inserts use the branch and
/// `main` stays; `PROMOTE ENVIRONMENT` publishes every table, or none when
/// one table's `main` moved; `DROP ENVIRONMENT` drops the branches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn an_environment_branches_a_schema_and_promotes_it() {
    let stack = CatalogStack::load();
    let read = stack.catalog_config(PLANNER);
    let write = stack.catalog_config(WRITER);
    let catalog = lakespace_iceberg::catalog::connect(&write).await.unwrap();
    let suffix = uuid::Uuid::now_v7().simple();
    // A schema of its own: an environment branches every table in it.
    let namespace = format!("env_{suffix}");
    catalog
        .create_namespace(&NamespaceIdent::new(namespace.clone()), Default::default())
        .await
        .unwrap();
    let db = format!("env_{suffix}");
    let schema = format!("{db}.{namespace}");
    let orders = format!("{schema}.orders");
    let items = format!("{schema}.items");
    let dir = dir();
    let settings = json!({
        "listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("en_{suffix}"),"heartbeat_secs":1},
        "databases":[{"name":db,"iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,"scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},"ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "users":[
            {"name":"cy","salt":"0a0b","password_sha256":password_hash("0a0b","pw"),"default_role":"builder","roles":["builder"]},
            {"name":"alice","salt":"0c0d","password_sha256":password_hash("0c0d","pw"),"default_role":"reader","roles":["reader"]}],
        "roles":[
            {"name":"builder",
             "grants":[{"table":orders},{"table":items}],
             "privileges":[{"privilege":"create","on":schema},
                           {"privilege":"ownership","on":orders},{"privilege":"ownership","on":items}]},
            {"name":"reader", "grants":[{"table":orders},{"table":items}]}]
    });
    let path = dir.join("gateway.json");
    std::fs::write(&path, settings.to_string()).unwrap();
    let (_gateway, address) = start(&path);
    let mut cy = client(&address).await;
    cy.handshake("cy", "pw").await.unwrap();
    let mut alice = client(&address).await;
    alice.handshake("alice", "pw").await.unwrap();

    for sql in [
        format!("CREATE TABLE {orders} (id BIGINT, amount BIGINT)"),
        format!("CREATE TABLE {items} (id BIGINT)"),
        format!("INSERT INTO {orders} VALUES (1, 10)"),
        format!("INSERT INTO {items} VALUES (1)"),
        format!("CREATE ENVIRONMENT dev IN SCHEMA {schema}"),
    ] {
        query(&mut cy, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(
        query(&mut cy, &format!("SHOW ENVIRONMENTS IN SCHEMA {schema}"))
            .await
            .unwrap(),
        [format!("dev|{schema}|2")]
    );
    assert_eq!(
        refused(
            &mut cy,
            &format!("CREATE ENVIRONMENT dev IN SCHEMA {schema}")
        )
        .await,
        ErrorCode::ObjectExists
    );
    // A reader may not branch the schema.
    assert_eq!(
        refused(
            &mut alice,
            &format!("CREATE ENVIRONMENT mine IN SCHEMA {schema}")
        )
        .await,
        ErrorCode::PermissionDenied
    );

    // In the environment: the branch is read and written, main stays.
    query(&mut cy, "USE ENVIRONMENT dev").await.unwrap();
    query(&mut cy, &format!("INSERT INTO {orders} VALUES (2, 20)"))
        .await
        .unwrap();
    query(
        &mut cy,
        &format!("INSERT INTO {items} SELECT id + 1 FROM {items}"),
    )
    .await
    .unwrap();
    let count = |t: &str| format!("SELECT count(*) FROM {t}");
    assert_eq!(query(&mut cy, &count(&orders)).await.unwrap(), ["2"]);
    assert_eq!(query(&mut cy, &count(&items)).await.unwrap(), ["2"]);
    assert_eq!(
        refused(&mut cy, &format!("DELETE FROM {orders} WHERE id = 1")).await,
        ErrorCode::FeatureUnsupported
    );
    // Another session reads main.
    assert_eq!(query(&mut alice, &count(&orders)).await.unwrap(), ["1"]);
    query(&mut cy, "USE ENVIRONMENT NONE").await.unwrap();
    assert_eq!(query(&mut cy, &count(&orders)).await.unwrap(), ["1"]);

    // main moves on one table: promoting changes nothing.
    query(&mut cy, &format!("INSERT INTO {items} VALUES (9)"))
        .await
        .unwrap();
    assert_eq!(
        refused(
            &mut cy,
            &format!("PROMOTE ENVIRONMENT dev IN SCHEMA {schema}")
        )
        .await,
        ErrorCode::SerializationConflict
    );
    assert_eq!(query(&mut cy, &count(&orders)).await.unwrap(), ["1"]);
    // Without that table's branch, the rest promotes.
    query(&mut cy, &format!("ALTER TABLE {items} DROP BRANCH dev"))
        .await
        .unwrap();
    query(
        &mut cy,
        &format!("PROMOTE ENVIRONMENT dev IN SCHEMA {schema}"),
    )
    .await
    .unwrap();
    assert_eq!(query(&mut alice, &count(&orders)).await.unwrap(), ["2"]);
    assert_eq!(query(&mut alice, &count(&items)).await.unwrap(), ["2"]);

    query(&mut cy, &format!("DROP ENVIRONMENT dev IN SCHEMA {schema}"))
        .await
        .unwrap();
    assert!(
        query(&mut cy, &format!("SHOW ENVIRONMENTS IN SCHEMA {schema}"))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        refused(&mut cy, &format!("DROP ENVIRONMENT dev IN SCHEMA {schema}")).await,
        ErrorCode::ObjectNotFound
    );
    query(
        &mut cy,
        &format!("DROP ENVIRONMENT IF EXISTS dev IN SCHEMA {schema}"),
    )
    .await
    .unwrap();
}
