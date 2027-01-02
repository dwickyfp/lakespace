use std::time::Duration;

use iceberg::{Catalog, NamespaceIdent};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;

use super::{Channel, FlightSqlServiceClient, dir, password_hash, query, start};

/// Whether `EXPLAIN sql` reads `table`.
async fn reads(c: &mut FlightSqlServiceClient<Channel>, sql: &str, table: &str) -> bool {
    let plan = query(c, &format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .join("\n");
    plan.contains(&format!("TableScan: {table}"))
}

/// Waits until `EXPLAIN sql` reads `table`.
async fn answered_from(c: &mut FlightSqlServiceClient<Channel>, sql: &str, table: &str) {
    tokio::time::timeout(Duration::from_secs(40), async {
        while !reads(c, sql, table).await {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{sql} was not answered from {table}"));
}

/// A query that is a dynamic table's definition is answered from the table
/// (grammar/query.md §2.8, NSQL-QRY-021) while its published snapshot was
/// computed from the snapshots the query reads, and for a role whose
/// policies match the refresh's and who may read the table unfiltered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn a_query_is_answered_from_a_current_dynamic_table() {
    let stack = CatalogStack::load();
    let read = stack.catalog_config(PLANNER);
    let write = stack.catalog_config(WRITER);
    let catalog = catalog::connect(&write).await.unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !catalog.namespace_exists(&ns).await.unwrap() {
        catalog
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    let suffix = uuid::Uuid::now_v7().simple();
    let database = format!("answer_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let totals = format!("{schema}.totals_{suffix}");
    let settings = json!({
        "listen": "127.0.0.1:0",
        "coordinator": {"db":stack.engine_db_config(),"name":database},
        "databases": [{"name": database, "iceberg": {
            "uri": read.uri, "warehouse": read.warehouse, "credential": read.credential,
            "scope": read.scope, "lake_root": stack.lake_root(),
            "storage": {"s3.region": "us-east-1", "s3.path-style-access": "true"},
            "ddl_credential": write.credential, "engine_db": stack.engine_db_config()
        }}],
        "users": [
            {"name": "owner", "salt": "0a0b", "password_sha256": password_hash("0a0b","pw"),
             "default_role": "builder", "roles": ["builder"]},
            {"name": "filtered", "salt": "0c0d", "password_sha256": password_hash("0c0d","pw"),
             "default_role": "filtered", "roles": ["filtered"]},
            {"name": "plain", "salt": "0e0f", "password_sha256": password_hash("0e0f","pw"),
             "default_role": "plain", "roles": ["plain"]}
        ],
        "roles": [
            {"name": "builder", "grants": [{"table": orders}], "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "create dynamic table", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"kind": "dynamic_table", "privilege": "ownership", "on": totals},
                {"kind": "dynamic_table", "privilege": "select", "on": totals}
            ]},
            // Another row filter on the source: the stored rows are not its answer.
            {"name": "filtered", "grants": [{"table": orders, "row_filter": "amount > 10"}],
             "privileges": [{"kind": "dynamic_table", "privilege": "select", "on": totals}]},
            // The source alone: the table is not read for it.
            {"name": "plain", "grants": [{"table": orders}]}
        ]
    });
    let directory = dir();
    let config = directory.join("gateway.json");
    std::fs::write(&config, settings.to_string()).unwrap();
    let (_gateway, address) = start(&config);
    std::fs::remove_file(&config).unwrap();
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut owner = FlightSqlServiceClient::new(channel.clone());
    owner.handshake("owner", "pw").await.unwrap();
    let mut filtered = FlightSqlServiceClient::new(channel.clone());
    filtered.handshake("filtered", "pw").await.unwrap();
    let mut plain = FlightSqlServiceClient::new(channel);
    plain.handshake("plain", "pw").await.unwrap();

    query(
        &mut owner,
        &format!("CREATE TABLE {orders} (id BIGINT, region VARCHAR, amount BIGINT)"),
    )
    .await
    .unwrap();
    query(
        &mut owner,
        &format!("INSERT INTO {orders} VALUES (1,'north',10),(2,'north',20),(3,'south',5)"),
    )
    .await
    .unwrap();
    let definition =
        format!("SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM {orders} GROUP BY region");
    query(
        &mut owner,
        &format!("CREATE DYNAMIC TABLE {totals} TARGET_LAG = DOWNSTREAM AS {definition}"),
    )
    .await
    .unwrap();
    answered_from(&mut owner, &definition, &totals).await;
    let sorted = |mut rows: Vec<String>| {
        rows.sort();
        rows
    };
    assert_eq!(
        sorted(query(&mut owner, &definition).await.unwrap()),
        ["north|30|2", "south|5|1"]
    );
    // The same query written differently is still the same text.
    let spaced = format!(
        "select region ,  sum(amount) as total, count(*) as n\nfrom {orders} group by region"
    );
    assert!(reads(&mut owner, &spaced, &totals).await);
    // An ordered query keeps reading the source.
    assert!(
        !reads(
            &mut owner,
            &format!("{definition} ORDER BY region"),
            &totals
        )
        .await
    );

    // A change to the source: read as written until the table is refreshed.
    query(
        &mut owner,
        &format!("INSERT INTO {orders} VALUES (4,'south',7)"),
    )
    .await
    .unwrap();
    assert!(!reads(&mut owner, &definition, &totals).await);
    assert_eq!(
        sorted(query(&mut owner, &definition).await.unwrap()),
        ["north|30|2", "south|12|2"]
    );
    query(&mut owner, &format!("ALTER DYNAMIC TABLE {totals} REFRESH"))
        .await
        .unwrap();
    answered_from(&mut owner, &definition, &totals).await;
    assert_eq!(
        sorted(query(&mut owner, &definition).await.unwrap()),
        ["north|30|2", "south|12|2"]
    );

    // Another row filter on the source, or no grant on the table: as written.
    assert!(!reads(&mut filtered, &definition, &totals).await);
    assert_eq!(
        sorted(query(&mut filtered, &definition).await.unwrap()),
        ["north|20|1"]
    );
    assert!(!reads(&mut plain, &definition, &totals).await);
    assert_eq!(
        sorted(query(&mut plain, &definition).await.unwrap()),
        ["north|30|2", "south|12|2"]
    );
}
