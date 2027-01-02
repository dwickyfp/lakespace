//! Tests of a stream pipeline on the catalog stack (grammar/pipelines.md
//! §7a, NSQL-TASK-011): a test passes while its query returns no row, runs
//! by EXECUTE TESTS and after each published refresh, is recorded without
//! the values it read, and reports as JUnit XML.

use std::time::Duration;

use iceberg::{Catalog, NamespaceIdent};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;

use super::{Channel, FlightSqlServiceClient, dir, password_hash, query, start};

async fn owner(
    config: &std::path::Path,
    settings: &serde_json::Value,
) -> (super::Gateway, FlightSqlServiceClient<Channel>) {
    std::fs::write(config, settings.to_string()).unwrap();
    let (gateway, address) = start(config);
    std::fs::remove_file(config).unwrap();
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = FlightSqlServiceClient::new(channel);
    client.handshake("owner", "owner-pw").await.unwrap();
    (gateway, client)
}

/// The succeeded occurrences of the pipeline `target` so far.
async fn published(pg: &tokio_postgres::Client, target: &str) -> i64 {
    let sql = "SELECT count(*) FROM lakespace_engine.engine_objects o
               JOIN lakespace_engine.engine_dynamic_refreshes r USING (object_id)
               WHERE o.database_name || '.' || o.schema_name || '.' || o.object_name = $1
                 AND o.dropped_at IS NULL AND r.state = 'succeeded'";
    pg.query_one(sql, &[&target]).await.unwrap().get(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn pipeline_tests_run_by_hand_and_after_each_refresh() {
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
    let database = format!("ptest_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let lines = format!("{schema}.lines_{suffix}");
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
            {"name": "owner", "salt": "0a0b", "password_sha256": password_hash("0a0b","owner-pw"),
             "default_role": "builder", "roles": ["builder"]}
        ],
        "roles": [
            {"name": "builder", "grants": [{"table": orders}, {"table": lines}], "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "create dynamic table", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"kind": "dynamic_table", "privilege": "ownership", "on": lines},
                {"kind": "dynamic_table", "privilege": "select", "on": lines},
                {"kind": "dynamic_table", "privilege": "operate", "on": lines},
                {"kind": "dynamic_table", "privilege": "monitor", "on": lines}
            ]}
        ]
    });
    let (pg, connection) =
        tokio_postgres::connect(&stack.engine_db_config(), tokio_postgres::NoTls)
            .await
            .unwrap();
    tokio::spawn(connection);
    let directory = dir();
    let config = directory.join("gateway.json");
    let (gateway, mut c) = owner(&config, &settings).await;
    for sql in [
        format!("CREATE TABLE {orders} (id BIGINT, amount BIGINT)"),
        format!("INSERT INTO {orders} VALUES (1, 10), (2, 20)"),
        format!(
            "CREATE STREAM PIPELINE INTO {lines} PRIMARY KEY (id) AS SELECT id, amount FROM {orders}"
        ),
    ] {
        query(&mut c, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        while published(&pg, &lines).await < 1 {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the pipeline publishes");

    // A test is one query; it must plan for its creator, and its name is
    // unique on the pipeline.
    let create = format!(
        "CREATE TEST positive FOR STREAM PIPELINE {lines} AS SELECT id, amount FROM {lines} WHERE amount < 0"
    );
    query(&mut c, &create).await.unwrap();
    assert!(query(&mut c, &create).await.is_err());
    query(
        &mut c,
        &create.replacen("CREATE TEST", "CREATE TEST IF NOT EXISTS", 1),
    )
    .await
    .unwrap();
    assert!(
        query(
            &mut c,
            &format!("CREATE TEST broken FOR STREAM PIPELINE {lines} AS SELECT * FROM {schema}.missing_{suffix}")
        )
        .await
        .is_err()
    );
    let shown = query(&mut c, &format!("SHOW TESTS FOR STREAM PIPELINE {lines}"))
        .await
        .unwrap();
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert!(shown[0].contains("|positive|"), "{shown:?}");
    // Stored with every table named in full.
    assert!(shown[0].contains(&lines), "{shown:?}");

    // EXECUTE TESTS runs it now as the caller: no violating row.
    let ran = query(
        &mut c,
        &format!("EXECUTE TESTS FOR STREAM PIPELINE {lines}"),
    )
    .await
    .unwrap();
    assert_eq!(ran.len(), 1, "{ran:?}");
    assert!(
        ran[0].starts_with("positive|passed|0|NULL|NULL|NULL|"),
        "{ran:?}"
    );

    // A bad row reaches the target: the run after the refresh fails the test.
    let before = published(&pg, &lines).await;
    query(&mut c, &format!("INSERT INTO {orders} VALUES (3, -5)"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if published(&pg, &lines).await > before {
                let shown = query(&mut c, &format!("SHOW TESTS FOR STREAM PIPELINE {lines}"))
                    .await
                    .unwrap();
                if shown[0].contains("|failed|1|refresh|") {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("the tests run after the refresh");
    let ran = query(
        &mut c,
        &format!("EXECUTE TESTS FOR STREAM PIPELINE {lines}"),
    )
    .await
    .unwrap();
    assert!(
        ran[0].starts_with("positive|failed|1|id=3, amount=-5|NULL|NULL|"),
        "{ran:?}"
    );
    // The recorded runs keep no value the query read. IDs are UUIDs, which
    // can hold "-5", so look for the sample row itself.
    let kept: Vec<String> = pg
        .query(
            "SELECT row_to_json(r)::text FROM lakespace_engine.engine_pipeline_test_runs r",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|r| r.get(0))
        .collect();
    assert!(!kept.is_empty());
    assert!(
        kept.iter()
            .all(|r| !r.contains("amount") && !r.contains("id=3")),
        "{kept:?}"
    );

    let report = query(
        &mut c,
        &format!("CALL SYSTEM$PIPELINE_TEST_REPORT('{lines}')"),
    )
    .await
    .unwrap();
    assert!(
        report[0].contains("tests=\"1\" failures=\"1\" errors=\"0\""),
        "{report:?}"
    );
    assert!(report[0].contains("1 row broke the test"), "{report:?}");
    let events = query(
        &mut c,
        &format!("SHOW PIPELINE EVENTS IN DATABASE {database}"),
    )
    .await
    .unwrap();
    assert!(
        events
            .iter()
            .any(|e| e.contains("|pipeline_test|") && e.contains("|refresh|failed|")),
        "{events:?}"
    );

    // Dropping the test drops its runs.
    query(
        &mut c,
        &format!("DROP TEST positive FOR STREAM PIPELINE {lines}"),
    )
    .await
    .unwrap();
    assert!(
        query(
            &mut c,
            &format!("DROP TEST positive FOR STREAM PIPELINE {lines}")
        )
        .await
        .is_err()
    );
    query(
        &mut c,
        &format!("DROP TEST IF EXISTS positive FOR STREAM PIPELINE {lines}"),
    )
    .await
    .unwrap();
    assert!(
        query(&mut c, &format!("SHOW TESTS FOR STREAM PIPELINE {lines}"))
            .await
            .unwrap()
            .is_empty()
    );
    drop(gateway);
}
