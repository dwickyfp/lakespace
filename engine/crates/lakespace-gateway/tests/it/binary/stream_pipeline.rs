//! Stream pipelines on the catalog stack (grammar/pipelines.md §7): the
//! gateway follows its sources' commits and applies their changes by key,
//! grouped or keyed, compacts the target and evolves its schema.

use std::time::Duration;

use iceberg::{Catalog, NamespaceIdent};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;

use super::{Channel, FlightSqlServiceClient, Path, dir, password_hash, query, start};

/// The occurrences of `target` so far: reason, state, writer mode, error.
async fn runs(
    pg: &tokio_postgres::Client,
    target: &str,
) -> Vec<(String, String, Option<String>, Option<String>)> {
    let sql = "SELECT r.reason, r.state, r.refresh_mode, r.error_code
               FROM lakespace_engine.engine_objects o
               JOIN lakespace_engine.engine_dynamic_refreshes r USING (object_id)
               WHERE o.database_name || '.' || o.schema_name || '.' || o.object_name = $1
                 AND o.dropped_at IS NULL
               ORDER BY r.created_at, r.run_id";
    pg.query(sql, &[&target])
        .await
        .unwrap()
        .into_iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect()
}

/// Waits for the `n`th succeeded occurrence of `target` (counting from 1)
/// and returns its writer mode. A failed occurrence fails the test.
async fn succeeded(pg: &tokio_postgres::Client, target: &str, n: usize) -> String {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let all = runs(pg, target).await;
            if let Some(failed) = all.iter().find(|r| r.1 == "failed") {
                panic!("an occurrence of {target} failed: {failed:?} (all: {all:?})");
            }
            let done: Vec<_> = all.iter().filter(|r| r.1 == "succeeded").collect();
            if done.len() >= n {
                return done[n - 1].2.clone().unwrap_or_default();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{target} did not publish occurrence {n}"))
}

/// The rows of a read that must succeed; a refusal fails with its message.
async fn must_read(c: &mut FlightSqlServiceClient<Channel>, sql: &str) -> Vec<String> {
    use futures::TryStreamExt;
    let info = match c.execute(sql.into(), None).await {
        Ok(info) => info,
        Err(e) => panic!("{sql}: {e}"),
    };
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    let stream = match c.do_get(ticket).await {
        Ok(stream) => stream,
        Err(e) => panic!("{sql}: {e}"),
    };
    match stream
        .try_collect::<Vec<arrow::record_batch::RecordBatch>>()
        .await
    {
        Ok(batches) => super::rows(&batches),
        Err(e) => panic!("{sql}: {e}"),
    }
}

async fn owner(
    config: &Path,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn stream_pipelines_apply_source_changes_by_key_and_group() {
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
    let database = format!("pipe_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let customers = format!("{schema}.customers_{suffix}");
    let revenue = format!("{schema}.revenue_{suffix}");
    let lines = format!("{schema}.lines_{suffix}");
    let evolving = format!("{schema}.evolving_{suffix}");
    let frozen = format!("{schema}.frozen_{suffix}");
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
            {"name": "builder", "grants": [{"table": orders}, {"table": customers}, {"table": revenue},
                {"table": lines}, {"table": evolving}, {"table": frozen}], "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "create dynamic table", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"privilege": "ownership", "on": customers},
                {"kind": "dynamic_table", "privilege": "ownership", "on": revenue},
                {"kind": "dynamic_table", "privilege": "select", "on": revenue},
                {"kind": "dynamic_table", "privilege": "ownership", "on": lines},
                {"kind": "dynamic_table", "privilege": "select", "on": lines},
                {"kind": "dynamic_table", "privilege": "ownership", "on": evolving},
                {"kind": "dynamic_table", "privilege": "select", "on": evolving},
                {"kind": "dynamic_table", "privilege": "ownership", "on": frozen},
                {"kind": "dynamic_table", "privilege": "select", "on": frozen}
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
        format!("CREATE TABLE {orders} (id BIGINT, customer_id BIGINT, amount BIGINT)"),
        format!("CREATE TABLE {customers} (customer_id BIGINT, city VARCHAR)"),
        format!("INSERT INTO {customers} VALUES (1,'Jakarta'),(2,'Bandung'),(3,NULL)"),
        format!("INSERT INTO {orders} VALUES (10,1,100),(11,1,50),(12,2,70),(13,3,5)"),
        format!(
            "CREATE STREAM PIPELINE INTO {revenue} COMPACT_EVERY = 3 AS \
             SELECT c.city, SUM(o.amount) AS revenue, COUNT(*) AS orders, \
             GREATEST(MAX(o.amount), MIN(o.amount)) AS biggest \
             FROM {orders} o JOIN {customers} c ON c.customer_id = o.customer_id GROUP BY c.city"
        ),
        format!(
            "CREATE STREAM PIPELINE INTO {lines} PRIMARY KEY (id) AS \
             SELECT o.id, o.amount, c.city FROM {orders} o \
             JOIN {customers} c ON c.customer_id = o.customer_id WHERE o.amount > 10"
        ),
        format!(
            "CREATE STREAM PIPELINE INTO {evolving} PRIMARY KEY (id) SCHEMA_EVOLUTION = ON AS \
             SELECT * FROM {orders}"
        ),
        format!("CREATE STREAM PIPELINE INTO {frozen} PRIMARY KEY (id) AS SELECT * FROM {orders}"),
    ] {
        query(&mut c, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    for target in [&revenue, &lines, &evolving, &frozen] {
        assert_eq!(succeeded(&pg, target, 1).await, "full", "{target}");
    }
    // The instant a replay below starts from: after the first publications.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mark = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let grouped_query = format!(
        // An expression over aggregates keeps this pipeline `grouped`; the
        // greater of a group's MAX and MIN is its MAX.
        "SELECT c.city, SUM(o.amount) AS revenue, COUNT(*) AS orders, \
         GREATEST(MAX(o.amount), MIN(o.amount)) AS biggest \
         FROM {orders} o JOIN {customers} c ON c.customer_id = o.customer_id GROUP BY c.city \
         ORDER BY c.city NULLS LAST"
    );
    let read_revenue = format!("SELECT * FROM {revenue} ORDER BY city NULLS LAST");
    let keyed_query = format!(
        "SELECT o.id, o.amount, c.city FROM {orders} o \
         JOIN {customers} c ON c.customer_id = o.customer_id WHERE o.amount > 10 ORDER BY o.id"
    );
    let read_lines = format!("SELECT * FROM {lines} ORDER BY id");
    assert_eq!(
        must_read(&mut c, &read_revenue).await,
        query(&mut c, &grouped_query).await.unwrap()
    );
    // A REFRESH with no source change since the last run still publishes.
    for target in [&revenue, &lines] {
        query(&mut c, &format!("ALTER STREAM PIPELINE {target} REFRESH"))
            .await
            .unwrap();
        succeeded(&pg, target, 2).await;
    }
    assert_eq!(
        must_read(&mut c, &read_lines).await,
        query(&mut c, &keyed_query).await.unwrap()
    );

    // Inserts, an update that moves the biggest order, a delete, a change
    // of the joined side and a NULL group.
    for sql in [
        format!("INSERT INTO {orders} VALUES (14,2,30),(15,3,9)"),
        format!("UPDATE {orders} SET amount = 20 WHERE id = 10"),
        format!("DELETE FROM {orders} WHERE id = 12"),
        format!("UPDATE {customers} SET city = 'Surabaya' WHERE customer_id = 2"),
    ] {
        query(&mut c, &sql).await.unwrap();
    }
    // One occurrence per check sees whatever committed before it; wait
    // until the targets agree with the query over the current sources.
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let grouped = must_read(&mut c, &read_revenue).await;
            let keyed = must_read(&mut c, &read_lines).await;
            if grouped == query(&mut c, &grouped_query).await.unwrap()
                && keyed == query(&mut c, &keyed_query).await.unwrap()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await
    .expect("the pipelines did not catch up with their sources");
    assert_eq!(
        must_read(&mut c, &read_revenue).await,
        ["Jakarta|70|2|50", "Surabaya|30|1|30", "NULL|14|2|9"]
    );
    let modes: Vec<_> = runs(&pg, &revenue)
        .await
        .into_iter()
        .filter(|r| r.0 == "change")
        .map(|r| r.2.unwrap_or_default())
        .collect();
    assert!(
        !modes.is_empty() && modes.iter().all(|m| m == "grouped"),
        "{modes:?}"
    );
    let modes: Vec<_> = runs(&pg, &lines)
        .await
        .into_iter()
        .filter(|r| r.0 == "change")
        .map(|r| r.2.unwrap_or_default())
        .collect();
    assert!(
        !modes.is_empty() && modes.iter().all(|m| m == "keyed"),
        "{modes:?}"
    );

    // After COMPACT_EVERY publications the pipeline compacts its target.
    for i in 0..4 {
        query(
            &mut c,
            &format!("INSERT INTO {orders} VALUES ({},1,1)", 100 + i),
        )
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if runs(&pg, &revenue)
                .await
                .iter()
                .any(|r| r.0 == "compact" && r.1 == "succeeded")
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await
    .expect("the pipeline did not compact its target");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if must_read(&mut c, &read_revenue).await
                == query(&mut c, &grouped_query).await.unwrap()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await
    .expect("the compacted pipeline lost rows");

    // REPLAY FROM TIMESTAMP: the changes since `mark` are applied again by
    // key and by group, and the targets still equal their queries.
    for target in [&revenue, &lines] {
        query(
            &mut c,
            &format!("ALTER STREAM PIPELINE {target} REPLAY FROM TIMESTAMP => '{mark}'"),
        )
        .await
        .unwrap_or_else(|e| panic!("replay {target}: {e:?}"));
    }
    for (target, mode) in [(&revenue, "grouped"), (&lines, "keyed")] {
        let replayed = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let all = runs(&pg, target).await;
                if let Some(r) = all
                    .iter()
                    .find(|r| r.0 == "replay" && r.1 != "pending" && r.1 != "running")
                {
                    return r.clone();
                }
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        })
        .await
        .expect("the replay did not run");
        assert_eq!(
            (replayed.1.as_str(), replayed.2.as_deref()),
            ("succeeded", Some(mode)),
            "{target}: {replayed:?}"
        );
    }
    assert_eq!(
        must_read(&mut c, &read_revenue).await,
        query(&mut c, &grouped_query).await.unwrap()
    );
    assert_eq!(
        must_read(&mut c, &read_lines).await,
        query(&mut c, &keyed_query).await.unwrap()
    );
    // Not an instant in the future, and not on a dynamic table.
    assert!(
        query(
            &mut c,
            &format!(
                "ALTER STREAM PIPELINE {lines} REPLAY FROM TIMESTAMP => '2999-01-01T00:00:00Z'"
            ),
        )
        .await
        .is_err()
    );

    // A new source column: ON adds it to the target, OFF leaves it out.
    query(
        &mut c,
        &format!("ALTER TABLE {orders} ADD COLUMN note VARCHAR"),
    )
    .await
    .unwrap();
    query(
        &mut c,
        &format!("INSERT INTO {orders} VALUES (200,1,5,'rush')"),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let rows = query(
                &mut c,
                &format!("SELECT id, note FROM {evolving} WHERE id = 200"),
            )
            .await;
            if rows.as_deref() == Ok(&["200|rush".to_owned()][..]) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await
    .expect("schema evolution did not add the new column");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let rows = query(&mut c, &format!("SELECT * FROM {frozen} WHERE id = 200")).await;
            if rows.as_deref() == Ok(&["200|1|5".to_owned()][..]) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await
    .expect("the frozen pipeline did not keep its columns");

    let shown = query(&mut c, &format!("SHOW STREAM PIPELINES IN SCHEMA {schema}"))
        .await
        .unwrap();
    assert_eq!(shown.len(), 4, "{shown:?}");
    let described = query(&mut c, &format!("DESCRIBE STREAM PIPELINE {lines}"))
        .await
        .unwrap();
    assert!(
        described.iter().any(|r| r.starts_with("primary_key|id")),
        "{described:?}"
    );
    assert!(
        query(&mut c, &format!("SHOW DYNAMIC TABLES IN SCHEMA {schema}"))
            .await
            .unwrap()
            .is_empty()
    );
    query(
        &mut c,
        &format!(
            "ALTER STREAM PIPELINE {lines} SET SCHEMA_EVOLUTION = ON CHECK_INTERVAL = 2 SECONDS"
        ),
    )
    .await
    .unwrap();
    query(&mut c, &format!("ALTER STREAM PIPELINE {lines} SUSPEND"))
        .await
        .unwrap();
    // A source stays while a pipeline reads it.
    assert!(
        query(&mut c, &format!("DROP TABLE {orders}"))
            .await
            .is_err()
    );
    for target in [&revenue, &lines, &evolving, &frozen] {
        query(&mut c, &format!("DROP STREAM PIPELINE {target}"))
            .await
            .unwrap();
    }
    query(&mut c, &format!("DROP TABLE {orders}"))
        .await
        .unwrap();
    query(&mut c, &format!("DROP TABLE {customers}"))
        .await
        .unwrap();
    drop(gateway);
    std::fs::remove_dir(directory).unwrap();
}

/// The rows of `sql` once `target` equals them, within a minute.
async fn caught_up(c: &mut FlightSqlServiceClient<Channel>, target: &str, sql: &str) {
    let read = format!("SELECT * FROM {target} ORDER BY city NULLS LAST");
    let mut last = (vec![], vec![]);
    let done = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let have = must_read(c, &read).await;
            let want = query(c, sql).await.unwrap();
            if have == want {
                return;
            }
            last = (have, want);
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await;
    assert!(done.is_ok(), "{target} did not catch up: {last:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn aggregate_state_follows_every_change_of_both_sources() {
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
    let database = format!("agg_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let customers = format!("{schema}.customers_{suffix}");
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
            {"name": "owner", "salt": "0a0b", "password_sha256": password_hash("0a0b","owner-pw"),
             "default_role": "builder", "roles": ["builder"]}
        ],
        "roles": [
            {"name": "builder", "grants": [{"table": orders}, {"table": customers},
                {"table": totals}], "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "create dynamic table", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"privilege": "ownership", "on": customers},
                {"kind": "dynamic_table", "privilege": "ownership", "on": totals},
                {"kind": "dynamic_table", "privilege": "select", "on": totals},
                {"kind": "dynamic_table", "privilege": "operate", "on": totals},
                {"kind": "dynamic_table", "privilege": "monitor", "on": totals}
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
    let grouped = format!(
        "SELECT c.city, SUM(o.amount) AS total, COUNT(*) AS n, COUNT(o.price) AS priced, \
         SUM(o.price) AS value, AVG(o.amount) AS mean, AVG(o.price) AS mean_price \
         FROM {orders} o JOIN {customers} c ON c.customer_id = o.customer_id GROUP BY c.city"
    );
    let ordered = format!("{grouped} ORDER BY c.city NULLS LAST");
    for sql in [
        format!(
            "CREATE TABLE {orders} (id BIGINT, customer_id BIGINT, amount BIGINT, \
             price DECIMAL(10,2))"
        ),
        format!("CREATE TABLE {customers} (customer_id BIGINT, city VARCHAR)"),
        format!("INSERT INTO {customers} VALUES (1,'Jakarta'),(2,'Bandung'),(3,NULL)"),
        format!(
            "INSERT INTO {orders} VALUES (10,1,100,1.50),(11,1,50,NULL),(12,2,70,2.25),\
             (13,3,5,0.10),(14,2,NULL,NULL)"
        ),
        format!("CREATE STREAM PIPELINE INTO {totals} AS {grouped}"),
    ] {
        query(&mut c, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(succeeded(&pg, &totals, 1).await, "full");
    caught_up(&mut c, &totals, &ordered).await;
    // The state columns are the target's own: no reader sees them.
    let described = query(&mut c, &format!("DESCRIBE STREAM PIPELINE {totals}"))
        .await
        .unwrap();
    assert!(
        described
            .iter()
            .any(|r| r.starts_with("refresh_mode|aggregate|")),
        "{described:?}"
    );
    let row = must_read(
        &mut c,
        &format!("SELECT * FROM {totals} WHERE city = 'Jakarta'"),
    )
    .await;
    assert_eq!(row, ["Jakarta|150|2|1|1.50|75.0000|1.500000"]);

    // One source at a time: inserts with NULLs, an update that moves an
    // order to another group, the last order of a group deleted, and a
    // change of the joined side.
    for sql in [
        format!("INSERT INTO {orders} VALUES (15,1,7,3.00),(16,3,NULL,NULL),(17,2,1,NULL)"),
        format!("UPDATE {orders} SET customer_id = 1, amount = amount + 1 WHERE id = 12"),
        format!("DELETE FROM {orders} WHERE customer_id = 3"),
        format!("UPDATE {customers} SET city = 'Surabaya' WHERE customer_id = 2"),
    ] {
        query(&mut c, &sql).await.unwrap();
        caught_up(&mut c, &totals, &ordered).await;
    }
    // Both sources in one run: a new customer, its orders, and a city
    // renamed under existing orders.
    query(&mut c, &format!("ALTER STREAM PIPELINE {totals} SUSPEND"))
        .await
        .unwrap();
    for sql in [
        format!("INSERT INTO {customers} VALUES (4,'Medan')"),
        format!("INSERT INTO {orders} VALUES (18,4,40,4.00),(19,4,2,NULL),(20,1,3,0.50)"),
        format!("UPDATE {customers} SET city = 'Bogor' WHERE customer_id = 1"),
        format!("UPDATE {orders} SET amount = 9 WHERE id = 18"),
    ] {
        query(&mut c, &sql).await.unwrap();
    }
    query(&mut c, &format!("ALTER STREAM PIPELINE {totals} RESUME"))
        .await
        .unwrap();
    caught_up(&mut c, &totals, &ordered).await;
    // A REFRESH rebuilds the totals from the whole query; runs after it
    // add to them.
    query(&mut c, &format!("ALTER STREAM PIPELINE {totals} REFRESH"))
        .await
        .unwrap();
    query(
        &mut c,
        &format!("DELETE FROM {orders} WHERE id IN (10, 20)"),
    )
    .await
    .unwrap();
    caught_up(&mut c, &totals, &ordered).await;
    let all = runs(&pg, &totals).await;
    assert!(all.iter().all(|r| r.1 != "failed"), "{all:?}");
    let modes: Vec<_> = all
        .iter()
        .filter(|r| r.0 == "change")
        .map(|r| r.2.clone().unwrap_or_default())
        .collect();
    assert!(
        !modes.is_empty() && modes.iter().all(|m| m == "aggregate"),
        "{modes:?}"
    );

    query(&mut c, &format!("DROP STREAM PIPELINE {totals}"))
        .await
        .unwrap();
    for table in [&orders, &customers] {
        query(&mut c, &format!("DROP TABLE {table}")).await.unwrap();
    }
    drop(gateway);
    std::fs::remove_dir(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn extremes_and_having_keep_aggregate_state() {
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
    let database = format!("ext_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let customers = format!("{schema}.customers_{suffix}");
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
            {"name": "owner", "salt": "0a0b", "password_sha256": password_hash("0a0b","owner-pw"),
             "default_role": "builder", "roles": ["builder"]}
        ],
        "roles": [
            {"name": "builder", "grants": [{"table": orders}, {"table": customers},
                {"table": totals}], "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "create dynamic table", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"privilege": "ownership", "on": customers},
                {"kind": "dynamic_table", "privilege": "ownership", "on": totals},
                {"kind": "dynamic_table", "privilege": "select", "on": totals},
                {"kind": "dynamic_table", "privilege": "operate", "on": totals},
                {"kind": "dynamic_table", "privilege": "monitor", "on": totals}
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
    let grouped = format!(
        "SELECT c.city, MIN(o.amount) AS low, MAX(o.price) AS high, MAX(o.label) AS last_label, \
         COUNT(*) AS n, SUM(o.amount) AS total \
         FROM {orders} o JOIN {customers} c ON c.customer_id = o.customer_id GROUP BY c.city \
         HAVING COUNT(*) >= 2"
    );
    let ordered = format!("{grouped} ORDER BY c.city NULLS LAST");
    for sql in [
        format!(
            "CREATE TABLE {orders} (id BIGINT, customer_id BIGINT, amount BIGINT, \
             price DECIMAL(10,2), label VARCHAR)"
        ),
        format!("CREATE TABLE {customers} (customer_id BIGINT, city VARCHAR)"),
        format!("INSERT INTO {customers} VALUES (1,'Jakarta'),(2,'Bandung'),(3,NULL)"),
        format!(
            "INSERT INTO {orders} VALUES (10,1,100,1.50,'a'),(11,1,50,NULL,'c'),\
             (12,2,70,2.25,'b'),(13,3,5,0.10,NULL),(14,2,NULL,NULL,'a')"
        ),
        format!("CREATE STREAM PIPELINE INTO {totals} AS {grouped}"),
    ] {
        query(&mut c, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(succeeded(&pg, &totals, 1).await, "full");
    caught_up(&mut c, &totals, &ordered).await;
    // The state columns are the target's own: no reader sees them.
    let described = query(&mut c, &format!("DESCRIBE STREAM PIPELINE {totals}"))
        .await
        .unwrap();
    assert!(
        described
            .iter()
            .any(|r| r.starts_with("refresh_mode|aggregate|")),
        "{described:?}"
    );
    let row = must_read(
        &mut c,
        &format!("SELECT * FROM {totals} WHERE city = 'Jakarta'"),
    )
    .await;
    assert_eq!(row, ["Jakarta|50|1.50|c|2|150"]);

    // A new least value, the least value deleted (its group computed
    // again), the greatest moved away, a group falling below the HAVING
    // and one reaching it, and a change of the joined side.
    for sql in [
        format!("INSERT INTO {orders} VALUES (15,1,7,3.00,'d'),(16,3,NULL,NULL,'z')"),
        format!("DELETE FROM {orders} WHERE id = 15"),
        format!("UPDATE {orders} SET customer_id = 1 WHERE id = 12"),
        format!("DELETE FROM {orders} WHERE id = 14"),
        format!("UPDATE {orders} SET amount = NULL, price = NULL WHERE customer_id = 3"),
        format!("UPDATE {customers} SET city = 'Surabaya' WHERE customer_id = 3"),
    ] {
        query(&mut c, &sql).await.unwrap();
        caught_up(&mut c, &totals, &ordered).await;
    }
    // Both sources in one run.
    query(&mut c, &format!("ALTER STREAM PIPELINE {totals} SUSPEND"))
        .await
        .unwrap();
    for sql in [
        format!("INSERT INTO {customers} VALUES (4,'Medan')"),
        format!(
            "INSERT INTO {orders} VALUES (18,4,40,4.00,'m'),(19,4,2,NULL,'n'),(20,1,1,9.00,'e')"
        ),
        format!("DELETE FROM {orders} WHERE id = 11"),
        format!("UPDATE {customers} SET city = 'Bogor' WHERE customer_id = 1"),
    ] {
        query(&mut c, &sql).await.unwrap();
    }
    query(&mut c, &format!("ALTER STREAM PIPELINE {totals} RESUME"))
        .await
        .unwrap();
    caught_up(&mut c, &totals, &ordered).await;
    // A run that finds no source change (one queued for a source snapshot
    // that its read of the sources does not yet show) keeps the totals
    // and publishes them again, instead of computing them in full.
    let published = runs(&pg, &totals)
        .await
        .iter()
        .filter(|r| r.1 == "succeeded")
        .count();
    let queued = pg
        .execute(
            "INSERT INTO lakespace_engine.engine_dynamic_refreshes
               (run_id, object_id, definition_revision, reason, owner_principal, run_role,
                policy_revision, state)
             SELECT gen_random_uuid(), d.object_id, o.revision, 'change', d.creator, d.run_role,
                    'awaiting admission', 'pending'
             FROM lakespace_engine.engine_dynamic_tables d
             JOIN lakespace_engine.engine_objects o ON o.object_id = d.object_id
             WHERE o.database_name || '.' || o.schema_name || '.' || o.object_name = $1
               AND o.dropped_at IS NULL",
            &[&totals],
        )
        .await
        .unwrap();
    assert_eq!(queued, 1);
    assert_eq!(succeeded(&pg, &totals, published + 1).await, "aggregate");
    caught_up(&mut c, &totals, &ordered).await;
    let all = runs(&pg, &totals).await;
    assert!(all.iter().all(|r| r.1 != "failed"), "{all:?}");
    let modes: Vec<_> = all
        .iter()
        .filter(|r| r.0 == "change")
        .map(|r| r.2.clone().unwrap_or_default())
        .collect();
    assert!(
        !modes.is_empty() && modes.iter().all(|m| m == "aggregate"),
        "{modes:?}"
    );

    query(&mut c, &format!("DROP STREAM PIPELINE {totals}"))
        .await
        .unwrap();
    for table in [&orders, &customers] {
        query(&mut c, &format!("DROP TABLE {table}")).await.unwrap();
    }
    drop(gateway);
    std::fs::remove_dir(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn expectations_keep_drop_and_fail_result_rows() {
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
    let database = format!("exp_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let customers = format!("{schema}.customers_{suffix}");
    let totals = format!("{schema}.totals_{suffix}");
    let bad = format!("{schema}.bad_{suffix}");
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
            {"name": "builder", "grants": [{"table": orders}, {"table": customers},
                {"table": totals}, {"table": bad}], "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "create dynamic table", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"privilege": "ownership", "on": customers},
                {"privilege": "ownership", "on": bad},
                {"kind": "dynamic_table", "privilege": "ownership", "on": totals},
                {"kind": "dynamic_table", "privilege": "select", "on": totals},
                {"kind": "dynamic_table", "privilege": "operate", "on": totals},
                {"kind": "dynamic_table", "privilege": "monitor", "on": totals}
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
    let checked = format!(
        "SELECT o.id, c.city, o.amount FROM {orders} o \
         JOIN {customers} c ON c.customer_id = o.customer_id"
    );
    for sql in [
        format!("CREATE TABLE {orders} (id BIGINT, customer_id BIGINT, amount BIGINT)"),
        format!("CREATE TABLE {customers} (customer_id BIGINT, city VARCHAR)"),
        format!(
            "CREATE TABLE {bad} (id BIGINT, city VARCHAR, amount BIGINT, \
             expectation VARCHAR, run_id VARCHAR, note VARCHAR)"
        ),
        format!("INSERT INTO {customers} VALUES (1,'Jakarta'),(2,NULL)"),
        format!("INSERT INTO {orders} VALUES (10,1,100),(11,1,-5),(12,2,7),(13,1,NULL)"),
        format!(
            "CREATE STREAM PIPELINE INTO {totals} PRIMARY KEY (id) \
             CONSTRAINT positive EXPECT (amount > 0) ON VIOLATION DROP ROW \
             CONSTRAINT has_amount EXPECT (amount IS NOT NULL) \
             CONSTRAINT has_city EXPECT (city IS NOT NULL) ON VIOLATION QUARANTINE INTO {bad} \
             CONSTRAINT bounded EXPECT (amount < 1000) ON VIOLATION FAIL \
             AS {checked}"
        ),
    ] {
        query(&mut c, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    assert_eq!(succeeded(&pg, &totals, 1).await, "full");
    let read = format!("SELECT * FROM {totals} ORDER BY id");
    // -5 is dropped; NULL passes `positive` and is counted by
    // `has_amount`; the order without a city goes to the quarantine table.
    assert_eq!(
        must_read(&mut c, &read).await,
        ["10|Jakarta|100", "13|Jakarta|NULL"]
    );
    let quarantined = format!("SELECT id, city, amount, expectation, note FROM {bad} ORDER BY id");
    assert_eq!(
        must_read(&mut c, &quarantined).await,
        ["12|NULL|7|has_city|NULL"]
    );
    let tagged = must_read(&mut c, &format!("SELECT run_id FROM {bad}")).await;
    assert_eq!(tagged[0].len(), 36, "the refresh ID: {tagged:?}");
    // event_at|kind|database|schema|name|event|state|error_code|role|id|row_count
    let shown = must_read(
        &mut c,
        &format!("SHOW PIPELINE EVENTS IN DATABASE {database}"),
    )
    .await;
    let mut expected: Vec<String> = shown
        .iter()
        .map(|r| r.split('|').collect::<Vec<_>>())
        .filter(|f| f[1] == "expectation" && f[4] == format!("totals_{suffix}"))
        .map(|f| format!("{}|{}|{}", f[5], f[6], f[10]))
        .collect();
    expected.sort();
    assert_eq!(
        expected,
        [
            "has_amount|keep|1",
            "has_city|quarantine|1",
            "positive|drop|1"
        ],
        "{shown:?}"
    );
    // A keyed change run checks its rows the same way.
    query(
        &mut c,
        &format!("INSERT INTO {orders} VALUES (14,1,-1),(15,2,3)"),
    )
    .await
    .unwrap();
    assert_eq!(succeeded(&pg, &totals, 2).await, "keyed");
    assert_eq!(
        must_read(&mut c, &read).await,
        ["10|Jakarta|100", "13|Jakarta|NULL"]
    );
    assert_eq!(
        must_read(&mut c, &quarantined).await,
        ["12|NULL|7|has_city|NULL", "15|NULL|3|has_city|NULL"]
    );
    // Each published run shows how long it ran and, for a change, how far
    // behind the source the target was when it published.
    let shown = must_read(
        &mut c,
        &format!("SHOW PIPELINE EVENTS IN DATABASE {database}"),
    )
    .await;
    let change: Vec<Vec<&str>> = shown
        .iter()
        .map(|r| r.split('|').collect::<Vec<_>>())
        .filter(|f| {
            f[1] == "stream_pipeline"
                && f[4] == format!("totals_{suffix}")
                && f[5] == "change"
                && f[6] == "succeeded"
        })
        .collect();
    assert_eq!(change.len(), 1, "{shown:?}");
    let number = |v: &str| v.parse::<i64>().unwrap_or_else(|_| panic!("{shown:?}"));
    assert!(number(change[0][11]) >= 0, "duration_ms");
    assert!(number(change[0][12]) >= 0, "lag_ms");
    // A row that fails a FAIL expectation fails the run and writes nothing.
    query(
        &mut c,
        &format!("INSERT INTO {orders} VALUES (16,1,5000),(17,1,8)"),
    )
    .await
    .unwrap();
    let failed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if runs(&pg, &totals).await.iter().any(|r| {
                r.1 == "failed" && r.3.as_deref() == Some("LAKESPACE_CONSTRAINT_VIOLATION")
            }) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    })
    .await;
    assert!(failed.is_ok(), "{:?}", runs(&pg, &totals).await);
    assert_eq!(
        must_read(&mut c, &read).await,
        ["10|Jakarta|100", "13|Jakarta|NULL"]
    );
    let described = query(&mut c, &format!("DESCRIBE STREAM PIPELINE {totals}"))
        .await
        .unwrap();
    assert!(
        described
            .iter()
            .any(|r| r.starts_with("expectations|")
                && r.contains("bounded EXPECT (amount < 1000) fail")),
        "{described:?}"
    );

    query(&mut c, &format!("DROP STREAM PIPELINE {totals}"))
        .await
        .unwrap();
    for table in [&orders, &customers, &bad] {
        query(&mut c, &format!("DROP TABLE {table}")).await.unwrap();
    }
    drop(gateway);
    std::fs::remove_dir(directory).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn apply_changes_fold_late_and_deleted_changes_by_key() {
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
    let database = format!("chg_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let changes = format!("{schema}.changes_{suffix}");
    let latest = format!("{schema}.latest_{suffix}");
    let history = format!("{schema}.history_{suffix}");
    let dynamic = |name: &str| {
        ["ownership", "select", "operate", "monitor"]
            .map(|p| json!({"kind": "dynamic_table", "privilege": p, "on": name}))
    };
    let mut privileges = vec![
        json!({"privilege": "create", "on": schema}),
        json!({"privilege": "create dynamic table", "on": schema}),
        json!({"privilege": "ownership", "on": changes}),
    ];
    privileges.extend(dynamic(&latest));
    privileges.extend(dynamic(&history));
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
            {"name": "builder", "grants": [{"table": changes}, {"table": latest},
                {"table": history}], "privileges": privileges}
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
    let clause = "APPLY CHANGES KEYS (id) SEQUENCE BY seq APPLY AS DELETE WHEN op = 'D' \
                  COLUMNS * EXCEPT (op)";
    for sql in [
        format!("CREATE TABLE {changes} (id BIGINT, name VARCHAR, seq BIGINT, op VARCHAR)"),
        format!("INSERT INTO {changes} VALUES (1,'a',1,'U'),(2,'x',1,'U'),(3,'p',1,'U')"),
        format!(
            "CREATE STREAM PIPELINE INTO {latest} {clause} \
             AS SELECT id, name, seq, op FROM {changes}"
        ),
        format!(
            "CREATE STREAM PIPELINE INTO {history} {clause} STORED AS SCD TYPE 2 \
             AS SELECT id, name, seq, op FROM {changes}"
        ),
    ] {
        query(&mut c, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let read_latest = format!("SELECT * FROM {latest} ORDER BY id");
    let read_history = format!("SELECT * FROM {history} ORDER BY id, valid_from");
    let mut runs_so_far = 1;
    let mut step = async |c: &mut FlightSqlServiceClient<Channel>,
                          insert: Option<&str>,
                          one: &[&str],
                          two: &[&str]| {
        if let Some(values) = insert {
            query(c, &format!("INSERT INTO {changes} VALUES {values}"))
                .await
                .unwrap();
            runs_so_far += 1;
        }
        let mode = if runs_so_far == 1 { "full" } else { "keyed" };
        assert_eq!(succeeded(&pg, &latest, runs_so_far).await, mode);
        assert_eq!(succeeded(&pg, &history, runs_so_far).await, mode);
        assert_eq!(must_read(c, &read_latest).await, one, "{insert:?}");
        assert_eq!(must_read(c, &read_history).await, two, "{insert:?}");
    };
    step(
        &mut c,
        None,
        &["1|a|1", "2|x|1", "3|p|1"],
        &["1|a|1|1|NULL", "2|x|1|1|NULL", "3|p|1|1|NULL"],
    )
    .await;
    // An update, a delete, and a change that repeats its key's values.
    step(
        &mut c,
        Some("(1,'b',3,'U'),(2,NULL,2,'D'),(3,'p',2,'U')"),
        &["1|b|3", "3|p|2"],
        &["1|a|1|1|3", "1|b|3|3|NULL", "2|x|1|1|2", "3|p|1|1|NULL"],
    )
    .await;
    // A late change lands in its place in the history.
    step(
        &mut c,
        Some("(1,'c',2,'U')"),
        &["1|b|3", "3|p|2"],
        &[
            "1|a|1|1|2",
            "1|c|2|2|3",
            "1|b|3|3|NULL",
            "2|x|1|1|2",
            "3|p|1|1|NULL",
        ],
    )
    .await;
    // A new key's delete changes nothing; a deleted key comes back.
    step(
        &mut c,
        Some("(8,NULL,1,'D'),(2,'y',5,'U')"),
        &["1|b|3", "2|y|5", "3|p|2"],
        &[
            "1|a|1|1|2",
            "1|c|2|2|3",
            "1|b|3|3|NULL",
            "2|x|1|1|2",
            "2|y|5|5|NULL",
            "3|p|1|1|NULL",
        ],
    )
    .await;
    step(
        &mut c,
        Some("(8,NULL,2,'D')"),
        &["1|b|3", "2|y|5", "3|p|2"],
        &[
            "1|a|1|1|2",
            "1|c|2|2|3",
            "1|b|3|3|NULL",
            "2|x|1|1|2",
            "2|y|5|5|NULL",
            "3|p|1|1|NULL",
        ],
    )
    .await;
    let described = query(&mut c, &format!("DESCRIBE STREAM PIPELINE {history}"))
        .await
        .unwrap();
    assert!(
        described.iter().any(|r| r.starts_with("apply_changes|")
            && r.contains("KEYS (id) SEQUENCE BY seq")
            && r.contains("SCD TYPE 2")),
        "{described:?}"
    );

    for target in [&latest, &history] {
        query(&mut c, &format!("DROP STREAM PIPELINE {target}"))
            .await
            .unwrap();
    }
    query(&mut c, &format!("DROP TABLE {changes}"))
        .await
        .unwrap();
    drop(gateway);
    std::fs::remove_dir(directory).unwrap();
}
