use iceberg::{Catalog, NamespaceIdent};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER, WRITER};
use lakespace_testkit::write_support::WRITE_NS;
use serde_json::json;

use super::{Channel, FlightSqlServiceClient, dir, password_hash, query, start};

/// Column lineage through Flight SQL (grammar/ddl.md §7 (column lineage), NSQL-SHOW-011):
/// an `INSERT ... SELECT` and a `CREATE TABLE ... AS SELECT` record which
/// source columns give each target column its value; `SHOW COLUMN LINEAGE`
/// lists them upstream and `SHOW IMPACT` downstream, naming only tables the
/// role may read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn writes_record_which_columns_feed_each_column() {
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
    let database = format!("lineage_{suffix}");
    let schema = format!("{database}.{WRITE_NS}");
    let orders = format!("{schema}.orders_{suffix}");
    let customers = format!("{schema}.customers_{suffix}");
    let report = format!("{schema}.report_{suffix}");
    let copy = format!("{schema}.copy_{suffix}");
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
            {"name": "builder",
             "grants": [{"table": orders}, {"table": customers}, {"table": report}, {"table": copy}],
             "privileges": [
                {"privilege": "create", "on": schema},
                {"privilege": "ownership", "on": orders},
                {"privilege": "ownership", "on": customers},
                {"privilege": "ownership", "on": report},
                {"privilege": "ownership", "on": copy}
            ]},
            // Reads orders and report, not customers: edges to customers are left out.
            {"name": "filtered", "grants": [{"table": orders}, {"table": report}]},
            {"name": "plain", "grants": [{"table": report}]}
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

    for sql in [
        format!("CREATE TABLE {orders} (id BIGINT, customer_id BIGINT, amount BIGINT, tax BIGINT)"),
        format!("CREATE TABLE {customers} (customer_id BIGINT, city VARCHAR)"),
        format!("CREATE TABLE {report} (city VARCHAR, total BIGINT, orders BIGINT)"),
        format!("INSERT INTO {orders} VALUES (1, 1, 10, 1), (2, 2, 20, 2)"),
        format!("INSERT INTO {customers} VALUES (1, 'Jakarta'), (2, 'Bandung')"),
        format!(
            "INSERT INTO {report} SELECT c.city, SUM(o.amount + o.tax), COUNT(*) \
             FROM {orders} o JOIN {customers} c ON c.customer_id = o.customer_id \
             WHERE o.id > 0 GROUP BY c.city"
        ),
        format!("CREATE TABLE {copy} AS SELECT city AS place, total FROM {report}"),
    ] {
        query(&mut owner, &sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    }
    let bare = |table: &str| table.rsplit('.').next().unwrap().to_owned();
    // column|table|column|statement_kind|last_seen_at, without the time.
    let edges = |rows: Vec<String>| {
        let mut out: Vec<String> = rows
            .iter()
            .map(|r| {
                let cells: Vec<&str> = r.split('|').collect();
                format!("{}|{}|{}|{}", cells[0], bare(cells[1]), cells[2], cells[3])
            })
            .collect();
        out.sort();
        out
    };
    let (o, c, r) = (bare(&orders), bare(&customers), bare(&report));
    let show = |what: &str, table: &str| format!("SHOW {what} IN TABLE {table}");
    assert_eq!(
        edges(
            query(&mut owner, &show("COLUMN LINEAGE", &report))
                .await
                .unwrap()
        ),
        [
            format!("city|{c}|city|insert"),
            format!("total|{o}|amount|insert"),
            format!("total|{o}|tax|insert"),
        ]
    );
    assert_eq!(
        edges(
            query(&mut owner, &show("COLUMN LINEAGE", &copy))
                .await
                .unwrap()
        ),
        [
            format!("place|{r}|city|create_table_as_select"),
            format!("total|{r}|total|create_table_as_select"),
        ]
    );
    assert_eq!(
        edges(query(&mut owner, &show("IMPACT", &orders)).await.unwrap()),
        [
            format!("amount|{r}|total|insert"),
            format!("tax|{r}|total|insert")
        ]
    );
    // A role that cannot read customers sees no edge to it.
    assert_eq!(
        edges(
            query(&mut filtered, &show("COLUMN LINEAGE", &report))
                .await
                .unwrap()
        ),
        [
            format!("total|{o}|amount|insert"),
            format!("total|{o}|tax|insert"),
        ]
    );
    assert!(
        query(&mut plain, &show("COLUMN LINEAGE", &report))
            .await
            .unwrap()
            .is_empty()
    );
    // LIKE filters the shown table's columns.
    let like = format!("SHOW COLUMN LINEAGE LIKE 'c%' IN TABLE {report}");
    assert_eq!(query(&mut owner, &like).await.unwrap().len(), 1);
}
