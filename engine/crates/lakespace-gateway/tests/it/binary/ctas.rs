use super::row_change::error_code;
use super::transactions::client;
use super::*;
use arrow::array::{Array, AsArray};
use arrow::datatypes::Int64Type;
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use iceberg::spec::TableProperties;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use lakespace_iceberg::StorageProfiles;
use lakespace_iceberg_write::files::{WriteOptions, live_row_tasks};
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

/// Read only the committed files of this fixture's current catalog snapshot.
async fn check_codec(
    catalog: &dyn Catalog,
    profiles: &StorageProfiles,
    ident: &TableIdent,
    requested: Option<&str>,
    expected: &[i64],
) {
    let current = catalog.load_table(ident).await.unwrap();
    let table = profiles
        .load_table(
            "lake",
            &ident.to_string(),
            current.metadata_location().unwrap(),
        )
        .await
        .unwrap();
    let md = table.metadata();
    assert_eq!(md.uuid(), current.metadata().uuid());
    assert_eq!(
        md.current_snapshot_id(),
        current.metadata().current_snapshot_id()
    );
    assert_eq!(md.snapshots().count(), expected.len());
    if let Some(codec) = requested {
        assert_eq!(
            md.properties()
                .get(TableProperties::PROPERTY_PARQUET_COMPRESSION_CODEC),
            Some(&codec.to_ascii_lowercase())
        );
    }
    // A catalog may supply its own default when SQL omitted the property.
    let codec = WriteOptions::from_table(md).unwrap().compression;
    let id = md.current_schema().field_by_name("id").unwrap().id;
    assert_eq!(id, 1);
    let mut values = Vec::new();
    let tasks = live_row_tasks(&table).await.unwrap();
    assert_eq!(tasks.len(), expected.len());
    for path in tasks.keys() {
        let bytes = table
            .file_io()
            .new_input(path)
            .unwrap()
            .read()
            .await
            .unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        for group in reader.metadata().row_groups() {
            let column = group.column(0);
            assert_eq!(column.column_descr().self_type().get_basic_info().id(), id);
            assert_eq!(
                std::mem::discriminant(&column.compression()),
                std::mem::discriminant(&codec)
            );
        }
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            let ids = batch.column(0).as_primitive::<Int64Type>();
            assert_eq!(ids.null_count(), 0);
            values.extend_from_slice(ids.values());
        }
    }
    values.sort_unstable();
    assert_eq!(values, expected);
}

/// NSQL-DDL-015: `CREATE TABLE ... AS SELECT` through Flight SQL commits
/// the table and its rows together.
///
/// - The new table holds every row of the query in its first snapshot,
///   with the query's columns, or the declared ones cast by position.
/// - The query reads under the creating role's row filter and masks, and
///   that role owns the new table.
/// - A query that fails part-way leaves no table under the name, and none
///   under the name it was made under.
/// - A taken name is `LAKESPACE_OBJECT_EXISTS`, and `IF NOT EXISTS` changes
///   nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn ctas_commits_the_table_and_its_rows_together() {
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
    let db = format!("ctas_{suffix}");
    let schema = format!("{db}.{WRITE_NS}");
    let [src, copy, typed, east, broken, empty] =
        ["src", "copy", "typed", "east", "broken", "empty"].map(|t| format!("{t}_{suffix}"));
    let full = |t: &str| format!("{schema}.{t}");
    let ident = |t: &str| TableIdent::new(ns.clone(), t.to_string());
    let codecs = [None, Some("SNAPPY"), Some("ZSTD"), Some("UNCOMPRESSED")];
    let cases: Vec<_> = codecs
        .into_iter()
        .enumerate()
        .flat_map(|(i, codec)| {
            [false, true]
                .map(|as_select| (format!("codec_{i}_{as_select}_{suffix}"), codec, as_select))
        })
        .collect();
    let owned: Vec<String> = [&src, &copy, &typed, &broken, &empty]
        .into_iter()
        .chain(cases.iter().map(|(name, _, _)| name))
        .map(|t| full(t))
        .collect();
    let dir = dir();
    let settings = json!({
        "listen":"127.0.0.1:0",
        "coordinator":{"db":stack.engine_db_config(),"name":format!("ctas_{suffix}"),"heartbeat_secs":1},
        "databases":[{"name":db,"iceberg":{"uri":read.uri,"warehouse":read.warehouse,"credential":read.credential,"scope":read.scope,"lake_root":stack.lake_root(),"storage":{"s3.region":"us-east-1","s3.path-style-access":"true"},"ddl_credential":write.credential,"engine_db":stack.engine_db_config()}}],
        "users":[
            {"name":"cy","salt":"0a0b","password_sha256":password_hash("0a0b","pw"),"default_role":"builder","roles":["builder"]},
            {"name":"alice","salt":"0c0d","password_sha256":password_hash("0c0d","pw"),"default_role":"analyst","roles":["analyst"]}],
        "roles":[
            {"name":"builder",
             "grants":owned.iter().map(|t| json!({"table":t})).collect::<Vec<_>>(),
             "privileges":std::iter::once(json!({"privilege":"create","on":schema}))
                .chain(owned.iter().map(|t| json!({"privilege":"ownership","on":t})))
                .collect::<Vec<_>>()},
            {"name":"analyst",
             "grants":[{"table":full(&src),"row_filter":"region = 'east'","masks":{"v":"NULL"}},
                       {"table":full(&east)}],
             "privileges":[{"privilege":"create","on":schema},
                           {"privilege":"ownership","on":full(&east)}]}]
    });
    let path = dir.join("gateway.json");
    std::fs::write(&path, settings.to_string()).unwrap();
    let (_gateway, address) = start(&path);
    let mut cy = client(&address).await;
    cy.handshake("cy", "pw").await.unwrap();
    let mut alice = client(&address).await;
    alice.handshake("alice", "pw").await.unwrap();

    let s = full(&src);
    query(
        &mut cy,
        &format!("CREATE TABLE {s} (id BIGINT NOT NULL, region VARCHAR, v INT)"),
    )
    .await
    .unwrap();
    query(
        &mut cy,
        &format!("INSERT INTO {s} VALUES (1, 'east', 10), (2, 'west', 20), (3, 'east', 30), (4, 'north', 0)"),
    )
    .await
    .unwrap();
    let snapshots = |t: String| {
        let ident = ident(&t);
        let catalog = &catalog;
        async move {
            catalog
                .load_table(&ident)
                .await
                .unwrap()
                .metadata()
                .snapshots()
                .count()
        }
    };

    // CREATE on the schema does not authorize replacing someone else's table.
    let (code, _) = refused(
        &mut alice,
        &format!("CREATE OR REPLACE TABLE {s} (id BIGINT) PARQUET_COMPRESSION = SNAPPY"),
    )
    .await;
    assert_eq!(code, ErrorCode::PermissionDenied);
    assert_eq!(snapshots(src.clone()).await, 1);

    let profiles = StorageProfiles::new().with_profile("lake", stack.vended_profile(PLANNER, None));
    for (name, codec, as_select) in cases {
        let target = full(&name);
        let property = codec
            .map(|c| format!(" PARQUET_COMPRESSION = {c}"))
            .unwrap_or_default();
        let mut sql = format!("CREATE TABLE {target} (id BIGINT NOT NULL){property}");
        if as_select {
            sql.push_str(&format!(" AS SELECT id FROM {s} WHERE id = 1"));
        }
        query(&mut cy, &sql).await.unwrap();
        if !as_select {
            assert_eq!(snapshots(name.clone()).await, 0);
            query(&mut cy, &format!("INSERT INTO {target} VALUES (1)"))
                .await
                .unwrap();
        }
        check_codec(catalog.as_ref(), &profiles, &ident(&name), codec, &[1]).await;
        query(&mut cy, &format!("INSERT INTO {target} VALUES (2)"))
            .await
            .unwrap();
        check_codec(catalog.as_ref(), &profiles, &ident(&name), codec, &[1, 2]).await;
        assert_eq!(
            query(&mut cy, &format!("SELECT id FROM {target} ORDER BY id"))
                .await
                .unwrap(),
            ["1", "2"]
        );
    }

    // The query's columns, and its rows in the table's one snapshot.
    let c = full(&copy);
    query(
        &mut cy,
        &format!(
            "CREATE TABLE {c} PARTITION BY (region) COMMENT = 'tens' \
             AS SELECT id, region, v * 10 AS v10 FROM {s} WHERE v > 0"
        ),
    )
    .await
    .unwrap();
    assert_eq!(snapshots(copy.clone()).await, 1);
    assert_eq!(
        query(
            &mut cy,
            &format!("SELECT id, region, v10 FROM {c} ORDER BY id")
        )
        .await
        .unwrap(),
        ["1|east|100", "2|west|200", "3|east|300"]
    );
    assert_eq!(
        query(
            &mut cy,
            &format!(
                "SELECT name, data_type FROM {db}.information_schema.columns \
                 WHERE schema_name = '{WRITE_NS}' AND table_name = '{copy}' \
                 ORDER BY ordinal_position"
            )
        )
        .await
        .unwrap(),
        ["id|BIGINT", "region|VARCHAR", "v10|BIGINT"]
    );
    // Declared columns, cast by position.
    let t = full(&typed);
    query(
        &mut cy,
        &format!(
            "CREATE TABLE {t} (key BIGINT NOT NULL, amount DECIMAL(10, 2)) AS SELECT id, v FROM {s}"
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        query(
            &mut cy,
            &format!("SELECT key, amount FROM {t} ORDER BY key")
        )
        .await
        .unwrap(),
        ["1|10.00", "2|20.00", "3|30.00", "4|0.00"]
    );

    // The creating role's row filter and masks shape the rows; it owns
    // the new table.
    let e = full(&east);
    query(
        &mut alice,
        &format!("CREATE TABLE {e} AS SELECT * FROM {s}"),
    )
    .await
    .unwrap();
    assert_eq!(
        query(
            &mut alice,
            &format!("SELECT id, region, v FROM {e} ORDER BY id")
        )
        .await
        .unwrap(),
        ["1|east|NULL", "3|east|NULL"]
    );

    // Concurrent tests share WRITE_NS. Compare this fixture's exact names,
    // including staging names like <target>_lakespace_creating_<uuid>.
    let fixture = suffix.to_string();
    let names = |tables: &[TableIdent]| {
        tables
            .iter()
            .map(TableIdent::name)
            .filter(|name| name.contains(&fixture))
            .map(str::to_owned)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let before = names(&catalog.list_tables(&ns).await.unwrap());
    assert!(before.contains(&src));
    let (code, message) = refused(
        &mut cy,
        &format!(
            "CREATE TABLE {} PARQUET_COMPRESSION = ZSTD AS SELECT id, CAST(CASE WHEN id < 4 THEN '1' ELSE region END AS INT) AS n FROM {s}",
            full(&broken)
        ),
    )
    .await;
    assert_eq!(code, ErrorCode::InvalidCast, "{message}");
    assert!(!catalog.table_exists(&ident(&broken)).await.unwrap());
    let after: Vec<TableIdent> = catalog.list_tables(&ns).await.unwrap();
    assert_eq!(
        after
            .iter()
            .filter(|t| t.name().starts_with(&broken))
            .count(),
        0,
        "{after:?}"
    );
    assert_eq!(names(&after), before);
    let (code, _) = refused(&mut cy, &format!("SELECT * FROM {}", full(&broken))).await;
    assert_eq!(code, ErrorCode::ObjectNotFound);

    // A query without rows makes an empty table.
    let m = full(&empty);
    query(
        &mut cy,
        &format!("CREATE TABLE {m} AS SELECT id FROM {s} WHERE id > 100"),
    )
    .await
    .unwrap();
    assert_eq!(snapshots(empty.clone()).await, 0);
    assert_eq!(
        query(&mut cy, &format!("SELECT count(*) FROM {m}"))
            .await
            .unwrap(),
        ["0"]
    );

    // A taken name.
    let (code, _) = refused(&mut cy, &format!("CREATE TABLE {c} AS SELECT 1 AS id")).await;
    assert_eq!(code, ErrorCode::ObjectExists);
    query(
        &mut cy,
        &format!("CREATE TABLE IF NOT EXISTS {c} AS SELECT 1 AS id"),
    )
    .await
    .unwrap();
    assert_eq!(snapshots(copy.clone()).await, 1);
    std::fs::remove_dir_all(&dir).ok();
}
