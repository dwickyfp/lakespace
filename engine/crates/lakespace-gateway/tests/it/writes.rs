//! Writer fixtures shared by the gateway process tests and stream recovery tests.

use std::sync::Arc;

use iceberg::spec::FormatVersion;
use iceberg::{Catalog, NamespaceIdent};
use iceberg_catalog_rest::RestCatalog;
use lakespace_iceberg::{StorageProfiles, catalog};
use lakespace_iceberg_write::intent::{IntentStore, TxnState};
use lakespace_iceberg_write::producer::Change;
use lakespace_iceberg_write::rest::RestCommitPort;
use lakespace_iceberg_write::txn::Coordinator;
use lakespace_testkit::catalog_stack::{CatalogStack, WRITER};
use lakespace_testkit::write_support::{WRITE_NS, fresh_table, orders};

pub(super) const LAKE_WRITE: &str = "lake_write";

pub(super) async fn ensure_write_namespace(writer: &RestCatalog) -> NamespaceIdent {
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !writer.namespace_exists(&ns).await.unwrap() {
        writer
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    ns
}

pub(super) async fn writer_coordinator(stack: &CatalogStack) -> Coordinator {
    Coordinator {
        port: Arc::new(
            RestCommitPort::connect(&stack.catalog_config(WRITER))
                .await
                .unwrap(),
        ),
        store: IntentStore::postgres(&stack.engine_db_config())
            .await
            .unwrap(),
        profiles: StorageProfiles::new()
            .with_profile(LAKE_WRITE, stack.vended_profile(WRITER, None)),
        profile: LAKE_WRITE.into(),
    }
}

pub(super) async fn write_fixture(
    stack: &CatalogStack,
) -> (Arc<RestCatalog>, Coordinator, NamespaceIdent) {
    let writer = catalog::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    let coordinator = writer_coordinator(stack).await;
    let ns = ensure_write_namespace(&writer).await;
    (writer, coordinator, ns)
}

/// Populate one Iceberg snapshot with the file geometry requested by the scenario.
pub(super) async fn orders_table(
    stack: &CatalogStack,
    name: &str,
    rows: i64,
    files: i64,
) -> String {
    assert!(files > 0 && rows > 0 && rows % files == 0);
    let (writer, c, _) = write_fixture(stack).await;
    fresh_table(&writer, name, FormatVersion::V2).await;
    let ident = format!("{WRITE_NS}.{name}");
    let per_file = rows / files;
    let mut txn = c.begin(&ident, "append").await.unwrap();
    let mut added_data = Vec::new();
    for f in 0..files {
        let from = f * per_file;
        let batches: Vec<_> = (from..from + per_file)
            .step_by(50_000)
            .map(|b| orders(b..(b + 50_000).min(from + per_file)))
            .collect();
        added_data.extend(
            c.write_local(&txn, &format!("f{f}"), false, batches)
                .await
                .unwrap(),
        );
    }
    let r = c
        .commit(
            &mut txn,
            Change {
                added_data,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(r.state, TxnState::Done);

    ident
}
