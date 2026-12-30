use std::future::{Future, poll_fn};
use std::task::Poll;

use iceberg::Catalog;
use iceberg::spec::FormatVersion;
use lakespace_dr::{Scope, Stack, checkpoint};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, WRITER};
use lakespace_testkit::write_support::{WRITE_NS, fresh_table};

use super::drill::seeded_orders;

async fn refuse_during_dump<T>(
    stack: &Stack,
    scope: &Scope,
    change: impl Future<Output = T>,
    reason: &str,
) -> T {
    let out = tempfile::tempdir().unwrap();
    let path = out.path();
    let mut capture = std::pin::pin!(checkpoint(stack, scope, path));
    // Only poll through the start of pg_dump. Both snapshots are now fixed,
    // and the checkpoint future cannot advance while we commit the change.
    poll_fn(|cx| {
        if let Poll::Ready(result) = capture.as_mut().poll(cx) {
            panic!("checkpoint ended before injection: {result:?}");
        }
        if path.join("engine.dump").exists() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    let changed = change.await;
    let error = capture.await.unwrap_err();
    assert!(error.0.contains(reason), "{error}");
    for file in ["manifest.json", "manifest.sha256"] {
        assert!(!path.join(file).exists());
    }
    changed
}

#[tokio::test]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn refuse_drift_after_export_before_publication() {
    let stack = CatalogStack::load();
    let dr = Stack::load(&CatalogStack::dir(), None).await.unwrap();
    let name = format!("drift_{}", uuid::Uuid::now_v7().simple());
    let (coordinator, ident) = seeded_orders(&stack, &name, 0).await;
    let table = ident.to_string();
    let added = format!("{name}_added");
    let scope = Scope {
        namespaces: vec![],
        tables: vec![table.clone(), format!("{WRITE_NS}.{added}")],
    };
    let writer = catalog::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    refuse_during_dump(
        &dr,
        &scope,
        async {
            let mut intent = coordinator.begin(&table, "append").await.unwrap();
            coordinator.abort(&mut intent, "drift drill").await.unwrap();
        },
        "scoped write intents changed",
    )
    .await;
    let created = refuse_during_dump(
        &dr,
        &scope,
        fresh_table(&writer, &added, FormatVersion::V2),
        "scoped catalog tables changed",
    )
    .await;
    writer.drop_table(&created).await.unwrap();
    writer.drop_table(&ident).await.unwrap();
}
