//! The CI harness runs these phases in separate processes with the source
//! PostgreSQL and Polaris containers stopped between them.

use std::{env, fs};

use iceberg::Catalog;
use lakespace_dr::{Scope, Stack};
use lakespace_iceberg::catalog;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER};
use serde_json::Value;

use super::service_loss::{assert_native_orders, checkpoint_dir};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "first phase of the disposable GitHub CI PostgreSQL service-loss drill"]
async fn checkpoints_orders_before_postgres_loss() {
    let dir = checkpoint_dir();
    let stack = CatalogStack::load();
    let dr = Stack::load(&CatalogStack::dir(), None).await.unwrap();
    let name = format!("pg_loss_{}", uuid::Uuid::now_v7().simple());
    let (_, ident) = super::drill::seeded_orders(&stack, &name, 0).await;
    let manifest = lakespace_dr::checkpoint(
        &dr,
        &Scope {
            tables: vec![ident.to_string()],
            ..Default::default()
        },
        &dir,
    )
    .await
    .unwrap();
    assert_eq!(manifest["status"], "VERIFIED", "{:#}", manifest["reasons"]);
    assert_eq!(
        manifest["catalog"]["tables"][0]["snapshot_ids"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "second phase of the disposable GitHub CI PostgreSQL service-loss drill"]
async fn verifies_backup_and_reads_orders_through_the_restored_catalog() {
    assert_eq!(env::var("GITHUB_JOB").as_deref(), Ok("engine-stack"));
    assert_eq!(
        env::var("RUNNER_ENVIRONMENT").as_deref(),
        Ok("github-hosted")
    );
    let dir = checkpoint_dir();
    let manifest: Value =
        serde_json::from_slice(&fs::read(dir.join("manifest.json")).unwrap()).unwrap();
    let report: Value =
        serde_json::from_slice(&fs::read(dir.join("restore-confirmed.json")).unwrap()).unwrap();
    assert_eq!(report["status"], "VERIFIED", "{report:#}");
    let pinned = &manifest["catalog"]["tables"][0];
    let name = pinned["name"].as_str().unwrap();
    let (namespace, table) = name.split_once('.').unwrap();
    assert_eq!(namespace, lakespace_testkit::write_support::WRITE_NS);
    uuid::Uuid::parse_str(table.strip_prefix("pg_loss_").unwrap()).unwrap();
    assert_eq!(
        report["confirmed_snapshots"][name],
        pinned["current_snapshot"]
    );
    assert_eq!(report["checkpoint_id"], manifest["checkpoint_id"]);

    assert_native_orders(pinned, None, 0..80).await;

    // Polaris serves the verified restore. Use the matching restored intent
    // store for a single controlled append while both sources are stopped.
    let stack = CatalogStack::load();
    let config = format!(
        "{} dbname=lakespace_dr_confirmed_engine",
        stack.engine_db_config()
    );
    let writer = super::drill::order_writer(&stack, &config).await;
    let previous = pinned["current_snapshot"]["id"].as_i64().unwrap();
    let snapshot = super::drill::append_orders(&writer, name, 80..81).await;
    assert_ne!(snapshot, previous);
    let reader = catalog::connect(&stack.catalog_config(PLANNER))
        .await
        .unwrap();
    let ident = iceberg::TableIdent::from_strs(name.split('.')).unwrap();
    let head = reader.load_table(&ident).await.unwrap();
    assert_eq!(head.metadata().current_snapshot_id(), Some(snapshot));
    let mut updated = pinned.clone();
    updated["metadata_location"] = head.metadata_location_result().unwrap().into();
    assert_ne!(updated["metadata_location"], pinned["metadata_location"]);
    updated["current_snapshot"]["id"] = snapshot.into();
    assert_native_orders(&updated, None, 0..81).await;
    assert_native_orders(&updated, Some(previous), 0..80).await;
}
