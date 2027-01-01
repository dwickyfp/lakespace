use std::{env, ops::Range, path::PathBuf, sync::Arc};

use datafusion::prelude::{SessionConfig, SessionContext};
use lakespace_iceberg::{BindOptions, LakeSpaceIcebergTableProvider, StorageProfiles, catalog};
use lakespace_testkit::canonical;
use lakespace_testkit::catalog_stack::{CatalogStack, PLANNER};
use lakespace_testkit::write_support::orders;
use serde_json::Value;

pub(super) fn checkpoint_dir() -> PathBuf {
    PathBuf::from(
        env::var_os("LAKESPACE_DR_CHECKPOINT_DIR").expect("run the CI service-loss harness"),
    )
}

pub(super) async fn assert_native_orders(pinned: &Value, snapshot: Option<i64>, ids: Range<i64>) {
    let name = pinned["name"].as_str().unwrap();
    let stack = CatalogStack::load();
    let reader = catalog::connect(&stack.catalog_config(PLANNER))
        .await
        .unwrap();
    let profiles = StorageProfiles::new().with_profile("lake", stack.vended_profile(PLANNER, None));
    // Resolve the metadata by name with a fresh reader and freshly vended credentials.
    let provider = LakeSpaceIcebergTableProvider::bind_from_catalog(
        reader.as_ref(),
        &profiles,
        "lake",
        name,
        &BindOptions {
            snapshot_id: snapshot,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let binding = provider.binding();
    assert_eq!(
        binding.metadata_location,
        pinned["metadata_location"].as_str().unwrap()
    );
    assert_eq!(binding.table_uuid, pinned["uuid"].as_str().unwrap());
    assert_eq!(
        binding.snapshot_id,
        snapshot.unwrap_or_else(|| pinned["current_snapshot"]["id"].as_i64().unwrap())
    );
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::new(profiles)));
    ctx.register_table("recovered_orders", Arc::new(provider))
        .unwrap();
    let batches = ctx
        .sql("SELECT * FROM recovered_orders")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(canonical::rows(&batches), canonical::rows(&[orders(ids)]));
}

/// Reads the restored table natively and checks the totals of `orders`
/// rows `0..n`: the row count, the sum of ids, and the rows per region.
/// For tables too large to compare row by row.
pub(super) async fn assert_native_order_totals(pinned: &Value, n: i64) {
    use datafusion::arrow::array::{Array, Int64Array};
    let name = pinned["name"].as_str().unwrap();
    let stack = CatalogStack::load();
    let reader = catalog::connect(&stack.catalog_config(PLANNER))
        .await
        .unwrap();
    let profiles = StorageProfiles::new().with_profile("lake", stack.vended_profile(PLANNER, None));
    let provider = LakeSpaceIcebergTableProvider::bind_from_catalog(
        reader.as_ref(),
        &profiles,
        "lake",
        name,
        &BindOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        provider.binding().metadata_location,
        pinned["metadata_location"].as_str().unwrap()
    );
    let ctx =
        SessionContext::new_with_config(SessionConfig::new().with_extension(Arc::new(profiles)));
    ctx.register_table("recovered_orders", Arc::new(provider))
        .unwrap();
    let batches = ctx
        .sql(
            "SELECT count(*), sum(id), count(DISTINCT region), min(id), max(id), \
             sum(CAST(qty AS BIGINT)) FROM recovered_orders",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let cell = |i: usize| {
        let a = datafusion::arrow::compute::cast(
            batches[0].column(i),
            &datafusion::arrow::datatypes::DataType::Int64,
        )
        .unwrap();
        let a = a.as_any().downcast_ref::<Int64Array>().unwrap().clone();
        assert!(a.is_valid(0));
        a.value(0)
    };
    let qty: i64 = (0..n).map(|i| i % 100).sum();
    assert_eq!(
        (cell(0), cell(1), cell(2), cell(3), cell(4), cell(5)),
        (n, n * (n - 1) / 2, 4, 0, n - 1, qty)
    );
}
