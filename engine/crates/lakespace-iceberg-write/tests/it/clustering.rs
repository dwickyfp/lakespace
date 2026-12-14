//! Clustering (M4-008): compaction with a sort strategy, against the
//! catalog stack, on a v3 table partitioned by `identity(region)`.
//!
//! - Explicit keys (`qty` descending), rewritten in the coordinator: every
//!   file of the table is rewritten (`rewrite_all`), one file per region,
//!   each ordered by `qty` descending; rows and lineage are unchanged.
//! - The table's sort order (`qty` ascending, then `id`), rewritten on
//!   three Ballista executors through a global `ORDER BY`: the same, in
//!   ascending order.
//! - Sorting by a missing column, or by the order of a table without one,
//!   is refused before anything is written.
//! - Clustering keys (`lakespace.cluster-by`): a plain `OPTIMIZE` rewrites
//!   the files that overlap on the key, sorted by it, and then nothing
//!   until a new write overlaps them; health reports overlap and depth.
//!   Two keys are written along a Hilbert curve.
//!
//! Run with `cargo test -p lakespace-iceberg-write --test it -- --ignored clustering::`
//! after setting up `engine/catalog-stack/`.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::arrow::array::AsArray;
use datafusion::arrow::datatypes::{Int32Type, Int64Type};
use iceberg::metadata_columns::{
    RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER, RESERVED_COL_NAME_ROW_ID,
};
use iceberg::spec::{
    FormatVersion, NullOrder, Operation, SortDirection, SortField, SortOrder, Transform,
};
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableRequirement, TableUpdate};
use lakespace_iceberg::{StorageProfiles, catalog};
use lakespace_iceberg_write::compaction::{
    CompactionOptions, DistributedRewrite, Rewriter, Sort, SortKey, rewrite_data_files,
    rewrite_data_files_with,
};
use lakespace_iceberg_write::files::read_live_rows;
use lakespace_iceberg_write::intent::{IntentStore, TxnState};
use lakespace_iceberg_write::producer::{Change, live_files};
use lakespace_iceberg_write::rest::{CommitOutcome, CommitPort, RestCommitPort};
use lakespace_iceberg_write::txn::Coordinator;
use lakespace_testkit::catalog_stack::{CatalogStack, EXECUTOR, PLANNER, WRITER};
use lakespace_testkit::cluster;
use lakespace_testkit::write_support::*;

const LAKE: &str = "lake";
const LAKE_WRITE: &str = "lake_write";

async fn append(c: &Coordinator, table: &str, ids: std::ops::Range<i64>) {
    let mut txn = c.begin(table, "append").await.unwrap();
    let files = c
        .write_local(&txn, "a", false, vec![orders(ids)])
        .await
        .unwrap();
    let r = c
        .commit(
            &mut txn,
            Change {
                added_data: files,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(r.state, TxnState::Done);
}

/// Every live row: id -> (qty, row id, last updated sequence number).
async fn rows(t: &Table) -> BTreeMap<i64, (i32, Option<i64>, Option<i64>)> {
    let mut out = BTreeMap::new();
    for e in live_files(t).await.unwrap().data {
        for b in read_live_rows(t, e.file.file_path()).await.unwrap() {
            let id = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
            let qty = b.column_by_name("qty").unwrap().as_primitive::<Int32Type>();
            // Inherited lineage may arrive encoded; compare plain values.
            let cast = |name: &str| {
                b.column_by_name(name).map(|c| {
                    datafusion::arrow::compute::cast(
                        c,
                        &datafusion::arrow::datatypes::DataType::Int64,
                    )
                    .unwrap()
                })
            };
            let (row_ids, seqs) = (
                cast(RESERVED_COL_NAME_ROW_ID),
                cast(RESERVED_COL_NAME_LAST_UPDATED_SEQUENCE_NUMBER),
            );
            let lineage = |c: &Option<datafusion::arrow::array::ArrayRef>, i: usize| {
                c.as_ref().map(|c| c.as_primitive::<Int64Type>().value(i))
            };
            for i in 0..b.num_rows() {
                let prev = out.insert(
                    id.value(i),
                    (qty.value(i), lineage(&row_ids, i), lineage(&seqs, i)),
                );
                assert!(prev.is_none(), "id {} twice", id.value(i));
            }
        }
    }
    out
}

/// Per live data file, its (qty, id) pairs in file order.
async fn files_in_order(t: &Table) -> Vec<Vec<(i32, i64)>> {
    let mut out = Vec::new();
    for e in live_files(t).await.unwrap().data {
        let mut v = Vec::new();
        for b in read_live_rows(t, e.file.file_path()).await.unwrap() {
            let id = b.column_by_name("id").unwrap().as_primitive::<Int64Type>();
            let qty = b.column_by_name("qty").unwrap().as_primitive::<Int32Type>();
            for i in 0..b.num_rows() {
                v.push((qty.value(i), id.value(i)));
            }
        }
        out.push(v);
    }
    out
}

async fn table_with_files(
    c: &Coordinator,
    writer: &iceberg_catalog_rest::RestCatalog,
    name: &str,
) -> (iceberg::TableIdent, String) {
    let ident = fresh_partitioned_table(
        writer,
        name,
        FormatVersion::V3,
        &[("region", "region", Transform::Identity)],
    )
    .await;
    let table = format!("{WRITE_NS}.{name}");
    for k in 0..4 {
        append(c, &table, k * 100..(k + 1) * 100).await;
    }
    (ident, table)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn clustering_sorts_groups_locally_and_on_executors() {
    let stack = CatalogStack::load();
    let writer = catalog::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !writer.namespace_exists(&ns).await.unwrap() {
        writer
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    let store = IntentStore::postgres(&stack.engine_db_config())
        .await
        .unwrap();
    let rest = RestCommitPort::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    let c = Coordinator {
        port: Arc::new(
            RestCommitPort::connect(&stack.catalog_config(WRITER))
                .await
                .unwrap(),
        ),
        store: store.clone(),
        profiles: StorageProfiles::new()
            .with_profile(LAKE_WRITE, stack.vended_profile(WRITER, None)),
        profile: LAKE_WRITE.into(),
    };
    let all = |sort: Sort| CompactionOptions {
        sort,
        rewrite_all: true,
        ..Default::default()
    };
    let mut evidence = Vec::new();

    // Explicit keys, in the coordinator.
    let name = format!("cluster_local_{}", uuid::Uuid::now_v7().simple());
    let (ident, table) = table_with_files(&c, writer.as_ref(), &name).await;
    let before = rows(&c.load(&ident).await.unwrap()).await;
    let e = rewrite_data_files(&c, &table, &all(Sort::Keys(vec![SortKey::asc("nope")])))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("nope"), "{e}");
    let e = rewrite_data_files(&c, &table, &all(Sort::TableOrder))
        .await
        .unwrap_err();
    assert!(e.to_string().contains("no sort order"), "{e}");
    let desc = SortKey {
        column: "qty".into(),
        descending: true,
        nulls_first: false,
    };
    let r = rewrite_data_files(&c, &table, &all(Sort::Keys(vec![desc])))
        .await
        .unwrap();
    assert_eq!(r.files_rewritten, 16, "{r:?}");
    let after = c.load(&ident).await.unwrap();
    assert_eq!(
        after
            .metadata()
            .current_snapshot()
            .unwrap()
            .summary()
            .operation,
        Operation::Replace
    );
    assert_eq!(rows(&after).await, before, "rows or lineage changed");
    let files = files_in_order(&after).await;
    assert_eq!(files.len(), 4);
    for f in &files {
        assert!(f.windows(2).all(|w| w[0].0 >= w[1].0), "not qty descending");
    }
    evidence.push(serde_json::json!({
        "rewriter": "local",
        "sort": "qty DESC",
        "files_before": 16,
        "files_after": 4,
        "rows": before.len(),
        "lineage_preserved": true,
    }));

    // The table's sort order, on executors.
    let name = format!("cluster_dist_{}", uuid::Uuid::now_v7().simple());
    let (ident, table) = table_with_files(&c, writer.as_ref(), &name).await;
    let t = c.load(&ident).await.unwrap();
    let field = |source_id| SortField {
        source_id,
        transform: Transform::Identity,
        direction: SortDirection::Ascending,
        null_order: NullOrder::First,
    };
    let order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(field(3))
        .with_sort_field(field(1))
        .build_unbound()
        .unwrap();
    let out = rest
        .commit(
            &ident,
            vec![TableRequirement::UuidMatch {
                uuid: t.metadata().uuid(),
            }],
            vec![
                TableUpdate::AddSortOrder { sort_order: order },
                TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
            ],
        )
        .await
        .unwrap();
    assert!(matches!(out, CommitOutcome::Committed), "{out:?}");
    let before = rows(&c.load(&ident).await.unwrap()).await;

    let planner = StorageProfiles::new().with_profile(LAKE, stack.vended_profile(PLANNER, None));
    let scheduler = StorageProfiles::new().with_profile(LAKE, stack.vended_profile(PLANNER, None));
    let executors: Vec<StorageProfiles> = (0..3)
        .map(|_| {
            StorageProfiles::new()
                .with_profile(LAKE, stack.vended_profile(EXECUTOR, None))
                .with_profile(LAKE_WRITE, stack.vended_profile(WRITER, None))
        })
        .collect();
    let log = cluster::evidence_dir().join("clustering.evidence.jsonl");
    std::fs::create_dir_all(cluster::evidence_dir()).unwrap();
    let _ = std::fs::remove_file(&log);
    let ctx = cluster::start_in_process_roles(
        planner.clone(),
        scheduler,
        |i| executors[i].clone(),
        3,
        2,
        &log,
        None,
    )
    .await
    .unwrap();
    let rewriter = Rewriter::Distributed(Arc::new(DistributedRewrite {
        ctx,
        catalog: catalog::connect(&stack.catalog_config(PLANNER))
            .await
            .unwrap(),
        read_profiles: planner,
        read_profile: LAKE.into(),
        write_profile: LAKE_WRITE.into(),
        target_partitions: 6,
    }));
    let r = rewrite_data_files_with(&c, &table, &all(Sort::TableOrder), &rewriter)
        .await
        .unwrap();
    assert_eq!(r.files_rewritten, 16, "{r:?}");
    let after = c.load(&ident).await.unwrap();
    assert_eq!(rows(&after).await, before, "rows or lineage changed");
    let files = files_in_order(&after).await;
    assert_eq!(files.len(), 4);
    for f in &files {
        assert!(
            f.windows(2).all(|w| w[0] <= w[1]),
            "not (qty, id) ascending"
        );
    }
    let runs = store.maintenance_runs(&table).await.unwrap();
    assert_eq!(runs[0].stats["sort"], "table order");
    evidence.push(serde_json::json!({
        "rewriter": "ballista (3 executors)",
        "sort": "table sort order: qty ASC, id ASC",
        "files_before": 16,
        "files_after": 4,
        "rows": before.len(),
        "lineage_preserved": true,
    }));

    std::fs::write(
        cluster::evidence_dir().join("clustering.json"),
        serde_json::to_string_pretty(&serde_json::json!({
            "gate": "M4-008: clustering sorts each group, locally and on executors",
            "invalid": ["unknown sort column", "table without a sort order"],
            "cases": evidence,
        }))
        .unwrap(),
    )
    .unwrap();
}

/// The live data file paths of `t`.
async fn paths(t: &Table) -> Vec<String> {
    live_files(t)
        .await
        .unwrap()
        .data
        .iter()
        .map(|e| e.file.file_path().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn clustering_keys_rewrite_only_overlapping_files() {
    use lakespace_iceberg_write::alter::{remove_properties, set_properties};
    use lakespace_iceberg_write::clustering::{CLUSTER_PROPERTY, RUN_PREFIX, run_of};
    use lakespace_iceberg_write::health::{HealthOptions, collect_health};

    let stack = CatalogStack::load();
    let writer = catalog::connect(&stack.catalog_config(WRITER))
        .await
        .unwrap();
    let ns = NamespaceIdent::new(WRITE_NS.into());
    if !writer.namespace_exists(&ns).await.unwrap() {
        writer
            .create_namespace(&ns, Default::default())
            .await
            .unwrap();
    }
    let store = IntentStore::postgres(&stack.engine_db_config())
        .await
        .unwrap();
    let c = Coordinator {
        port: Arc::new(
            RestCommitPort::connect(&stack.catalog_config(WRITER))
                .await
                .unwrap(),
        ),
        store: store.clone(),
        profiles: StorageProfiles::new()
            .with_profile(LAKE_WRITE, stack.vended_profile(WRITER, None)),
        profile: LAKE_WRITE.into(),
    };
    let binpack = CompactionOptions::default();
    let keys = |ids: &str| BTreeMap::from([(CLUSTER_PROPERTY.to_string(), ids.to_string())]);

    // One key, qty (field 3): every appended file holds qty 0..99, so all
    // four overlap.
    let name = format!("cluster_keys_{}", uuid::Uuid::now_v7().simple());
    let ident = fresh_table(writer.as_ref(), &name, FormatVersion::V3).await;
    let table = format!("{WRITE_NS}.{name}");
    for k in 0..4 {
        append(&c, &table, k * 100..(k + 1) * 100).await;
    }
    // Without keys, four small files are below the binpack minimum.
    assert!(
        rewrite_data_files(&c, &table, &binpack)
            .await
            .unwrap()
            .groups
            .is_empty()
    );
    set_properties(&c, &table, &keys("3")).await.unwrap();
    let h = collect_health(&c, &table, &HealthOptions::default())
        .await
        .unwrap();
    assert_eq!(h.cluster_by, vec!["qty".to_string()]);
    assert_eq!(
        (h.clustering_overlapping_files, h.clustering_max_depth),
        (4, 4)
    );
    assert_eq!(h.clustering_average_depth, 4.0);
    assert!(h.clustering_exact);

    let before = rows(&c.load(&ident).await.unwrap()).await;
    let r = rewrite_data_files(&c, &table, &binpack).await.unwrap();
    assert_eq!(
        (r.files_rewritten, r.cluster_by.clone()),
        (4, vec!["qty".to_string()]),
        "{r:?}"
    );
    let after = c.load(&ident).await.unwrap();
    assert_eq!(rows(&after).await, before, "rows or lineage changed");
    for p in paths(&after).await {
        assert!(run_of(&p).is_some(), "{p} is not named after its run");
    }
    for f in files_in_order(&after).await {
        assert!(f.windows(2).all(|w| w[0].0 <= w[1].0), "not qty ascending");
    }
    let h = collect_health(&c, &table, &HealthOptions::default())
        .await
        .unwrap();
    assert_eq!(
        (h.clustering_overlapping_files, h.clustering_max_depth),
        (0, 1)
    );
    let runs = store.maintenance_runs(&table).await.unwrap();
    assert_eq!(runs[0].stats["cluster_by"], serde_json::json!(["qty"]));

    // Clustered: nothing more to do.
    let r = rewrite_data_files(&c, &table, &binpack).await.unwrap();
    assert!(r.groups.is_empty(), "{r:?}");

    // A new write overlaps the clustered rows: it and what it overlaps are
    // rewritten, in one new run.
    append(&c, &table, 400..500).await;
    let r = rewrite_data_files(&c, &table, &binpack).await.unwrap();
    assert!(r.files_rewritten >= 2, "{r:?}");
    let after = c.load(&ident).await.unwrap();
    let runs: std::collections::BTreeSet<String> = paths(&after)
        .await
        .iter()
        .filter_map(|p| run_of(p).map(str::to_string))
        .collect();
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(rows(&after).await.len(), 500);

    // Two keys, region and qty: written along a Hilbert curve; every file
    // overlaps on both, so all are rewritten, and the rows stay.
    let name = format!("cluster_hilbert_{}", uuid::Uuid::now_v7().simple());
    let ident = fresh_table(writer.as_ref(), &name, FormatVersion::V3).await;
    let table = format!("{WRITE_NS}.{name}");
    for k in 0..3 {
        append(&c, &table, k * 100..(k + 1) * 100).await;
    }
    set_properties(&c, &table, &keys("2,3")).await.unwrap();
    let before = rows(&c.load(&ident).await.unwrap()).await;
    let r = rewrite_data_files(&c, &table, &binpack).await.unwrap();
    assert_eq!(r.files_rewritten, 3, "{r:?}");
    assert_eq!(r.cluster_by, vec!["region".to_string(), "qty".to_string()]);
    let after = c.load(&ident).await.unwrap();
    assert_eq!(rows(&after).await, before, "rows or lineage changed");
    assert!(paths(&after).await.iter().all(|p| p.contains(RUN_PREFIX)));
    // Along the curve, rows of one region stay together in runs rather
    // than alternating row by row as they were written.
    let changes = |order: &[(i32, i64)], region: &dyn Fn(i64) -> i64| {
        order
            .windows(2)
            .filter(|w| region(w[0].1) != region(w[1].1))
            .count()
    };
    let written: Vec<(i32, i64)> = files_in_order(&after).await.concat();
    assert!(
        changes(&written, &|id| id % 4) < written.len() / 4,
        "regions alternate: {}",
        changes(&written, &|id| id % 4)
    );

    // No keys any more: health reports none, and binpack is plain again.
    remove_properties(&c, &table, &[CLUSTER_PROPERTY.to_string()])
        .await
        .unwrap();
    let h = collect_health(&c, &table, &HealthOptions::default())
        .await
        .unwrap();
    assert!(h.cluster_by.is_empty());
    let _ = ident;
}
