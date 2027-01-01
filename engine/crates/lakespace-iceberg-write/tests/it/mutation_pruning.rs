//! Row-level changes read only their candidate files (M01) and stream each
//! file through the predicate (M02), against the catalog stack:
//! - on v2 and v3, copy-on-write and merge-on-read, a pinned DELETE and
//!   UPDATE with a condition read only the files whose id bounds allow a
//!   match; the other files stay live as they were and the rows come out as
//!   without pruning;
//! - a condition no file can satisfy reads nothing and commits nothing;
//! - a MERGE reads only the files its source keys' range reaches;
//! - a copy-on-write file whose first match comes after more unmatched rows
//!   than the rewrite holds is read a second time for them, and keeps every
//!   row.
//!
//! Run with `cargo test -p lakespace-iceberg-write --test it -- --ignored mutation_pruning::`
//! after setting up `engine/catalog-stack/`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{Int32Type, Int64Type};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::logical_expr::{Expr, col, lit};
use iceberg::spec::FormatVersion;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use lakespace_iceberg::io_stats::{Counter, get};
use lakespace_iceberg::{StorageProfiles, catalog};
use lakespace_iceberg_write::actions::{
    self, NO_ROWS_MATCHED, PinnedRowChange, RowPredicate, RowUpdate, change_rows_at,
};
use lakespace_iceberg_write::alter::set_properties;
use lakespace_iceberg_write::intent::{IntentStore, TxnState};
use lakespace_iceberg_write::merge::{Merge, WhenMatched, merge_at};
use lakespace_iceberg_write::producer::{Change, WriteBase, live_files};
use lakespace_iceberg_write::rest::RestCommitPort;
use lakespace_iceberg_write::txn::Coordinator;
use lakespace_testkit::catalog_stack::{CatalogStack, WRITER};
use lakespace_testkit::write_support::*;

const LAKE_WRITE: &str = "lake_write";

type Row = (i64, String, i32);

async fn coordinator(
    stack: &CatalogStack,
) -> (Coordinator, Arc<iceberg_catalog_rest::RestCatalog>) {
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
    let c = Coordinator {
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
    };
    (c, writer)
}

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

/// The table's rows, sorted.
async fn rows(c: &Coordinator, ident: &TableIdent) -> Vec<Row> {
    let t = c.load(ident).await.unwrap();
    let scan = t.scan().select(["id", "region", "qty"]).build().unwrap();
    let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
        scan.to_arrow(iceberg::arrow::ArrowReaderOptions::builder().build())
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    let mut out = Vec::new();
    for b in &batches {
        let id = b.column(0).as_primitive::<Int64Type>();
        let r = b.column(1).as_string::<i32>();
        let q = b.column(2).as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            assert!(!r.is_null(i) && !q.is_null(i));
            out.push((id.value(i), r.value(i).to_string(), q.value(i)));
        }
    }
    out.sort();
    out
}

/// The rows `orders(ids)` writes.
fn model(ids: std::ops::Range<i64>) -> Vec<Row> {
    let regions = ["north", "south", "east", "west"];
    ids.map(|i| (i, regions[(i % 4) as usize].to_string(), (i % 100) as i32))
        .collect()
}

async fn data_paths(c: &Coordinator, ident: &TableIdent) -> BTreeSet<String> {
    let t = c.load(ident).await.unwrap();
    live_files(&t)
        .await
        .unwrap()
        .data
        .iter()
        .map(|e| e.file.file_path().to_string())
        .collect()
}

/// Files read and pruned by `f`'s row-level changes.
async fn counted<T>(f: impl std::future::Future<Output = T>) -> (T, u64, u64) {
    let (read, pruned) = (
        get(Counter::MutationFilesRead),
        get(Counter::MutationFilesPruned),
    );
    let out = f.await;
    (
        out,
        get(Counter::MutationFilesRead) - read,
        get(Counter::MutationFilesPruned) - pruned,
    )
}

async fn change(
    c: &Coordinator,
    ident: &TableIdent,
    pred: RowPredicate,
    update: Option<RowUpdate>,
    prune: Expr,
) -> iceberg::Result<u64> {
    let table = format!("{WRITE_NS}.{}", ident.name());
    let base = WriteBase::from_table(&c.load(ident).await.unwrap());
    change_rows_at(
        c,
        &table,
        base,
        PinnedRowChange {
            pred,
            update,
            prune: Some(prune),
        },
        None,
    )
    .await
    .map(|(_, n)| n)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn changes_read_only_candidate_files() {
    let stack = CatalogStack::load();
    let (c, writer) = coordinator(&stack).await;
    for fv in [FormatVersion::V2, FormatVersion::V3] {
        for mor in [false, true] {
            let name = format!("pruning_v{}_{}", fv as u8, if mor { "mor" } else { "cow" });
            let ident = fresh_table(&writer, &name, fv).await;
            let table = format!("{WRITE_NS}.{name}");
            if mor {
                let props: BTreeMap<String, String> =
                    ["write.delete.mode", "write.update.mode", "write.merge.mode"]
                        .iter()
                        .map(|k| (k.to_string(), "merge-on-read".to_string()))
                        .collect();
                set_properties(&c, &table, &props).await.unwrap();
            }
            for start in [0, 1_000, 2_000, 3_000] {
                append(&c, &table, start..start + 1_000).await;
            }
            let original = data_paths(&c, &ident).await;
            assert_eq!(original.len(), 4, "{name}: one file per append");
            let mut expected = model(0..4_000);

            // A DELETE whose ids lie in one file reads that file only.
            let (n, read, pruned) = counted(change(
                &c,
                &ident,
                pred(|id, _| (1_500..1_510).contains(&id)),
                None,
                col("id").between(lit(1_500i64), lit(1_509i64)),
            ))
            .await;
            assert_eq!(n.unwrap(), 10, "{name}");
            assert_eq!((read, pruned), (1, 3), "{name}: delete");
            expected.retain(|r| !(1_500..1_510).contains(&r.0));
            assert_eq!(rows(&c, &ident).await, expected, "{name}: delete");
            if !mor {
                // The files it skipped stay live as they were.
                let live = data_paths(&c, &ident).await;
                assert_eq!(original.intersection(&live).count(), 3, "{name}");
            }

            // An UPDATE whose condition also names a string column.
            let (n, read, pruned) = counted(change(
                &c,
                &ident,
                pred(|id, region| id >= 3_900 && region == "west"),
                Some(set(None, 1_000)),
                col("id")
                    .gt_eq(lit(3_900i64))
                    .and(col("region").eq(lit("west"))),
            ))
            .await;
            assert_eq!(n.unwrap(), 25, "{name}");
            assert_eq!((read, pruned), (1, 3), "{name}: update");
            for r in &mut expected {
                if r.0 >= 3_900 && r.1 == "west" {
                    r.2 += 1_000;
                }
            }
            assert_eq!(rows(&c, &ident).await, expected, "{name}: update");

            // No file can match: nothing is read and nothing commits.
            let before = c.load(&ident).await.unwrap();
            let (n, read, pruned) = counted(change(
                &c,
                &ident,
                pred(|id, _| id > 10_000),
                None,
                col("id").gt(lit(10_000i64)),
            ))
            .await;
            let e = n.unwrap_err();
            assert_eq!(e.message(), NO_ROWS_MATCHED, "{name}");
            assert_eq!(read, 0, "{name}");
            assert!(pruned >= 4, "{name}: {pruned}");
            let after = c.load(&ident).await.unwrap();
            assert_eq!(
                before.metadata().current_snapshot_id(),
                after.metadata().current_snapshot_id(),
                "{name}"
            );

            // A MERGE whose source keys span two files reads those two.
            let source = orders(1_995..2_005);
            let base = WriteBase::from_table(&after);
            let (merged, read, pruned) = counted(merge_at(
                &c,
                &table,
                base,
                Merge {
                    on: vec!["id".into()],
                    source: vec![source],
                    when_matched: Some(WhenMatched::Delete),
                    insert_not_matched: false,
                    insert_where: None,
                    when_not_matched_by_source: None,
                    merge_on_read: mor,
                },
            ))
            .await;
            assert_eq!(merged.unwrap().1, 10, "{name}");
            assert_eq!(read, 2, "{name}: merge");
            assert!(pruned >= 2, "{name}: merge {pruned}");
            expected.retain(|r| !(1_995..2_005).contains(&r.0));
            assert_eq!(rows(&c, &ident).await, expected, "{name}: merge");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "needs the catalog stack (engine/catalog-stack)"]
async fn a_long_unmatched_prefix_is_read_again() {
    let stack = CatalogStack::load();
    let (c, writer) = coordinator(&stack).await;
    // Hold no unmatched row: every file whose first match is not in its
    // first batch is read a second time.
    let previous = actions::set_rewrite_hold_bytes(1);
    for fv in [FormatVersion::V2, FormatVersion::V3] {
        let name = format!("pruning_reread_v{}", fv as u8);
        let ident = fresh_table(&writer, &name, fv).await;
        let table = format!("{WRITE_NS}.{name}");
        append(&c, &table, 0..20_000).await;
        let mut expected = model(0..20_000);

        actions::update_cow(
            &c,
            &table,
            pred(|id, _| id == 19_990 || id == 17_000),
            set(Some("moved"), 5),
        )
        .await
        .unwrap();
        for r in &mut expected {
            if r.0 == 19_990 || r.0 == 17_000 {
                r.1 = "moved".into();
                r.2 += 5;
            }
        }
        assert_eq!(rows(&c, &ident).await, expected, "{name}: update");

        actions::delete_cow(&c, &table, pred(|id, _| id >= 18_000 && id % 3 == 0))
            .await
            .unwrap();
        expected.retain(|r| !(r.0 >= 18_000 && r.0 % 3 == 0));
        assert_eq!(rows(&c, &ident).await, expected, "{name}: delete");
    }
    actions::set_rewrite_hold_bytes(previous);
}
