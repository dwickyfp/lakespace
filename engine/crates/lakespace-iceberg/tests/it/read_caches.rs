//! Reads reuse what a metadata file already gave them, and an unfiltered
//! `LIMIT` plans only the files it needs.
//!
//! - A profile loads one metadata file once per credential: a second load
//!   returns the same parsed metadata.
//! - A snapshot's manifests are read once for its split offsets and
//!   statistics: a second plan reads none and plans the same scan.
//! - `LIMIT n` with no filter plans the first files whose manifest row counts
//!   reach `n`, and still returns `n` rows, with or without deletion vectors.
//! - Metadata files and manifests are read from the store once per process,
//!   and a data file's footer probe once (`io_cache`).
//! - Delete-free ranges of a table whose column names never changed are read
//!   with DataFusion's Parquet reader; ranges with deletes, and every range of
//!   a table with a renamed column, are not.
//! - Each kind of read is counted (`io_stats`).

use std::sync::Arc;

use datafusion::prelude::{SessionConfig, SessionContext};
use lakespace_iceberg::io_stats::{self, Counter};
use lakespace_iceberg::{BindOptions, LakeSpaceIcebergTableProvider, planner};
use lakespace_testkit::cluster::{self, WAREHOUSE_PROFILE};
use lakespace_testkit::fixtures::Manifest;

const TABLE: &str = "ice001_large";

fn snapshot(t: &lakespace_testkit::fixtures::FixtureTable, label: &str) -> i64 {
    t.snapshots
        .iter()
        .find(|s| s.label == label)
        .unwrap_or_else(|| panic!("no snapshot {label}"))
        .snapshot_id
}
const IDENT: &str = "lakespace.ice001_large";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn a_metadata_file_is_loaded_once_per_credential() {
    let m = Manifest::load();
    let t = m.table(TABLE);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let metadata =
        || io_stats::get(Counter::MetadataReads) + io_stats::get(Counter::MetadataCacheHits);
    let metadata_reads = metadata();
    let first = planner::load_table(&profiles, WAREHOUSE_PROFILE, &t.metadata_location, IDENT)
        .await
        .unwrap();
    assert!(metadata() > metadata_reads);
    let second = planner::load_table(&profiles, WAREHOUSE_PROFILE, &t.metadata_location, IDENT)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&first.metadata_ref(), &second.metadata_ref()));
    // Another process's profiles (a new set here) load their own.
    let other = cluster::profiles(&m.warehouse(), "x");
    let third = planner::load_table(&other, WAREHOUSE_PROFILE, &t.metadata_location, IDENT)
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&first.metadata_ref(), &third.metadata_ref()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn a_snapshot_reads_its_manifests_once() {
    let m = Manifest::load();
    let t = m.table(TABLE);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let table = planner::load_table(&profiles, WAREHOUSE_PROFILE, &t.metadata_location, IDENT)
        .await
        .unwrap();
    let binding = planner::bind(
        &table,
        &t.metadata_location,
        WAREHOUSE_PROFILE,
        &BindOptions::default(),
    )
    .unwrap();
    let first = planner::plan_scan(&table, &binding, None).await.unwrap();
    let second = planner::plan_scan(&table, &binding, None).await.unwrap();
    assert_eq!(second.metrics.data_manifests_read, 0);
    // The same files, each with the same delete files (the plan's list of
    // delete files is not in a fixed order).
    let work = |p: &planner::PlannedScan| {
        let d = &p.descriptor;
        let mut work: Vec<_> = d
            .partitions
            .iter()
            .flat_map(|p| &p.work)
            .map(|w| {
                let mut deletes: Vec<_> = w
                    .delete_indexes
                    .iter()
                    .map(|i| format!("{:?}", d.delete_files[*i as usize]))
                    .collect();
                deletes.sort();
                (w.data_file_path.clone(), w.start, w.length, deletes)
            })
            .collect();
        work.sort();
        work
    };
    assert_eq!(work(&first), work(&second));
    assert_eq!(
        first.metrics.live_data_files,
        second.metrics.live_data_files
    );
    assert_eq!(first.metrics.row_groups, second.metrics.row_groups);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn an_unfiltered_limit_plans_the_files_it_needs() {
    let m = Manifest::load();
    let t = m.table(TABLE);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let table = planner::load_table(&profiles, WAREHOUSE_PROFILE, &t.metadata_location, IDENT)
        .await
        .unwrap();
    // The snapshot before the deletion vectors: 12 files of 25 000 rows.
    let binding = planner::bind(
        &table,
        &t.metadata_location,
        WAREHOUSE_PROFILE,
        &BindOptions {
            snapshot_id: Some(snapshot(t, "appended")),
            ..BindOptions::default()
        },
    )
    .unwrap();
    let files = |p: &planner::PlannedScan| {
        p.descriptor
            .partitions
            .iter()
            .flat_map(|p| p.work.iter().map(|w| w.data_file_path.clone()))
            .collect::<std::collections::BTreeSet<_>>()
            .len()
    };
    let all = planner::plan_scan(&table, &binding, None).await.unwrap();
    assert_eq!(files(&all), 12);
    for (limit, expected) in [
        (1, 1),
        (25_000, 1),
        (25_001, 2),
        (300_000, 12),
        (400_000, 12),
    ] {
        let p = planner::plan_scan_limited(&table, &binding, None, None, Some(limit))
            .await
            .unwrap();
        assert_eq!(files(&p), expected, "LIMIT {limit}");
        assert_eq!(
            p.metrics.limit_skipped_files,
            12 - expected,
            "LIMIT {limit}"
        );
    }
    // A predicate keeps every file the pruning keeps.
    let predicate = iceberg::expr::Reference::new("id").greater_than(iceberg::spec::Datum::long(0));
    let p = planner::plan_scan_limited(&table, &binding, None, Some(&predicate), Some(1))
        .await
        .unwrap();
    assert_eq!(p.metrics.limit_skipped_files, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn limits_return_their_rows_with_and_without_deletes() {
    let m = Manifest::load();
    let t = m.table(TABLE);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_extension(Arc::new(cluster::profiles(&m.warehouse(), "x"))),
    );
    for label in ["appended", "current"] {
        let provider = LakeSpaceIcebergTableProvider::bind(
            &profiles,
            WAREHOUSE_PROFILE,
            IDENT,
            &t.metadata_location,
            &BindOptions {
                snapshot_id: Some(snapshot(t, label)),
                ..BindOptions::default()
            },
        )
        .await
        .unwrap();
        let name = format!("t_{label}");
        ctx.register_table(name.as_str(), Arc::new(provider))
            .unwrap();
        for limit in [5usize, 30_000] {
            let opens = io_stats::get(Counter::ParquetOpens);
            let footer_probes =
                || io_stats::get(Counter::FooterReads) + io_stats::get(Counter::FooterCacheHits);
            let footers = footer_probes();
            let batches = ctx
                .sql(&format!("SELECT id, region FROM {name} LIMIT {limit}"))
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, limit, "{label} LIMIT {limit}");
            assert!(io_stats::get(Counter::ParquetOpens) > opens);
            assert!(footer_probes() > footers);
        }
        // Distinct ids: the rows are real rows, none repeated.
        let batches = ctx
            .sql(&format!(
                "SELECT count(DISTINCT id) FROM (SELECT id FROM {name} LIMIT 30000)"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let n = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(n, 30_000, "{label}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn metadata_and_footers_come_from_the_process_cache() {
    let m = Manifest::load();
    let t = m.table("ice002_v2_compat");
    let ident = "lakespace.ice002_v2_compat";
    let scan = || async {
        // New profiles each time: no table is kept between the two scans.
        let profiles = cluster::profiles(&m.warehouse(), "x");
        let provider = LakeSpaceIcebergTableProvider::bind(
            &profiles,
            WAREHOUSE_PROFILE,
            ident,
            &t.metadata_location,
            &BindOptions::default(),
        )
        .await
        .unwrap();
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_extension(Arc::new(cluster::profiles(&m.warehouse(), "x"))),
        );
        ctx.register_table("t", Arc::new(provider)).unwrap();
        let batches = ctx
            .sql("SELECT * FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        batches.iter().map(|b| b.num_rows()).sum::<usize>()
    };
    let first = scan().await;
    let hits = io_stats::get(Counter::MetadataCacheHits);
    let footer_hits = io_stats::get(Counter::FooterCacheHits);
    let second = scan().await;
    assert_eq!(first, second);
    assert!(io_stats::get(Counter::MetadataCacheHits) > hits);
    assert!(io_stats::get(Counter::FooterCacheHits) > footer_hits);
}

async fn count_rows(m: &Manifest, table: &str, label: Option<&str>, sql_where: &str) -> usize {
    let t = m.table(table);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let provider = LakeSpaceIcebergTableProvider::bind(
        &profiles,
        WAREHOUSE_PROFILE,
        &format!("lakespace.{table}"),
        &t.metadata_location,
        &BindOptions {
            snapshot_id: label.map(|l| snapshot(t, l)),
            ..BindOptions::default()
        },
    )
    .await
    .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_extension(Arc::new(cluster::profiles(&m.warehouse(), "x"))),
    );
    ctx.register_table("t", Arc::new(provider)).unwrap();
    let batches = ctx
        .sql(&format!("SELECT * FROM t {sql_where}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    batches.iter().map(|b| b.num_rows()).sum()
}

/// The fixture table registered as `t` in a fresh session.
async fn session(m: &Manifest, table: &str) -> SessionContext {
    let t = m.table(table);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let provider = LakeSpaceIcebergTableProvider::bind(
        &profiles,
        WAREHOUSE_PROFILE,
        &format!("lakespace.{table}"),
        &t.metadata_location,
        &BindOptions {
            snapshot_id: Some(snapshot(t, "appended")),
            ..BindOptions::default()
        },
    )
    .await
    .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new().with_extension(Arc::new(cluster::profiles(&m.warehouse(), "x"))),
    );
    ctx.register_table("t", Arc::new(provider)).unwrap();
    ctx
}

async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|b| {
            datafusion::arrow::compute::cast(
                b.column(0),
                &datafusion::arrow::datatypes::DataType::Int64,
            )
            .unwrap()
            .as_any()
            .downcast_ref::<datafusion::arrow::array::Int64Array>()
            .unwrap()
            .values()
            .to_vec()
        })
        .collect()
}

/// A TopK's bound reaches the scan as a dynamic filter (the plan shows it)
/// and the answer is unchanged; a join's answer is unchanged too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn dynamic_filters_reach_the_scan_and_keep_answers_exact() {
    let m = Manifest::load();
    let ctx = session(&m, TABLE).await;
    let topk = "SELECT id FROM t ORDER BY id LIMIT 5";
    let plan = ctx
        .sql(&format!("EXPLAIN {topk}"))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let text = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
        .unwrap()
        .to_string();
    assert!(text.contains("dynamic_filters=1"), "{text}");
    let mut all = ids(&ctx, "SELECT id FROM t").await;
    all.sort_unstable();
    assert_eq!(ids(&ctx, topk).await, all[..5].to_vec());

    let joined = ids(
        &ctx,
        "SELECT t.id FROM t JOIN (SELECT id FROM t WHERE id IN (7, 1234, 250000)) s \
         ON t.id = s.id ORDER BY t.id",
    )
    .await;
    let expected: Vec<i64> = all
        .iter()
        .copied()
        .filter(|i| [7, 1234, 250_000].contains(i))
        .collect();
    assert_eq!(joined, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn plain_ranges_go_to_the_datafusion_reader() {
    let m = Manifest::load();
    let plain = || io_stats::get(Counter::PlainRanges);

    // No deletes, one schema: every range.
    let before = plain();
    assert_eq!(count_rows(&m, TABLE, Some("appended"), "").await, 300_000);
    assert!(plain() >= before + 12);

    // With a predicate the rows are still exact (filters stay above the
    // scan), with an equality (row filtering in the reader) or a range.
    let skipped = || {
        [
            Counter::RowGroupsPruned,
            Counter::RowGroupsPrunedDynamic,
            Counter::PageRowsPruned,
            Counter::FilterRowsPruned,
        ]
        .map(io_stats::get)
        .iter()
        .sum::<u64>()
    };
    let (skipped_before, planned_before) = (skipped(), io_stats::get(Counter::RowGroupsPlanned));
    assert_eq!(
        count_rows(&m, TABLE, Some("appended"), "WHERE id = 1234").await,
        1
    );
    // One row of 300 000: the reader skipped row groups, pages or rows, and
    // says so; every planned row group is counted.
    assert!(
        skipped() > skipped_before,
        "the reader reported nothing skipped"
    );
    assert!(io_stats::get(Counter::RowGroupsPlanned) > planned_before);
    // Every row returned was decoded, and fetched data is counted as its
    // uncompressed size.
    assert!(io_stats::get(Counter::RowsDecoded) >= io_stats::get(Counter::RowsOut));
    assert!(io_stats::get(Counter::RowsOut) > 0);
    assert!(io_stats::get(Counter::DecompressedBytes) > 0);
    assert_eq!(
        count_rows(
            &m,
            TABLE,
            Some("appended"),
            "WHERE id >= 1000 AND id < 2000"
        )
        .await,
        1000
    );
    assert_eq!(
        count_rows(
            &m,
            TABLE,
            Some("appended"),
            "WHERE region IN ('apac', 'na') AND qty IS NULL"
        )
        .await,
        count_rows(
            &m,
            TABLE,
            Some("appended"),
            "WHERE region IN ('apac', 'na')"
        )
        .await
            - count_rows(
                &m,
                TABLE,
                Some("appended"),
                "WHERE region IN ('apac', 'na') AND qty IS NOT NULL"
            )
            .await
    );

    // A table with a renamed column never takes it.
    let t = m.table("ice005_evolve");
    let expected = t.snapshots.last().unwrap().rows;
    let before = plain();
    assert_eq!(
        count_rows(
            &m,
            "ice005_evolve",
            Some(&t.snapshots.last().unwrap().label),
            ""
        )
        .await,
        expected
    );
    assert_eq!(plain(), before);
}
