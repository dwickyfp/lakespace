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
//! - Delete-free ranges can use the Parquet reader for stable projections.
//!   A projection that includes a renamed column needs field IDs.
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

/// The data files a plan reads, with their ranges and delete files.
fn planned_work(p: &planner::PlannedScan) -> Vec<(String, u64, u64, Vec<String>)> {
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
}

/// STAB-1: the process's list of a snapshot's files follows commits. A
/// table's later metadata files keep the snapshots before them: a
/// historical read through a newer metadata file reads no manifest again
/// and plans the same files, while a current read through it plans the
/// newer snapshot, with its delete files, not the files kept for the
/// older one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn kept_file_lists_follow_commits_and_time_travel() {
    let m = Manifest::load();
    let t = m.table(TABLE);
    let appended = snapshot(t, "appended");
    let current = snapshot(t, "current");
    assert_ne!(appended, current);
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let (dir, _) = t.metadata_location.rsplit_once('/').unwrap();
    // Each metadata file of the table, oldest first.
    let mut versions = Vec::new();
    for v in 1.. {
        let location = format!("{dir}/v{v}.metadata.json");
        let Ok(table) = planner::load_table(&profiles, WAREHOUSE_PROFILE, &location, IDENT).await
        else {
            break;
        };
        versions.push((location, table));
    }
    assert_eq!(versions.last().unwrap().0, t.metadata_location);
    let (first_location, first_table) = versions
        .iter()
        .find(|(_, table)| table.metadata().snapshot_by_id(appended).is_some())
        .expect("a metadata file holding the appended snapshot");
    assert_eq!(
        first_table.metadata().current_snapshot_id(),
        Some(appended),
        "the first metadata file with the snapshot has it as current"
    );
    let (last_location, last_table) = versions.last().unwrap();
    assert_ne!(first_location, last_location);
    let bind = |table: &iceberg::table::Table, location: &str, snapshot_id: Option<i64>| {
        planner::bind(
            table,
            location,
            WAREHOUSE_PROFILE,
            &BindOptions {
                snapshot_id,
                ..BindOptions::default()
            },
        )
        .unwrap()
    };

    // The current read at the older metadata file keeps the appended
    // snapshot's files.
    let before = bind(first_table, first_location, None);
    assert_eq!(before.snapshot_id, appended);
    let old_plan = planner::plan_scan(first_table, &before, None)
        .await
        .unwrap();
    // After the later commits, a time-travel read of that snapshot through
    // the newest metadata file reads no manifest and plans the same files.
    let travel = bind(last_table, last_location, Some(appended));
    let travel_plan = planner::plan_scan(last_table, &travel, None).await.unwrap();
    assert_eq!(travel_plan.metrics.data_manifests_read, 0);
    assert_eq!(planned_work(&old_plan), planned_work(&travel_plan));
    // A current read through the newest metadata file plans the newest
    // snapshot: its files carry the deletion vectors the old list lacks.
    let now = bind(last_table, last_location, None);
    assert_eq!(now.snapshot_id, current);
    let new_plan = planner::plan_scan(last_table, &now, None).await.unwrap();
    assert_ne!(planned_work(&old_plan), planned_work(&new_plan));
    assert!(
        new_plan.descriptor.delete_files.len() > old_plan.descriptor.delete_files.len(),
        "the current snapshot's deletion vectors are planned"
    );
    let rows = |label: Option<&str>| {
        t.snapshots
            .iter()
            .find(|s| s.label == label.unwrap_or("current"))
            .unwrap()
            .rows
    };
    assert_eq!(
        count_rows(&m, TABLE, Some("appended"), "").await,
        rows(Some("appended"))
    );
    assert_eq!(count_rows(&m, TABLE, None, "").await, rows(None));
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

    // SELECT * includes a renamed column and tier, an identity partition
    // source the oldest files lack: its value comes from their partition
    // data, so the scan stays on the general field-id reader.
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

/// The first two columns of `sql`'s rows as integers, nulls left out.
async fn pairs(ctx: &SessionContext, sql: &str) -> Vec<(i64, i64)> {
    use datafusion::arrow::array::{Array, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut out = Vec::new();
    for b in &batches {
        let col =
            |i: usize| datafusion::arrow::compute::cast(b.column(i), &DataType::Int64).unwrap();
        let (a, c) = (col(0), col(1));
        let a = a.as_any().downcast_ref::<Int64Array>().unwrap();
        let c = c.as_any().downcast_ref::<Int64Array>().unwrap();
        for r in 0..b.num_rows() {
            if a.is_valid(r) && c.is_valid(r) {
                out.push((a.value(r), c.value(r)));
            }
        }
    }
    out.sort_unstable();
    out
}

/// STAB-4 (DataFusion #25244 on the pinned 56.1): a join's dynamic filter
/// lands on the column its key names, not on another column of the same
/// name. Both sides read the same table, so every column name appears
/// twice, and one side swaps `id` and `qty` under each other's names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn join_filters_follow_columns_with_the_same_name() {
    let m = Manifest::load();
    let ctx = session(&m, TABLE).await;
    // Every row's (id, qty, region), to compute the answers directly.
    let rows: Vec<(i64, i64)> = pairs(&ctx, "SELECT id, qty FROM t").await;
    let na: std::collections::HashSet<i64> =
        pairs(&ctx, "SELECT id, id AS same FROM t WHERE region = 'na'")
            .await
            .into_iter()
            .map(|(id, _)| id)
            .collect();
    // One row in 60 on the build side, spread over every region.
    let small: Vec<(i64, i64)> = rows
        .iter()
        .copied()
        .filter(|(id, _)| id % 60 == 0)
        .collect();

    // b.id is the table's qty and b.qty its id.
    let swapped = "(SELECT qty AS id, id AS qty FROM t WHERE id % 60 = 0) b";
    let on_qty = format!(
        "SELECT a.id, b.qty FROM (SELECT id, qty FROM t WHERE region = 'na') a \
         JOIN {swapped} ON a.qty = b.id"
    );
    let on_id = format!(
        "SELECT a.id, b.id FROM (SELECT id, qty FROM t WHERE region = 'na') a \
         JOIN {swapped} ON a.id = b.qty"
    );
    for sql in [&on_qty, &on_id] {
        let plan = ctx
            .sql(&format!("EXPLAIN {sql}"))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&plan)
            .unwrap()
            .to_string();
        // The probe side's scan takes the join's keys as a dynamic filter.
        assert!(text.contains("HashJoinExec"), "{text}");
        assert!(text.contains("dynamic_filters=1"), "{text}");
    }
    // a.qty = b.id: pairs of a North America row and a small row with the
    // same qty.
    let mut want_qty: Vec<(i64, i64)> = Vec::new();
    for &(a_id, a_qty) in rows.iter().filter(|(id, _)| na.contains(id)) {
        for &(b_id, b_qty) in &small {
            if a_qty == b_qty {
                want_qty.push((a_id, b_id));
            }
        }
    }
    want_qty.sort_unstable();
    assert!(!want_qty.is_empty());
    assert_eq!(pairs(&ctx, &on_qty).await, want_qty);
    // a.id = b.qty (the table's id): the small North America rows, with
    // b.id their qty.
    let mut want_id: Vec<(i64, i64)> = small
        .iter()
        .copied()
        .filter(|(id, _)| na.contains(id))
        .collect();
    want_id.sort_unstable();
    assert!(!want_id.is_empty());
    assert_eq!(pairs(&ctx, &on_id).await, want_id);
}
