//! Delete-free ranges read through the decoded column cache give the same
//! rows as Iceberg Java wrote, keep the row groups their range owns, and
//! skip row groups by statistics.
//!
//! The fixtures are on a local directory, which the cache never keeps (it
//! keeps object-store files only), so every read here decodes; what the
//! cache keeps and drops is tested in `io_cache`.

use std::sync::Arc;

use tokio::sync::Mutex;

use datafusion::prelude::{SessionConfig, SessionContext};
use lakespace_iceberg::io_cache::{self, CacheBudget};
use lakespace_iceberg::io_stats::{self, Counter};
use lakespace_iceberg::{BindOptions, LakeSpaceIcebergTableProvider};
use lakespace_testkit::canonical;
use lakespace_testkit::cluster::{self, WAREHOUSE_PROFILE};
use lakespace_testkit::fixtures::Manifest;

const TABLE: &str = "ice001_large";

/// The scan counters are process-wide: the tests that read them take turns.
static COUNTERS: Mutex<()> = Mutex::const_new(());

async fn context(m: &Manifest, label: &str) -> SessionContext {
    fixture_context(m, TABLE, label).await
}

async fn fixture_context(m: &Manifest, table: &str, label: &str) -> SessionContext {
    io_cache::configure(
        CacheBudget::for_memory(Some(64 << 20), None).with_decoded(None),
        3600,
    )
    .unwrap();
    assert!(io_cache::decoded_cache_on());
    let t = m.table(table);
    let snapshot = t
        .snapshots
        .iter()
        .find(|s| s.label == label)
        .unwrap()
        .snapshot_id;
    let profiles = cluster::profiles(&m.warehouse(), "x");
    let provider = LakeSpaceIcebergTableProvider::bind(
        &profiles,
        WAREHOUSE_PROFILE,
        &format!("lakespace.{table}"),
        &t.metadata_location,
        &BindOptions {
            snapshot_id: Some(snapshot),
            ..BindOptions::default()
        },
    )
    .await
    .unwrap();
    let ctx = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(4)
            .with_extension(Arc::new(cluster::profiles(&m.warehouse(), "x"))),
    );
    ctx.register_table("t", Arc::new(provider)).unwrap();
    ctx
}

async fn rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    canonical::rows(&ctx.sql(sql).await.unwrap().collect().await.unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn decoded_ranges_match_the_reference() {
    let _turn = COUNTERS.lock().await;
    let m = Manifest::load();
    for label in ["appended", "current"] {
        let ctx = context(&m, label).await;
        let s = m
            .table(TABLE)
            .snapshots
            .iter()
            .find(|s| s.label == label)
            .unwrap();
        let out = io_stats::get(Counter::RowsOut);
        let cold = io_stats::get(Counter::DecodedColdGroups);
        let partial = io_stats::get(Counter::DecodedPartialGroups);
        let full = io_stats::get(Counter::DecodedFullGroups);
        let widened = io_stats::get(Counter::DecodedWidenBytes);
        assert_eq!(
            rows(&ctx, "SELECT * FROM t").await,
            m.expected_rows(s),
            "{label}"
        );
        if label == "appended" {
            // No deletes: every row came through the decoded path, each
            // range's row groups once.
            assert_eq!(io_stats::get(Counter::RowsOut) - out, 300_000);
            // Local fixture files never enter the object-store cache.
            assert!(io_stats::get(Counter::DecodedColdGroups) > cold);
            assert_eq!(io_stats::get(Counter::DecodedPartialGroups), partial);
            assert_eq!(io_stats::get(Counter::DecodedFullGroups), full);
            assert!(io_stats::get(Counter::DecodedWidenBytes) > widened);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn predicates_skip_row_groups_and_keep_answers() {
    let _turn = COUNTERS.lock().await;
    let m = Manifest::load();
    let ctx = context(&m, "appended").await;
    let pruned = io_stats::get(Counter::RowGroupsPruned);
    let misses = io_stats::get(Counter::DecodedCacheMisses);
    assert_eq!(
        rows(&ctx, "SELECT id, region FROM t WHERE id = 1234")
            .await
            .len(),
        1
    );
    assert!(
        io_stats::get(Counter::RowGroupsPruned) > pruned,
        "an equality on the id skips row groups by their bounds"
    );
    assert!(io_stats::get(Counter::DecodedCacheMisses) > misses);
    let static_dropped = io_stats::get(Counter::StaticRowsPruned);
    let all = rows(&ctx, "SELECT id FROM t WHERE id >= 1000 AND id < 2000").await;
    assert_eq!(all.len(), 1000);
    assert!(
        io_stats::get(Counter::StaticRowsPruned) > static_dropped,
        "the scan's predicate drops the rows of a kept row group outside its range"
    );
    let sum = ctx
        .sql("SELECT sum(id) AS s, count(*) AS n FROM t WHERE id >= 1000 AND id < 2000")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        canonical::rows(&sum),
        vec![r#"{"n":1000,"s":1499500}"#.to_string()]
    );
    // Strings read as views filter as they did.
    let by_region = rows(
        &ctx,
        "SELECT region, count(*) AS n FROM t WHERE region IN ('apac', 'na') GROUP BY region",
    )
    .await;
    assert_eq!(by_region.len(), 2, "{by_region:?}");
}

/// A join's build-side keys reach the decoded scan of its probe side: they
/// drop the probe rows that cannot match, and the answer is the join's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn join_keys_drop_probe_rows_and_keep_answers() {
    let _turn = COUNTERS.lock().await;
    let m = Manifest::load();
    let ctx = context(&m, "appended").await;
    let dropped = io_stats::get(Counter::DynamicRowsPruned);
    let skipped = io_stats::get(Counter::RowGroupsPrunedDynamic);
    let sql = "SELECT t.id, t.region FROM t \
               JOIN (SELECT id FROM t WHERE id IN (7, 1234, 250000)) s ON t.id = s.id \
               ORDER BY t.id";
    let joined = rows(&ctx, sql).await;
    let direct = rows(
        &ctx,
        "SELECT id, region FROM t WHERE id IN (7, 1234, 250000) ORDER BY id",
    )
    .await;
    assert_eq!(joined.len(), 3, "{joined:?}");
    assert_eq!(joined, direct);
    // The keys' range skips most row groups by their bounds, and the rows
    // left that no key matches are dropped in the scan.
    assert!(io_stats::get(Counter::RowGroupsPrunedDynamic) > skipped);
    assert!(io_stats::get(Counter::DynamicRowsPruned) > dropped);

    // With no build rows the answer is empty too.
    let none = rows(
        &ctx,
        "SELECT t.id FROM t JOIN (SELECT id FROM t WHERE id < 0) s ON t.id = s.id",
    )
    .await;
    assert!(none.is_empty());
}

/// The same through a partitioned hash join (both sides repartitioned by the
/// key), where no filter operator above the probe scan holds the filter: the
/// join still fills it, and the scan drops the rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures: engine/fixtures/generate.sh, then cargo test -- --ignored"]
async fn a_partitioned_join_fills_the_filter_its_probe_scan_holds() {
    let _turn = COUNTERS.lock().await;
    let m = Manifest::load();
    let ctx = context(&m, "appended").await;
    for setting in [
        "SET datafusion.optimizer.hash_join_single_partition_threshold = 0",
        "SET datafusion.optimizer.hash_join_single_partition_threshold_rows = 0",
    ] {
        ctx.sql(setting).await.unwrap();
    }
    let sql = "SELECT count(*) AS n FROM t JOIN (SELECT id FROM t WHERE id % 1000 = 7) s \
               ON t.id = s.id";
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
    assert!(text.contains("mode=Partitioned"), "{text}");
    let dropped = io_stats::get(Counter::DynamicRowsPruned);
    assert_eq!(rows(&ctx, sql).await, vec![r#"{"n":300}"#.to_string()]);
    assert!(
        io_stats::get(Counter::DynamicRowsPruned) - dropped > 250_000,
        "the probe scan dropped the rows no build key matches"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the Iceberg Java fixtures"]
async fn stable_projection_across_three_partition_specs() {
    let _turn = COUNTERS.lock().await;
    let m = Manifest::load();
    let ctx = fixture_context(&m, "ice005_evolve", "s3_spec2").await;
    let plain = || io_stats::get(Counter::PlainRanges);
    let before = plain();
    let batches = ctx
        .sql("SELECT id FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let mut ids: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, (0..1300).collect::<Vec<i64>>());
    assert!(plain() > before);

    let decoded = io_stats::get(Counter::RowsDecoded);
    assert_eq!(
        rows(&ctx, "SELECT id FROM t").await,
        canonical::rows(&batches)
    );
    assert_eq!(io_stats::get(Counter::RowsDecoded) - decoded, 1300);

    // The oldest files still call full_name "name" and lack level: the
    // columns are found by field id, level takes its default 7, and the
    // scan stays on the direct reader.
    let before = plain();
    assert_eq!(
        rows(
            &ctx,
            "SELECT id FROM t WHERE full_name = 'u10' AND level = 7"
        )
        .await
        .len(),
        1
    );
    assert!(plain() > before);
    let deleted = fixture_context(&m, "ice005_evolve", "s4_deletes_on_old_spec").await;
    assert!(
        rows(
            &deleted,
            "SELECT id FROM t WHERE id IN (0, 1, 2, 10, 11, 299)"
        )
        .await
        .is_empty()
    );
    assert_eq!(rows(&deleted, "SELECT id FROM t").await.len(), 1294);
}
