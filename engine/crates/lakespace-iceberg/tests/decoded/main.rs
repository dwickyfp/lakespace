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
    io_cache::configure(
        CacheBudget::for_memory(Some(64 << 20), None).with_decoded(None),
        3600,
    )
    .unwrap();
    assert!(io_cache::decoded_cache_on());
    let t = m.table(TABLE);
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
        &format!("lakespace.{TABLE}"),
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
        assert_eq!(
            rows(&ctx, "SELECT * FROM t").await,
            m.expected_rows(s),
            "{label}"
        );
        if label == "appended" {
            // No deletes: every row came through the decoded path, each
            // range's row groups once.
            assert_eq!(io_stats::get(Counter::RowsOut) - out, 300_000);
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
    let all = rows(&ctx, "SELECT id FROM t WHERE id >= 1000 AND id < 2000").await;
    assert_eq!(all.len(), 1000);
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
