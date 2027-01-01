//! Executors join a running cluster of separate processes.
//!
//! A scheduler process and one executor process start from the
//! `lakespace-gateway` binary, the scheduler as the planner principal and every
//! executor as the executor principal, each with its own credential cache.
//! A client submits one aggregation with a shuffle over an Iceberg table.
//! Executors 2, 3 and 4 then join one at a time, the third while a query
//! runs, without restarting the scheduler or any executor. After each join
//! the query runs again and must return the rows the local engine returns,
//! and the newest executor must have run scan tasks. Last, one executor is
//! killed while a query runs (the query must still return the same rows)
//! and started again (it must take tasks again).
//!
//! All processes share this host's CPUs, memory and disk, so the timings show
//! how work spreads over executor processes, not cross-host scaling.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::spawn_worker;
use super::workers::{
    Workers, clear_evidence, executors_in, free_port, median, start_executor, start_scheduler,
    worker_profile, write_config,
};
use crate::writes::orders_table;
use ballista::prelude::SessionContextExt;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use lakespace_iceberg::{BindOptions, LakeSpaceIcebergTableProvider, StorageProfiles, catalog};
use lakespace_testkit::canonical;
use lakespace_testkit::catalog_stack::{CatalogStack, EXECUTOR, PLANNER};

const LAKE: &str = "lake";
const FILES: i64 = 64;
const ROWS: i64 = 16_000_000;
const SLOTS: usize = 2;
const REPS: usize = 3;
const QUERY: &str = "SELECT region, qty % 10 AS bucket, COUNT(*) AS n, SUM(id) AS s, \
     AVG(qty) AS a, COUNT(DISTINCT id % 200000) AS d \
     FROM t GROUP BY region, qty % 10 ORDER BY region, bucket";

async fn timed(ctx: &SessionContext) -> (f64, Vec<String>) {
    let started = Instant::now();
    let batches = tokio::time::timeout(
        Duration::from_secs(300),
        ctx.sql(QUERY).await.unwrap().collect(),
    )
    .await
    .expect("the query finished in time")
    .unwrap();
    (
        started.elapsed().as_secs_f64() * 1000.0,
        canonical::rows(&batches),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack (engine/catalog-stack); run in release"]
async fn executors_join_a_running_cluster() {
    let stack = CatalogStack::load();

    let name = format!("worker_cluster_{}", uuid::Uuid::now_v7().simple());
    let table = orders_table(&stack, &name, ROWS, FILES).await;

    // Worker configurations: one principal per role, no storage key.
    let dir = lakespace_testkit::cluster::evidence_dir().join(format!("worker-cluster-{name}"));
    std::fs::create_dir_all(&dir).unwrap();
    let (mut processes, scheduler_port) =
        start_scheduler(&dir, worker_profile(&stack, LAKE, PLANNER));
    let start_executor = |processes: &mut Workers, i: usize| {
        start_executor(
            processes,
            &dir,
            &dir,
            scheduler_port,
            worker_profile(&stack, LAKE, EXECUTOR),
            i,
            SLOTS,
        );
    };
    start_executor(&mut processes, 0);

    // The client plans as the planner principal; the local reference reads
    // with the executor principal's credentials in this process.
    let planner = StorageProfiles::new().with_profile(LAKE, stack.vended_profile(PLANNER, None));
    let planner_catalog = catalog::connect(&stack.catalog_config(PLANNER))
        .await
        .unwrap();
    let bind = BindOptions {
        target_partitions: 32,
        target_split_bytes: 8 << 20,
        ..BindOptions::default()
    };
    let provider = LakeSpaceIcebergTableProvider::bind_from_catalog(
        planner_catalog.as_ref(),
        &planner,
        LAKE,
        &table,
        &bind,
    )
    .await
    .unwrap();
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(lakespace_worker::session_config(planner.clone()).with_target_partitions(8))
        .build();
    let ctx = SessionContext::remote_with_state(&format!("df://127.0.0.1:{scheduler_port}"), state)
        .await
        .unwrap();
    ctx.register_table("t", Arc::new(provider)).unwrap();
    let reader = StorageProfiles::new().with_profile(LAKE, stack.vended_profile(EXECUTOR, None));
    let local = SessionContext::new_with_config(
        SessionConfig::new()
            .with_target_partitions(8)
            .with_extension(Arc::new(reader.clone())),
    );
    local
        .register_table(
            "t",
            Arc::new(
                LakeSpaceIcebergTableProvider::bind_from_catalog(
                    planner_catalog.as_ref(),
                    &reader,
                    LAKE,
                    &table,
                    &bind,
                )
                .await
                .unwrap(),
            ),
        )
        .unwrap();
    let (_, expected) = timed(&local).await;
    let local_ms = median({
        let mut v = Vec::new();
        for _ in 0..REPS {
            v.push(timed(&local).await.0);
        }
        v
    });

    let mut results = vec![serde_json::json!({"engine": "local", "median_ms": local_ms})];
    let mut one = None;
    for executors in 1..=4usize {
        if executors > 1 {
            if executors == 3 {
                // Join while a query runs; it still returns the local rows.
                let running = {
                    let ctx = ctx.clone();
                    tokio::spawn(async move { timed(&ctx).await })
                };
                tokio::time::sleep(Duration::from_millis(200)).await;
                start_executor(&mut processes, executors - 1);
                let (_, rows) = running.await.unwrap();
                assert_eq!(rows, expected, "the query running while exec-2 joined");
            } else {
                start_executor(&mut processes, executors - 1);
            }
            // Registration is the executor's first heartbeat.
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        let (_, rows) = timed(&ctx).await; // warm-up, checked
        assert_eq!(rows, expected, "{executors} executor processes");
        clear_evidence(&dir);
        let mut runs = Vec::new();
        for _ in 0..REPS {
            let (ms, rows) = timed(&ctx).await;
            assert_eq!(rows, expected);
            runs.push(ms);
        }
        let used = executors_in(&dir);
        let newest = format!("exec-{}", executors - 1);
        assert!(
            used.contains(&newest),
            "{newest} took no scan task: {used:?}"
        );
        let ms = median(runs.clone());
        let base = *one.get_or_insert(ms);
        results.push(serde_json::json!({
            "engine": "ballista-processes", "executors": executors, "slots_per_executor": SLOTS,
            "runs_ms": runs, "median_ms": ms, "speedup_vs_1": base / ms,
            "executors_with_scan_tasks": used,
        }));
        println!("{}", results.last().unwrap());
        assert!(
            processes.exited().is_empty(),
            "a worker stopped: {:?}",
            processes.exited()
        );
    }
    // An executor killed while a query runs: the scheduler finds it lost
    // within its executor timeout (20 s by default, four 5 s heartbeats) and
    // runs its tasks on the others, so the query still returns the local rows
    // without waiting for Ballista's own three minutes.
    let running = {
        let ctx = ctx.clone();
        tokio::spawn(async move { timed(&ctx).await })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (_, mut killed) = processes.0.remove(1);
    killed.kill().unwrap();
    killed.wait().unwrap();
    let (ms, rows) = running.await.unwrap();
    assert_eq!(rows, expected, "the query running while exec-0 was killed");
    assert!(
        ms < 90_000.0,
        "the query waited {ms} ms for the lost executor"
    );
    results.push(
        serde_json::json!({"engine": "ballista-processes", "event": "exec-0 killed",
                                    "query_ms": ms}),
    );
    // The same executor starts again and takes tasks.
    start_executor(&mut processes, 0);
    tokio::time::sleep(Duration::from_secs(2)).await;
    clear_evidence(&dir);
    for _ in 0..REPS {
        let (_, rows) = timed(&ctx).await;
        assert_eq!(rows, expected, "after exec-0 restarted");
    }
    assert!(
        executors_in(&dir).contains("exec-0"),
        "the restarted exec-0 took no scan task"
    );
    assert!(
        processes.exited().is_empty(),
        "a worker stopped: {:?}",
        processes.exited()
    );
    println!(
        "{}",
        serde_json::json!({"measurement": "worker_cluster", "rows": ROWS, "files": FILES,
                           "reps": REPS, "results": results})
    );
    drop(processes);
    // The configurations hold credentials: remove them.
    let _ = std::fs::remove_dir_all(&dir);
}

/// The first sweep runs at executor startup, so the real one-hour timer
/// need not be accelerated. A recent child keeps even an old job directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn executor_sweeps_only_abandoned_shuffle_directories() {
    use std::fs::{File, create_dir_all};
    use std::time::SystemTime;

    let url = lakespace_testkit::cluster::start_scheduler(StorageProfiles::new(), None)
        .await
        .unwrap();
    let root = std::env::temp_dir().join(format!("lakespace-sweep-{}", uuid::Uuid::now_v7()));
    let work = root.join("work");
    let old = work.join("lost");
    let recent = work.join("active");
    let past = SystemTime::now() - Duration::from_secs(25 * 3600);
    for job in [&old, &recent] {
        create_dir_all(job).unwrap();
        let file = File::create(job.join("output.arrow")).unwrap();
        if job == &old {
            file.set_modified(past).unwrap();
        }
        File::open(job).unwrap().set_modified(past).unwrap();
    }
    let config = write_config(
        &root,
        "executor",
        serde_json::json!({
            "bind_host":"127.0.0.1", "external_host":"127.0.0.1",
            "port":free_port(), "grpc_port":free_port(), "vcores":1,
            "scheduler":url.strip_prefix("http://").unwrap(), "work_dir":work,
            "profiles":{"unused":{"uri":"http://127.0.0.1:1/api/catalog","warehouse":"test",
                "credential":"fixture:unused","lake_root":"s3://fixture/warehouse"}}
        }),
    );
    let mut processes = Workers(vec![(
        "executor".into(),
        spawn_worker("executor", &config, &root.join("executor.log")),
    )]);
    let start = Instant::now();
    while old.exists() && start.elapsed() < Duration::from_secs(30) {
        assert!(
            processes.exited().is_empty(),
            "executor stopped before its sweep"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!old.exists(), "lost shuffle data was not reclaimed");
    assert!(
        recent.join("output.arrow").exists(),
        "removed a recent output"
    );
    assert!(processes.exited().is_empty());
    drop(processes);
    std::fs::remove_dir_all(root).unwrap();
}
