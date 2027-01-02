//! W5 R13. Copy a verified checkpoint and its warehouse objects to a
//! separate S3-compatible store, lose the local checkpoint and the table's
//! objects, then fetch the copy back, reload the objects, restore and read
//! the table. The CI harness (`scripts/offhost-copy.sh`) starts that store
//! as its own RustFS server with its own credentials and records the
//! measured times.

use std::path::Path;
use std::process::{Command, Output};
use std::time::{Instant, SystemTime, UNIX_EPOCH};
use std::{env, fs};

use iceberg::Catalog;
use lakespace_dr::{Scope, Stack};
use lakespace_testkit::catalog_stack::CatalogStack;
use serde_json::{Value, json};

fn dr(args: &[&str]) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_lakespace-dr"))
        .args(args)
        .output()
        .unwrap();
    assert_no_copy_secrets(&out);
    out
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn verified(out: &Output) -> Value {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["status"], "VERIFIED", "{v:#}");
    v
}

fn refused(out: &Output, why: &str) {
    assert_eq!(out.status.code(), Some(1));
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains(why), "{err}");
}

/// No output names the copy target's credentials.
fn assert_no_copy_secrets(out: &Output) {
    for name in [
        "LAKESPACE_DR_COPY_ACCESS_KEY_ID",
        "LAKESPACE_DR_COPY_SECRET_ACCESS_KEY",
    ] {
        let secret = env::var(name).expect("run the CI off-host copy harness");
        for text in [&out.stdout, &out.stderr] {
            let text = String::from_utf8_lossy(text);
            assert!(!text.contains(&secret), "{name}");
            assert!(!text.to_ascii_lowercase().contains("x-amz-signature="));
        }
    }
}

fn path(p: &Path) -> &str {
    p.to_str().unwrap()
}

/// The copy target as an operator, to damage one object the way a bad
/// transfer or bit rot would.
fn target_store(bucket: &str) -> opendal::Operator {
    let var = |k: &str| env::var(k).unwrap();
    opendal::Operator::new(
        opendal::services::S3::default()
            .disable_config_load()
            .bucket(bucket)
            .root("/")
            .region("us-east-1")
            .endpoint(&var("LAKESPACE_DR_COPY_ENDPOINT"))
            .access_key_id(&var("LAKESPACE_DR_COPY_ACCESS_KEY_ID"))
            .secret_access_key(&var("LAKESPACE_DR_COPY_SECRET_ACCESS_KEY")),
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the catalog stack and a separate copy store (scripts/offhost-copy.sh)"]
async fn a_checkpoint_survives_host_loss_through_an_off_host_copy() {
    let bucket = env::var("LAKESPACE_DR_COPY_BUCKET").expect("run the CI off-host copy harness");
    let target = format!("s3://{bucket}/checkpoints");
    let stack_dir = CatalogStack::dir();
    let stack_dir = path(&stack_dir).to_owned();
    let stack = CatalogStack::load();
    let dr_stack = Stack::load(&CatalogStack::dir(), None).await.unwrap();
    let run = uuid::Uuid::now_v7().simple().to_string();
    // The CI drill copies 80 orders; LAKESPACE_DR_ORDERS runs it at a larger
    // size (OPS-7), written in commits of at most five million rows.
    let orders: i64 = env::var("LAKESPACE_DR_ORDERS").ok().map_or(80, |v| {
        v.parse().expect("LAKESPACE_DR_ORDERS is a row count")
    });
    let seeded = Instant::now();
    let (writer, ident) = if orders == 80 {
        super::drill::seeded_orders(&stack, &format!("offhost_{run}"), 0).await
    } else {
        super::drill::many_orders(&stack, &format!("offhost_{run}"), orders, 5_000_000).await
    };
    let seed_ms = seeded.elapsed().as_millis() as u64;
    let table = ident.to_string();
    let io = writer.load(&ident).await.unwrap().file_io().clone();
    let work = tempfile::tempdir().unwrap();
    let local = work.path().join("checkpoint");
    let manifest = lakespace_dr::checkpoint(
        &dr_stack,
        &Scope {
            tables: vec![table.clone()],
            ..Default::default()
        },
        &local,
    )
    .await
    .unwrap();
    assert_eq!(manifest["status"], "VERIFIED", "{:#}", manifest["reasons"]);
    let id = manifest["checkpoint_id"].as_str().unwrap().to_owned();
    let pinned = manifest["catalog"]["tables"][0].clone();

    // Copy it off the host and read every piece back from there.
    let copied = dr(&[
        "copy",
        "--stack-dir",
        &stack_dir,
        "--checkpoint",
        path(&local),
        "--to",
        &target,
    ]);
    let copy = verified(&copied);
    assert_eq!(copy["checkpoint_id"], id.as_str());
    assert_eq!(copy["target"], format!("{target}/{id}/"));
    assert_eq!(copy["objects"], manifest["catalog"]["files"]);
    assert!(local.join(format!("copy-{id}.json")).exists());
    // A verified copy alone does not prove Object Lock.
    let retention = dr(&["retention", "--checkpoint", path(&local), "--from", &target]);
    refused(
        &retention,
        "missing or ambiguous object lock evidence: x-amz-object-lock-mode",
    );
    // A complete copy is never written over.
    let again = dr(&[
        "copy",
        "--stack-dir",
        &stack_dir,
        "--checkpoint",
        path(&local),
        "--to",
        &target,
    ]);
    refused(&again, "never written over");

    // Only the unlocked control will be damaged. Recover from the protected copy.
    let locked_bucket = env::var("LAKESPACE_DR_LOCKED_BUCKET").unwrap();
    let locked = format!("s3://{locked_bucket}/checkpoints");
    let copy = verified(&dr(&[
        "copy",
        "--stack-dir",
        &stack_dir,
        "--checkpoint",
        path(&local),
        "--to",
        &locked,
    ]));
    let retention = verified(&dr(&[
        "retention",
        "--checkpoint",
        path(&local),
        "--from",
        &locked,
    ]));
    assert_eq!(retention["checkpoint_id"], id.as_str());
    assert_eq!(retention["target"], copy["target"]);
    assert_eq!(
        retention["versions_checked"],
        copy["distinct_objects"].as_u64().unwrap() + 5
    );
    assert_eq!(
        retention["compliance_versions"],
        retention["versions_checked"]
    );
    assert_eq!(retention["required_days"], 90);

    // Lose the host's checkpoint and the table's objects.
    let inventory = fs::read_to_string(local.join("inventory.tsv")).unwrap();
    let objects: Vec<String> = inventory
        .lines()
        .map(|l| l.split('\t').nth(1).unwrap().to_owned())
        .collect();
    let incident_ms = now_ms();
    let loss_started = Instant::now();
    fs::remove_dir_all(&local).unwrap();
    for p in &objects {
        io.delete(p).await.unwrap();
        // The table's vended credentials may not list the bucket, so a missing
        // object can answer access denied rather than not found, as on S3.
        assert!(!matches!(io.exists(p).await, Ok(true)), "{p} still exists");
    }

    // Fetch the copy, reload the objects, restore and read.
    let back = work.path().join("back");
    let loaded = work.path().join("objects");
    let started = Instant::now();
    let fetched = dr(&[
        "fetch",
        "--from",
        &locked,
        "--checkpoint-id",
        &id,
        "--out",
        path(&back),
        "--objects",
        path(&loaded),
    ]);
    let fetch = verified(&fetched);
    assert_eq!(fetch["objects"], copy["objects"]);
    let reload_started = Instant::now();
    for p in &objects {
        let file = loaded.join(p.split_once("://").unwrap().1);
        io.new_output(p)
            .unwrap()
            .write(fs::read(file).unwrap().into())
            .await
            .unwrap();
    }
    let reload_ms = reload_started.elapsed().as_millis() as u64;
    let restored = dr(&[
        "restore",
        "--stack-dir",
        &stack_dir,
        "--checkpoint",
        path(&back),
        "--name",
        &run,
        "--incident-at-ms",
        &incident_ms.to_string(),
    ]);
    let report = verified(&restored);
    let recovered_ms = started.elapsed().as_millis() as u64;
    assert_eq!(report["checkpoint_id"], id.as_str());
    let recovery_point = manifest["recovery_point_ms"].as_u64().unwrap();
    let copied_at = copy["copied_at_ms"].as_u64().unwrap();
    let restore_start = report["restore_started_at_ms"].as_u64().unwrap();
    let restore_end = report["restore_finished_at_ms"].as_u64().unwrap();
    assert!(recovery_point <= copied_at && copied_at <= incident_ms);
    assert!(
        incident_ms <= restore_start && restore_start <= restore_end && restore_end <= now_ms()
    );
    assert_eq!(report["incident_source"], "recorded");
    assert_eq!(report["incident_at_ms"], incident_ms);
    assert_eq!(report["recovery_point_ms"], recovery_point);
    assert_eq!(report["rpo_ms"], incident_ms - recovery_point);
    assert_eq!(report["rpo_target_ms"], 86_400_000);
    assert_eq!(report["rpo_met"], true);
    let scratch_ms = report["rto_ms"].as_u64().unwrap();
    assert!(scratch_ms <= restore_end - restore_start + 1);
    assert!(fetch["elapsed_ms"].as_u64().unwrap() + reload_ms + scratch_ms <= recovered_ms);
    assert_eq!(
        report["confirmed_snapshots"][&table],
        pinned["current_snapshot"]
    );
    if orders == 80 {
        super::service_loss::assert_native_orders(&pinned, None, 0..80).await;
    } else {
        super::service_loss::assert_native_order_totals(&pinned, orders).await;
    }
    let loss_to_read_ms = loss_started.elapsed().as_millis() as u64;
    assert!(recovered_ms <= loss_to_read_ms);
    lakespace_dr::discard(&dr_stack, &run).await.unwrap();

    // A damaged copy is refused, never restored from.
    let parquet = inventory
        .lines()
        .map(|l| l.split('\t').collect::<Vec<_>>())
        .find(|f| f[1].ends_with(".parquet"))
        .unwrap()[3]
        .to_owned();
    let store = target_store(&bucket);
    let key = format!("checkpoints/{id}/objects/{parquet}");
    let mut bytes = store.read(&key).await.unwrap().to_vec();
    bytes[0] ^= 1;
    store.write(&key, bytes).await.unwrap();
    let damaged = dr(&[
        "fetch",
        "--from",
        &target,
        "--checkpoint-id",
        &id,
        "--out",
        path(&work.path().join("back2")),
        "--objects",
        path(&work.path().join("objects2")),
    ]);
    refused(&damaged, "does not match the checkpoint");
    let missing = dr(&[
        "fetch",
        "--from",
        &target,
        "--checkpoint-id",
        &uuid::Uuid::now_v7().to_string(),
        "--out",
        path(&work.path().join("back3")),
        "--objects",
        path(&work.path().join("objects3")),
    ]);
    refused(&missing, "holds no complete copy");

    // The measured times, for the W5 R13 record.
    if let Some(dir) = env::var_os("LAKESPACE_DR_EVIDENCE_DIR") {
        let evidence = json!({
            "drill": "off-host copy",
            "orders": orders,
            "seed_ms": seed_ms,
            "checkpoint_id": id,
            "objects": copy["objects"],
            "bytes_copied": copy["bytes"],
            "checkpoint_ms": manifest["elapsed_ms"],
            "copy_ms": copy["elapsed_ms"],
            "unlocked_bucket_refused": true,
            "retention": retention,
            "recovery_point_age_at_copy_ms": copied_at - recovery_point,
            "recovery_point_ms": recovery_point,
            "incident_source": report["incident_source"],
            "incident_at_ms": incident_ms,
            "rpo_ms": report["rpo_ms"],
            "rpo_target_ms": report["rpo_target_ms"],
            "rpo_met": report["rpo_met"],
            "fetch_ms": fetch["elapsed_ms"],
            "object_reload_ms": reload_ms,
            "restore_rto_ms": report["rto_ms"],
            "restore_loaded_ms": report["loaded_ms"],
            "recovery_from_copy_ms": recovered_ms,
            "loss_to_native_read_ms": loss_to_read_ms,
        });
        fs::write(
            Path::new(&dir).join("offhost-copy.json"),
            serde_json::to_string_pretty(&evidence).unwrap(),
        )
        .unwrap();
    }
    lakespace_iceberg::catalog::connect(
        &stack.catalog_config(lakespace_testkit::catalog_stack::WRITER),
    )
    .await
    .unwrap()
    .drop_table(&ident)
    .await
    .unwrap();
}
