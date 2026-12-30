//! Exercise the CLI with an S3-shaped fixture, independent of local Docker.
use std::collections::BTreeMap;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::process::Command;

const ID: &str = "2c9d46ea-af21-4267-9c51-a95d34d18184";
const ACCESS: &str = "retention-fixture-access";
const SECRET: &str = "retention-fixture-secret";

fn hash(bytes: &str) -> String {
    hex::encode(Sha256::digest(bytes.as_bytes()))
}

#[derive(Clone, Copy)]
enum Case {
    Locked,
    UnlockedObject,
    CorruptMarker,
    ChangedVersion,
    ChangedInventory,
}

async fn run(case: Case) -> std::process::Output {
    let dir = tempfile::tempdir().unwrap();
    let digest = hash("data");
    let inventory =
        format!("db.a\ts3://store/one\t4\t{digest}\ndb.b\ts3://store/two\t4\t{digest}\n");
    let manifest = json!({
        "format":"lakespace-dr-checkpoint/2", "status":"VERIFIED", "checkpoint_id":ID,
        "recovery_point_ms":10000, "created_at_ms":11000,
        "engine_db":{"sha256": hash("engine")}, "catalog_db":{"sha256":hash("polaris")},
        "catalog":{"inventory_sha256":hash(&inventory), "files":2}
    })
    .to_string();
    let marker = format!("{}\n", hash(&manifest));
    for (name, body) in [
        ("manifest.json", &manifest),
        ("manifest.sha256", &marker),
        ("inventory.tsv", &inventory),
    ] {
        std::fs::write(dir.path().join(name), body).unwrap();
    }
    if matches!(case, Case::ChangedInventory) {
        std::fs::write(dir.path().join("inventory.tsv"), "").unwrap();
    }
    let mut files = BTreeMap::from([
        ("manifest.json".to_owned(), manifest),
        (
            "manifest.sha256".to_owned(),
            if matches!(case, Case::CorruptMarker) {
                "changed".into()
            } else {
                marker
            },
        ),
        ("inventory.tsv".to_owned(), inventory),
        ("engine.dump".to_owned(), "engine".into()),
        ("polaris.dump".to_owned(), "polaris".into()),
        (format!("objects/{digest}"), "data".into()),
    ]);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        while !files.is_empty() {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut socket).lines();
            let first = lines.next_line().await.unwrap().unwrap();
            let (verb, uri) = first.split_once(' ').unwrap();
            let path = uri.split_once('?').unwrap().0;
            let key = path
                .strip_prefix(&format!("/fixture/backups/{ID}/"))
                .unwrap();
            let body = match verb {
                "HEAD" => String::new(),
                "GET" => files.remove(key).unwrap(),
                _ => panic!("unexpected request method"),
            };
            let version = if verb == "GET" && matches!(case, Case::ChangedVersion) {
                "version-2"
            } else {
                "version-1"
            };
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
            }
            let mode = if matches!(case, Case::UnlockedObject) && key.starts_with("objects/") {
                ""
            } else {
                "x-amz-object-lock-mode: COMPLIANCE\r\n"
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\
                 Last-Modified: Wed, 01 Jan 2025 00:00:00 GMT\r\n\
                 x-amz-version-id: {version}\r\n{mode}\
                 x-amz-object-lock-retain-until-date: 2099-01-01T00:00:00Z\r\n\r\n{body}",
                body.len()
            );
            if socket.write_all(response.as_bytes()).await.is_err() {
                break;
            }
        }
    });
    let out = Command::new(env!("CARGO_BIN_EXE_lakespace-dr"))
        .env("LAKESPACE_DR_COPY_ENDPOINT", endpoint)
        .env("LAKESPACE_DR_COPY_ACCESS_KEY_ID", ACCESS)
        .env("LAKESPACE_DR_COPY_SECRET_ACCESS_KEY", SECRET)
        .env("NO_PROXY", "127.0.0.1")
        .env("no_proxy", "127.0.0.1")
        .args([
            "retention",
            "--from",
            "s3://fixture/backups",
            "--checkpoint",
        ])
        .arg(dir.path())
        .output()
        .await
        .unwrap();
    server.abort();
    let output = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    for forbidden in [ACCESS, SECRET, "X-Amz-", "http://"] {
        assert!(!output.contains(forbidden));
    }
    out
}

#[tokio::test]
async fn checks_every_version_and_deduplicates_shared_content() {
    let out = run(Case::Locked).await;
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["status"], "VERIFIED");
    assert_eq!(report["versions_checked"], 6);
    assert_eq!(report["compliance_versions"], 6);
    assert_eq!(report["governance_versions"], 0);
    assert_eq!(report["required_days"], 90);
}

#[tokio::test]
async fn rejects_a_gap_in_lock_or_digest_coverage() {
    for (case, reason) in [
        (Case::UnlockedObject, "missing or ambiguous object lock"),
        (Case::ChangedVersion, "object lock version changed"),
        (Case::CorruptMarker, "object lock bytes do not match"),
        (Case::ChangedInventory, "inventory or manifest changed"),
    ] {
        let out = run(case).await;
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && error.contains(reason), "{error}");
    }
}
