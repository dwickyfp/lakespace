//! Shared process, storage and evidence fixtures for gateway and cluster scenarios.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Child;

use super::spawn_worker;
use lakespace_testkit::catalog_stack::CatalogStack;
use serde_json::json;

/// Worker processes, stopped however the test ends.
pub(super) struct Workers(pub(super) Vec<(String, Child)>);

impl Drop for Workers {
    fn drop(&mut self) {
        for (_, c) in &mut self.0 {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

impl Workers {
    /// Names of processes that are no longer running.
    pub(super) fn exited(&mut self) -> Vec<String> {
        self.0
            .iter_mut()
            .filter_map(|(n, c)| (!matches!(c.try_wait(), Ok(None))).then(|| n.clone()))
            .collect()
    }

    pub(super) fn running(&mut self, name: &str) -> bool {
        self.0
            .iter_mut()
            .find(|(n, _)| n == name)
            .is_some_and(|(_, c)| matches!(c.try_wait(), Ok(None)))
    }

    pub(super) fn start_replacement(&mut self, dir: &Path) {
        self.0.push((
            "replacement".into(),
            spawn_worker(
                "scheduler",
                &dir.join("scheduler.json"),
                &dir.join("replacement.log"),
            ),
        ));
    }

    pub(super) fn stop(&mut self, name: &str) {
        if let Some((_, c)) = self.0.iter_mut().find(|(n, _)| n == name) {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

pub(super) fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Mode 600: a worker configuration holds a catalog credential.
pub(super) fn write_private(path: &Path, text: &str) {
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    std::io::Write::write_all(&mut f, text.as_bytes()).unwrap();
}

pub(super) fn scans_in(dir: &Path) -> impl Iterator<Item = serde_json::Value> {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|x| x == "jsonl"))
        .flat_map(|e| {
            std::fs::read_to_string(e.path())
                .unwrap_or_default()
                .lines()
                .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
                .collect::<Vec<_>>()
        })
}

pub(super) fn executors_in(dir: &Path) -> BTreeSet<String> {
    scans_in(dir)
        .filter_map(|v| v["executor"].as_str().map(str::to_string))
        .collect()
}

pub(super) fn clear_evidence(dir: &Path) {
    for e in std::fs::read_dir(dir).unwrap().filter_map(|e| e.ok()) {
        if e.path().extension().is_some_and(|x| x == "jsonl") {
            let _ = std::fs::remove_file(e.path());
        }
    }
}

pub(super) fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.total_cmp(b));
    v[v.len() / 2]
}

pub(super) fn write_config(dir: &Path, name: &str, config: serde_json::Value) -> PathBuf {
    let path = dir.join(format!("{name}.json"));
    write_private(&path, &config.to_string());
    path
}

pub(super) fn worker_profile(
    stack: &CatalogStack,
    name: &str,
    principal: &str,
) -> serde_json::Value {
    let rest = stack.catalog_config(principal);
    json!({ (name): {
        "uri": rest.uri, "warehouse": rest.warehouse, "credential": rest.credential,
        "scope": rest.scope, "lake_root": stack.lake_root(),
        "storage": {"s3.region": "us-east-1", "s3.path-style-access": "true"},
    }})
}

pub(super) fn start_scheduler(dir: &Path, profiles: serde_json::Value) -> (Workers, u16) {
    let scheduler_port = free_port();
    let config = write_config(
        dir,
        "scheduler",
        json!({
            "bind_host": "127.0.0.1", "external_host": "127.0.0.1",
            "port": scheduler_port, "profiles": profiles,
        }),
    );
    let workers = Workers(vec![(
        "scheduler".into(),
        spawn_worker("scheduler", &config, &dir.join("scheduler.log")),
    )]);
    (workers, scheduler_port)
}

pub(super) fn start_executor(
    workers: &mut Workers,
    dir: &Path,
    evidence: &Path,
    scheduler_port: u16,
    profiles: serde_json::Value,
    i: usize,
    vcores: usize,
) {
    let id = format!("exec-{i}");
    let work = dir.join(format!("work-{i}"));
    std::fs::create_dir_all(&work).unwrap();
    let config = write_config(
        dir,
        &id,
        json!({
            "bind_host": "127.0.0.1", "external_host": "127.0.0.1",
            "port": free_port(), "grpc_port": free_port(),
            "scheduler": format!("127.0.0.1:{scheduler_port}"),
            "executor_id": id, "vcores": vcores, "work_dir": work,
            "evidence_file": evidence.join(format!("{id}.jsonl")),
            "profiles": profiles,
        }),
    );
    let child = spawn_worker("executor", &config, &dir.join(format!("{id}.log")));
    workers.0.push((id, child));
}
