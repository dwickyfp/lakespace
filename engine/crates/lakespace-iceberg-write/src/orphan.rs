//! Orphan file removal (M4-006): mark and sweep under a table's location.
//!
//! 1. **Inventory.** Every object under the table location, with its size
//!    and modification time.
//! 2. **Reference closure.** Everything the table can still need:
//!    - the current metadata file, the metadata log and every metadata file
//!      an active reader pin holds;
//!    - for every snapshot in the metadata, its manifest list, its
//!      manifests and their live data and delete files (DV Puffin files
//!      included);
//!    - statistics and partition-statistics files;
//!    - the change records (manifests and event files) the snapshots of a
//!      change-tracked table carry ([`crate::changes`]);
//!    - everything under the write prefix of an unfinished LakeSpace
//!      transaction, which may not be committed yet;
//!    - when clones share the table's data folder ([`crate::clone`]), the
//!      same for each of them: their metadata, snapshots, pins and
//!      unfinished transactions. A clone that cannot be read (in another
//!      database, or dropped but still restorable) aborts the run.
//!
//!    Any error while reading metadata aborts the run: an incomplete closure
//!    must never decide a deletion.
//! 3. **Candidates.** Objects under `data/` or `metadata/` that are not in
//!    the closure and are older than the grace period. These are never
//!    candidates:
//!    - objects elsewhere under the location (unknown ownership; reported);
//!    - objects whose age the store does not report.
//!
//!    A referenced file listed under a different scheme or authority aborts
//!    the run, because the two spellings cannot be compared safely.
//! 4. **Volume check.** More candidates than `max_delete_files`, or more than
//!    `max_delete_fraction` of the listed bytes, aborts the run. That limit
//!    exists for a wrong location or a broken listing, not for a normal
//!    backlog.
//! 5. **Second check.** The table, the pins and the unfinished
//!    transactions are read again just before deleting. Any candidate they
//!    now reference is dropped.
//! 6. **Throttled deletion**, at most `max_deletes_per_second`.
//!
//! A dry run stops after step 4. Every run is recorded in the audit
//! (`maintenance_runs`), including dry runs and aborts.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result};
use lakespace_iceberg::ObjectInfo;
use serde_json::json;

use crate::intent::MaintenanceRun;
use crate::pins::SnapshotPins;
use crate::txn::{Coordinator, parse_ident};

/// A table that shares the swept table's data folder: a clone of it, or a
/// clone of a clone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShareMember {
    /// Its engine name, `schema.table`, in the swept table's database.
    pub table: String,
    /// Its Iceberg table UUID; a table of that name with another UUID is
    /// not the member.
    pub table_uuid: String,
    /// Its record says it is live: when it cannot be loaded, the sweep
    /// aborts. An unrecorded member (a clone whose creation stopped before
    /// its record) is skipped when the catalog does not hold it.
    pub recorded: bool,
}

/// Names the tables sharing a data folder. Implemented by the engine that
/// records clones.
#[async_trait::async_trait]
pub trait SharedFiles: Send + Sync {
    /// The tables other than `table_uuid` whose files live under
    /// `data_home` (no trailing slash). An error aborts the sweep: a member
    /// it cannot name keeps every file.
    async fn members(&self, data_home: &str, table_uuid: &str) -> Result<Vec<ShareMember>>;
}

/// Marker: the sweep stopped before deleting anything, with the reason.
pub const ORPHAN_ABORTED: &str = "LAKESPACE_ORPHAN_ABORTED";

#[derive(Debug, Clone)]
pub struct OrphanOptions {
    /// Only objects older than this are candidates (default 3 days).
    pub grace: Duration,
    /// Report only; delete nothing.
    pub dry_run: bool,
    /// Abort above this many candidates (default 10 000).
    pub max_delete_files: usize,
    /// Abort when candidates exceed this fraction of the listed bytes
    /// (default 0.5).
    pub max_delete_fraction: f64,
    /// Deletion rate limit (default 100 per second).
    pub max_deletes_per_second: u32,
}

impl Default for OrphanOptions {
    fn default() -> Self {
        Self {
            grace: Duration::from_secs(3 * 24 * 60 * 60),
            dry_run: false,
            max_delete_files: 10_000,
            max_delete_fraction: 0.5,
            max_deletes_per_second: 100,
        }
    }
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct OrphanReport {
    pub run_id: String,
    pub table: String,
    pub dry_run: bool,
    pub listed_files: usize,
    pub listed_bytes: u64,
    pub referenced: usize,
    /// Unreferenced but inside the grace period.
    pub too_young: usize,
    /// Unreferenced, under an unfinished transaction's write prefix.
    pub protected_by_writers: usize,
    /// Outside `data/` and `metadata/`: never deleted.
    pub outside_layout: Vec<String>,
    /// The store reported no modification time: never deleted.
    pub unknown_age: usize,
    pub candidates: Vec<String>,
    pub candidate_bytes: u64,
    /// Candidates the second check found referenced.
    pub rechecked_kept: usize,
    pub deleted: Vec<String>,
    pub failed: Vec<String>,
}

fn aborted(reason: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("{ORPHAN_ABORTED}: {reason}"),
    )
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

/// `s3a://` and `s3n://` are spellings of `s3://`.
pub(crate) fn normalize(location: &str) -> String {
    for alias in ["s3a://", "s3n://"] {
        if let Some(rest) = location.strip_prefix(alias) {
            return format!("s3://{rest}");
        }
    }
    location.to_string()
}

/// The path after `scheme://authority`, for spotting the same object under
/// another spelling.
fn path_key(location: &str) -> &str {
    match location.split_once("://") {
        Some((_, rest)) => rest.split_once('/').map(|(_, p)| p).unwrap_or(""),
        None => location.trim_start_matches("file:"),
    }
}

/// Every location `table` (and the given pinned metadata files) still needs.
async fn closure(table: &Table, pinned_metadata: &[String]) -> Result<BTreeSet<String>> {
    let mut refs = BTreeSet::new();
    visit_references(table, pinned_metadata, |path| {
        refs.insert(normalize(path));
    })
    .await?;
    Ok(refs)
}

/// Share the retained-file walk with cache eviction. The latter only
/// needs membership for paths already registered on this process.
pub(crate) async fn visit_references(
    table: &Table,
    pinned_metadata: &[String],
    mut visit: impl FnMut(&str),
) -> Result<()> {
    let md = table.metadata();
    if let Some(m) = table.metadata_location() {
        visit(m);
    }
    for log in md.metadata_log() {
        visit(&log.metadata_file);
    }
    for path in pinned_metadata {
        visit(path);
    }
    for s in md.statistics_iter() {
        visit(&s.statistics_path);
    }
    for s in md.partition_statistics_iter() {
        visit(&s.statistics_path);
    }
    let mut manifests = BTreeSet::new();
    for snapshot in md.snapshots() {
        visit(snapshot.manifest_list());
        let list = table.manifest_list_reader(snapshot).load().await?;
        for mf in list.entries() {
            if !manifests.insert(mf.manifest_path.clone()) {
                continue;
            }
            visit(&mf.manifest_path);
            let manifest = table.manifest_reader().read(mf).await?;
            for entry in manifest.entries() {
                if entry.is_alive() {
                    visit(entry.data_file().file_path());
                }
            }
        }
    }
    // Change records of retained snapshots (change-tracked tables).
    for path in crate::changes::referenced_artifacts(table).await? {
        visit(&path);
    }
    Ok(())
}

/// Write prefixes of `table`'s unfinished transactions.
async fn writer_prefixes(c: &Coordinator, table: &str) -> Result<Vec<String>> {
    Ok(c.store
        .unfinished(Duration::ZERO)
        .await?
        .into_iter()
        .filter(|i| i.table == table)
        .map(|i| format!("{}/", normalize(&i.write_prefix).trim_end_matches('/')))
        .collect())
}

/// What the members of a share group reference, and their unfinished
/// transactions' write prefixes.
async fn shared_references(
    c: &Coordinator,
    pins: &SnapshotPins,
    shared: Option<&dyn SharedFiles>,
    data_home: &str,
    table_uuid: &str,
) -> Result<(BTreeSet<String>, Vec<String>)> {
    let (mut files, mut prefixes) = (BTreeSet::new(), vec![]);
    let Some(shared) = shared else {
        return Ok((files, prefixes));
    };
    for m in shared.members(data_home, table_uuid).await? {
        let table = match c.load(&parse_ident(&m.table)?).await {
            Ok(t) => t,
            Err(e) if !m.recorded && e.kind() == ErrorKind::TableNotFound => continue,
            Err(e) => return Err(e),
        };
        if table.metadata().uuid().to_string() != m.table_uuid {
            if m.recorded {
                return Err(aborted(format!(
                    "the clone {} sharing this table's files is not the table of that name",
                    m.table
                )));
            }
            continue;
        }
        let pinned = pins.active_metadata_locations(&m.table).await?;
        files.extend(closure(&table, &pinned).await?);
        prefixes.extend(writer_prefixes(c, &m.table).await?);
    }
    Ok((files, prefixes))
}

/// Removes `table`'s unreferenced files per `opts`. `c` must act as the
/// maintenance principal (its storage profile deletes). `shared` names the
/// clones sharing the table's data folder; their files stay.
pub async fn remove_orphans(
    c: &Coordinator,
    pins: &SnapshotPins,
    shared: Option<&dyn SharedFiles>,
    table: &str,
    opts: &OrphanOptions,
) -> Result<OrphanReport> {
    let started_at_ms = now_ms();
    let mut report = OrphanReport {
        run_id: uuid::Uuid::now_v7().to_string(),
        table: table.to_string(),
        dry_run: opts.dry_run,
        ..Default::default()
    };
    let result = sweep(c, pins, shared, table, opts, &mut report).await;
    let (outcome, reason) = match &result {
        Ok(()) if opts.dry_run => ("DRY_RUN", None),
        Ok(()) if report.failed.is_empty() => ("DONE", None),
        Ok(()) => (
            "FAILED",
            Some(format!("{} deletions failed", report.failed.len())),
        ),
        Err(e) if e.to_string().contains(ORPHAN_ABORTED) => ("ABORTED", Some(e.to_string())),
        Err(e) => ("FAILED", Some(e.to_string())),
    };
    let sample = |v: &[String]| v.iter().take(100).cloned().collect::<Vec<_>>();
    c.store
        .record_maintenance(&MaintenanceRun {
            run_id: report.run_id.clone(),
            table: table.to_string(),
            kind: "REMOVE_ORPHANS".into(),
            dry_run: opts.dry_run,
            outcome: outcome.into(),
            reason,
            stats: json!({
                "listed_files": report.listed_files,
                "listed_bytes": report.listed_bytes,
                "referenced": report.referenced,
                "too_young": report.too_young,
                "protected_by_writers": report.protected_by_writers,
                "outside_layout": report.outside_layout.len(),
                "unknown_age": report.unknown_age,
                "candidates": report.candidates.len(),
                "candidate_bytes": report.candidate_bytes,
                "rechecked_kept": report.rechecked_kept,
                "deleted": report.deleted.len(),
                "failed": report.failed.len(),
                "deleted_sample": sample(&report.deleted),
                "failed_sample": sample(&report.failed),
                "grace_ms": opts.grace.as_millis() as u64,
            }),
            started_at_ms,
        })
        .await?;
    result.map(|()| report)
}

async fn sweep(
    c: &Coordinator,
    pins: &SnapshotPins,
    shared: Option<&dyn SharedFiles>,
    table: &str,
    opts: &OrphanOptions,
    report: &mut OrphanReport,
) -> Result<()> {
    let ident = parse_ident(table)?;
    let t0 = c.load(&ident).await?;
    let location = normalize(t0.metadata().location().trim_end_matches('/'));
    let data_dir = format!("{location}/data/");
    let metadata_dir = format!("{location}/metadata/");

    // Writers and pins before the listing: anything they reference later
    // is younger than the listing, or caught by the second check.
    let table_uuid = t0.metadata().uuid().to_string();
    let home = format!("{location}/data");
    let mut prefixes = writer_prefixes(c, table).await?;
    let pinned = pins.active_metadata_locations(table).await?;
    let (shared_files, shared_prefixes) = shared_references(c, pins, shared, &home, &table_uuid)
        .await
        .map_err(|e| aborted(format!("reading the clones sharing {table}'s files: {e}")))?;
    prefixes.extend(shared_prefixes);
    let inventory: Vec<ObjectInfo> = c
        .profiles
        .table_list_objects(&c.profile, table, &location)
        .await
        .map_err(|e| aborted(format!("listing {location}: {e}")))?;
    let mut referenced = closure(&t0, &pinned)
        .await
        .map_err(|e| aborted(format!("reading the metadata of {table}: {e}")))?;
    referenced.extend(shared_files);
    report.listed_files = inventory.len();
    report.listed_bytes = inventory.iter().map(|o| o.size).sum();

    let by_key: BTreeMap<&str, &str> = inventory
        .iter()
        .map(|o| (path_key(&o.location), o.location.as_str()))
        .collect();
    for r in &referenced {
        if let Some(listed) = by_key.get(path_key(r))
            && normalize(listed) != *r
        {
            return Err(aborted(format!(
                "{r} is referenced but listed as {listed}; refusing to compare spellings"
            )));
        }
    }

    let cutoff = now_ms() - opts.grace.as_millis() as i64;
    let mut candidates = Vec::new();
    for o in &inventory {
        let loc = normalize(&o.location);
        if referenced.contains(&loc) {
            report.referenced += 1;
            continue;
        }
        if !loc.starts_with(&data_dir) && !loc.starts_with(&metadata_dir) {
            report.outside_layout.push(loc);
            continue;
        }
        if prefixes.iter().any(|p| loc.starts_with(p)) {
            report.protected_by_writers += 1;
            continue;
        }
        match o.last_modified_ms {
            None => report.unknown_age += 1,
            Some(m) if m >= cutoff => report.too_young += 1,
            Some(_) => candidates.push((loc, o.size)),
        }
    }
    report.candidate_bytes = candidates.iter().map(|(_, s)| s).sum();
    report.candidates = candidates.iter().map(|(l, _)| l.clone()).collect();

    if candidates.len() > opts.max_delete_files {
        return Err(aborted(format!(
            "{} candidates exceed the limit of {}",
            candidates.len(),
            opts.max_delete_files
        )));
    }
    if report.listed_bytes > 0
        && report.candidate_bytes as f64 > opts.max_delete_fraction * report.listed_bytes as f64
    {
        return Err(aborted(format!(
            "candidates are {} of {} listed bytes, above the fraction {}",
            report.candidate_bytes, report.listed_bytes, opts.max_delete_fraction
        )));
    }
    if opts.dry_run || candidates.is_empty() {
        return Ok(());
    }

    // Second check, just before deleting.
    let t1 = c.load(&ident).await?;
    let pinned = pins.active_metadata_locations(table).await?;
    let mut referenced = closure(&t1, &pinned)
        .await
        .map_err(|e| aborted(format!("re-reading the metadata of {table}: {e}")))?;
    let mut prefixes = writer_prefixes(c, table).await?;
    let (shared_files, shared_prefixes) = shared_references(c, pins, shared, &home, &table_uuid)
        .await
        .map_err(|e| {
            aborted(format!(
                "re-reading the clones sharing {table}'s files: {e}"
            ))
        })?;
    referenced.extend(shared_files);
    prefixes.extend(shared_prefixes);
    let before = candidates.len();
    candidates
        .retain(|(l, _)| !referenced.contains(l) && !prefixes.iter().any(|p| l.starts_with(p)));
    report.rechecked_kept = before - candidates.len();

    let io = c.file_io(table, &location).await?;
    let pause = Duration::from_secs_f64(1.0 / opts.max_deletes_per_second.max(1) as f64);
    for (loc, _) in candidates {
        match io.delete(&loc).await {
            Ok(()) => report.deleted.push(loc),
            Err(e) => {
                log::warn!("orphan sweep of {table}: deleting {loc} failed: {e}");
                report.failed.push(loc);
            }
        }
        tokio::time::sleep(pause).await;
    }
    Ok(())
}
