//! Snapshot expiration (M4-005) on the reader pin protocol.
//!
//! Two phases:
//! 1. **Candidates from metadata.** Every ref keeps its snapshot. A branch
//!    also keeps the newest `min-snapshots-to-keep` of its ancestors and
//!    every ancestor newer than its max age. Snapshots no ref reaches are
//!    kept while newer than the cutoff. A stream consumer's offset
//!    (`consumer_snapshots`) keeps that snapshot and every later snapshot
//!    of `main`, since its next read starts there. Everything else is a
//!    candidate. Retention comes from the ref, then the call
//!    ([`ExpireOptions`]), then the table's `history.expire.*` properties,
//!    then Iceberg's defaults (keep 1, 5 days).
//! 2. **Pins.** [`SnapshotPins::begin_expiry`] blocks new pins on the
//!    candidates and drops every candidate that an active reader pin holds.
//!    The catalog commit removes the rest, while asserting the table UUID and
//!    every ref's snapshot id from phase 1. A concurrent commit that moves or
//!    adds a ref therefore fails the commit instead of removing a snapshot
//!    the ref now needs; the expiry is then abandoned (pins admitted again)
//!    and recomputed. [`SnapshotPins::finish_expiry`] makes the removal
//!    permanent for new pins.
//!
//! The commit is made while holding the table's commit gate, so it does not
//! race LakeSpace's own writers or ref changes. Iceberg REST has no requirement
//! that asserts the set of refs, so a ref that another engine creates on a
//! candidate is caught by a re-read of the refs just before the commit, but
//! not within the last round trip (Iceberg Java's expiry has the same gap).
//! An unknown outcome is reconciled before anything is resent: the table is
//! read again, and only candidates it still lists are sent (none: the first
//! send landed). Resending snapshots already removed is not harmless: the
//! catalog sizes the remaining list as `snapshots - removed`, and refuses
//! the commit when more were removed than remain. A resend is safe because
//! removing snapshots moves no ref. If the outcome stays unknown, the expiry
//! is left begun: new pins on the candidates stay refused, which is the
//! conservative state until a later run resolves it.
//!
//! Every run, dry runs and failures included, is recorded in the
//! maintenance audit (`maintenance_runs`).
//!
//! Expiry removes metadata only. Data, delete and manifest files that only
//! expired snapshots referenced are reclaimed by the orphan sweep (M4-006),
//! which proves them unreferenced before deleting anything. Refs themselves
//! are never removed here.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use iceberg::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention, TableMetadata};
use iceberg::{Error, ErrorKind, Result, TableRequirement, TableUpdate};

use crate::intent::{GATE_BUSY, MaintenanceRun};
use crate::pins::{ExpiryPlan, SnapshotPins};
use crate::producer::CONFLICT;
use crate::rest::CommitOutcome;
use crate::txn::{Coordinator, parse_ident};

const MIN_SNAPSHOTS_TO_KEEP: &str = "history.expire.min-snapshots-to-keep";
const MAX_SNAPSHOT_AGE_MS: &str = "history.expire.max-snapshot-age-ms";
const DEFAULT_MIN_SNAPSHOTS: usize = 1;
const DEFAULT_MAX_AGE_MS: i64 = 5 * 24 * 60 * 60 * 1000;
/// Recomputations after a concurrent change before giving up.
const MAX_ROUNDS: u32 = 5;

/// Marker: the expiry's catalog commit has an unknown outcome; new pins on
/// its candidates stay refused until a later run resolves it.
pub const EXPIRY_UNRESOLVED: &str = "LAKESPACE_EXPIRY_UNRESOLVED";

#[derive(Debug, Clone, Default)]
pub struct ExpireOptions {
    /// Expire snapshots older than this (epoch ms) unless a ref's own max
    /// age says otherwise; default `now - history.expire.max-snapshot-age-ms`.
    pub older_than_ms: Option<i64>,
    /// Ancestors each branch keeps at least, unless the ref says otherwise;
    /// default `history.expire.min-snapshots-to-keep`.
    pub retain_last: Option<usize>,
    /// Stream offsets: each is kept with every later snapshot of `main`.
    pub consumer_snapshots: Vec<i64>,
    /// The start (epoch ms) of the table's time-travel window, its
    /// `RETENTION`: every snapshot committed since, and the snapshot of
    /// `main` current at that moment, stay whatever the other settings and
    /// a ref's own retention say, so a read at any point in the window
    /// finds its version.
    pub retain_since_ms: Option<i64>,
    /// Compute and report only; block no pins, commit nothing.
    pub dry_run: bool,
}

/// Phase 1: what the metadata alone retains, and the candidates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidates {
    pub retained: BTreeSet<i64>,
    pub candidates: Vec<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ExpireReport {
    pub table: String,
    pub dry_run: bool,
    /// Phase-1 candidates of the last round.
    pub candidates: Vec<i64>,
    /// Removed from the table.
    pub expired: Vec<i64>,
    /// Candidates kept because an active reader pin holds them.
    pub kept_by_pins: Vec<i64>,
    /// Pins on candidates whose heartbeat lapsed (still protective).
    pub suspect_pins: Vec<String>,
    /// Snapshots retained by refs, age, count or consumers.
    pub retained: usize,
    /// Rounds needed (a concurrent ref change starts a new one).
    pub rounds: u32,
    /// Catalog sends in the last round.
    pub sends: u32,
}

/// The table's refs, including `main`. iceberg-rust keeps the map private,
/// so it is read from the metadata's REST form.
pub fn refs(md: &TableMetadata) -> Result<HashMap<String, SnapshotReference>> {
    let v = serde_json::to_value(md)
        .map_err(|e| Error::new(ErrorKind::Unexpected, format!("table metadata: {e}")))?;
    let mut refs: HashMap<String, SnapshotReference> = match v.get("refs") {
        Some(r) if !r.is_null() => serde_json::from_value(r.clone())
            .map_err(|e| Error::new(ErrorKind::Unexpected, format!("table refs: {e}")))?,
        _ => HashMap::new(),
    };
    if let (false, Some(s)) = (refs.contains_key(MAIN_BRANCH), md.current_snapshot()) {
        refs.insert(
            MAIN_BRANCH.into(),
            SnapshotReference::new(
                s.snapshot_id(),
                SnapshotRetention::Branch {
                    min_snapshots_to_keep: None,
                    max_snapshot_age_ms: None,
                    max_ref_age_ms: None,
                },
            ),
        );
    }
    Ok(refs)
}

fn prop<T: std::str::FromStr>(md: &TableMetadata, key: &str) -> Result<Option<T>> {
    md.properties()
        .get(key)
        .map(|v| {
            v.parse().map_err(|_| {
                Error::new(
                    ErrorKind::DataInvalid,
                    format!("table property {key} = '{v}'"),
                )
            })
        })
        .transpose()
}

/// Phase 1 for `md` at `now_ms`.
pub fn candidates(md: &TableMetadata, now_ms: i64, opts: &ExpireOptions) -> Result<Candidates> {
    let table_min = prop::<usize>(md, MIN_SNAPSHOTS_TO_KEEP)?;
    let table_age = prop::<i64>(md, MAX_SNAPSHOT_AGE_MS)?;
    let default_min = opts
        .retain_last
        .or(table_min)
        .unwrap_or(DEFAULT_MIN_SNAPSHOTS)
        .max(1);
    let default_cutoff = opts
        .older_than_ms
        .unwrap_or_else(|| now_ms - table_age.unwrap_or(DEFAULT_MAX_AGE_MS));
    let ts = |id: i64| md.snapshot_by_id(id).map(|s| s.timestamp_ms());

    let mut retained = BTreeSet::new();
    let mut on_branch = BTreeSet::new();
    let refs = refs(md)?;
    for r in refs.values() {
        retained.insert(r.snapshot_id);
        let SnapshotRetention::Branch {
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            ..
        } = &r.retention
        else {
            continue;
        };
        let min = min_snapshots_to_keep
            .map(|m| m.max(1) as usize)
            .unwrap_or(default_min);
        let cutoff = max_snapshot_age_ms
            .map(|age| now_ms - age)
            .unwrap_or(default_cutoff);
        let mut next = Some(r.snapshot_id);
        let mut depth = 0;
        while let Some(id) = next {
            let Some(s) = md.snapshot_by_id(id) else {
                break;
            };
            on_branch.insert(id);
            if depth < min || s.timestamp_ms() >= cutoff {
                retained.insert(id);
            }
            depth += 1;
            next = s.parent_snapshot_id();
        }
    }
    for s in md.snapshots() {
        let id = s.snapshot_id();
        if !on_branch.contains(&id) && ts(id).is_some_and(|t| t >= default_cutoff) {
            retained.insert(id);
        }
    }
    retained.extend(
        opts.consumer_snapshots
            .iter()
            .filter(|id| md.snapshot_by_id(**id).is_some()),
    );
    // A consumer reads every snapshot of `main` after its offset: the
    // snapshots from the head of `main` down to the oldest offset stay.
    if let Some(main) = refs.get(MAIN_BRANCH) {
        let mut chain = Vec::new();
        let mut next = Some(main.snapshot_id);
        while let Some(id) = next {
            let Some(s) = md.snapshot_by_id(id) else {
                break;
            };
            chain.push(id);
            next = s.parent_snapshot_id();
        }
        if let Some(oldest) = chain
            .iter()
            .rposition(|id| opts.consumer_snapshots.contains(id))
        {
            retained.extend(&chain[..=oldest]);
        }
    }
    if let Some(since) = opts.retain_since_ms {
        retained.extend(
            md.snapshots()
                .filter(|s| s.timestamp_ms() >= since)
                .map(|s| s.snapshot_id()),
        );
        // The version a read at the window's start sees: the newest
        // ancestor of `main` committed before it.
        if let Some(main) = refs.get(MAIN_BRANCH) {
            let mut next = Some(main.snapshot_id);
            while let Some(s) = next.and_then(|id| md.snapshot_by_id(id)) {
                if s.timestamp_ms() < since {
                    retained.insert(s.snapshot_id());
                    break;
                }
                next = s.parent_snapshot_id();
            }
        }
    }
    let candidates = md
        .snapshots()
        .map(|s| s.snapshot_id())
        .filter(|id| !retained.contains(id))
        .collect();
    Ok(Candidates {
        retained,
        candidates,
    })
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

/// Expires `table`'s snapshots per `opts`, and records the run in the
/// maintenance audit. `c.port` must commit as the maintenance principal.
pub async fn expire_snapshots(
    c: &Coordinator,
    pins: &SnapshotPins,
    table: &str,
    opts: &ExpireOptions,
) -> Result<ExpireReport> {
    let started_at_ms = now_ms();
    let result = run(c, pins, table, opts).await;
    let (outcome, reason, stats) = match &result {
        Ok(r) => (
            if opts.dry_run { "DRY_RUN" } else { "DONE" },
            None,
            serde_json::json!({
                "candidates": r.candidates,
                "expired": r.expired,
                "kept_by_pins": r.kept_by_pins,
                "suspect_pins": r.suspect_pins.len(),
                "retained": r.retained,
                "rounds": r.rounds,
                "sends": r.sends,
            }),
        ),
        Err(e) => ("FAILED", Some(e.to_string()), serde_json::json!({})),
    };
    c.store
        .record_maintenance(&MaintenanceRun {
            run_id: uuid::Uuid::now_v7().to_string(),
            table: table.to_string(),
            kind: "EXPIRE_SNAPSHOTS".into(),
            dry_run: opts.dry_run,
            outcome: outcome.into(),
            reason,
            stats,
            started_at_ms,
        })
        .await?;
    result
}

async fn run(
    c: &Coordinator,
    pins: &SnapshotPins,
    table: &str,
    opts: &ExpireOptions,
) -> Result<ExpireReport> {
    let ident = parse_ident(table)?;
    let mut rounds = 0;
    loop {
        rounds += 1;
        let base = c.load(&ident).await?;
        let md = base.metadata();
        let phase1 = candidates(md, now_ms(), opts)?;
        let mut report = ExpireReport {
            table: table.to_string(),
            dry_run: opts.dry_run,
            candidates: phase1.candidates.clone(),
            expired: vec![],
            kept_by_pins: vec![],
            suspect_pins: vec![],
            retained: phase1.retained.len(),
            rounds,
            sends: 0,
        };
        if phase1.candidates.is_empty() {
            return Ok(report);
        }
        if opts.dry_run {
            report.kept_by_pins = pins.protected(table, &phase1.candidates).await?;
            report.expired = phase1
                .candidates
                .iter()
                .copied()
                .filter(|id| !report.kept_by_pins.contains(id))
                .collect();
            return Ok(report);
        }
        let mut requirements = vec![TableRequirement::UuidMatch { uuid: md.uuid() }];
        let base_refs = ref_ids(md)?;
        for (name, id) in &base_refs {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: name.clone(),
                snapshot_id: Some(*id),
            });
        }

        let lease = acquire_gate(c, table).await?;
        let plan = pins.begin_expiry(table, &phase1.candidates).await;
        let outcome = match plan {
            Ok(plan) => match refs_unchanged(c, &ident, &base_refs).await {
                Ok(true) => commit(c, pins, &ident, table, &plan, requirements).await,
                Ok(false) => match pins.abort_expiry(&plan).await {
                    Ok(()) => Ok(Round::Retry("a ref changed".into())),
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            },
            Err(e) => Err(e),
        };
        if let Err(e) = c.store.release(table, lease).await {
            log::warn!("commit gate of {table} not released after expiry: {e}");
        }
        match outcome? {
            Round::Done { plan, sends } => {
                if !plan.expirable.is_empty() {
                    evict_expired(c, pins, &ident, table, md, &plan.expirable).await;
                }
                report.expired = plan.expirable;
                report.kept_by_pins = plan.protected;
                report.suspect_pins = plan.suspect_pins;
                report.sends = sends;
                return Ok(report);
            }
            Round::Retry(m) if rounds < MAX_ROUNDS => {
                log::info!("expiry of {table}: the table changed ({m}); recomputing");
            }
            Round::Retry(m) => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!("{CONFLICT}: expiry of {table} kept conflicting: {m}"),
                ));
            }
        }
    }
}

/// Run only after a successful commit and outside the commit gate.
/// Keep files still referenced by any snapshot (including tags, branches
/// and pinned snapshots). An unreadable retained set must never turn a
/// committed expiry into a reported failure or leave expired bytes cached.
async fn evict_expired(
    c: &Coordinator,
    pins: &SnapshotPins,
    ident: &iceberg::TableIdent,
    table: &str,
    base: &TableMetadata,
    expired: &[i64],
) {
    use crate::orphan::{normalize, visit_references};
    use lakespace_iceberg::io_cache::{evict_file, evict_location, indexed_paths};

    let paths = indexed_paths(base.location());
    if paths.is_empty() {
        return;
    }
    let mut stale: BTreeSet<_> = paths.iter().map(|p| normalize(p)).collect();
    let result = async {
        let current = c.load(ident).await?;
        let md = current.metadata();
        if md.uuid() != base.uuid() || expired.iter().any(|id| md.snapshot_by_id(*id).is_some()) {
            return Err(Error::new(
                ErrorKind::Unexpected,
                "cannot confirm retained snapshots",
            ));
        }
        let pinned = pins.active_metadata_locations(table).await?;
        visit_references(&current, &pinned, |path| {
            stale.remove(&normalize(path));
        })
        .await
    }
    .await;
    if let Err(e) = result {
        log::warn!("evicting the table cache after expiry of {table}: {e}");
        evict_location(base.location());
        return;
    }
    for path in paths {
        if stale.contains(&normalize(&path)) {
            evict_file(&path);
        }
    }
}

fn ref_ids(md: &TableMetadata) -> Result<std::collections::BTreeMap<String, i64>> {
    Ok(refs(md)?
        .into_iter()
        .map(|(name, r)| (name, r.snapshot_id))
        .collect())
}

/// Re-reads the refs under the gate, after new pins on the candidates are
/// blocked: a ref created since phase 1 (which no requirement can assert)
/// is caught here; only a ref created in the last round trip before the
/// commit is not.
async fn refs_unchanged(
    c: &Coordinator,
    ident: &iceberg::TableIdent,
    base: &std::collections::BTreeMap<String, i64>,
) -> Result<bool> {
    Ok(&ref_ids(c.load(ident).await?.metadata())? == base)
}

enum Round {
    Done { plan: ExpiryPlan, sends: u32 },
    Retry(String),
}

async fn commit(
    c: &Coordinator,
    pins: &SnapshotPins,
    ident: &iceberg::TableIdent,
    table: &str,
    plan: &ExpiryPlan,
    requirements: Vec<TableRequirement>,
) -> Result<Round> {
    if plan.expirable.is_empty() {
        pins.finish_expiry(plan).await?;
        return Ok(Round::Done {
            plan: plan.clone(),
            sends: 0,
        });
    }
    let still_listed = |t: &iceberg::table::Table| -> Vec<i64> {
        plan.expirable
            .iter()
            .copied()
            .filter(|id| t.metadata().snapshot_by_id(*id).is_some())
            .collect()
    };
    let gone = |t: &iceberg::table::Table| still_listed(t).is_empty();
    let mut updates = vec![TableUpdate::RemoveSnapshots {
        snapshot_ids: plan.expirable.clone(),
    }];
    let mut sends = 0;
    let mut unknown = false;
    loop {
        sends += 1;
        match c
            .port
            .commit(ident, requirements.clone(), updates.clone())
            .await?
        {
            CommitOutcome::Committed => break,
            CommitOutcome::Unknown(m) if sends < 4 => {
                unknown = true;
                // Reconcile before resending (see the module notes).
                let left = still_listed(&c.load(ident).await?);
                if left.is_empty() {
                    log::warn!("expiry of {table}: outcome unknown ({m}); it landed");
                    break;
                }
                log::warn!("expiry of {table}: outcome unknown ({m}); sending again");
                updates = vec![TableUpdate::RemoveSnapshots { snapshot_ids: left }];
            }
            CommitOutcome::Unknown(m) => {
                return Err(Error::new(
                    ErrorKind::Unexpected,
                    format!(
                        "{EXPIRY_UNRESOLVED}: expiry of {table} unknown after {sends} sends: {m}"
                    ),
                ));
            }
            CommitOutcome::Conflict(m) => {
                if unknown && gone(&c.load(ident).await?) {
                    break;
                }
                pins.abort_expiry(plan).await?;
                return Ok(Round::Retry(m));
            }
        }
    }
    if !gone(&c.load(ident).await?) {
        return Err(Error::new(
            ErrorKind::Unexpected,
            format!(
                "{EXPIRY_UNRESOLVED}: the catalog accepted the expiry of {table} but still lists expired snapshots"
            ),
        ));
    }
    pins.finish_expiry(plan).await?;
    Ok(Round::Done {
        plan: plan.clone(),
        sends,
    })
}

async fn acquire_gate(c: &Coordinator, table: &str) -> Result<crate::intent::Lease> {
    let holder = format!("expire-{}", uuid::Uuid::now_v7());
    let started = std::time::Instant::now();
    let mut delay = Duration::from_millis(50);
    loop {
        match c.store.acquire_gate(table, &holder).await {
            Ok(l) => return Ok(l),
            Err(e)
                if e.to_string().contains(GATE_BUSY)
                    && started.elapsed() < Duration::from_secs(120) =>
            {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(2));
            }
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 24 * 60 * 60 * 1000;
    const NOW: i64 = 100 * DAY;

    /// A table whose `main` is the chain `(id, committed at)` in order, the
    /// last one current, with `tags` naming snapshots.
    fn table(chain: &[(i64, i64)], tags: &[(&str, i64)]) -> TableMetadata {
        let snapshots: Vec<_> = chain
            .iter()
            .enumerate()
            .map(|(i, (id, at))| {
                serde_json::json!({
                    "snapshot-id": id,
                    "parent-snapshot-id": i.checked_sub(1).map(|p| chain[p].0),
                    "sequence-number": i + 1,
                    "timestamp-ms": at,
                    "manifest-list": format!("s3://lake/t/metadata/snap-{id}.avro"),
                    "summary": {"operation": "append"},
                    "schema-id": 0,
                })
            })
            .collect();
        let (head, head_at) = *chain.last().unwrap();
        let mut refs = serde_json::json!({"main": {"snapshot-id": head, "type": "branch"}});
        for (name, id) in tags {
            refs[*name] = serde_json::json!({"snapshot-id": id, "type": "tag"});
        }
        serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": "8b1f4a6e-2c3d-4e5f-8a9b-0c1d2e3f4a5b",
            "location": "s3://lake/t",
            "last-sequence-number": chain.len(),
            "last-updated-ms": head_at,
            "last-column-id": 1,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": false, "type": "long"}]}],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0,
            "properties": {},
            "current-snapshot-id": head,
            "snapshots": snapshots,
            "refs": refs,
            "snapshot-log": [],
            "metadata-log": [],
        }))
        .unwrap()
    }

    fn expired(md: &TableMetadata, opts: &ExpireOptions) -> Vec<i64> {
        let mut c = candidates(md, NOW, opts).unwrap().candidates;
        c.sort_unstable();
        c
    }

    #[test]
    fn retention_keeps_the_window_and_the_version_current_at_its_start() {
        // Committed 30, 20, 9, 5 and 1 days ago.
        let md = table(
            &[
                (1, NOW - 30 * DAY),
                (2, NOW - 20 * DAY),
                (3, NOW - 9 * DAY),
                (4, NOW - 5 * DAY),
                (5, NOW - DAY),
            ],
            &[],
        );
        let everything_old = ExpireOptions {
            older_than_ms: Some(NOW),
            retain_last: Some(1),
            ..Default::default()
        };
        assert_eq!(expired(&md, &everything_old), [1, 2, 3, 4]);
        // A 7-day RETENTION keeps snapshots 4 and 5, and 3: a read 7 days
        // ago sees it.
        let seven_days = ExpireOptions {
            retain_since_ms: Some(NOW - 7 * DAY),
            ..everything_old.clone()
        };
        assert_eq!(expired(&md, &seven_days), [1, 2]);
        // A window covering every commit keeps everything.
        let long = ExpireOptions {
            retain_since_ms: Some(NOW - 60 * DAY),
            ..everything_old.clone()
        };
        assert!(expired(&md, &long).is_empty());
        // Retention only adds to what the age and count keep.
        let age = ExpireOptions {
            older_than_ms: Some(NOW - 25 * DAY),
            retain_last: Some(1),
            retain_since_ms: Some(NOW - 7 * DAY),
            ..Default::default()
        };
        assert_eq!(expired(&md, &age), [1]);
    }

    #[test]
    fn retention_keeps_refs_and_consumers_too() {
        let md = table(
            &[
                (1, NOW - 30 * DAY),
                (2, NOW - 20 * DAY),
                (3, NOW - 10 * DAY),
                (4, NOW),
            ],
            &[("audit", 1)],
        );
        let opts = ExpireOptions {
            older_than_ms: Some(NOW),
            retain_last: Some(1),
            retain_since_ms: Some(NOW - DAY),
            consumer_snapshots: vec![],
            dry_run: true,
        };
        // The tag keeps 1; the window keeps 4 and 3, current a day ago.
        assert_eq!(expired(&md, &opts), [2]);
        // A stream at 2 keeps it and everything after it.
        let consumed = ExpireOptions {
            consumer_snapshots: vec![2],
            ..opts
        };
        assert!(expired(&md, &consumed).is_empty());
    }
}
