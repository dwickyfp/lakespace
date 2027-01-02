//! Branches and tags of a table (grammar/ddl.md §3 (branches and tags)): named references to
//! snapshots, kept in the table's metadata beside `main`.
//!
//! Each change is one metadata commit under the table's commit gate, with
//! requirements that make it apply at most once ([`crate::alter`]'s send
//! loop). A reference keeps the snapshots it names out of snapshot expiry
//! ([`crate::expire`] reads every ref), and orphan removal keeps the files
//! of every snapshot in the metadata, so nothing a branch or tag names is
//! deleted while it exists. `main` is never created, replaced or dropped
//! here.

use iceberg::spec::{MAIN_BRANCH, SnapshotReference, SnapshotRetention, TableMetadata};
use iceberg::table::Table;
use iceberg::{Error, ErrorKind, Result, TableRequirement, TableUpdate};

use crate::alter::{AlterReport, gated, send};
use crate::txn::{Coordinator, parse_ident};

/// Marker of a reference change that does not apply (the message says why).
pub const INVALID_REF: &str = "LAKESPACE_INVALID_REF";

/// Whether a reference is a branch or a tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefKind {
    Branch,
    Tag,
}

impl RefKind {
    fn word(self) -> &'static str {
        match self {
            RefKind::Branch => "branch",
            RefKind::Tag => "tag",
        }
    }

    fn of(r: &SnapshotReference) -> Self {
        if r.is_branch() {
            RefKind::Branch
        } else {
            RefKind::Tag
        }
    }
}

/// One reference of a table, for listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefInfo {
    pub name: String,
    pub kind: RefKind,
    pub snapshot_id: i64,
    /// When the named snapshot was committed, in ms since the Unix epoch.
    pub committed_at_ms: Option<i64>,
    /// How long the reference is kept, in ms; `None`: until dropped.
    pub retain_ms: Option<i64>,
}

fn invalid(message: impl Into<String>) -> Error {
    Error::new(
        ErrorKind::DataInvalid,
        format!("{INVALID_REF}: {}", message.into()),
    )
}

/// Every reference of the table but `main`, by name.
pub fn list(md: &TableMetadata) -> Result<Vec<RefInfo>> {
    let mut out: Vec<RefInfo> = crate::expire::refs(md)?
        .into_iter()
        .filter(|(name, _)| name != MAIN_BRANCH)
        .map(|(name, r)| RefInfo {
            kind: RefKind::of(&r),
            committed_at_ms: md.snapshot_by_id(r.snapshot_id).map(|s| s.timestamp_ms()),
            retain_ms: match &r.retention {
                SnapshotRetention::Branch { max_ref_age_ms, .. }
                | SnapshotRetention::Tag { max_ref_age_ms } => *max_ref_age_ms,
            },
            snapshot_id: r.snapshot_id,
            name,
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

/// The snapshot reference `name` of kind `kind` names, or why it cannot be
/// read: no such reference, or one of the other kind.
pub fn snapshot_of(md: &TableMetadata, name: &str, kind: RefKind) -> Result<i64> {
    let refs = crate::expire::refs(md)?;
    match refs.get(name) {
        Some(r) if RefKind::of(r) == kind => Ok(r.snapshot_id),
        Some(r) => Err(invalid(format!(
            "{name} is a {}, not a {}",
            RefKind::of(r).word(),
            kind.word()
        ))),
        None => Err(invalid(format!("the table has no {} {name}", kind.word()))),
    }
}

/// A new branch or tag.
#[derive(Debug, Clone)]
pub struct NewRef {
    pub name: String,
    pub kind: RefKind,
    /// The snapshot it names; `None`: `main`'s current snapshot.
    pub snapshot_id: Option<i64>,
    /// Replace a reference of the same kind and name.
    pub replace: bool,
    /// Leave an existing reference of that name as it is.
    pub if_not_exists: bool,
    pub retain_ms: Option<i64>,
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name == MAIN_BRANCH {
        return Err(invalid(format!("{name:?} cannot name a branch or tag")));
    }
    Ok(())
}

/// Creates (or replaces) a branch or tag. `Ok(false)` when `if_not_exists`
/// found one of that name and changed nothing.
pub async fn create(c: &Coordinator, table: &str, new: &NewRef) -> Result<bool> {
    check_name(&new.name)?;
    let ident = parse_ident(table)?;
    let mut created = true;
    gated(c, table, async |c: &Coordinator| {
        let base = c.load(&ident).await?;
        let md = base.metadata();
        let refs = crate::expire::refs(md)?;
        let existing = refs.get(&new.name);
        if let Some(r) = existing {
            if new.if_not_exists {
                created = false;
                return Ok(report(table));
            }
            if !new.replace {
                return Err(invalid(format!(
                    "the table already has a {} {}",
                    RefKind::of(r).word(),
                    new.name
                )));
            }
            if RefKind::of(r) != new.kind {
                return Err(invalid(format!(
                    "{} is a {}; drop it before creating a {}",
                    new.name,
                    RefKind::of(r).word(),
                    new.kind.word()
                )));
            }
        }
        let snapshot_id = match new.snapshot_id {
            Some(id) => {
                if md.snapshot_by_id(id).is_none() {
                    return Err(invalid(format!("the table no longer holds snapshot {id}")));
                }
                id
            }
            None => md
                .snapshot_for_ref(MAIN_BRANCH)
                .map(|s| s.snapshot_id())
                .ok_or_else(|| invalid("the table has no snapshot yet: write a row first"))?,
        };
        let retention = match new.kind {
            RefKind::Branch => SnapshotRetention::Branch {
                min_snapshots_to_keep: None,
                max_snapshot_age_ms: None,
                max_ref_age_ms: new.retain_ms,
            },
            RefKind::Tag => SnapshotRetention::Tag {
                max_ref_age_ms: new.retain_ms,
            },
        };
        let requirements = vec![
            TableRequirement::UuidMatch { uuid: md.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: new.name.clone(),
                snapshot_id: existing.map(|r| r.snapshot_id),
            },
        ];
        let updates = vec![TableUpdate::SetSnapshotRef {
            ref_name: new.name.clone(),
            reference: SnapshotReference::new(snapshot_id, retention),
        }];
        let (name, kind) = (new.name.clone(), new.kind);
        let landed = move |t: &Table| {
            crate::expire::refs(t.metadata())
                .ok()?
                .get(&name)
                .filter(|r| r.snapshot_id == snapshot_id && RefKind::of(r) == kind)
                .map(|_| 0)
        };
        send(c, &ident, table, requirements, updates, landed).await
    })
    .await?;
    Ok(created)
}

/// Drops branch or tag `name`. `Ok(false)` when the table has no
/// reference of that name.
pub async fn drop(c: &Coordinator, table: &str, name: &str, kind: RefKind) -> Result<bool> {
    check_name(name)?;
    let ident = parse_ident(table)?;
    let mut dropped = true;
    gated(c, table, async |c: &Coordinator| {
        let base = c.load(&ident).await?;
        let md = base.metadata();
        let refs = crate::expire::refs(md)?;
        let Some(r) = refs.get(name) else {
            dropped = false;
            return Ok(report(table));
        };
        if RefKind::of(r) != kind {
            return Err(invalid(format!(
                "{name} is a {}, not a {}",
                RefKind::of(r).word(),
                kind.word()
            )));
        }
        let requirements = vec![
            TableRequirement::UuidMatch { uuid: md.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: name.to_owned(),
                snapshot_id: Some(r.snapshot_id),
            },
        ];
        let updates = vec![TableUpdate::RemoveSnapshotRef {
            ref_name: name.to_owned(),
        }];
        let gone = name.to_owned();
        let landed = move |t: &Table| {
            (!crate::expire::refs(t.metadata()).ok()?.contains_key(&gone)).then_some(0)
        };
        send(c, &ident, table, requirements, updates, landed).await
    })
    .await?;
    Ok(dropped)
}

fn report(table: &str) -> AlterReport {
    AlterReport {
        table: table.to_owned(),
        new_id: 0,
        sends: 0,
    }
}

/// Whether snapshot `ancestor` is `id` or one of its ancestors.
fn is_ancestor(md: &TableMetadata, ancestor: i64, id: i64) -> bool {
    let mut cur = md.snapshot_by_id(id).cloned();
    while let Some(s) = cur {
        if s.snapshot_id() == ancestor {
            return true;
        }
        cur = s
            .parent_snapshot_id()
            .and_then(|p| md.snapshot_by_id(p).cloned());
    }
    false
}

/// Publishes branch `name`: moves `main` to the branch's head, when `main`
/// is that head or one of its ancestors (a fast-forward, so every snapshot
/// on `main` stays in its history). The branch is kept. `Ok(None)` when
/// `main` already is the branch's head; otherwise the snapshot `main` now
/// names. A `main` that moved on since the branch left it is refused: the
/// branch's changes were checked against rows that are no longer current.
/// Branch `name`'s head and `main`'s current snapshot, when `main` can be
/// moved to the head: the branch exists and its history holds `main`.
fn publish_head(md: &TableMetadata, name: &str) -> Result<(i64, Option<SnapshotReference>)> {
    let refs = crate::expire::refs(md)?;
    let head = match refs.get(name) {
        Some(r) if r.is_branch() => r.snapshot_id,
        Some(_) => {
            return Err(invalid(format!(
                "{name} is a tag; only a branch is published"
            )));
        }
        None => return Err(invalid(format!("the table has no branch {name}"))),
    };
    let main = refs.get(MAIN_BRANCH).cloned();
    if let Some(m) = main.as_ref().map(|r| r.snapshot_id)
        && m != head
        && !is_ancestor(md, m, head)
    {
        return Err(invalid(format!(
            "main has changed since branch {name} left it; \
             publish only a branch whose history holds main's current snapshot"
        )));
    }
    Ok((head, main))
}

/// Whether `PUBLISH BRANCH name` would succeed now, without changing the table.
pub async fn publishable(c: &Coordinator, table: &str, name: &str) -> Result<()> {
    check_name(name)?;
    let ident = parse_ident(table)?;
    let base = c.load(&ident).await?;
    publish_head(base.metadata(), name).map(|_| ())
}

pub async fn publish(c: &Coordinator, table: &str, name: &str) -> Result<Option<i64>> {
    check_name(name)?;
    let ident = parse_ident(table)?;
    let mut published = None;
    gated(c, table, async |c: &Coordinator| {
        let base = c.load(&ident).await?;
        let md = base.metadata();
        let (head, main) = publish_head(md, name)?;
        let main_id = main.as_ref().map(|r| r.snapshot_id);
        if main_id == Some(head) {
            published = None;
            return Ok(report(table));
        }
        let retention = main
            .map(|r| r.retention)
            .unwrap_or_else(|| SnapshotRetention::branch(None, None, None));
        let requirements = vec![
            TableRequirement::UuidMatch { uuid: md.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: main_id,
            },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: name.to_string(),
                snapshot_id: Some(head),
            },
        ];
        let updates = vec![TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: SnapshotReference::new(head, retention),
        }];
        published = Some(head);
        let landed = move |t: &Table| {
            (t.metadata()
                .snapshot_for_ref(MAIN_BRANCH)
                .map(|s| s.snapshot_id())
                == Some(head))
            .then_some(0)
        };
        send(c, &ident, table, requirements, updates, landed).await
    })
    .await?;
    Ok(published)
}
