//! Test-only observation of one drained statement on a pinned, local, decoded fixture.
//! New extension and fresh session per statement. Never export identifiers or paths.
use crate::{descriptor::ScanDescriptor, io_cache::DATA_BLOCK_BYTES};
use datafusion::physical_plan::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter};
use serde::Serialize;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
};

const GROUPS: usize = 1024;
const RUNS: usize = 8192;
const TABLES: usize = 8;
#[derive(Default, Serialize)]
pub struct Group {
    #[serde(skip)]
    generation: u64,
    pub table: usize,
    pub projected: u16,
    pub missing: u16,
    pub decoded_buffer_bytes: u64,
    pub completed_reads: u64,
    pub transferred: u64,
}
#[derive(Default, Serialize)]
pub struct Volume {
    pub partitions: u64,
    pub ranges: u64,
    pub planned: u64,
    pub kept: u64,
    pub completed: u64,
    pub read_bytes: u64,
    pub blocks: u64,
    pub reads: u64,
    pub footer_bytes: u64,
    pub footers: u64,
    pub widened_bytes: u64,
    pub unique_bytes: u64,
    pub unique_blocks: u64,
    pub unique_runs: u64,
}
#[derive(Serialize)]
pub struct Receipt {
    pub attempt: u8,
    pub tables: Vec<Volume>,
    pub groups: Vec<Group>,
}
#[derive(Clone, Copy, PartialEq)]
enum Rejection {
    WrongSnapshot,
}
struct State {
    rejection: Option<Rejection>,
    receipt: Receipt,
    // Only for in-process union, never part of a receipt.
    runs: Vec<(usize, u64, u64, u64)>,
    incomplete: bool,
    open: usize,
    // Private, bounded by ranges. No serialization of cache keys or scopes.
    files: Vec<(u64, Arc<str>, u64, crate::io_cache::Scope, usize)>,
}
pub struct Observe {
    pins: Vec<(String, i64)>,
    state: Mutex<State>,
}
impl Observe {
    /// Use trusted fixture pins in a predeclared order, never request parameters.
    pub fn new(attempt: u8, pins: &[(String, i64)]) -> Option<Arc<Self>> {
        if pins.is_empty()
            || pins.len() > TABLES
            || pins.iter().enumerate().any(|(i, (id, s))| {
                id.len() != 36 || *s <= 0 || pins[..i].iter().any(|p| p.0 == *id)
            })
        {
            return None;
        }
        Some(Arc::new(Self {
            pins: pins.to_vec(),
            state: Mutex::new(State {
                rejection: None,
                receipt: Receipt {
                    attempt,
                    tables: (0..pins.len()).map(|_| Volume::default()).collect(),
                    groups: Vec::with_capacity(GROUPS),
                },
                runs: Vec::with_capacity(RUNS),
                incomplete: false,
                open: 0,
                files: vec![],
            }),
        }))
    }
    /// Consume only after successful execution, oracle verification and session teardown.
    pub fn finish(self: Arc<Self>) -> Option<Receipt> {
        self.validate(None)?;
        self.reduce()
    }
    /// Only the first fixture pin was deliberately changed. Consume the
    /// observer exclusively. Never publish a partial receipt for this control.
    pub fn rejected_wrong_snapshot(self: Arc<Self>, partitions: &[u64]) -> bool {
        Arc::try_unwrap(self).is_ok_and(|obs| obs.validate(Some(partitions)).is_some())
    }
    fn validate(&self, negative: Option<&[u64]>) -> Option<()> {
        let s = self.state.lock().ok()?;
        // Serial per-file generation checks, not an atomic cross-file snapshot.
        if s.incomplete
            || s.open != 0
            || s.rejection != negative.map(|_| Rejection::WrongSnapshot)
            || negative.is_some_and(|m| m.len() != s.receipt.tables.len())
            || s.files.is_empty()
            || s.files
                .iter()
                .any(|(g, k, n, _, _)| !crate::io_cache::observed_current(*g, *n, k))
        {
            return None;
        }
        for (t, v) in s.receipt.tables.iter().enumerate() {
            let groups = || s.receipt.groups.iter().filter(|g| g.table == t);
            let rejected = negative.is_some() && t == 0;
            if v.partitions == 0
                || negative.is_some_and(|m| m[t] != v.partitions)
                || (v.kept == 0) != rejected
                || (rejected && (v.ranges != 0 || s.files.iter().any(|f| f.4 == t)))
                || v.kept != groups().count() as u64
                || v.completed != groups().map(|g| g.completed_reads).sum::<u64>()
                || v.read_bytes != groups().map(|g| g.transferred).sum::<u64>()
            {
                return None;
            }
        }
        Some(())
    }
    fn reduce(self: Arc<Self>) -> Option<Receipt> {
        let mut s = Arc::try_unwrap(self).ok()?.state.into_inner().ok()?;
        if s.incomplete
            || s.rejection.is_some()
            || s.open != 0
            || (0..s.receipt.tables.len()).any(|t| !s.receipt.groups.iter().any(|g| g.table == t))
        {
            return None;
        }
        s.runs.sort_unstable();
        let mut last = None;
        for (t, generation, start, end) in s.runs {
            let v = &mut s.receipt.tables[t];
            let from = match last {
                Some((i, g, to)) if (i, g) == (t, generation) && start <= to => to,
                _ => {
                    v.unique_runs += 1;
                    start
                }
            };
            if end > from {
                v.unique_bytes = v.unique_bytes.checked_add(end - from)?;
                v.unique_blocks += end.div_ceil(DATA_BLOCK_BYTES) - from.div_ceil(DATA_BLOCK_BYTES);
                last = Some((t, generation, end));
            }
        }
        Some(s.receipt)
    }
    fn update(&self, f: impl FnOnce(&mut State) -> Option<()>) {
        if let Ok(mut s) = self.state.lock()
            && !s.incomplete
            && f(&mut s).is_none()
        {
            s.incomplete = true;
        }
    }
}
struct Partition {
    obs: Arc<Observe>,
    table: usize,
    group: AtomicUsize,
    file: AtomicUsize,
}
tokio::task_local! {static CURRENT:Arc<Partition>;}

pub(crate) fn checked(
    obs: Arc<Observe>,
    desc: &ScanDescriptor,
    i: usize,
    direct: &[crate::descriptor::ScanWork],
    fills: bool,
    stream: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let mut observe = false;
    obs.update(|s| {
        let b = desc.table.as_ref()?;
        let t = obs.pins.iter().position(|(id, _)| id == &b.table_uuid)?;
        let v = &mut s.receipt.tables[t];
        if !fills
            || !crate::io_cache::decoded_cache_on()
            || i >= 64
            || v.partitions & (1 << i) != 0
            || !desc.names_stable
            || desc.for_write
            || !desc.delete_files.is_empty()
            || desc.partitions.get(i)?.work.as_slice() != direct
        {
            return None;
        }
        // Only a known UUID and a valid direct partition can witness
        // the intentional snapshot mismatch. Never observe that stream.
        if b.snapshot_id <= 0 {
            return None;
        }
        let mismatch = obs.pins[t].1 != b.snapshot_id;
        if mismatch {
            if t != 0 || (s.rejection.is_none() && v.partitions != 0) {
                return None;
            }
            s.rejection = Some(Rejection::WrongSnapshot);
        } else if t == 0 && s.rejection.is_some() {
            return None;
        }
        observe = !mismatch;
        v.partitions |= 1 << i;
        Some(())
    });
    if observe {
        wrap(obs, desc, stream)
    } else {
        stream
    }
}

// decoded::read sequences ranges with then + try_flatten. The file slot
// stays fixed until the current range and all its reads have completed.
pub(crate) fn range(
    key: Option<&(Arc<str>, u64, u64)>,
    scope: impl FnOnce() -> crate::io_cache::Scope,
    planned: usize,
    kept: usize,
) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let (k, n, g) = key?;
            if *g == 0
                || k.len() > 4096
                || s.files.len() >= GROUPS
                || planned == 0
                || kept > planned
            {
                return None;
            }
            let scope = scope();
            for (old, key, size, auth, t) in &s.files {
                if (*old == *g || key == k)
                    && (*old != *g || key != k || size != n || *auth != scope || *t != p.table)
                {
                    return None;
                }
            }
            p.file.store(s.files.len(), Ordering::Relaxed);
            p.group.store(GROUPS, Ordering::Relaxed);
            s.files.push((*g, k.clone(), *n, scope, p.table));
            let v = &mut s.receipt.tables[p.table];
            v.ranges += 1;
            v.planned += planned as u64;
            v.kept += kept as u64;
            Some(())
        })
    });
}
pub(crate) fn block(
    k: &Arc<str>,
    generation: Option<u64>,
    scope: crate::io_cache::Scope,
    n: u64,
    writing: bool,
) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let (g, key, size, auth, t) = s.files.get(p.file.load(Ordering::Relaxed))?;
            let group = s.receipt.groups.get(p.group.load(Ordering::Relaxed))?;
            (!writing
                && generation? == *g
                && group.generation == *g
                && key == k
                && *auth == scope
                && *size == n
                && *t == p.table)
                .then_some(())
        })
    });
}
pub(crate) fn counted(misses: u64, same_scope: bool) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            if !same_scope {
                return None;
            }
            let v = &mut s.receipt.tables[p.table];
            v.blocks += misses;
            v.reads += u64::from(misses > 0);
            Some(())
        })
    });
}
pub(crate) fn footer(n: u64, same_scope: bool) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            if !same_scope {
                return None;
            }
            let v = &mut s.receipt.tables[p.table];
            v.footer_bytes = v.footer_bytes.checked_add(n)?;
            v.footers += 1;
            Some(())
        })
    });
}
pub(crate) fn completed(n: usize) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let v = &mut s.receipt.tables[p.table];
            v.completed += 1;
            v.read_bytes = v.read_bytes.checked_add(n as u64)?;
            Some(())
        })
    });
}

fn wrap(
    obs: Arc<Observe>,
    desc: &ScanDescriptor,
    mut stream: SendableRecordBatchStream,
) -> SendableRecordBatchStream {
    let table = desc.table.as_ref().and_then(|b| {
        obs.pins
            .iter()
            .position(|(id, s)| id == &b.table_uuid && *s == b.snapshot_id)
    });
    let Some(table) = table else {
        obs.update(|_| None);
        return stream;
    };
    obs.update(|s| {
        s.open = s.open.checked_add(1)?;
        Some(())
    });
    let p = Arc::new(Partition {
        obs,
        table,
        group: AtomicUsize::new(GROUPS),
        file: AtomicUsize::new(GROUPS),
    });
    let schema = stream.schema();
    let mut done = false;
    let measured = futures::stream::poll_fn(move |cx| {
        if done {
            return Poll::Ready(None);
        }
        let item = CURRENT.sync_scope(p.clone(), || stream.as_mut().poll_next(cx));
        match &item {
            Poll::Ready(None) => {
                done = true;
                p.obs.update(|s| {
                    s.open = s.open.checked_sub(1)?;
                    Some(())
                });
            }
            Poll::Ready(Some(Err(_))) => p.obs.update(|_| None),
            _ => (),
        }
        item
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, measured))
}
fn mask(ids: &[usize]) -> Option<u16> {
    ids.iter().try_fold(0u16, |m, &c| {
        if c < 16 && m & (1 << c) == 0 {
            Some(m | (1 << c))
        } else {
            None
        }
    })
}
pub(crate) fn group(cols: &[usize], missing: &[usize], generation: Option<u64>) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let projected = mask(cols)?;
            let missing = mask(missing)?;
            let groups = &mut s.receipt.groups;
            if (!s.files.is_empty()
                && s.files.get(p.file.load(Ordering::Relaxed))?.0 != generation?)
                || generation? == 0
                || groups.len() >= GROUPS
                || projected == 0
                || missing & !projected != 0
            {
                return None;
            }
            p.group.store(groups.len(), Ordering::Relaxed);
            groups.push(Group {
                table: p.table,
                generation: generation?,
                projected,
                missing,
                ..Group::default()
            });
            Some(())
        })
    });
}
pub(crate) fn decoded(bytes: impl FnOnce() -> usize) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let g = s.receipt.groups.get_mut(p.group.load(Ordering::Relaxed))?;
            g.decoded_buffer_bytes = g.decoded_buffer_bytes.checked_add(bytes() as u64)?;
            Some(())
        })
    });
}
pub(crate) fn widened(n: u64) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let v = &mut s.receipt.tables[p.table];
            v.widened_bytes = v.widened_bytes.checked_add(n)?;
            Some(())
        })
    });
}
pub(crate) fn aligned(generation: Option<u64>, size: u64, from: u64, to: u64) {
    let _ = CURRENT.try_with(|p| {
        p.obs.update(|s| {
            let g = s.receipt.groups.get_mut(p.group.load(Ordering::Relaxed))?;
            if generation? != g.generation
                || s.runs.len() >= RUNS
                || from >= to
                || to > size
                || !from.is_multiple_of(DATA_BLOCK_BYTES)
                || (to != size && !to.is_multiple_of(DATA_BLOCK_BYTES))
                || g.missing == 0
            {
                return None;
            }
            g.completed_reads += 1;
            g.transferred = g.transferred.checked_add(to - from)?;
            s.runs.push((p.table, generation?, from, to));
            Some(())
        })
    });
}
pub(crate) fn unaligned() {
    let _ = CURRENT.try_with(|p| p.obs.update(|_| None));
}

#[cfg(test)]
mod tests;
