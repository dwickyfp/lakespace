//! Complete query results retained in memory by one gateway process.
//! The gateway supplies the codec and the providers it can pin to immutable
//! input. Every lookup starts with the newly bound and authorized logical plan.
//!
//! A result is kept while it is used: each hit extends it by [`IDLE`], up to
//! [`LIFETIME`] after it was computed. It is keyed on the data each table
//! held, not on the snapshot it was read from, so compaction and other
//! rewrites that keep every row (`replace` snapshots) keep the result;
//! a commit that changes rows, a schema change or a new table misses. The
//! session parameter `USE_CACHED_RESULT = FALSE` turns reuse off.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::logical_expr::{Expr, LogicalPlan, Volatility};
use datafusion_proto::bytes::logical_plan_to_bytes_with_extension_codec;
use datafusion_proto::logical_plan::LogicalExtensionCodec;
use futures::StreamExt;
use sha2::{Digest, Sha256};

use super::{LakeSpaceSession, RowStream, policy::PolicyProvider};
use crate::error::{ErrorCode, LakeSpaceError, Result};

/// The largest result kept.
pub const MAX_RESULT_BYTES: usize = 16 << 20;
/// The memory all kept results share; the least recently used go first.
pub const BUDGET_BYTES: usize = 256 << 20;
/// A result unused this long is dropped.
pub const IDLE: Duration = Duration::from_secs(60 * 60);
/// No result outlives this, however often it is used.
pub const LIFETIME: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_CAPTURES: usize = 8;

/// One table read pinned for reuse: `read` is bound to the exact snapshot
/// execution reads; `key` stands for the rows that snapshot holds (the
/// table, its schema and its data snapshot), so two snapshots with the same
/// rows share a key.
pub struct Pinned {
    pub read: Arc<dyn TableProvider>,
    pub key: Arc<dyn TableProvider>,
}

/// Pins a provider for reuse. External files and mutable providers have no
/// such binding.
pub type PinProvider = fn(Arc<dyn TableProvider>, usize) -> Option<Pinned>;
type Key = [u8; 32];

struct Entry {
    key: Key,
    created: Instant,
    deadline: Instant,
    bytes: usize,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

/// Counters for the gateway's metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Results served from the cache.
    pub hits: u64,
    /// Eligible queries with no kept result.
    pub misses: u64,
    /// Queries the cache cannot serve: a volatile function, a source
    /// without a pinned snapshot, an unsupported plan.
    pub ineligible: u64,
    /// Queries run with `USE_CACHED_RESULT = FALSE`.
    pub disabled: u64,
    /// Results larger than [`MAX_RESULT_BYTES`], not kept.
    pub too_large: u64,
    /// Results dropped to stay within [`BUDGET_BYTES`].
    pub evictions: u64,
    /// Results dropped after [`IDLE`] unused or [`LIFETIME`].
    pub expirations: u64,
    /// Results kept now and their bytes.
    pub entries: u64,
    pub bytes: u64,
}

/// Shared by a gateway's sessions. Every key holds the principal, the active
/// role and the policy revision, with the statement, its session settings
/// and its plan after governance, bound parameters and the pinned snapshot
/// of every table it reads: sessions of one principal under one role reuse
/// each other's results; no other principal or role ever does. The access
/// check still runs when the rows are fetched.
pub struct ResultCache {
    /// Least recently used first.
    entries: Mutex<VecDeque<Entry>>,
    captures: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    ineligible: AtomicU64,
    disabled: AtomicU64,
    too_large: AtomicU64,
    evictions: AtomicU64,
    expirations: AtomicU64,
    pub(super) codec: Arc<dyn LogicalExtensionCodec>,
    pub(super) pin: PinProvider,
    /// Physical plans of reads, kept under the same access rules.
    pub(super) plans: super::plan_cache::PlanCache,
}

fn count(n: &AtomicU64) {
    n.fetch_add(1, Ordering::Relaxed);
}

impl ResultCache {
    pub fn new(codec: Arc<dyn LogicalExtensionCodec>, pin: PinProvider) -> Self {
        Self {
            entries: Default::default(),
            captures: Default::default(),
            hits: Default::default(),
            misses: Default::default(),
            ineligible: Default::default(),
            disabled: Default::default(),
            too_large: Default::default(),
            evictions: Default::default(),
            expirations: Default::default(),
            codec,
            pin,
            plans: Default::default(),
        }
    }

    /// The plan cache's counters.
    pub fn plan_stats(&self) -> super::plan_cache::PlanStats {
        self.plans.stats()
    }

    /// Number of completed results selected for reuse.
    pub fn hits(&self) -> u64 {
        self.hits.load(Ordering::Relaxed)
    }

    pub fn stats(&self) -> Stats {
        let (entries, bytes) = self
            .entries
            .lock()
            .map(|e| (e.len() as u64, e.iter().map(|e| e.bytes as u64).sum()))
            .unwrap_or_default();
        let load = |n: &AtomicU64| n.load(Ordering::Relaxed);
        Stats {
            hits: load(&self.hits),
            misses: load(&self.misses),
            ineligible: load(&self.ineligible),
            disabled: load(&self.disabled),
            too_large: load(&self.too_large),
            evictions: load(&self.evictions),
            expirations: load(&self.expirations),
            entries,
            bytes,
        }
    }

    /// Drops results past their idle time or lifetime.
    fn expire(&self, entries: &mut VecDeque<Entry>, now: Instant) {
        let before = entries.len();
        entries.retain(|e| e.deadline > now);
        for _ in entries.len()..before {
            count(&self.expirations);
        }
    }

    fn start(self: &Arc<Self>, key: Key, schema: SchemaRef) -> Option<Capture> {
        let bytes = schema
            .fields()
            .iter()
            .map(|field| field.size())
            .sum::<usize>()
            + schema
                .metadata()
                .iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>();
        if bytes > MAX_RESULT_BYTES {
            count(&self.too_large);
            return None;
        }
        self.captures
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < MAX_CAPTURES).then_some(n + 1)
            })
            .ok()?;
        Some(Capture {
            cache: self.clone(),
            key,
            schema,
            bytes,
            batches: vec![],
        })
    }
}

/// Retains batches only until EOF. Cancellation, errors, or exceeding either
/// cap drop the partial capture while the caller can continue streaming.
struct Capture {
    cache: Arc<ResultCache>,
    key: Key,
    schema: SchemaRef,
    bytes: usize,
    batches: Vec<RecordBatch>,
}

impl Drop for Capture {
    fn drop(&mut self) {
        self.cache.captures.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Capture {
    fn push(&mut self, batch: &RecordBatch) -> bool {
        self.bytes = self.bytes.saturating_add(batch.get_array_memory_size());
        if self.bytes > MAX_RESULT_BYTES {
            count(&self.cache.too_large);
            return false;
        }
        self.batches.push(batch.clone());
        true
    }

    fn finish(mut self) {
        let cache = self.cache.clone();
        let Ok(mut entries) = cache.entries.lock() else {
            return;
        };
        let now = Instant::now();
        cache.expire(&mut entries, now);
        let evicted = insert(
            &mut entries,
            Entry {
                key: self.key,
                created: now,
                deadline: now + IDLE,
                bytes: self.bytes,
                schema: self.schema.clone(),
                batches: std::mem::take(&mut self.batches),
            },
            BUDGET_BYTES,
        );
        for _ in 0..evicted {
            count(&cache.evictions);
        }
    }
}

/// Keeps `entry` as the most recently used, replacing a result with its
/// key and dropping the least recently used until all fit in `budget`.
/// Returns how many were dropped.
fn insert(entries: &mut VecDeque<Entry>, entry: Entry, budget: usize) -> usize {
    entries.retain(|e| e.key != entry.key);
    let mut used: usize = entries.iter().map(|e| e.bytes).sum();
    let mut evicted = 0;
    while used + entry.bytes > budget
        && let Some(old) = entries.pop_front()
    {
        used -= old.bytes;
        evicted += 1;
    }
    entries.push_back(entry);
    evicted
}

/// A result used at `now` is kept for another idle period, never past its
/// lifetime.
fn extended(now: Instant, created: Instant) -> Instant {
    (now + IDLE).min(created + LIFETIME)
}

pub(super) fn eligible(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(f) => {
            f.func.signature().volatility == Volatility::Immutable
                && crate::functions::lookup(f.func.name()).is_none_or(|function| {
                    function.volatility == crate::functions::Volatility::Immutable
                })
        }
        Expr::AggregateFunction(f) => f.func.signature().volatility == Volatility::Immutable,
        Expr::WindowFunction(f) => match &f.fun {
            datafusion::logical_expr::WindowFunctionDefinition::AggregateUDF(u) => {
                u.signature().volatility == Volatility::Immutable
            }
            datafusion::logical_expr::WindowFunctionDefinition::WindowUDF(u) => {
                u.signature().volatility == Volatility::Immutable
            }
        },
        Expr::Alias(_)
        | Expr::Column(_)
        | Expr::Literal(_, _)
        | Expr::BinaryExpr(_)
        | Expr::Cast(_)
        | Expr::TryCast(_)
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::Negative(_)
        | Expr::Not(_)
        | Expr::Between(_)
        | Expr::Case(_)
        | Expr::InList(_)
        | Expr::Like(_)
        | Expr::SimilarTo(_)
        | Expr::IsTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsUnknown(_)
        | Expr::IsNotTrue(_)
        | Expr::IsNotFalse(_)
        | Expr::IsNotUnknown(_) => true,
        _ => false,
    }
}

fn unavailable() -> datafusion::common::DataFusionError {
    datafusion::common::DataFusionError::Plan("this query cannot reuse a result".into())
}

/// The plan execution runs (every scan bound to its snapshot) and the plan
/// the key is made of (every scan as the rows it reads), or `None` when the
/// plan cannot be reused.
fn pinned(
    cache: &ResultCache,
    plan: &LogicalPlan,
    partitions: usize,
) -> Option<(LogicalPlan, LogicalPlan)> {
    let bind = |key: bool| {
        plan.clone()
            .transform_up(|node| {
                if !matches!(
                    node,
                    LogicalPlan::Projection(_)
                        | LogicalPlan::Filter(_)
                        | LogicalPlan::Sort(_)
                        | LogicalPlan::Aggregate(_)
                        | LogicalPlan::Window(_)
                        | LogicalPlan::Join(_)
                        | LogicalPlan::Union(_)
                        | LogicalPlan::Limit(_)
                        | LogicalPlan::Distinct(_)
                        | LogicalPlan::Values(_)
                        | LogicalPlan::SubqueryAlias(_)
                        | LogicalPlan::EmptyRelation(_)
                        | LogicalPlan::TableScan(_)
                ) {
                    return Err(unavailable());
                }
                for expr in node.expressions() {
                    if expr.exists(|e| Ok(!eligible(e)))? {
                        return Err(unavailable());
                    }
                }
                if let LogicalPlan::TableScan(mut scan) = node {
                    let src = source_as_provider(&scan.source)?;
                    let pinned = (cache.pin)(src, partitions).ok_or_else(unavailable)?;
                    scan.source = provider_as_source(if key { pinned.key } else { pinned.read });
                    return Ok(Transformed::yes(LogicalPlan::TableScan(scan)));
                }
                Ok(Transformed::no(node))
            })
            .ok()
            .map(|t| t.data)
    };
    Some((bind(false)?, bind(true)?))
}

/// Session parameters that do not change a result.
const NOT_IN_KEY: &[&str] = &["USE_CACHED_RESULT", "QUERY_TAG", "STATEMENT_TIMEOUT"];

pub(super) struct Candidate {
    pub(super) plan: LogicalPlan,
    cache: Arc<ResultCache>,
    key: Key,
    access: Access,
}

#[derive(Clone, Debug)]
pub(super) struct Access {
    epoch: Arc<AtomicU64>,
    at: u64,
    provider: Arc<dyn PolicyProvider>,
    revision: String,
    user: String,
    role: String,
}

impl Access {
    pub(super) fn guard(self, rows: RowStream) -> RowStream {
        Box::pin(futures::stream::unfold(Some((self, rows)), |state| async {
            let (access, mut rows) = state?;
            let row = rows.next().await;
            match access.check() {
                Ok(()) => row.map(|row| (row, Some((access, rows)))),
                Err(e) => Some((Err(e), None)),
            }
        }))
    }
    pub(super) fn check(&self) -> Result<()> {
        if self.epoch.load(Ordering::Acquire) == self.at
            && self.provider.revision()? == self.revision
            && self.provider.may_activate(&self.user, &self.role)?
        {
            return Ok(());
        }
        Err(LakeSpaceError::new(
            ErrorCode::PermissionDenied,
            "the result's access context changed",
        ))
    }
}

impl Candidate {
    pub(super) fn hit(&self) -> Option<(SchemaRef, RowStream)> {
        let now = Instant::now();
        let mut entries = self.cache.entries.lock().ok()?;
        self.cache.expire(&mut entries, now);
        let Some(at) = entries.iter().position(|e| e.key == self.key) else {
            count(&self.cache.misses);
            return None;
        };
        // Used now: last to be evicted, kept for another idle period.
        let mut e = entries.remove(at)?;
        e.deadline = extended(now, e.created);
        let found = (e.schema.clone(), e.batches.clone());
        entries.push_back(e);
        count(&self.cache.hits);
        Some((
            found.0,
            Box::pin(futures::stream::iter(found.1.into_iter().map(Ok))),
        ))
    }

    pub(super) fn rows(&self, input: RowStream, schema: SchemaRef, hit: bool) -> RowStream {
        let capture = if hit {
            None
        } else {
            self.cache.start(self.key, schema)
        };
        Box::pin(futures::stream::unfold(
            Some((self.access.clone(), input, capture)),
            |state| async {
                let (access, mut input, mut capture) = state?;
                let next = input.next().await;
                if let Err(e) = access.check() {
                    return Some((Err(e), None));
                }
                match next {
                    Some(Ok(batch)) => {
                        if let Some(c) = capture.as_mut()
                            && !c.push(&batch)
                        {
                            capture = None;
                        }
                        Some((Ok(batch), Some((access, input, capture))))
                    }
                    Some(Err(e)) => Some((Err(e), None)),
                    None => {
                        if let Some(c) = capture {
                            c.finish();
                        }
                        None
                    }
                }
            },
        ))
    }
}

impl LakeSpaceSession {
    pub(super) fn materialized_access(&self) -> Result<Access> {
        let (user, role, revision) = self.refresh_context()?;
        Ok(Access {
            epoch: self.access_epoch.clone(),
            at: self.access_epoch.load(Ordering::Acquire),
            provider: self.policy.clone().ok_or_else(|| {
                LakeSpaceError::new(
                    ErrorCode::PermissionDenied,
                    "missing materialization policy",
                )
            })?,
            revision,
            user,
            role,
        })
    }

    /// Installs the gateway's process-local cache for this signed-in session.
    pub fn set_result_cache(&mut self, cache: Arc<ResultCache>, session_id: String) {
        self.access_epoch.fetch_add(1, Ordering::Release);
        self.result_cache = Some((cache, session_id));
    }

    pub(super) fn candidate(
        &self,
        plan: &LogicalPlan,
        before: Option<&str>,
        sql: &str,
    ) -> Result<Option<Candidate>> {
        let (Some((cache, _session)), Some(provider), Some(user), Some(role), Some(revision)) = (
            &self.result_cache,
            &self.policy,
            &self.user,
            &self.role,
            before,
        ) else {
            return Ok(None);
        };
        if matches!(
            self.parameter("USE_CACHED_RESULT"),
            Some(crate::ast::PropertyValue::Boolean(false))
        ) {
            count(&cache.disabled);
            return Ok(None);
        }
        let Some((plan, key_plan)) =
            pinned(cache, plan, self.ctx.state().config().target_partitions())
        else {
            count(&cache.ineligible);
            return Ok(None);
        };
        let Ok(bytes) = logical_plan_to_bytes_with_extension_codec(&key_plan, cache.codec.as_ref())
        else {
            count(&cache.ineligible);
            return Ok(None);
        };
        let access = Access {
            epoch: self.access_epoch.clone(),
            at: self.access_epoch.load(Ordering::Acquire),
            provider: provider.clone(),
            revision: revision.to_owned(),
            user: user.clone(),
            role: role.clone(),
        };
        access.check()?;
        let mut h = Sha256::new();
        let mut add = |s: &[u8]| {
            h.update((s.len() as u64).to_le_bytes());
            h.update(s);
        };
        for part in [user, role, revision, sql] {
            add(part.as_bytes());
        }
        let (db, schema) = self.current();
        add(db.as_bytes());
        add(schema.as_bytes());
        for layer in [
            &self.account_parameters,
            &self.user_parameters,
            &self.parameters,
        ] {
            let layer: Vec<_> = layer
                .iter()
                .filter(|(k, _)| !NOT_IN_KEY.contains(&k.as_str()))
                .collect();
            add(&(layer.len() as u64).to_le_bytes());
            for (k, v) in layer {
                add(k.as_bytes());
                add(v.to_string().as_bytes());
            }
        }
        add(&bytes);
        Ok(Some(Candidate {
            plan,
            cache: cache.clone(),
            key: h.finalize().into(),
            access,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(key: u8, bytes: usize, now: Instant) -> Entry {
        Entry {
            key: [key; 32],
            created: now,
            deadline: now + IDLE,
            bytes,
            schema: Arc::new(arrow::datatypes::Schema::empty()),
            batches: vec![],
        }
    }

    #[test]
    fn the_least_recently_used_results_leave_first() {
        let now = Instant::now();
        let mut entries = VecDeque::new();
        assert_eq!(insert(&mut entries, entry(1, 40, now), 100), 0);
        assert_eq!(insert(&mut entries, entry(2, 40, now), 100), 0);
        // 1 is used again: 2 is now the least recently used.
        let one = entries.pop_front().unwrap();
        entries.push_back(one);
        assert_eq!(insert(&mut entries, entry(3, 40, now), 100), 1);
        let keys: Vec<u8> = entries.iter().map(|e| e.key[0]).collect();
        assert_eq!(keys, [1, 3]);
        // A result with the same key replaces the kept one.
        assert_eq!(insert(&mut entries, entry(3, 50, now), 100), 0);
        assert_eq!(entries.len(), 2);
        // One result larger than the budget leaves only itself.
        assert_eq!(insert(&mut entries, entry(4, 120, now), 100), 2);
        assert_eq!(entries.len(), 1);
    }

    #[test]
    fn use_extends_a_result_up_to_its_lifetime() {
        let created = Instant::now();
        assert_eq!(extended(created, created), created + IDLE);
        let later = created + Duration::from_secs(5 * 60 * 60);
        assert_eq!(extended(later, created), later + IDLE);
        let late = created + LIFETIME - Duration::from_secs(60);
        assert_eq!(extended(late, created), created + LIFETIME);
    }
}
