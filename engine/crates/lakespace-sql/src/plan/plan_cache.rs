//! Physical plans of reads kept for reuse by one gateway process.
//!
//! Turning a read's logical plan into the plan that runs (DataFusion's
//! optimizer, the physical planner and each Iceberg scan's file and row
//! group pruning) costs a few milliseconds of CPU, every time, for a query
//! that is run again unchanged. Here that work is kept.
//!
//! Every statement is still bound and authorized from scratch: views are
//! expanded, tables are loaded from the catalog, and the role's row filters
//! and masks are applied, exactly as without the cache. The key is made from
//! that result, the governed plan with every scan pinned to the snapshot
//! (metadata file) it reads, together with the principal, the active role,
//! the policy revision, the current database and schema, the session's
//! parameters and the planner's settings. A new snapshot, another role or
//! user, a changed policy, row filter or mask, a changed view or another
//! setting gives another key. Only the steps after authorization are skipped.
//!
//! A kept plan is reused by one statement at a time: a hit takes it out of
//! the cache and the statement puts it back when its rows are done. The
//! operators' state (hash tables, dynamic filters, metrics) is reset when
//! the plan is put back, so a kept plan holds no memory of the workload
//! pool, and again before each reuse. A plan whose functions may answer differently each run (the
//! current time, random values, user functions) is never kept, since the
//! optimizer folds some of them into constants.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::{provider_as_source, source_as_provider};
use datafusion::error::Result as DfResult;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::{ExecutionPlan, RecordBatchStream, SendableRecordBatchStream};
use futures::Stream;

/// Plans kept at most; the least recently used leave first.
pub const PLAN_ENTRIES: usize = 256;

pub(super) type Key = [u8; 32];

/// Counters for the gateway's metrics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PlanStats {
    /// Reads that reused a kept plan.
    pub hits: u64,
    /// Eligible reads with no kept plan (or its only copy in use).
    pub misses: u64,
    /// Reads that cannot keep their plan (see the module documentation).
    pub ineligible: u64,
    /// Plans kept now.
    pub entries: u64,
}

#[derive(Default)]
pub struct PlanCache {
    /// Least recently used first.
    entries: Mutex<VecDeque<(Key, Arc<dyn ExecutionPlan>)>>,
    hits: AtomicU64,
    misses: AtomicU64,
    ineligible: AtomicU64,
}

impl std::fmt::Debug for PlanCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanCache").finish_non_exhaustive()
    }
}

impl PlanCache {
    pub fn stats(&self) -> PlanStats {
        let load = |n: &AtomicU64| n.load(Ordering::Relaxed);
        PlanStats {
            hits: load(&self.hits),
            misses: load(&self.misses),
            ineligible: load(&self.ineligible),
            entries: self.entries.lock().map(|e| e.len() as u64).unwrap_or(0),
        }
    }

    pub(super) fn ineligible(&self) {
        self.ineligible.fetch_add(1, Ordering::Relaxed);
    }

    /// The plan kept under `key`, taken out of the cache and reset for one
    /// more run; `None` (a miss) when none is kept or its state cannot be
    /// reset.
    pub(super) fn take(&self, key: &Key) -> Option<Arc<dyn ExecutionPlan>> {
        let kept = self.entries.lock().ok().and_then(|mut entries| {
            let at = entries.iter().position(|(k, _)| k == key)?;
            entries.remove(at).map(|(_, plan)| plan)
        });
        match kept.and_then(|plan| reset_plan_states(plan).ok()) {
            Some(plan) => {
                self.hits.fetch_add(1, Ordering::Relaxed);
                Some(plan)
            }
            None => {
                self.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// Keeps `plan` under `key` as the most recently used.
    fn put(&self, key: Key, plan: Arc<dyn ExecutionPlan>) {
        let Ok(mut entries) = self.entries.lock() else {
            return;
        };
        entries.retain(|(k, _)| *k != key);
        while entries.len() >= PLAN_ENTRIES {
            entries.pop_front();
        }
        entries.push_back((key, plan));
    }
}

/// A read's plan with every scan pinned, and the key of its physical plan.
pub(super) struct PlanCandidate {
    pub(super) plan: LogicalPlan,
    pub(super) key: Key,
    pub(super) cache: Arc<super::result_cache::ResultCache>,
}

impl PlanCandidate {
    /// Keep the plan only after successful end-of-stream. A cancelled or
    /// failed stream may still have work in flight.
    pub(super) fn keep_after(
        &self,
        rows: SendableRecordBatchStream,
        physical: Arc<dyn ExecutionPlan>,
    ) -> SendableRecordBatchStream {
        Box::pin(KeepAfter {
            rows,
            keep: Some((self.cache.clone(), self.key, physical)),
        })
    }
}

/// Returns a plan to the cache after its last batch.
struct KeepAfter {
    rows: SendableRecordBatchStream,
    keep: Option<(
        Arc<super::result_cache::ResultCache>,
        Key,
        Arc<dyn ExecutionPlan>,
    )>,
}

impl Stream for KeepAfter {
    type Item = DfResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let next = self.rows.as_mut().poll_next(cx);
        match &next {
            Poll::Ready(None) => {
                // The plan that ran holds its operators' state, a hash
                // join's build side with its memory among it, until it is
                // dropped. The cache keeps a reset copy, so a kept plan
                // holds no memory of the pool between runs.
                if let Some((cache, key, plan)) = self.keep.take()
                    && let Ok(plan) = reset_plan_states(plan)
                {
                    cache.plans.put(key, plan);
                }
            }
            Poll::Ready(Some(Err(_))) => self.keep = None,
            _ => {}
        }
        next
    }
}

impl RecordBatchStream for KeepAfter {
    fn schema(&self) -> SchemaRef {
        self.rows.schema()
    }
}

/// `plan` with every table scan, also inside subqueries, bound to the
/// snapshot it reads (`pin`); `None` when the plan has a step or function
/// that must not be kept: the node kinds and functions a kept result allows
/// ([`super::result_cache::eligible`]), plus subqueries, and no user function
/// (its calls are counted per statement).
pub(super) fn pinned(
    plan: &LogicalPlan,
    pin: super::result_cache::PinProvider,
    partitions: usize,
) -> Option<LogicalPlan> {
    let refuse = || datafusion::common::DataFusionError::Plan("no plan reuse".into());
    plan.clone()
        .transform_up_with_subqueries(|node| {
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
                    | LogicalPlan::Subquery(_)
                    | LogicalPlan::EmptyRelation(_)
                    | LogicalPlan::TableScan(_)
            ) {
                return Err(refuse());
            }
            for expr in node.expressions() {
                if expr.exists(|e| Ok(!keepable(e)))? {
                    return Err(refuse());
                }
            }
            if let LogicalPlan::TableScan(mut scan) = node {
                let source = source_as_provider(&scan.source)?;
                let pinned = pin(source, partitions).ok_or_else(refuse)?;
                scan.source = provider_as_source(pinned.read);
                return Ok(Transformed::yes(LogicalPlan::TableScan(scan)));
            }
            Ok(Transformed::no(node))
        })
        .ok()
        .map(|t| t.data)
}

/// What a plan's key is made of: its whole structure (every node, every
/// expression with its literals and types, subqueries included) and, for
/// each table it scans, in plan order, the binding the extension codec
/// encodes (the snapshot's metadata file for an Iceberg table). The plan's
/// own encoding cannot carry correlated subqueries, so it is not used.
/// `None` when a scan's binding cannot be encoded.
fn key_bytes(
    plan: &LogicalPlan,
    codec: &dyn datafusion_proto::logical_plan::LogicalExtensionCodec,
) -> Option<Vec<u8>> {
    let mut bytes = format!("{plan:?}").into_bytes();
    let mut scans = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scans.push((scan.table_name.clone(), source_as_provider(&scan.source)?));
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })
    .ok()?;
    for (name, provider) in scans {
        let mut binding = Vec::new();
        codec
            .try_encode_table_provider(&name, provider, &mut binding)
            .ok()?;
        bytes.extend((binding.len() as u64).to_le_bytes());
        bytes.extend(binding);
    }
    Some(bytes)
}

/// An expression a kept plan may hold.
fn keepable(expr: &Expr) -> bool {
    match expr {
        Expr::ScalarFunction(f) => {
            !super::function_calls::is_user_function(&f.func) && super::result_cache::eligible(expr)
        }
        Expr::ScalarSubquery(_)
        | Expr::Exists(_)
        | Expr::InSubquery(_)
        | Expr::OuterReferenceColumn(..) => true,
        other => super::result_cache::eligible(other),
    }
}

impl super::LakeSpaceSession {
    /// The plan cache's entry for `plan` (bound, authorized, parameters
    /// bound), read under policy revision `revision`; `None` without a
    /// cache, an active role and user, or when the plan cannot be kept.
    pub(super) fn plan_candidate(
        &self,
        plan: &LogicalPlan,
        revision: Option<&str>,
    ) -> Option<PlanCandidate> {
        use sha2::{Digest, Sha256};
        let (Some((cache, _)), Some(_), Some(user), Some(role), Some(revision)) = (
            &self.result_cache,
            &self.policy,
            &self.user,
            &self.role,
            revision,
        ) else {
            return None;
        };
        let config = self.read_config();
        let Some(pinned) = pinned(plan, cache.pin, config.target_partitions()) else {
            cache.plans.ineligible();
            return None;
        };
        let Some(bytes) = key_bytes(&pinned, cache.codec.as_ref()) else {
            cache.plans.ineligible();
            return None;
        };
        let mut h = Sha256::new();
        let mut add = |s: &[u8]| {
            h.update((s.len() as u64).to_le_bytes());
            h.update(s);
        };
        add(b"physical plan v1");
        for part in [user, role, revision] {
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
            add(&(layer.len() as u64).to_le_bytes());
            for (k, v) in layer {
                add(k.as_bytes());
                add(v.to_string().as_bytes());
            }
        }
        // Every planner setting, in name order: partitions, batch size,
        // optimizer switches, the session's time zone.
        for entry in config.options().entries() {
            add(entry.key.as_bytes());
            add(entry.value.as_deref().unwrap_or("").as_bytes());
        }
        add(&bytes);
        Some(PlanCandidate {
            plan: pinned,
            key: h.finalize().into(),
            cache: cache.clone(),
        })
    }
}
