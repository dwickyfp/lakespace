//! Opt-in, per-statement counters. A refused reservation often triggers a
//! successful spill. Only an error escaping the plan is a terminal error.
use std::collections::{BTreeMap, VecDeque};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::physical_plan::metrics::{MetricValue, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::TryStreamExt;
use serde::Serialize;

tokio::task_local! {
    static CURRENT: (String, Arc<MemoryProfile>);
}

// Consumer names can contain function names and expressions. Only these
// fixed labels leave the process, never a name, plan or error string.
const LABELS: [&str; 7] = [
    "aggregate",
    "hash_join",
    "sort",
    "sort_merge",
    "repartition",
    "scan",
    "other",
];

fn family(name: &str) -> usize {
    match name.split(['[', ' ']).next().unwrap_or_default() {
        "AggregateExec"
        | "RunSumExec"
        | "GroupedHashAggregateStream"
        | "PartialHashAggregateStream"
        | "FinalHashAggregateStream"
        | "PartialReduceHashAggregateStream"
        | "SingleHashAggregateStream" => 0,
        "HashJoinInput" | "HashJoinExec" => 1,
        "ExternalSorter" | "SortExec" => 2,
        "ExternalSorterMerge" | "SortPreservingMergeExec" => 3,
        "RepartitionExec" => 4,
        "DataSourceExec" | "ParquetExec" | "LakeSpaceDistributedIcebergScanExec" => 5,
        _ => 6,
    }
}

#[derive(Default)]
struct Counters {
    attempts: AtomicUsize,
    requested: AtomicUsize,
    refused: AtomicUsize,
    denied: AtomicUsize,
    held: AtomicUsize,
    peak: AtomicUsize,
}

#[derive(Debug, Default, Clone, Serialize)]
struct Operator {
    attempts: usize,
    requested_bytes: usize,
    refusals: usize,
    refused_bytes: usize,
    held_bytes: usize,
    peak_bytes: usize,
    spill_count: Option<usize>,
    spilled_bytes: Option<usize>,
    spilled_rows: Option<usize>,
}

#[derive(Clone, Debug, Serialize)]
struct Denial {
    operator: &'static str,
    can_spill: bool,
    additional_bytes: usize,
    reservation_bytes: usize,
    query_held_bytes: usize,
    pool_sample_bytes: usize,
    elapsed_us: u64,
}

#[derive(Debug, Clone, Serialize)]
struct Failure {
    stage: &'static str,
    reservation: Option<Denial>,
}

/// A bounded snapshot at the stream boundary. Shared-pool samples are
/// observations after a refusal, not the pool's internal admission state.
#[derive(Debug, Default, Clone, Serialize)]
pub struct MemorySnapshot {
    peak_bytes: usize,
    held_bytes: usize,
    operators: BTreeMap<&'static str, Operator>,
    failure: Option<Failure>,
}

const HISTORY: usize = 32;

#[derive(Default)]
struct Events {
    // Hash only for local correlation. No engine strings in the history.
    recent: VecDeque<(u64, Denial)>,
    failure: Option<Failure>,
    spills: BTreeMap<&'static str, MetricsSet>,
}

/// One profile belongs to one statement and holds no plan or data buffers.
pub struct MemoryProfile {
    start: Instant,
    hashes: RandomState,
    counters: [Counters; LABELS.len()],
    peak: AtomicUsize,
    events: Mutex<Events>,
}

impl Default for MemoryProfile {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            hashes: RandomState::new(),
            counters: Default::default(),
            peak: AtomicUsize::new(0),
            events: Mutex::default(),
        }
    }
}

impl MemoryProfile {
    /// Attach only to this statement during preparation. Execution tasks
    /// subsequently carry their own tracked pool, independent of task locals.
    pub async fn scope<F: Future>(self: &Arc<Self>, id: &str, work: F) -> F::Output {
        CURRENT.scope((id.to_owned(), self.clone()), work).await
    }

    pub(in crate::plan) fn current(id: &str) -> Option<Arc<Self>> {
        CURRENT
            .try_with(|(key, p)| (key == id).then(|| p.clone()))
            .ok()
            .flatten()
    }

    fn events(&self) -> std::sync::MutexGuard<'_, Events> {
        self.events.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn grew(&self, r: &MemoryReservation, bytes: usize, held: usize) {
        let c = &self.counters[family(r.consumer().name())];
        c.attempts.fetch_add(1, Relaxed);
        c.requested.fetch_add(bytes, Relaxed);
        c.peak
            .fetch_max(c.held.fetch_add(bytes, Relaxed) + bytes, Relaxed);
        self.peak.fetch_max(held, Relaxed);
    }

    pub(super) fn shrank(&self, r: &MemoryReservation, bytes: usize) {
        let c = &self.counters[family(r.consumer().name())];
        c.held.fetch_sub(bytes, Relaxed);
    }

    pub(super) fn refused(
        &self,
        r: &MemoryReservation,
        bytes: usize,
        held: usize,
        pool: usize,
        error: &DataFusionError,
    ) {
        let index = family(r.consumer().name());
        let c = &self.counters[index];
        c.attempts.fetch_add(1, Relaxed);
        c.requested.fetch_add(bytes, Relaxed);
        c.refused.fetch_add(1, Relaxed);
        c.denied.fetch_add(bytes, Relaxed);
        let DataFusionError::ResourcesExhausted(message) = error.find_root() else {
            return;
        };
        let denial = Denial {
            operator: LABELS[index],
            can_spill: r.consumer().can_spill(),
            additional_bytes: bytes,
            reservation_bytes: r.size(),
            query_held_bytes: held,
            pool_sample_bytes: pool,
            elapsed_us: self.start.elapsed().as_micros() as u64,
        };
        let mut events = self.events();
        if events.recent.len() == HISTORY {
            events.recent.pop_front();
        }
        events
            .recent
            .push_back((self.hashes.hash_one(message.as_str()), denial));
    }

    fn failed(&self, error: &DataFusionError) {
        let DataFusionError::ResourcesExhausted(message) = error.find_root() else {
            return;
        };
        // DataFusion 56 wraps a refused spill-sort reservation in a new
        // ResourcesExhausted. Context errors already resolve via find_root.
        let (stage, cause) = if let Some(inner) = message
            .strip_prefix("Failed to reserve memory for sort during spill: Resources exhausted: ")
        {
            ("aggregate_spill_sort", inner)
        } else if message.starts_with("Cannot merge sorted runs:") {
            ("merge_batch", message.as_str())
        } else if message.starts_with("Failed to allocate additional ") {
            ("reservation", message.as_str())
        } else {
            ("unknown", message.as_str())
        };
        let hash = self.hashes.hash_one(cause);
        let mut events = self.events();
        let mut matches = events.recent.iter().filter(|(key, _)| *key == hash);
        // Human-readable sizes are rounded. A repeated message can be
        // ambiguous even within one query, so never pick the last refusal.
        let reservation = matches
            .next()
            .map(|(_, d)| d.clone())
            .filter(|_| matches.next().is_none());
        events.failure = Some(Failure { stage, reservation });
    }

    /// Read counters without keeping the execution plan alive. Repeated
    /// snapshots also allow a test to verify release after cancellation.
    pub fn snapshot(&self) -> MemorySnapshot {
        let events = self.events();
        let mut snapshot = MemorySnapshot {
            peak_bytes: self.peak.load(Relaxed),
            failure: events.failure.clone(),

            ..Default::default()
        };
        for (&label, metrics) in &events.spills {
            snapshot.operators.insert(
                label,
                Operator {
                    spill_count: metrics.spill_count(),
                    spilled_bytes: metrics.spilled_bytes(),
                    spilled_rows: metrics.spilled_rows(),
                    ..Default::default()
                },
            );
        }
        for (label, c) in LABELS.into_iter().zip(&self.counters) {
            let attempts = c.attempts.load(Relaxed);
            if attempts == 0 {
                continue;
            }
            let op = snapshot.operators.entry(label).or_default();
            op.attempts = attempts;
            op.requested_bytes = c.requested.load(Relaxed);
            op.refusals = c.refused.load(Relaxed);
            op.refused_bytes = c.denied.load(Relaxed);
            op.peak_bytes = c.peak.load(Relaxed);
            op.held_bytes = c.held.load(Relaxed);
            snapshot.held_bytes += op.held_bytes;
        }
        snapshot
    }

    pub(in crate::plan) fn observe(
        self: &Arc<Self>,
        plan: &dyn ExecutionPlan,
        rows: Result<SendableRecordBatchStream>,
    ) -> Result<SendableRecordBatchStream> {
        let rows = rows.inspect_err(|e| self.failed(e))?;
        // A strong plan reference can keep a hash join's build reservation
        // alive into a later sort. Retain only the live metric handles
        // registered at execute(), never a plan or a stream.
        let mut spills = BTreeMap::new();
        collect_spills(plan, &mut spills);
        self.events().spills = spills;
        let profile = self.clone();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            rows.schema(),
            rows.inspect_err(move |e| profile.failed(e)),
        )))
    }
}

fn collect_spills(plan: &dyn ExecutionPlan, out: &mut BTreeMap<&'static str, MetricsSet>) {
    if let Some(metrics) = plan.metrics() {
        for m in metrics.iter() {
            if matches!(
                m.value(),
                MetricValue::SpillCount(_)
                    | MetricValue::SpilledBytes(_)
                    | MetricValue::SpilledRows(_)
            ) {
                out.entry(LABELS[family(plan.name())])
                    .or_default()
                    .push(m.clone());
            }
        }
    }
    for child in plan.children() {
        collect_spills(child.as_ref(), out);
    }
}

#[cfg(test)]
mod tests;
