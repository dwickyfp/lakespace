//! Workload pools (M6-003): admission, memory, spill and time for the
//! statements of the users assigned to each pool.
//!
//! - **Admission.** A pool runs at most `max_concurrent` statements. A
//!   statement beyond that waits in a queue of at most `queue_len`, for at
//!   most `queue_timeout_ms`; a full queue or a wait that runs out is
//!   refused with `LAKESPACE_RESOURCE_EXHAUSTED`, which a client may retry. A
//!   statement holds its place from planning until its rows are read to the
//!   end, the client stops reading or the session drops them.
//! - **Memory and spill.** Each pool has one DataFusion runtime: a fair
//!   spilling memory pool of `memory_bytes` shared by its statements, and
//!   spill files capped at `spill_bytes` in total. A statement that needs
//!   more fails with `LAKESPACE_RESOURCE_EXHAUSTED`; it never takes the process
//!   down. A sort keeps back part of the memory to merge what it spilled
//!   ([`Pool::sort_spill_reservation`]); DataFusion's final merge of sorted
//!   partitions does not spill, so a pool needs headroom for it.
//! - **Time.** With `statement_timeout_ms`, a statement still planning or
//!   producing rows at that point is stopped with `LAKESPACE_QUERY_CANCELLED`.
//!
//! A user's pool is the one configured for the user, else `default`.
//! Without configured pools, every user is in a built-in `default` pool.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use futures::Stream;
use lakespace_sql::error::{ErrorCode, LakeSpaceError, Result};
use lakespace_sql::plan::RowStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::admission::{Class, Pressure, Refusal, Request, Scheduler, Ticket};
use crate::cancel::Cancel;
use crate::config::PoolConfig;

/// The pool every user without a configured pool is in.
pub const DEFAULT_POOL: &str = "default";

/// The built-in `default` pool's memory at least.
const BUILTIN_MEMORY_BYTES: u64 = 2 << 30;

/// The memory this process may use: the smallest of its cgroup's limit
/// (v2, then v1) and the machine's memory; `None` when none can be read.
pub fn host_memory() -> Option<u64> {
    fn number(path: &str) -> Option<u64> {
        std::fs::read_to_string(path).ok()?.trim().parse().ok()
    }
    let total = std::fs::read_to_string("/proc/meminfo").ok().and_then(|m| {
        m.lines()
            .find_map(|l| l.strip_prefix("MemTotal:"))
            .and_then(|v| v.trim().strip_suffix("kB"))
            .and_then(|v| v.trim().parse::<u64>().ok())
            .map(|kib| kib * 1024)
    });
    [
        number("/sys/fs/cgroup/memory.max"),
        number("/sys/fs/cgroup/memory/memory.limit_in_bytes"),
        total,
    ]
    .into_iter()
    .flatten()
    .filter(|&m| m > 0)
    .min()
}

/// The built-in `default` pool's memory: half of what the process may use
/// ([`host_memory`]), at least 2 GiB. A gateway with no pool configured
/// uses the machine it runs on, as a database server does, rather than a
/// fixed 2 GiB; configured pools keep their own sizes.
pub fn builtin_memory_bytes() -> u64 {
    host_memory().map_or(BUILTIN_MEMORY_BYTES, |m| (m / 2).max(BUILTIN_MEMORY_BYTES))
}

/// The built-in `default` pool, when none is configured.
pub fn builtin_default() -> PoolConfig {
    PoolConfig {
        name: DEFAULT_POOL.into(),
        max_concurrent: 16,
        class_slots: None,
        adaptive_admission: false,
        early_admission: false,
        pressure_partitions: false,
        max_interactive: None,
        single_partition_background: false,
        early_dimension: false,
        large_join_filters: false,
        grouped_join_filter: false,
        local_shared_build: false,
        local_run_sum: false,
        aggregate_reuse: false,
        immutable_parquet_reuse: false,
        local_query_partitions: None,
        local_join_reduction: false,
        queue_len: 64,
        queue_timeout_ms: 30_000,
        memory_bytes: builtin_memory_bytes(),
        memory_diagnostics: false,
        compact_sort_views: false,
        spill_bytes: 16 << 30,
        statement_timeout_ms: 0,
    }
}

/// A pool has exactly one admission queue. The inspector's independent
/// control places remain available even when this queue is full.
enum Queue {
    Fifo(Arc<Semaphore>),
    Classified(Arc<Scheduler>),
}

/// A statement owns exactly one place until its result is released.
enum Grant {
    Permit { _permit: OwnedSemaphorePermit },
    Classified(Ticket),
}

pub(crate) struct Rejection {
    pub(crate) error: LakeSpaceError,
    pub(crate) reason: &'static str,
    pub(crate) class: Option<&'static str>,
    pub(crate) admission_time: Duration,
}

/// One pool's limits and counters.
pub struct Pool {
    pub name: String,
    queue: Queue,
    pub(crate) memory_diagnostics: bool,
    pub(crate) compact_sort_views: bool,
    pub(crate) local_query_partitions: Option<usize>,
    pub(crate) pressure_cpus: Option<usize>,
    pub(crate) early_dimension: bool,
    pub(crate) large_join_filters: bool,
    pub(crate) grouped_join_filter: bool,
    pub(crate) local_shared_build: bool,
    pub(crate) local_run_sum: bool,
    pub(crate) aggregate_reuse: bool,
    pub(crate) immutable_parquet_reuse: bool,
    queue_len: usize,
    queue_timeout: Duration,
    statement_timeout: Option<Duration>,
    memory_bytes: usize,
    runtime: Arc<RuntimeEnv>,
    waiting: AtomicUsize,
    running: Arc<AtomicUsize>,
    queue_full: AtomicU64,
    queue_timeouts: AtomicU64,
    timeouts: Arc<AtomicU64>,
    /// Places for the query inspector's statements, apart from the pool's
    /// own, so they run while the pool is full.
    control: Arc<Semaphore>,
    control_running: Arc<AtomicUsize>,
}

/// How many query inspector statements (`SHOW QUERIES`, `DESCRIBE QUERY`,
/// `CANCEL QUERY`) of one pool run at once, beside its own places.
pub const CONTROL_PLACES: usize = 4;

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

fn busy(pool: &str, why: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ResourceExhausted,
        format!("workload pool {pool} is busy: {why}"),
    )
    .with_hint("try again shortly, or ask an administrator about the pool's limits")
}

impl Pool {
    fn new(config: &PoolConfig) -> std::result::Result<Self, String> {
        let disk = if config.spill_bytes == 0 {
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled)
        } else {
            DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::OsTmpDirectory)
                .with_max_temp_directory_size(config.spill_bytes)
        };
        let memory_bytes = usize::try_from(config.memory_bytes).unwrap_or(usize::MAX);
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(memory_bytes)))
            .with_disk_manager_builder(disk)
            .build_arc()
            .map_err(|_| format!("workload pool {}: the runtime cannot start", config.name))?;
        Ok(Pool {
            name: config.name.clone(),
            memory_diagnostics: config.memory_diagnostics,
            compact_sort_views: config.compact_sort_views,
            local_query_partitions: config.local_query_partitions,
            pressure_cpus: config
                .pressure_partitions
                .then(|| std::thread::available_parallelism().map_or(1, usize::from)),
            early_dimension: config.local_join_reduction || config.early_dimension,
            large_join_filters: config.local_join_reduction || config.large_join_filters,
            grouped_join_filter: config.grouped_join_filter,
            local_shared_build: config.local_shared_build,
            local_run_sum: config.local_run_sum,
            aggregate_reuse: config.aggregate_reuse,
            immutable_parquet_reuse: config.immutable_parquet_reuse,
            queue: if let Some(shares) = config.class_slots {
                let runtime = runtime.clone();
                let disk = config.spill_bytes;
                let sample = move || {
                    Pressure::sample(
                        runtime.memory_pool.reserved(),
                        memory_bytes,
                        runtime.disk_manager.used_disk_space(),
                        disk,
                    )
                };
                let scheduler = if !config.adaptive_admission {
                    Scheduler::new(shares)
                } else if config.early_admission {
                    Scheduler::adaptive_early(shares, sample)
                } else {
                    Scheduler::adaptive(shares, sample)
                };
                Queue::Classified(Arc::new(
                    scheduler
                        .with_limits(config.max_interactive, config.single_partition_background),
                ))
            } else {
                Queue::Fifo(Arc::new(Semaphore::new(config.max_concurrent as usize)))
            },
            queue_len: config.queue_len as usize,
            queue_timeout: Duration::from_millis(config.queue_timeout_ms),
            statement_timeout: (config.statement_timeout_ms > 0)
                .then(|| Duration::from_millis(config.statement_timeout_ms)),
            memory_bytes,
            runtime,
            waiting: AtomicUsize::new(0),
            running: Arc::new(AtomicUsize::new(0)),
            queue_full: AtomicU64::new(0),
            queue_timeouts: AtomicU64::new(0),
            timeouts: Arc::new(AtomicU64::new(0)),
            control: Arc::new(Semaphore::new(CONTROL_PLACES)),
            control_running: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// A place for a query inspector statement: one of [`CONTROL_PLACES`],
    /// not the pool's own, never queued. They read records or stop
    /// statements, so an operator can still look and cancel while the pool
    /// is full.
    pub fn admit_control(&self) -> Result<Admission> {
        let permit = self
            .control
            .clone()
            .try_acquire_owned()
            .map_err(|_| busy(&self.name, "too many query inspector statements"))?;
        Ok(self.grant(
            Grant::Permit { _permit: permit },
            &self.control_running,
            Duration::ZERO,
        ))
    }

    pub(crate) fn scheduler(&self) -> Option<&Scheduler> {
        match &self.queue {
            Queue::Classified(scheduler) => Some(scheduler),
            Queue::Fifo(_) => None,
        }
    }

    fn grant(
        &self,
        grant: Grant,
        running: &Arc<AtomicUsize>,
        admission_time: Duration,
    ) -> Admission {
        running.fetch_add(1, Ordering::SeqCst);
        Admission {
            admitted: Instant::now(),
            admission_time,
            grant,
            execution_partitions: None,
            running: running.clone(),
            timeouts: self.timeouts.clone(),
        }
    }

    /// The runtime the pool's sessions execute on.
    pub fn runtime(&self) -> Arc<RuntimeEnv> {
        self.runtime.clone()
    }

    /// The memory a sort keeps back for merging its spill files, for a
    /// session planning `partitions` partitions: a quarter of the pool's
    /// memory split across them, between 64 KiB and DataFusion's default of
    /// 10 MiB. The default alone would not fit a small pool.
    pub fn sort_spill_reservation(&self, partitions: usize) -> usize {
        (self.memory_bytes / 4 / partitions.max(1)).clamp(64 << 10, 10 << 20)
    }

    /// The statement timeout, if any.
    pub fn statement_timeout(&self) -> Option<Duration> {
        self.statement_timeout
    }

    /// Waits for a place to run a statement: at once when one is free,
    /// else in the queue.
    pub async fn admit(&self) -> Result<Admission> {
        self.admit_request(Request::default())
            .await
            .map_err(|rejection| rejection.error)
    }

    pub(crate) async fn admit_request(
        &self,
        request: Request,
    ) -> std::result::Result<Admission, Rejection> {
        let started = Instant::now();
        self.acquire(request, started)
            .await
            .map_err(|reason| Rejection {
                admission_time: started.elapsed(),
                class: self.scheduler().map(|_| request.class.label()),
                reason: reason.reason(),
                error: self.refused(reason),
            })
    }

    async fn acquire(
        &self,
        request: Request,
        started: Instant,
    ) -> std::result::Result<Admission, Refusal> {
        // Keep the wait registered until the active grant has been counted.
        // Dropping the future at either await also releases the wait.
        let _queued;
        let grant = match &self.queue {
            Queue::Classified(scheduler) => {
                // The scheduler enforces the shared limit under its queue lock.
                _queued = self.wait(None)?;
                let ticket = scheduler
                    .acquire(request, self.queue_len, self.queue_timeout)
                    .await?;
                Grant::Classified(ticket)
            }
            Queue::Fifo(slots) => {
                let permit = match slots.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(tokio::sync::TryAcquireError::Closed) => return Err(Refusal::Closed),
                    Err(tokio::sync::TryAcquireError::NoPermits) => {
                        _queued = self.wait(Some(self.queue_len))?;
                        tokio::time::timeout(self.queue_timeout, slots.clone().acquire_owned())
                            .await
                            .map_err(|_| Refusal::Timeout)?
                            .map_err(|_| Refusal::Closed)?
                    }
                };
                Grant::Permit { _permit: permit }
            }
        };
        Ok(self.grant(grant, &self.running, started.elapsed()))
    }

    fn wait(&self, limit: Option<usize>) -> std::result::Result<Queued<'_>, Refusal> {
        let previous = self.waiting.fetch_add(1, Ordering::SeqCst);
        let queued = Queued(&self.waiting);
        if limit.is_some_and(|limit| previous >= limit) {
            return Err(Refusal::Full);
        }
        Ok(queued)
    }

    fn refused(&self, reason: Refusal) -> LakeSpaceError {
        let message = match reason {
            Refusal::Full => {
                self.queue_full.fetch_add(1, Ordering::Relaxed);
                "its queue is full"
            }
            Refusal::Timeout => {
                self.queue_timeouts.fetch_add(1, Ordering::Relaxed);
                "no place came free in time"
            }
            Refusal::Closed => "it is closed",
        };
        busy(&self.name, message)
    }
}

/// A statement's place in its pool's queue, left when dropped.
struct Queued<'a>(&'a AtomicUsize);

impl Drop for Queued<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A statement's place in its pool, held until it is dropped.
pub struct Admission {
    pub(crate) admission_time: Duration,
    pub(crate) admitted: Instant,
    grant: Grant,
    pub(crate) execution_partitions: Option<usize>,
    running: Arc<AtomicUsize>,
    timeouts: Arc<AtomicU64>,
}

impl Drop for Admission {
    fn drop(&mut self) {
        self.running.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Admission {
    pub(crate) fn class(&self) -> Option<&'static str> {
        match &self.grant {
            Grant::Classified(ticket) => Some(ticket.class().label()),
            Grant::Permit { .. } => None,
        }
    }

    pub(crate) fn target_partitions(&self, cpus: usize, normal: usize) -> usize {
        match &self.grant {
            Grant::Classified(ticket) => ticket.target_partitions(cpus, normal),
            Grant::Permit { .. } => normal,
        }
    }

    /// A statement stopped by the statement timeout.
    pub fn timed_out(&self) -> LakeSpaceError {
        self.timeouts.fetch_add(1, Ordering::Relaxed);
        timed_out()
    }

    /// `rows`, holding this place until they end or are dropped, and
    /// stopped at `deadline`.
    pub fn hold(self, rows: RowStream, deadline: Option<tokio::time::Instant>) -> RowStream {
        self.hold_with(rows, deadline, Arc::default(), |_| {})
    }

    /// [`Admission::hold`], also stopped when `cancel` is cancelled.
    /// `ended` is called once with how the rows ended: read to the end,
    /// failed, or stopped before their end (cancelled, timed out, or dropped
    /// unread) with the reason (see [`crate::cancel`]).
    pub fn hold_with(
        self,
        rows: RowStream,
        deadline: Option<tokio::time::Instant>,
        cancel: Arc<Cancel>,
        ended: impl FnOnce(End) + Send + 'static,
    ) -> RowStream {
        self.hold_measured(rows, deadline, cancel, false, move |end, _| ended(end))
    }

    pub(crate) fn hold_measured(
        self,
        rows: RowStream,
        deadline: Option<tokio::time::Instant>,
        cancel: Arc<Cancel>,
        measure: bool,
        ended: impl FnOnce(End, PollStats) + Send + 'static,
    ) -> RowStream {
        Box::pin(Held {
            ready: measure.then(Instant::now),
            polls: PollStats::default(),
            rows: Some(rows),
            admission: Some(self),
            deadline: deadline.map(|d| Box::pin(tokio::time::sleep_until(d))),
            cancel,
            ended: Some(Box::new(ended)),
        })
    }
}

fn timed_out() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::QueryCancelled,
        "the statement ran past its workload pool's statement timeout",
    )
}

/// How held rows ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// Read to the end.
    Done,
    /// Ended by an error with this code.
    Failed(ErrorCode, Option<&'static str>),
    /// Stopped before the end, for this reason (see [`crate::cancel`]).
    Stopped(&'static str),
}

/// Root stream polling only. Waiting for the consumer is included in
/// first-poll time. No references to plans, batches or child tasks are kept.
#[derive(Default, Clone, Copy)]
pub(crate) struct PollStats {
    pub first_poll_us: Option<u64>,
    pub first_batch_us: Option<u64>,
    pub max_poll_us: u64,
    pub poll_count: u64,
}

type Ended = Box<dyn FnOnce(End, PollStats) + Send>;

struct Held {
    ready: Option<Instant>,
    polls: PollStats,
    rows: Option<RowStream>,
    admission: Option<Admission>,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    cancel: Arc<Cancel>,
    ended: Option<Ended>,
}

impl Held {
    /// Ends the plan, frees the place and reports how.
    fn end(&mut self, end: End) {
        self.rows = None;
        self.admission = None;
        if let Some(ended) = self.ended.take() {
            ended(end, self.polls);
        }
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        // Dropped before the end: cancelled while kept, or the client left.
        if self.rows.is_some() {
            let reason = self.cancel.reason().unwrap_or(crate::cancel::DISCONNECTED);
            self.end(End::Stopped(reason));
        }
    }
}

impl Stream for Held {
    type Item = Result<arrow::array::RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.rows.is_none() {
            return Poll::Ready(None);
        }
        // Cancellation and the deadline first, so a statement that keeps
        // producing rows is stopped too.
        if let Some(reason) = self.cancel.poll(cx) {
            self.end(End::Stopped(reason));
            return Poll::Ready(Some(Err(crate::cancel::cancelled())));
        }
        if let Some(deadline) = self.deadline.as_mut()
            && deadline.as_mut().poll(cx).is_ready()
        {
            self.cancel.cancel(crate::cancel::TIMEOUT);
            let err = self
                .admission
                .as_ref()
                .map_or_else(timed_out, |a| a.timed_out());
            self.end(End::Stopped(crate::cancel::TIMEOUT));
            return Poll::Ready(Some(Err(err)));
        }
        let start = self.ready.map(|ready| (ready, Instant::now()));
        let Some(rows) = self.rows.as_mut() else {
            return Poll::Ready(None);
        };
        let polled = rows.as_mut().poll_next(cx);
        if let Some((ready, start)) = start {
            let now = Instant::now();
            let polls = &mut self.polls;
            polls
                .first_poll_us
                .get_or_insert((start - ready).as_micros() as u64);
            polls.poll_count = polls.poll_count.saturating_add(1);
            polls.max_poll_us = polls.max_poll_us.max((now - start).as_micros() as u64);
            if matches!(polled, Poll::Ready(Some(Ok(_)))) {
                polls
                    .first_batch_us
                    .get_or_insert((now - ready).as_micros() as u64);
            }
        }
        if let Poll::Ready(item) = polled {
            match &item {
                Some(Ok(_)) => {}
                // Done or failed, which ends the statement: free the place
                // and the plan at once.
                None => self.end(End::Done),
                Some(Err(e)) => {
                    // Only bounded engine categories, never copy arbitrary error text.
                    let reason = (e.code == ErrorCode::ResourceExhausted).then_some({
                        match e.message.as_str() {
                            "the query ran out of memory" => "memory",
                            "the query ran out of spill space" => "spill",
                            _ => "resource_unknown",
                        }
                    });
                    self.end(End::Failed(e.code, reason));
                }
            }
            return Poll::Ready(item);
        }
        Poll::Pending
    }
}

/// Every pool, and each user's.
#[derive(Debug)]
pub struct Pools {
    pools: BTreeMap<String, Arc<Pool>>,
    users: HashMap<String, String>,
}

impl Pools {
    /// The configured pools (or the built-in `default`) and the users'
    /// assignments; the configuration is checked already.
    pub fn new(
        configs: &[PoolConfig],
        users: impl IntoIterator<Item = (String, String)>,
    ) -> std::result::Result<Self, String> {
        let builtin = [builtin_default()];
        let configs = if configs.is_empty() {
            &builtin[..]
        } else {
            configs
        };
        let mut pools = BTreeMap::new();
        for c in configs {
            pools.insert(c.name.clone(), Arc::new(Pool::new(c)?));
        }
        if !pools.contains_key(DEFAULT_POOL) {
            return Err(format!("the workload pools need one named {DEFAULT_POOL}"));
        }
        Ok(Pools {
            pools,
            users: users.into_iter().collect(),
        })
    }

    /// The pools of a gateway configuration, which is checked already, with
    /// `reserved` bytes (the process caches) taken from the `default` pool's
    /// memory: the caches live outside the pools, so the pools and the
    /// caches together stay within what the configuration gives queries.
    pub fn from_config(
        config: &crate::config::GatewayConfig,
        reserved: u64,
    ) -> std::result::Result<Self, String> {
        let mut pools = if config.pools.is_empty() {
            vec![builtin_default()]
        } else {
            config.pools.clone()
        };
        if let Some(default) = pools.iter_mut().find(|p| p.name == DEFAULT_POOL) {
            default.memory_bytes = default.memory_bytes.saturating_sub(reserved);
        }
        Pools::new(
            &pools,
            config
                .users
                .iter()
                .filter_map(|u| u.pool.clone().map(|p| (u.name.clone(), p))),
        )
    }

    /// The memory a configuration gives the `default` pool, before the
    /// caches are taken from it.
    pub fn default_memory(config: &crate::config::GatewayConfig) -> u64 {
        config
            .pools
            .iter()
            .find(|p| p.name == DEFAULT_POOL)
            .map_or(builtin_default().memory_bytes, |p| p.memory_bytes)
    }

    /// The built-in `default` pool alone.
    pub fn builtin() -> Self {
        // The built-in configuration always builds.
        Pools::new(&[], []).unwrap_or_else(|e| panic!("{e}"))
    }

    /// The pool of `user`.
    pub fn of(&self, user: &str) -> Arc<Pool> {
        let name = self.users.get(user).map_or(DEFAULT_POOL, String::as_str);
        self.pools
            .get(name)
            .or_else(|| self.pools.get(DEFAULT_POOL))
            .cloned()
            .unwrap_or_else(|| unreachable!("Pools::new requires the default pool"))
    }

    /// Statements running or waiting in any pool.
    pub fn busy(&self) -> usize {
        self.pools
            .values()
            .map(|p| p.running.load(Ordering::SeqCst) + p.waiting.load(Ordering::SeqCst))
            .sum()
    }

    /// The pools' gauges and counters in the Prometheus text format.
    pub fn render(&self, out: &mut String) {
        use std::fmt::Write;
        let metric = |out: &mut String, name: &str, kind: &str, help: &str| {
            let _ = writeln!(out, "# HELP lakespace_gateway_pool_{name} {help}");
            let _ = writeln!(out, "# TYPE lakespace_gateway_pool_{name} {kind}");
        };
        metric(
            out,
            "running",
            "gauge",
            "Statements running, by workload pool.",
        );
        for (name, p) in &self.pools {
            let _ = writeln!(
                out,
                "lakespace_gateway_pool_running{{pool=\"{name}\"}} {}",
                p.running.load(Ordering::SeqCst)
            );
        }
        metric(
            out,
            "queued",
            "gauge",
            "Statements waiting for a place, by workload pool.",
        );
        for (name, p) in &self.pools {
            let _ = writeln!(
                out,
                "lakespace_gateway_pool_queued{{pool=\"{name}\"}} {}",
                p.waiting.load(Ordering::SeqCst)
            );
        }
        metric(
            out,
            "rejected_total",
            "counter",
            "Statements refused admission, by workload pool and reason.",
        );
        for (name, p) in &self.pools {
            for (reason, n) in [
                (Refusal::Full.reason(), &p.queue_full),
                (Refusal::Timeout.reason(), &p.queue_timeouts),
            ] {
                let _ = writeln!(
                    out,
                    "lakespace_gateway_pool_rejected_total{{pool=\"{name}\",reason=\"{reason}\"}} {}",
                    n.load(Ordering::Relaxed)
                );
            }
        }
        metric(
            out,
            "timeouts_total",
            "counter",
            "Statements stopped by the statement timeout, by workload pool.",
        );
        for (name, p) in &self.pools {
            let _ = writeln!(
                out,
                "lakespace_gateway_pool_timeouts_total{{pool=\"{name}\"}} {}",
                p.timeouts.load(Ordering::Relaxed)
            );
        }
        for (key, description) in [
            (
                "class_running",
                "Grants held by class, including notified waiters.",
            ),
            ("class_queued", "Pending admissions by class."),
            (
                "class_oldest_wait_us",
                "Age of the oldest waiting request by class in microseconds.",
            ),
        ] {
            metric(out, key, "gauge", description);
        }
        for (name, pool) in &self.pools {
            if let Some(scheduler) = pool.scheduler() {
                let (active, queued, oldest) = scheduler.snapshot();
                for class in Class::ALL {
                    let i = class as usize;
                    let class = class.label();
                    for (key, value) in [
                        ("class_running", active[i] as u64),
                        ("class_queued", queued[i] as u64),
                        ("class_oldest_wait_us", oldest[i]),
                    ] {
                        let _ = writeln!(
                            out,
                            r#"lakespace_gateway_pool_{key}{{pool="{name}",class="{class}"}} {value}"#
                        );
                    }
                }
            }
        }
        metric(
            out,
            "background_limit",
            "gauge",
            "Target concurrent analytical and heavy statements in adaptive pools.",
        );
        for (name, p) in &self.pools {
            if let Some(limit) = p.scheduler().and_then(Scheduler::background_limit) {
                let _ = writeln!(
                    out,
                    "lakespace_gateway_pool_background_limit{{pool=\"{name}\"}} {limit}"
                );
            }
        }
        metric(
            out,
            "memory_bytes",
            "gauge",
            "Memory reserved by running statements, by workload pool.",
        );
        for (name, p) in &self.pools {
            let _ = writeln!(
                out,
                "lakespace_gateway_pool_memory_bytes{{pool=\"{name}\"}} {}",
                p.runtime.memory_pool.reserved()
            );
        }
        metric(
            out,
            "spill_bytes",
            "gauge",
            "Spill file space in use, by workload pool.",
        );
        for (name, p) in &self.pools {
            let _ = writeln!(
                out,
                "lakespace_gateway_pool_spill_bytes{{pool=\"{name}\"}} {}",
                p.runtime.disk_manager.used_disk_space()
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::StreamExt;
    use lakespace_sql::error::ErrorCode;

    use super::*;

    fn pool(max_concurrent: u32, queue_len: u32, queue_timeout_ms: u64) -> Arc<Pool> {
        Arc::new(
            Pool::new(&PoolConfig {
                name: "p".into(),
                max_concurrent,
                queue_len,
                queue_timeout_ms,
                ..builtin_default()
            })
            .unwrap(),
        )
    }

    /// A full pool queues up to its queue length; a waiter gets the first
    /// place that comes free, and the counters follow.
    #[tokio::test]
    async fn a_full_pool_queues_then_admits() {
        let p = pool(1, 1, 5_000);
        let first = p.admit().await.unwrap();
        assert_eq!(p.running.load(Ordering::SeqCst), 1);
        let waiter = tokio::spawn({
            let p = p.clone();
            async move { p.admit().await.map(|_| ()) }
        });
        while p.waiting.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        // The queue holds one: the next is refused at once.
        let e = p.admit().await.err().unwrap();
        assert_eq!(e.code, ErrorCode::ResourceExhausted);
        assert!(e.message.contains("queue is full"), "{}", e.message);
        drop(first);
        waiter.await.unwrap().unwrap();
        assert_eq!(p.running.load(Ordering::SeqCst), 0);
        assert_eq!(p.waiting.load(Ordering::SeqCst), 0);
        assert_eq!(p.queue_full.load(Ordering::Relaxed), 1);
    }

    /// A caller that gives up while queued leaves the queue.
    #[tokio::test]
    async fn giving_up_in_the_queue_leaves_it() {
        let p = pool(1, 1, 5_000);
        let _first = p.admit().await.unwrap();
        for _ in 0..3 {
            let gave_up = tokio::time::timeout(Duration::from_millis(20), p.admit()).await;
            assert!(gave_up.is_err());
            assert_eq!(p.waiting.load(Ordering::SeqCst), 0);
        }
        assert_eq!(p.queue_full.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_wait_past_the_queue_timeout_is_refused() {
        let p = pool(1, 4, 50);
        let _first = p.admit().await.unwrap();
        let e = p.admit().await.err().unwrap();
        assert_eq!(e.code, ErrorCode::ResourceExhausted);
        assert!(e.message.contains("in time"), "{}", e.message);
        assert_eq!(p.queue_timeouts.load(Ordering::Relaxed), 1);
        assert_eq!(p.waiting.load(Ordering::SeqCst), 0);
        // No queue: refused at once.
        let none = pool(1, 0, 5_000);
        let _held = none.admit().await.unwrap();
        assert!(none.admit().await.is_err());
    }

    /// Held rows keep the place until they end; past the deadline they
    /// stop with `LAKESPACE_QUERY_CANCELLED` and free it.
    #[tokio::test]
    async fn held_rows_free_the_place_at_the_end_or_the_deadline() {
        let p = pool(1, 0, 0);
        let rows: RowStream = Box::pin(futures::stream::empty());
        let mut held = p.admit().await.unwrap().hold(rows, None);
        assert!(p.admit().await.is_err(), "the place is held");
        assert!(held.next().await.is_none());
        assert_eq!(p.running.load(Ordering::SeqCst), 0);

        let endless: RowStream = Box::pin(futures::stream::pending());
        let deadline = tokio::time::Instant::now() + Duration::from_millis(30);
        let mut held = p.admit().await.unwrap().hold(endless, Some(deadline));
        let e = held.next().await.unwrap().unwrap_err();
        assert_eq!(e.code, ErrorCode::QueryCancelled);
        assert!(held.next().await.is_none(), "reported once");
        assert_eq!(p.running.load(Ordering::SeqCst), 0);
        assert_eq!(p.timeouts.load(Ordering::Relaxed), 1);
        // Dropping unread rows frees the place too.
        let rows: RowStream = Box::pin(futures::stream::pending());
        drop(p.admit().await.unwrap().hold(rows, None));
        p.admit().await.unwrap();
    }

    /// How held rows ended: the stop reason, or `done` / `failed`.
    fn recorder() -> (
        Arc<std::sync::Mutex<Vec<&'static str>>>,
        impl FnOnce(End) + Send + 'static,
    ) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = {
            let seen = seen.clone();
            move |end| {
                seen.lock().unwrap().push(match end {
                    End::Done => "done",
                    End::Failed(..) => "failed",
                    End::Stopped(r) => r,
                })
            }
        };
        (seen, record)
    }

    fn one_row() -> arrow::array::RecordBatch {
        arrow::array::RecordBatch::try_from_iter([(
            "v",
            Arc::new(arrow::array::Int32Array::from(vec![1])) as arrow::array::ArrayRef,
        )])
        .unwrap()
    }

    /// Cancelled rows end with `LAKESPACE_QUERY_CANCELLED` at the next read, once,
    /// free the place and report the reason; rows read to the end or ending
    /// in an error say so; rows dropped unread report why.
    #[tokio::test]
    async fn held_rows_stop_and_say_why() {
        use crate::cancel::{CLIENT, DISCONNECTED, EVICTED, TIMEOUT};
        let p = pool(1, 0, 0);
        // Cancelled while being read: rows keep coming until then.
        let (seen, record) = recorder();
        let cancel = Arc::new(Cancel::default());
        let endless: RowStream = Box::pin(futures::stream::repeat_with(|| Ok(one_row())));
        let mut held = p
            .admit()
            .await
            .unwrap()
            .hold_with(endless, None, cancel.clone(), record);
        held.next().await.unwrap().unwrap();
        let reader = tokio::spawn(async move {
            loop {
                match held.next().await {
                    Some(Ok(_)) => tokio::task::yield_now().await,
                    Some(Err(e)) => return (e.code, held.next().await.is_none()),
                    None => panic!("ended without the cancellation"),
                }
            }
        });
        tokio::task::yield_now().await;
        assert!(cancel.cancel(CLIENT));
        assert!(!cancel.cancel(TIMEOUT), "the first reason stands");
        assert_eq!(reader.await.unwrap(), (ErrorCode::QueryCancelled, true));
        assert_eq!(*seen.lock().unwrap(), [CLIENT]);
        assert_eq!(p.running.load(Ordering::SeqCst), 0);

        // A pending read is woken by the cancellation.
        let (seen, record) = recorder();
        let cancel = Arc::new(Cancel::default());
        let pending: RowStream = Box::pin(futures::stream::pending());
        let mut held = p
            .admit()
            .await
            .unwrap()
            .hold_with(pending, None, cancel.clone(), record);
        let reader = tokio::spawn(async move { held.next().await.unwrap().unwrap_err().code });
        tokio::time::sleep(Duration::from_millis(10)).await;
        cancel.cancel(CLIENT);
        assert_eq!(reader.await.unwrap(), ErrorCode::QueryCancelled);
        assert_eq!(*seen.lock().unwrap(), [CLIENT]);

        // Dropped unread: cancelled first (kept, then cancelled or evicted),
        // or not (the client left).
        for (reason, expected) in [(Some(EVICTED), EVICTED), (None, DISCONNECTED)] {
            let (seen, record) = recorder();
            let cancel = Arc::new(Cancel::default());
            let rows: RowStream = Box::pin(futures::stream::pending());
            let held = p
                .admit()
                .await
                .unwrap()
                .hold_with(rows, None, cancel.clone(), record);
            if let Some(r) = reason {
                cancel.cancel(r);
            }
            drop(held);
            assert_eq!(*seen.lock().unwrap(), [expected]);
            assert_eq!(p.running.load(Ordering::SeqCst), 0);
        }

        // The deadline reports a timeout.
        let (seen, record) = recorder();
        let rows: RowStream = Box::pin(futures::stream::pending());
        let deadline = tokio::time::Instant::now() + Duration::from_millis(10);
        let mut held =
            p.admit()
                .await
                .unwrap()
                .hold_with(rows, Some(deadline), Arc::default(), record);
        assert_eq!(
            held.next().await.unwrap().unwrap_err().code,
            ErrorCode::QueryCancelled
        );
        drop(held);
        assert_eq!(*seen.lock().unwrap(), [TIMEOUT]);

        // Read to the end, or ended by an error: said once, as such.
        let (seen, record) = recorder();
        let two: RowStream = Box::pin(futures::stream::iter([Ok(one_row()), Ok(one_row())]));
        let held = p
            .admit()
            .await
            .unwrap()
            .hold_with(two, None, Arc::default(), record);
        assert_eq!(held.collect::<Vec<_>>().await.len(), 2);
        let (failed_seen, record) = recorder();
        let failing: RowStream = Box::pin(futures::stream::iter([
            Err(LakeSpaceError::new(
                ErrorCode::DivisionByZero,
                "division by zero",
            )),
            Ok(one_row()),
        ]));
        let mut held = p
            .admit()
            .await
            .unwrap()
            .hold_with(failing, None, Arc::default(), record);
        assert!(held.next().await.unwrap().is_err());
        assert!(held.next().await.is_none(), "an error ends the rows");
        drop(held);
        assert_eq!(*seen.lock().unwrap(), ["done"]);
        assert_eq!(*failed_seen.lock().unwrap(), ["failed"]);
        assert_eq!(p.running.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn users_have_their_pool_and_metrics_name_every_pool() {
        let etl = PoolConfig {
            name: "etl".into(),
            max_concurrent: 1,
            queue_len: 0,
            ..builtin_default()
        };
        let pools = Pools::new(
            &[builtin_default(), etl],
            [("loader".to_owned(), "etl".to_owned())],
        )
        .unwrap();
        assert_eq!(pools.of("loader").name, "etl");
        assert_eq!(pools.of("anyone").name, DEFAULT_POOL);
        assert!(
            Pools::new(
                &[PoolConfig {
                    name: "etl".into(),
                    ..builtin_default()
                }],
                []
            )
            .is_err()
        );
        let _held = pools.of("loader").admit().await.unwrap();
        assert!(pools.of("loader").admit().await.is_err());
        let mut out = String::new();
        pools.render(&mut out);
        for line in [
            "# TYPE lakespace_gateway_pool_running gauge",
            "lakespace_gateway_pool_running{pool=\"etl\"} 1",
            "lakespace_gateway_pool_running{pool=\"default\"} 0",
            "lakespace_gateway_pool_queued{pool=\"etl\"} 0",
            "lakespace_gateway_pool_rejected_total{pool=\"etl\",reason=\"queue_full\"} 1",
            "lakespace_gateway_pool_rejected_total{pool=\"etl\",reason=\"queue_timeout\"} 0",
            "lakespace_gateway_pool_timeouts_total{pool=\"default\"} 0",
            "lakespace_gateway_pool_memory_bytes{pool=\"etl\"} 0",
            "lakespace_gateway_pool_spill_bytes{pool=\"etl\"} 0",
        ] {
            assert!(out.lines().any(|l| l == line), "{line}\n{out}");
        }
    }
}
