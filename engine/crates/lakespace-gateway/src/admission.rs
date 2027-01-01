//! Optional per-statement admission. Class shares are scheduling hints only.
//! Every class uses the same pool, identity, deadline and memory accounting.
use datafusion::sql::sqlparser::ast::{
    Expr, GroupByExpr, Query, Select, TableFactor, Visit, Visitor,
};
use lakespace_sql::ast::{ParsedStatement, Statement};
use std::collections::{VecDeque, hash_map::RandomState};
use std::hash::BuildHasher;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

const AGE: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum Class {
    Interactive,
    #[default]
    Analytical,
    Heavy,
}

impl Class {
    pub(crate) const ALL: [Self; 3] = [Self::Interactive, Self::Analytical, Self::Heavy];

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Analytical => "analytical",
            Self::Heavy => "heavy",
        }
    }
}

#[derive(Default)]
struct Shape {
    tables: usize,
    queries: usize,
    simple_aggregate: bool,
    complex: bool,
}

impl Visitor for Shape {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        self.queries += 1;
        self.complex |= query.order_by.is_some() || query.with.is_some();
        ControlFlow::Continue(())
    }

    fn pre_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        self.complex |= select.distinct.is_some()
            || select.having.is_some()
            || !matches!(
                &select.group_by,
                GroupByExpr::Expressions(keys, opts) if keys.is_empty() && opts.is_empty()
            );
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table: &TableFactor) -> ControlFlow<()> {
        self.tables += 1;
        self.complex |= !matches!(table, TableFactor::Table { args: None, .. });
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        if !self.complex
            && let Expr::Function(f) = expr
        {
            // Only unqualified, unquoted names are eligible for the short queue.
            if f.over.is_none()
                && let [part] = f.name.0.as_slice()
                && let Some(name) = part.as_ident()
                && name.quote_style.is_none()
                && ["COUNT", "SUM", "MIN", "MAX", "AVG"]
                    .iter()
                    .any(|n| name.value.eq_ignore_ascii_case(n))
            {
                self.simple_aggregate = true;
            } else {
                self.complex = true;
            }
        }
        ControlFlow::Continue(())
    }
}

fn classify(parsed: Option<&ParsedStatement>) -> Class {
    let Some(Statement::Query(query)) = parsed.map(|p| &p.statement) else {
        return Class::Analytical;
    };
    let mut shape = Shape::default();
    let _ = query.visit(&mut shape);
    if shape.tables >= 5 || (shape.queries > 1 && shape.tables >= 3) {
        Class::Heavy
    } else if shape.queries == 1 && shape.tables == 1 && !shape.complex && shape.simple_aggregate {
        Class::Interactive
    } else {
        Class::Analytical
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Request {
    pub(crate) class: Class,
    key: Option<u64>,
}

/// A sample of this pool's own shared resources. Never reads another pool
/// or attempts to change the configured memory and spill limits.
#[derive(Clone, Copy, Default, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(crate) enum Pressure {
    #[default]
    Low,
    Elevated,
    High,
}

impl Pressure {
    pub(crate) fn sample(held: usize, memory: usize, spill: u64, disk: u64) -> Self {
        // Use the smaller of the pool's spill quota and memory-relative
        // thresholds. A large disk quota shouldn't mask sustained spilling.
        let spilling =
            |bytes: usize, quota: u64| disk > 0 && spill > 0 && spill >= (bytes as u64).min(quota);
        if held >= memory - memory / 5 || spilling(memory / 6, disk - disk / 4) {
            Self::High
        } else if held >= memory - memory / 3 || spilling(memory / 10, disk / 2) {
            Self::Elevated
        } else {
            Self::Low
        }
    }
}

#[derive(Default)]
struct Adaptive {
    pressure: Pressure,
    // When enabled, react to demand before a slow interactive stream ends.
    early: Option<Pressure>,
    // Short bounded feedback loop. Repeated slow interactive requests reduce the
    // background target. Idle resets it.
    delays: u8,
    // Only a second expensive, uncontended sample demotes a statement.
    suspects: VecDeque<u64>,
}

fn remember(keys: &mut VecDeque<u64>, key: u64) {
    if keys.len() == 256 {
        keys.pop_front();
    }
    keys.push_back(key);
}

pub(crate) struct Scheduler {
    sample: Option<Box<dyn Fn() -> Pressure + Send + Sync>>,
    state: Mutex<State>,
    hasher: RandomState,
}

struct Waiter {
    id: u64,
    since: Instant,
    grant: oneshot::Sender<()>,
}

struct State {
    shares: [usize; 3],
    active: [usize; 3],
    max_interactive: Option<usize>,
    single_partition_background: bool,
    queues: [VecDeque<Waiter>; 3],
    next: u64,
    turn: usize,
    slow: VecDeque<u64>,
    adaptive: Option<Adaptive>,
}

impl State {
    fn refresh(&mut self, pressure: Pressure) {
        if let Some(a) = &mut self.adaptive {
            a.pressure = pressure;
            if self.active == [0; 3] && self.queues.iter().all(VecDeque::is_empty) {
                a.delays = 0;
            }
        }
    }

    fn interactive_share(&self) -> usize {
        self.max_interactive
            .map_or(self.shares[0], |limit| limit.min(self.shares[0]))
    }

    // A cap below the original interactive share must not strand the
    // difference. A cap above it still permits borrowing, subject to the
    // two protected background grants and the original pool capacity.
    fn background_capacity(&self) -> usize {
        self.shares.iter().sum::<usize>() - self.interactive_share()
    }

    fn update_demand(&mut self, released: bool) {
        let interactive_share = self.interactive_share();
        let Some(Adaptive {
            early: Some(level),
            pressure,
            delays,
            ..
        }) = &mut self.adaptive
        else {
            return;
        };
        let waiting = self.queues[0].front();
        // Half of the slow-stream threshold leaves time to run the query.
        let demand = if waiting.is_some_and(|w| w.since.elapsed() >= Duration::from_millis(500)) {
            Pressure::High
        } else if waiting.is_some()
            || self.active[0] >= interactive_share
            || (self.active[0] > 0 && *delays >= 2)
        {
            Pressure::Elevated
        } else {
            Pressure::Low
        };
        let next = demand.max(*pressure);
        // Lower the pressure by at most one band per released grant. A flood
        // of new arrivals or cancelled waiters cannot re-open the pool.
        if next >= *level || self.active == [0; 3] {
            *level = next;
        } else if released {
            *level = match *level {
                Pressure::High => Pressure::Elevated,
                Pressure::Elevated | Pressure::Low => Pressure::Low,
            };
        }
    }

    /// A target for future admissions. Active grants are never revoked.
    fn background_limit(&self) -> Option<usize> {
        let a = self.adaptive.as_ref()?;
        // Protect a burst if short reads have borrowed slots, or if a
        // capped reader has to wait. Keep one grant per background class,
        // and let the normal age rule win once a waiter is old enough.
        // This only affects new grants. A grant already sent is irrevocable.
        if a.early.is_some()
            && (self.active[0] > self.shares[0]
                || (self.max_interactive.is_some() && !self.queues[0].is_empty()))
            && !self.queues[1..]
                .iter()
                .any(|q| q.front().is_some_and(|w| w.since.elapsed() >= AGE))
        {
            return Some(2);
        }
        let normal = self.background_capacity();
        let pressure = if let Some(level) = a.early {
            level
        } else if a.delays >= 2 {
            a.pressure.max(Pressure::Elevated)
        } else {
            a.pressure
        };
        Some(match pressure {
            Pressure::Low => normal,
            Pressure::Elevated => (normal * 3 / 4).max(2),
            Pressure::High => (normal / 2).max(2),
        })
    }

    fn observe(&mut self, key: u64, elapsed: Duration) {
        let expensive = elapsed >= Duration::from_secs(2);
        if let Some(a) = &mut self.adaptive {
            if elapsed >= Duration::from_secs(1) {
                a.delays = (a.delays + 1).min(4);
            } else {
                a.delays = a.delays.saturating_sub(1);
            }
            // Never learn a statement's intrinsic cost from a busy pool.
            if a.pressure != Pressure::Low || self.active.iter().sum::<usize>() > 0 {
                return;
            }
            let previous = a.suspects.iter().position(|&k| k == key);
            if let Some(pos) = previous {
                a.suspects.remove(pos);
            } else if expensive {
                remember(&mut a.suspects, key);
                return;
            }
        }
        if expensive && !self.slow.contains(&key) {
            remember(&mut self.slow, key);
        }
    }

    // Protect at least one slot per class, even during pressure. With
    // adaptation, reserve the interactive share and let analytical and
    // heavy lend each other spare capacity up to the current target.
    fn available(&self, i: usize) -> bool {
        // Both direct arrivals and dispatcher notifications pass this
        // check under the same lock. No extra semaphore or second queue.
        if i == 0
            && self
                .max_interactive
                .is_some_and(|limit| self.active[0] >= limit)
        {
            return false;
        }
        if i != 0
            && let Some(limit) = self.background_limit()
        {
            if !self.queues[0].is_empty()
                && self.active[i] >= self.shares[i]
                && self.adaptive.as_ref().is_some_and(|a| a.early.is_some())
            {
                return false;
            }
            let background = self.active[1].max(1) + self.active[2].max(1);
            let busy = self.active[0].saturating_sub(self.interactive_share());
            return self.active[i] == 0
                || (background < limit && background + busy < self.background_capacity());
        }
        let used: usize = self.active.iter().map(|n| (*n).max(1)).sum();
        let capacity: usize = self.shares.iter().sum();
        self.active[i] == 0 || (used < capacity && (i == 0 || self.active[i] <= self.shares[i]))
    }

    fn choose(&mut self) -> Option<usize> {
        // Eligibility is stable under the queue lock for this one grant.
        let eligible: [bool; 3] =
            std::array::from_fn(|i| !self.queues[i].is_empty() && self.available(i));
        if !eligible.contains(&true) {
            return None;
        }
        if self.adaptive.is_some() {
            if eligible[0] && self.active[0] < self.shares[0] {
                return Some(0);
            }
            // A shrinking target can put *both* classes below their
            // nominal shares. Age wins before lending in either direction.
            if let Some(oldest) = (1..3)
                .filter(|&i| eligible[i] && self.queues[i][0].since.elapsed() >= AGE)
                .min_by_key(|&i| self.queues[i][0].since)
            {
                return Some(oldest);
            }
        }
        let owner = (0..3).any(|i| eligible[i] && self.active[i] < self.shares[i]);
        let ready = |i: usize| eligible[i] && (!owner || self.active[i] < self.shares[i]);
        if let Some(i) = (0..3)
            .filter(|&i| ready(i) && self.queues[i][0].since.elapsed() >= AGE)
            .min_by_key(|&i| self.queues[i][0].since)
        {
            return Some(i);
        }
        const ORDER: [usize; 6] = [0, 1, 0, 2, 0, 1];
        let pos = (0..ORDER.len())
            .map(|n| (self.turn + n) % ORDER.len())
            .find(|&p| ready(ORDER[p]))?;
        self.turn = (pos + 1) % ORDER.len();
        Some(ORDER[pos])
    }

    fn dispatch(&mut self) {
        while let Some(i) = self.choose() {
            let waiter = self.queues[i]
                .pop_front()
                .expect("chosen queue is nonempty");
            self.active[i] += 1;
            // Ticket drop balances this grant even on cancellation racing send.
            let _ = waiter.grant.send(());
        }
    }
}

pub(crate) enum Refusal {
    Full,
    Timeout,
    Closed,
}

impl Refusal {
    pub(crate) fn reason(&self) -> &'static str {
        match self {
            Self::Full => "queue_full",
            Self::Timeout => "queue_timeout",
            Self::Closed => "queue_closed",
        }
    }
}

impl Scheduler {
    pub(crate) fn new(shares: [u32; 3]) -> Self {
        Self {
            sample: None,
            hasher: RandomState::new(),
            state: Mutex::new(State {
                shares: shares.map(|x| x as usize),
                active: [0; 3],
                max_interactive: None,
                single_partition_background: false,
                queues: Default::default(),
                next: 0,
                turn: 0,
                slow: VecDeque::new(),
                adaptive: None,
            }),
        }
    }
    pub(crate) fn adaptive(
        shares: [u32; 3],
        sample: impl Fn() -> Pressure + Send + Sync + 'static,
    ) -> Self {
        let mut scheduler = Self::new(shares);
        scheduler.sample = Some(Box::new(sample));
        scheduler.lock().adaptive = Some(Adaptive::default());
        scheduler
    }

    pub(crate) fn adaptive_early(
        shares: [u32; 3],
        sample: impl Fn() -> Pressure + Send + Sync + 'static,
    ) -> Self {
        let scheduler = Self::adaptive(shares, sample);
        if let Some(a) = &mut scheduler.lock().adaptive {
            a.early = Some(Pressure::Low);
        }
        scheduler
    }

    /// Limits are fixed before the pool publishes the scheduler.
    pub(crate) fn with_limits(
        self,
        max_interactive: Option<u32>,
        single_partition_background: bool,
    ) -> Self {
        {
            let mut state = self.lock();
            state.max_interactive = max_interactive.map(|n| n as usize);
            state.single_partition_background = single_partition_background;
        }
        self
    }

    /// Active grants include notified waiters that have yet to resume.
    /// Counts and oldest wait in microseconds come from one locked sample.
    pub(crate) fn snapshot(&self) -> ([usize; 3], [usize; 3], [u64; 3]) {
        let state = self.lock();
        let now = Instant::now();
        let queued = state.queues.each_ref().map(VecDeque::len);
        let ages = state.queues.each_ref().map(|q| {
            q.front()
                .map_or(0, |w| now.duration_since(w.since).as_micros() as u64)
        });
        (state.active, queued, ages)
    }

    pub(crate) fn background_limit(&self) -> Option<usize> {
        self.lock().background_limit()
    }

    // The runtime may take locks of its own. Sample outside the queue lock.
    fn pressure(&self) -> Pressure {
        self.sample.as_ref().map(|f| f()).unwrap_or_default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub(crate) fn request(
        &self,
        parsed: Option<&ParsedStatement>,
        user: &str,
        role: &str,
        sql: &str,
    ) -> Request {
        let mut class = classify(parsed);
        // Keep only process-local hashes, bounded to the last 256 slow reads.
        let key = (class == Class::Interactive).then(|| self.hasher.hash_one((user, role, sql)));
        if key.is_some_and(|k| self.lock().slow.contains(&k)) {
            class = Class::Analytical;
        }
        Request { class, key }
    }
    pub(crate) async fn acquire(
        self: &Arc<Self>,
        request: Request,
        limit: usize,
        timeout: Duration,
    ) -> Result<Ticket, Refusal> {
        let i = request.class as usize;
        let pressure = self.pressure();
        let (mut ticket, waiting) = {
            let mut state = self.lock();
            if state.adaptive.is_some() {
                state.refresh(pressure);
                state.update_demand(false);
                // On recovery, queued work precedes a new arrival.
                state.dispatch();
            }
            let immediate = state.queues[i].is_empty() && state.available(i);
            if !immediate && state.queues.iter().map(VecDeque::len).sum::<usize>() >= limit {
                return Err(Refusal::Full);
            }
            let id = state.next;
            state.next = state.next.wrapping_add(1);
            let waiting = if immediate {
                state.active[i] += 1;
                None
            } else {
                let (grant, rx) = oneshot::channel();
                state.queues[i].push_back(Waiter {
                    id,
                    since: Instant::now(),
                    grant,
                });
                Some(rx)
            };
            if i == 0 {
                state.update_demand(false);
            }
            (
                Ticket {
                    scheduler: self.clone(),
                    request,
                    id,
                    started: None,
                },
                waiting,
            )
        };
        if let Some(rx) = waiting
            && !matches!(tokio::time::timeout(timeout, rx).await, Ok(Ok(())))
        {
            return Err(Refusal::Timeout);
        }
        ticket.started = Some(Instant::now());
        Ok(ticket)
    }
}

/// Owns either one queued entry or one granted slot. Dropping an acquire
/// future, even just after notification, must release exactly one of them.
pub(crate) struct Ticket {
    scheduler: Arc<Scheduler>,
    request: Request,
    id: u64,
    started: Option<Instant>,
}

impl Ticket {
    pub(crate) fn class(&self) -> Class {
        self.request.class
    }

    /// The caller samples once before planning. This ticket already counts
    /// towards the active total, including when it just left the queue.
    pub(crate) fn target_partitions(&self, cpus: usize, normal: usize) -> usize {
        let state = self.scheduler.lock();
        let cpus = cpus.max(1);
        let busy = state.active.iter().sum::<usize>() >= cpus
            || state.queues.iter().any(|q| !q.is_empty());
        if self.request.class == Class::Interactive {
            // One parallel scan per reader rapidly exceeds the available
            // CPUs during fan-out. Budget only the new scan, never reduce
            // an existing grant or increase an administrator's limit.
            let readers = state.active[0];
            if readers > 1 {
                return normal.min((cpus / readers).max(1));
            }
            if state.active[1] + state.active[2] == 0 {
                return normal;
            }
        } else if state.single_partition_background
            && state.active[1] + state.active[2] >= cpus.max(2)
        {
            // Only the newly planned background read is narrowed. Avoid
            // serializing a lone reader and leave dashboard scans alone.
            return normal.min(1);
        }
        if busy { normal.min(2) } else { normal }
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        let pressure = self.scheduler.pressure();
        let mut state = self.scheduler.lock();
        state.refresh(pressure);
        let i = self.request.class as usize;
        // Only a cancelled acquisition can still be queued. Dispatch may
        // already have removed it and counted its grant before the wakeup.
        let released = if self.started.is_none()
            && let Some(pos) = state.queues[i].iter().position(|w| w.id == self.id)
        {
            state.queues[i].remove(pos);
            false
        } else {
            state.active[i] -= 1;
            if let (Some(key), Some(start)) = (self.request.key, self.started)
                && self.request.class == Class::Interactive
            {
                state.observe(key, start.elapsed());
            }
            true
        };
        state.update_demand(released);
        state.dispatch();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::poll;
    use lakespace_sql::parser::LakeSpaceParser;

    const WAIT: Duration = Duration::from_secs(1);
    fn request(class: Class) -> Request {
        Request { class, key: None }
    }

    #[test]
    fn one_user_can_issue_all_classes() {
        let scheduler = Scheduler::new([2, 2, 2]);
        for (sql, expected) in [
            (
                "SELECT count(*), sum(total) FROM sales WHERE year_id=2026",
                Class::Interactive,
            ),
            ("SELECT sum(x) OVER () FROM t", Class::Analytical),
            ("SELECT x, count(*) FROM t GROUP BY x", Class::Analytical),
            (
                "SELECT * FROM t WHERE x IN (SELECT y FROM b JOIN c ON b.z=c.z)",
                Class::Heavy,
            ),
            ("SELECT * FROM a JOIN b ON a.x=b.x", Class::Analytical),
        ] {
            let stmt = LakeSpaceParser::new().parse_one(sql).unwrap();
            assert_eq!(
                scheduler.request(Some(&stmt), "same", "r", sql).class,
                expected,
                "{sql}"
            );
        }
        assert_eq!(classify(None), Class::Analytical);
    }

    #[tokio::test]
    async fn waiters_release_before_and_after_grant() {
        let s = Arc::new(Scheduler::new([1, 1, 1]));
        let req = request(Class::Heavy);
        let first = s.acquire(req, 0, WAIT).await.ok().unwrap();
        let mut queued = Box::pin(s.acquire(req, 1, WAIT));
        assert!(poll!(&mut queued).is_pending());
        assert!(matches!(s.acquire(req, 1, WAIT).await, Err(Refusal::Full)));
        drop(queued);
        let mut next = Box::pin(s.acquire(req, 1, WAIT));
        assert!(poll!(&mut next).is_pending());
        drop(first);
        drop(next);
        assert_eq!(s.lock().active, [0; 3]);
        assert!(s.acquire(req, 0, WAIT).await.is_ok());
    }

    #[tokio::test]
    async fn fifo_and_timeout_leave_no_orphans() {
        let s = Arc::new(Scheduler::new([1, 1, 1]));
        let req = request(Class::Analytical);
        let first = s.acquire(req, 0, WAIT).await.ok().unwrap();
        assert!(matches!(
            s.acquire(req, 1, Duration::from_millis(1)).await,
            Err(Refusal::Timeout)
        ));
        let mut a = Box::pin(s.acquire(req, 2, WAIT));
        let mut b = Box::pin(s.acquire(req, 2, WAIT));
        assert!(poll!(&mut a).is_pending());
        assert!(poll!(&mut b).is_pending());
        drop(first);
        assert!(poll!(&mut b).is_pending());
        drop(a.await.ok().unwrap());
        drop(b.await.ok().unwrap());
        assert_eq!(s.lock().active, [0; 3]);
    }

    #[tokio::test]
    async fn borrowing_keeps_both_other_classes_live() {
        let s = Arc::new(Scheduler::new([2, 2, 2]));
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(
                s.acquire(request(Class::Interactive), 0, WAIT)
                    .await
                    .ok()
                    .unwrap(),
            );
        }
        assert!(matches!(
            s.acquire(request(Class::Interactive), 0, WAIT).await,
            Err(Refusal::Full)
        ));
        for class in [Class::Heavy, Class::Analytical] {
            held.push(s.acquire(request(class), 0, WAIT).await.ok().unwrap());
        }
        assert_eq!(s.lock().active, [4, 1, 1]);
        drop(held);
        assert_eq!(s.lock().active, [0; 3]);
    }

    #[test]
    fn rotation_and_age_apply_within_guarantees() {
        let s = Scheduler::new([3, 3, 2]);
        let mut state = s.lock();
        let now = Instant::now();
        for (i, queue) in state.queues.iter_mut().enumerate() {
            let (grant, _rx) = oneshot::channel();
            queue.push_back(Waiter {
                id: i as u64,
                grant,
                since: now,
            });
        }
        let turns: Vec<_> = (0..6).map(|_| state.choose().unwrap()).collect();
        assert_eq!(turns, [0, 1, 0, 2, 0, 1]);
        state.queues[2][0].since = now - Duration::from_secs(3);
        assert_eq!(state.choose(), Some(2));
        state.active[2] = 2;
        assert_ne!(state.choose(), Some(2));
    }

    #[tokio::test]
    async fn cost_observations_do_not_cross_principals_or_roles() {
        let s = Arc::new(Scheduler::new([1, 1, 1]));
        let sql = "SELECT COUNT(*) FROM events";
        let parsed = LakeSpaceParser::new().parse_one(sql).unwrap();
        let classify = |user: &str, role: &str| s.request(Some(&parsed), user, role, sql);
        let mut ticket = s.acquire(classify("u", "r"), 0, WAIT).await.ok().unwrap();
        ticket.started = Some(Instant::now() - Duration::from_secs(3));
        drop(ticket);
        assert_eq!(classify("u", "r").class.label(), "analytical");
        assert_eq!(classify("u", "other").class, Class::Interactive);
        assert_eq!(classify("v", "r").class, Class::Interactive);
    }

    #[test]
    fn pressure_respects_memory_and_disk_caps() {
        use Pressure::{Elevated, High, Low};
        assert_eq!(Pressure::sample(0, 900, 0, 0), Low);
        assert_eq!(Pressure::sample(599, 900, 0, 100), Low);
        assert_eq!(Pressure::sample(600, 900, 0, 0), Elevated);
        assert_eq!(Pressure::sample(720, 900, 0, 0), High);
        assert_eq!(Pressure::sample(0, 900, 50, 100), Elevated);
        assert_eq!(Pressure::sample(0, 900, 75, 100), High);
        assert_eq!(Pressure::sample(0, 900, 90, u64::MAX), Elevated);
        assert_eq!(Pressure::sample(0, 900, 150, u64::MAX), High);
        assert_eq!(Pressure::sample(0, usize::MAX, 0, 1), Low);
    }

    #[tokio::test]
    async fn adaptive_lending_pressure_and_recovery_preserve_grants_and_order() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let high = Arc::new(AtomicBool::new(false));
        let signal = high.clone();
        let s = Arc::new(Scheduler::adaptive([2, 4, 2], move || {
            if signal.load(Ordering::Relaxed) {
                Pressure::High
            } else {
                Pressure::Low
            }
        }));
        let h = request(Class::Heavy);
        let a = request(Class::Analytical);
        let mut held = Vec::new();
        for _ in 0..5 {
            held.push(s.acquire(h, 0, WAIT).await.ok().unwrap());
        }
        assert!(matches!(s.acquire(h, 0, WAIT).await, Err(Refusal::Full)));
        high.store(true, Ordering::Relaxed);
        let one = s.acquire(a, 0, WAIT).await.ok().unwrap();
        assert_eq!(s.background_limit(), Some(3));
        assert_eq!(s.lock().active, [0, 1, 5]);
        let mut waiting = Box::pin(s.acquire(a, 1, WAIT));
        assert!(poll!(&mut waiting).is_pending());
        assert!(matches!(s.acquire(h, 1, WAIT).await, Err(Refusal::Full)));
        for _ in 0..2 {
            held.push(
                s.acquire(request(Class::Interactive), 0, WAIT)
                    .await
                    .ok()
                    .unwrap(),
            );
        }
        assert_eq!(s.lock().active, [2, 1, 5]);
        drop(held.remove(0));
        assert!(poll!(&mut waiting).is_pending());
        high.store(false, Ordering::Relaxed);
        // A new arrival refreshes capacity, but the older waiter wins.
        assert!(matches!(s.acquire(h, 0, WAIT).await, Err(Refusal::Full)));
        assert_eq!(s.background_limit(), Some(6));
        assert_eq!(s.lock().active, [2, 2, 4]);
        drop(waiting); // cancel just after grant
        drop(one);
        drop(held);
        assert_eq!(s.lock().active, [0; 3]);
        assert!(s.lock().queues.iter().all(VecDeque::is_empty));
    }

    #[test]
    fn adaptive_capacity_protects_all_classes_without_overbooking() {
        let s = Scheduler::adaptive([3, 4, 9], || Pressure::Low);
        let mut state = s.lock();
        for pressure in [Pressure::Low, Pressure::Elevated, Pressure::High] {
            for i in 0usize..=16 {
                for a in 0usize..=16 - i {
                    for h in 0usize..=16 - i - a {
                        state.active = [i, a, h];
                        if state.active.iter().map(|&n| n.max(1)).sum::<usize>() > 16 {
                            continue;
                        }
                        state.refresh(pressure);
                        for j in 0..3 {
                            if state.active[j] == 0 {
                                assert!(state.available(j));
                            }
                            if state.available(j) {
                                let mut after = state.active;
                                after[j] += 1;
                                assert!(after.iter().map(|&n| n.max(1)).sum::<usize>() <= 16);
                                if j > 0 && state.active[j] > 0 {
                                    assert!(
                                        after[1] + after[2] <= state.background_limit().unwrap()
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn latency_feedback_recovers_and_contention_does_not_demote_reads() {
        let s = Scheduler::adaptive([2, 3, 5], || Pressure::Low);
        let mut state = s.lock();
        let lag = Duration::from_secs(3);
        state.active = [0, 1, 1];
        state.observe(123, lag);
        assert_eq!(state.background_limit(), Some(8));
        state.observe(123, lag);
        assert_eq!(state.background_limit(), Some(6));
        assert!(state.slow.is_empty());
        state.observe(123, Duration::from_millis(100));
        assert_eq!(state.background_limit(), Some(8));
        state.active = [0; 3];
        state.refresh(Pressure::Low);
        state.observe(123, lag);
        assert!(state.slow.is_empty());
        state.observe(123, Duration::from_millis(200));
        state.observe(123, lag);
        assert!(state.slow.is_empty());
        state.observe(123, lag);
        assert!(state.slow.contains(&123));
        for key in 1_000..1_500 {
            state.observe(key, lag);
        }
        assert_eq!(state.adaptive.as_ref().unwrap().suspects.len(), 256);
    }

    #[tokio::test]
    async fn adaptive_timeout_releases_exactly_one_entry() {
        let s = Arc::new(Scheduler::adaptive([1, 1, 1], || Pressure::High));
        let h = request(Class::Heavy);
        let held = s.acquire(h, 0, WAIT).await.ok().unwrap();
        assert!(matches!(
            s.acquire(h, 1, Duration::from_millis(1)).await,
            Err(Refusal::Timeout)
        ));
        assert_eq!(s.lock().active, [0, 0, 1]);
        assert!(s.lock().queues.iter().all(VecDeque::is_empty));
        drop(held);
        assert_eq!(s.lock().active, [0; 3]);
    }

    #[tokio::test]
    async fn early_pressure_precedes_stream_completion_and_never_revokes_grants() {
        let s = Arc::new(Scheduler::adaptive_early([3, 4, 9], || Pressure::Low));
        let mut heavy = Vec::new();
        for _ in 0..12 {
            heavy.push(
                s.acquire(request(Class::Heavy), 0, WAIT)
                    .await
                    .ok()
                    .unwrap(),
            );
        }
        assert_eq!(s.background_limit(), Some(13));
        let interactive = request(Class::Interactive);
        let mut readers = Vec::new();
        for _ in 0..3 {
            readers.push(s.acquire(interactive, 0, WAIT).await.ok().unwrap());
        }
        assert_eq!(s.background_limit(), Some(9));
        let mut queued = Box::pin(s.acquire(interactive, 1, WAIT));
        assert!(poll!(&mut queued).is_pending());
        s.lock().queues[0][0].since -= WAIT;
        let last = s
            .acquire(request(Class::Analytical), 1, WAIT)
            .await
            .ok()
            .unwrap();
        assert_eq!(s.background_limit(), Some(6));
        let (active, waiting, ages) = s.snapshot();
        assert_eq!(active, [3, 1, 12]);
        assert_eq!(waiting, [1, 0, 0]);
        assert!(ages[0] >= 1_000_000 && ages[1..] == [0, 0]);
        drop(queued);
        assert_eq!(s.background_limit(), Some(6));
        drop(readers.pop());
        assert_eq!(s.background_limit(), Some(9));
        drop(readers.pop());
        assert_eq!(s.background_limit(), Some(13));
        drop((readers, last, heavy));
        assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
    }

    #[tokio::test]
    async fn early_recovery_dispatches_pending_work_before_new_grants() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let high = Arc::new(AtomicBool::new(true));
        let signal = high.clone();
        let s = Arc::new(Scheduler::adaptive_early([3, 4, 9], move || {
            if signal.load(Ordering::Relaxed) {
                Pressure::High
            } else {
                Pressure::Low
            }
        }));
        let h = request(Class::Heavy);
        let mut held = Vec::new();
        for _ in 0..5 {
            held.push(s.acquire(h, 0, WAIT).await.ok().unwrap());
        }
        let mut queued = Box::pin(s.acquire(h, 1, WAIT));
        assert!(poll!(&mut queued).is_pending());
        high.store(false, Ordering::Relaxed);
        assert!(matches!(s.acquire(h, 1, WAIT).await, Err(Refusal::Full)));
        assert_eq!(s.background_limit(), Some(6));
        drop(held.pop());
        assert_eq!(s.background_limit(), Some(9));
        assert_eq!(s.snapshot(), ([0, 0, 5], [0; 3], [0; 3]));
        drop(queued); // The grant arrived before the receiver resumed.
        assert_eq!(s.snapshot().0, [0, 0, 4]);
        assert_eq!(s.background_limit(), Some(13));
        drop(held);
        assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
    }

    #[test]
    fn queued_read_blocks_lending_but_keeps_aged_background_share() {
        let s = Scheduler::adaptive_early([3, 4, 9], || Pressure::Low);
        let mut state = s.lock();
        state.active = [7, 4, 2];
        let now = Instant::now();
        for (i, queue) in state.queues.iter_mut().enumerate() {
            let (grant, _rx) = oneshot::channel();
            queue.push_back(Waiter {
                id: i as u64,
                grant,
                since: if i == 0 {
                    now
                } else {
                    now - Duration::from_secs(3)
                },
            });
        }
        state.update_demand(false);
        assert!(!state.available(1));
        assert_eq!(state.choose(), Some(2));
        state.queues[0].clear();
        assert!(state.available(1));
    }

    #[tokio::test]
    async fn partition_pressure_counts_the_grant_and_any_class_backlog() {
        let s = Arc::new(Scheduler::adaptive([1, 1, 1], || Pressure::Low));
        let read = request(Class::Interactive);
        let first = s.acquire(read, 0, WAIT).await.ok().unwrap();
        let other = s
            .acquire(request(Class::Heavy), 0, WAIT)
            .await
            .ok()
            .unwrap();
        assert_eq!(s.background_limit(), Some(2));
        assert_eq!(first.target_partitions(4, 4), 4);
        assert_eq!(other.target_partitions(2, 4), 2);
        assert_eq!(other.target_partitions(3, 4), 4);
        let mut queued = Box::pin(s.acquire(read, 1, WAIT));
        assert!(poll!(&mut queued).is_pending());
        assert_eq!(other.target_partitions(3, 4), 2);
        assert_eq!(first.target_partitions(4, 4), 2);
        drop(queued);
        assert_eq!(other.target_partitions(3, 4), 4);
    }

    #[tokio::test]
    async fn concurrent_reads_share_cpu_without_mutating_a_previous_budget() {
        let s = Arc::new(Scheduler::adaptive_early([3, 4, 9], || Pressure::Low));
        let mut live = Vec::new();
        for expected in [4, 2, 1, 1, 1] {
            let t = s
                .acquire(request(Class::Interactive), 0, WAIT)
                .await
                .ok()
                .unwrap();
            assert_eq!(t.target_partitions(4, 4), expected);
            assert_eq!(t.target_partitions(4, 1), 1);
            assert_eq!(t.target_partitions(1, 1), 1);
            live.push(t);
        }
        live.truncate(1);
        assert_eq!(live[0].target_partitions(4, 4), 4);
        drop(live);
        assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
    }

    #[tokio::test]
    async fn a_burst_preserves_minima_and_yields_to_an_aged_waiter() {
        let s = Arc::new(Scheduler::adaptive_early([2, 2, 2], || Pressure::Low));
        let mut live = Vec::new();
        for _ in 0..4 {
            live.push(
                s.acquire(request(Class::Interactive), 0, WAIT)
                    .await
                    .ok()
                    .unwrap(),
            );
        }
        let h = s
            .acquire(request(Class::Heavy), 0, WAIT)
            .await
            .ok()
            .unwrap();
        let a = s
            .acquire(request(Class::Analytical), 0, WAIT)
            .await
            .ok()
            .unwrap();
        assert_eq!(s.background_limit(), Some(2));
        let mut q = Box::pin(s.acquire(request(Class::Heavy), 1, WAIT));
        assert!(poll!(&mut q).is_pending());
        drop(live.pop());
        assert!(poll!(&mut q).is_pending());
        s.lock().queues[2][0].since -= AGE;
        // Refresh on another admission. The existing waiter takes the
        // only free slot before the new arrival.
        assert!(matches!(
            s.acquire(request(Class::Heavy), 0, WAIT).await,
            Err(Refusal::Full)
        ));
        assert_eq!(s.snapshot().0, [3, 1, 2]);
        drop(q);
        drop((live, h, a));
        assert_eq!(s.background_limit(), Some(4));
        assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
    }

    #[tokio::test]
    async fn interactive_limit_covers_direct_and_notified_grants() {
        for cap in [2, 3, 4] {
            let s = Arc::new(
                Scheduler::adaptive_early([3, 4, 9], || Pressure::Low)
                    .with_limits(Some(cap), false),
            );
            let read = request(Class::Interactive);
            let mut running = vec![];
            for _ in 0..cap {
                running.push(s.acquire(read, 0, WAIT).await.ok().unwrap());
            }
            let mut first = Box::pin(s.acquire(read, 1, WAIT));
            let mut next = Box::pin(s.acquire(read, 2, WAIT));
            assert!(poll!(&mut first).is_pending());
            assert!(poll!(&mut next).is_pending());
            assert_eq!(s.background_limit(), Some(2));
            assert!(matches!(s.acquire(read, 2, WAIT).await, Err(Refusal::Full)));
            let small = s
                .acquire(request(Class::Analytical), 0, WAIT)
                .await
                .ok()
                .unwrap();
            let heavy = s
                .acquire(request(Class::Heavy), 0, WAIT)
                .await
                .ok()
                .unwrap();
            drop(running.pop());
            // An unpolled notification already owns the freed slot.
            assert_eq!(s.snapshot().0, [cap as usize, 1, 1]);
            assert_eq!(s.snapshot().1, [1, 0, 0]);
            assert!(poll!(&mut next).is_pending());
            assert!(matches!(s.acquire(read, 0, WAIT).await, Err(Refusal::Full)));
            drop(first);
            let granted = next.await.ok().unwrap();
            assert_eq!(s.snapshot().0, [cap as usize, 1, 1]);
            drop((granted, running, heavy, small));
            assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
        }
    }

    #[tokio::test]
    async fn a_cap_below_the_share_returns_unused_slots_and_preserves_minima() {
        let s =
            Arc::new(Scheduler::adaptive([3, 2, 1], || Pressure::Low).with_limits(Some(1), false));
        assert_eq!(s.background_limit(), Some(5));
        let mut live = vec![];
        for _ in 0..4 {
            live.push(
                s.acquire(request(Class::Analytical), 0, WAIT)
                    .await
                    .ok()
                    .unwrap(),
            );
        }
        assert!(matches!(
            s.acquire(request(Class::Analytical), 0, WAIT).await,
            Err(Refusal::Full)
        ));
        for class in [Class::Heavy, Class::Interactive] {
            live.push(s.acquire(request(class), 0, WAIT).await.ok().unwrap());
        }
        assert_eq!(s.snapshot().0, [1, 4, 1]);
        let read = request(Class::Interactive);
        assert!(matches!(
            s.acquire(read, 1, Duration::from_millis(2)).await,
            Err(Refusal::Timeout)
        ));
        assert_eq!(s.snapshot().1, [0; 3]);
        assert_eq!(s.snapshot().0, [1, 4, 1]);
        drop(live);
        assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
    }

    #[tokio::test]
    async fn capped_burst_relaxes_for_an_aged_background_waiter() {
        let s = Arc::new(
            Scheduler::adaptive_early([3, 2, 2], || Pressure::Low).with_limits(Some(2), false),
        );
        let mut live = vec![];
        for class in [
            Class::Interactive,
            Class::Interactive,
            Class::Analytical,
            Class::Heavy,
        ] {
            live.push(s.acquire(request(class), 0, WAIT).await.ok().unwrap());
        }
        let mut read = Box::pin(s.acquire(request(Class::Interactive), 2, WAIT));
        assert!(poll!(&mut read).is_pending());
        let mut heavy = Box::pin(s.acquire(request(Class::Heavy), 2, WAIT));
        assert!(poll!(&mut heavy).is_pending());
        assert_eq!(s.background_limit(), Some(2));
        {
            let mut state = s.lock();
            state.queues[2][0].since -= AGE;
            state.dispatch();
        }
        let slot = heavy.await.ok().unwrap();
        assert_eq!(s.snapshot().0, [2, 1, 2]);
        assert_eq!(s.snapshot().1, [1, 0, 0]);
        drop((read, slot, live));
        assert_eq!(s.snapshot(), ([0; 3], [0; 3], [0; 3]));
        assert_eq!(s.background_limit(), Some(5));
    }

    #[tokio::test]
    async fn background_width_requires_saturation_and_opt_in() {
        for enabled in [false, true] {
            let s = Arc::new(Scheduler::new([2, 2, 3]).with_limits(None, enabled));
            let mut live = vec![];
            for class in [Class::Heavy, Class::Heavy, Class::Analytical] {
                live.push(s.acquire(request(class), 0, WAIT).await.ok().unwrap());
            }
            let read = s
                .acquire(request(Class::Interactive), 0, WAIT)
                .await
                .ok()
                .unwrap();
            assert_eq!(live[0].target_partitions(4, 4), 2);
            let more = s
                .acquire(request(Class::Heavy), 0, WAIT)
                .await
                .ok()
                .unwrap();
            assert_eq!(more.target_partitions(4, 4), if enabled { 1 } else { 2 });
            assert_eq!(more.target_partitions(4, 1), 1);
            assert_eq!(read.target_partitions(4, 4), 2);
            drop((more, read));
            assert_eq!(live[0].target_partitions(4, 4), 4);
        }
    }

    #[test]
    fn a_new_grant_respects_the_cap_and_never_consumes_another_class_minimum() {
        for cap in 1..=6 {
            let scheduler =
                Scheduler::adaptive([3, 2, 3], || Pressure::Low).with_limits(Some(cap), false);
            let mut state = scheduler.lock();
            for active_reads in 0..=cap as usize {
                for analytical in 0..=8 {
                    for heavy in 0..=8 {
                        state.active = [active_reads, analytical, heavy];
                        let used = state.active.iter().map(|n| (*n).max(1)).sum::<usize>();
                        if used > 8 {
                            continue;
                        }
                        for i in 0..3 {
                            if state.active[i] == 0 {
                                assert!(state.available(i));
                            }
                            if !state.available(i) {
                                continue;
                            }
                            let mut after = state.active;
                            after[i] += 1;
                            assert!(after[0] <= cap as usize);
                            assert!(after.into_iter().map(|n| n.max(1)).sum::<usize>() <= 8);
                        }
                    }
                }
            }
        }
    }
}
