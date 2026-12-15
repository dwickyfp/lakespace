//! Where a statement's time goes, added up over the process.
//!
//! A statement that returns rows passes through these stages, each measured
//! on the gateway:
//!
//! - `prepare`: from the request to its result being ready to read: pool
//!   admission, parsing, authorization, catalog loads and planning. The
//!   catalog's own share is the scan counter `catalog_micros`.
//! - `handoff`: from then until the client first asks for the rows (its
//!   `DoGet`).
//! - `first_batch`: from that request to the first batch of rows.
//! - `execute`: the time the plan was producing rows (the stream's lifetime
//!   less `transfer`).
//! - `transfer`: the time between handing a batch on and being asked for the
//!   next one: encoding it, sending it and the client reading it.
//!
//! Counters only grow; a caller measuring one statement reads them before
//! and after it (the gateway's `/metrics`, `lakespace_gateway_statement_stage_micros_total`).

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::Stream;

/// One counter per stage, and the statements measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Statements,
    Prepare,
    Handoff,
    FirstBatch,
    Execute,
    Transfer,
}

impl Stage {
    pub const ALL: [Stage; 6] = [
        Stage::Statements,
        Stage::Prepare,
        Stage::Handoff,
        Stage::FirstBatch,
        Stage::Execute,
        Stage::Transfer,
    ];

    pub fn label(self) -> &'static str {
        match self {
            Stage::Statements => "statements",
            Stage::Prepare => "prepare",
            Stage::Handoff => "handoff",
            Stage::FirstBatch => "first_batch",
            Stage::Execute => "execute",
            Stage::Transfer => "transfer",
        }
    }
}

static TOTALS: [AtomicU64; Stage::ALL.len()] = [const { AtomicU64::new(0) }; Stage::ALL.len()];

fn add(stage: Stage, n: u64) {
    TOTALS[stage as usize].fetch_add(n, Ordering::Relaxed);
}

fn add_time(stage: Stage, time: Duration) {
    add(stage, time.as_micros() as u64);
}

/// Every stage with its label and total (microseconds; a count for
/// `statements`), in a fixed order.
///
/// After them come the parts of `prepare`: `prepare_session` (the session's
/// SQL state for the statement) here, and the query parts the SQL crate
/// measures (`prepare_parse`, `prepare_logical`, `prepare_govern`,
/// `prepare_physical`; [`lakespace_sql::prepare_timing`]).
pub fn snapshot() -> Vec<(&'static str, u64)> {
    let mut all: Vec<(&'static str, u64)> = Stage::ALL
        .iter()
        .map(|s| (s.label(), TOTALS[*s as usize].load(Ordering::Relaxed)))
        .collect();
    all.push(("prepare_session", SESSION.load(Ordering::Relaxed)));
    all.extend(
        lakespace_sql::prepare_timing::snapshot()
            .into_iter()
            .map(|(label, n)| (prepare_label(label), n)),
    );
    all
}

fn prepare_label(part: &str) -> &'static str {
    match part {
        "parse" => "prepare_parse",
        "logical" => "prepare_logical",
        "govern" => "prepare_govern",
        "physical" => "prepare_physical",
        _ => "prepare_other",
    }
}

static SESSION: AtomicU64 = AtomicU64::new(0);

/// Records the time since `started` spent getting the session's SQL state.
pub fn session_ready(started: Instant) {
    SESSION.fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
}

/// Records a statement's preparation, which took since `started`.
pub fn prepared(started: Instant) {
    add(Stage::Statements, 1);
    add_time(Stage::Prepare, started.elapsed());
}

/// A statement's rows, timed as they are read. The times are recorded when
/// the stream ends or is dropped.
pub struct Timed<S> {
    inner: S,
    ready_at: Instant,
    first_poll: Option<Instant>,
    first_batch: bool,
    /// When the last batch was handed on, until the next poll.
    handed_at: Option<Instant>,
    transfer: Duration,
    recorded: bool,
}

impl<S> Timed<S> {
    /// `inner` became ready to read now.
    pub fn new(inner: S) -> Self {
        Timed {
            inner,
            ready_at: Instant::now(),
            first_poll: None,
            first_batch: false,
            handed_at: None,
            transfer: Duration::ZERO,
            recorded: false,
        }
    }

    fn record(&mut self) {
        if self.recorded {
            return;
        }
        self.recorded = true;
        let Some(first_poll) = self.first_poll else {
            return;
        };
        let now = Instant::now();
        if let Some(handed) = self.handed_at.take() {
            self.transfer += now - handed;
        }
        add_time(Stage::Transfer, self.transfer);
        add_time(
            Stage::Execute,
            (now - first_poll).saturating_sub(self.transfer),
        );
    }
}

impl<S, T, E> Stream for Timed<S>
where
    S: Stream<Item = Result<T, E>> + Unpin,
{
    type Item = Result<T, E>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let now = Instant::now();
        let first_poll = match self.first_poll {
            Some(at) => at,
            None => {
                add_time(Stage::Handoff, now - self.ready_at);
                self.first_poll = Some(now);
                now
            }
        };
        if let Some(handed) = self.handed_at.take() {
            self.transfer += now - handed;
        }
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        match &polled {
            Poll::Ready(Some(Ok(_))) => {
                let at = Instant::now();
                if !self.first_batch {
                    self.first_batch = true;
                    add_time(Stage::FirstBatch, at - first_poll);
                }
                self.handed_at = Some(at);
            }
            Poll::Ready(Some(Err(_))) | Poll::Ready(None) => self.record(),
            Poll::Pending => {}
        }
        polled
    }
}

impl<S> Drop for Timed<S> {
    fn drop(&mut self) {
        self.record();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use futures::stream;

    fn total(label: &str) -> u64 {
        snapshot()
            .into_iter()
            .find(|(l, _)| *l == label)
            .map(|(_, n)| n)
            .unwrap()
    }

    #[tokio::test]
    async fn a_read_stream_records_its_stages_once() {
        let before: Vec<u64> = snapshot().into_iter().map(|(_, n)| n).collect();
        prepared(Instant::now() - Duration::from_millis(5));
        let rows = stream::iter(vec![Ok::<_, ()>(1), Ok(2)]);
        let mut timed = Timed::new(rows);
        std::thread::sleep(Duration::from_millis(3));
        assert_eq!(timed.next().await, Some(Ok(1)));
        // The consumer holds the batch: transfer time.
        std::thread::sleep(Duration::from_millis(4));
        assert_eq!(timed.next().await, Some(Ok(2)));
        assert_eq!(timed.next().await, None);
        drop(timed);
        let after: Vec<u64> = snapshot().into_iter().map(|(_, n)| n).collect();
        let delta = |i: usize| after[i] - before[i];
        assert!(delta(0) >= 1, "statements");
        assert!(delta(1) >= 5_000, "prepare {}", delta(1));
        assert!(delta(2) >= 3_000, "handoff {}", delta(2));
        assert!(delta(5) >= 4_000, "transfer {}", delta(5));
        assert!(total("execute") >= delta(4));
    }
}
