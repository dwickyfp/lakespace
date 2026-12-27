//! One-shot, private to a single test coordinator. Only a completed,
//! nonempty local read can supply evidence. No plan survives completion.
#[cfg(feature = "test-q9-observation")]
mod q9;

use super::*;
use crate::merge_receipt::STATEMENT;
use datafusion::config::ConfigOptions;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use lakespace_sql::plan::LakeSpaceSession;
use std::sync::{Mutex, Weak};

#[derive(Default)]
pub(super) struct Probe(Mutex<State>);

#[derive(Default)]
enum State {
    #[default]
    Off,
    Armed,
    Begun(Uuid),
    Captured(Uuid, Weak<dyn ExecutionPlan>),
    Planned(Uuid, Weak<dyn ExecutionPlan>),
    Complete(Uuid, u64),
    Rejected,
}

impl Probe {
    pub(super) fn begin(&self, id: Uuid) {
        let mut state = self.0.lock().unwrap();
        *state = match *state {
            State::Off => return,
            State::Armed => State::Begun(id),
            _ => State::Rejected,
        };
    }

    pub(super) fn planned(&self, owner: &Coordinator, query: &str, plan: &StatementPlan) -> bool {
        let mut state = self.0.lock().unwrap();
        let next = match &*state {
            State::Off => return false,
            State::Captured(id, root)
                if Uuid::parse_str(query) == Ok(*id)
                    && admitted(owner, *id)
                    && root.upgrade().is_some_and(|r| plan.is_same_root(&r))
                    && plan.progress().rows_produced.unwrap_or(0) == 0 =>
            {
                State::Planned(*id, root.clone())
            }
            _ => State::Rejected,
        };
        *state = next;
        matches!(*state, State::Planned(..))
    }

    pub(super) fn finish(&self, id: Uuid, plan: Option<&StatementPlan>, outcome: Outcome) {
        let mut state = self.0.lock().unwrap();
        if matches!(*state, State::Off) {
            return;
        }
        let old = std::mem::replace(&mut *state, State::Rejected);
        if let State::Planned(expected, root) = old
            && id == expected
            && outcome == Outcome::Succeeded
            && let Some(plan) = plan
            && let Some(root) = root.upgrade()
            && plan.is_same_root(&root)
            && let Some(rows) = plan.progress().rows_produced
            && rows > 0
        {
            *state = State::Complete(id, rows);
        }
    }
}

fn admitted(owner: &Coordinator, id: Uuid) -> bool {
    STATEMENT
        .try_with(|(c, query, _)| std::ptr::eq(c.as_ref(), owner) && *query == id)
        .unwrap_or(false)
}

#[derive(Debug)]
struct Capture(Weak<Coordinator>);

impl PhysicalOptimizerRule for Capture {
    fn name(&self) -> &str {
        "test_capture_root"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        if let Some(c) = self.0.upgrade() {
            let mut state = c.probe.0.lock().unwrap();
            *state = match *state {
                State::Begun(id) if admitted(&c, id) => State::Captured(id, Arc::downgrade(&plan)),
                _ => State::Rejected,
            };
        }
        Ok(plan)
    }
}

// Unoptimized DataFusion planning can exceed the default test thread stack.
fn on_large_stack<F: Future<Output = ()>>(body: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(body());
        })
        .unwrap()
        .join()
        .unwrap();
}

// Exercise real planning, execution and Open lifecycle without a query database.
// Only the explicitly armed coordinator retains a plan without a log.
async fn setup() -> (Arc<Coordinator>, Open, LakeSpaceSession) {
    let c = Coordinator::without_records();
    *c.probe.0.lock().unwrap() = State::Armed;
    let id = Uuid::now_v7();
    let open = c.begin(&super::tests::begin(id)).await.unwrap();
    let mut s = LakeSpaceSession::new();
    s.set_statement_observer(c.clone());
    s.set_next_query_id(id);
    s.with_state(|state| {
        Ok(SessionStateBuilder::new_from_existing(state)
            .with_physical_optimizer_rule(Arc::new(Capture(Arc::downgrade(&c))))
            .build())
    })
    .unwrap();
    (c, open, s)
}

#[test]
fn matches_the_local_statement_and_executed_rows() {
    on_large_stack(|| async {
        let (c, open, mut s) = setup().await;
        let id = open.query_id();
        let result = STATEMENT
            .scope(
                (c.clone(), id, open.merge.clone()),
                s.execute("select column1 + 1 from (values (1), (2)) as t(column1)"),
            )
            .await
            .unwrap();
        assert_eq!(result.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
        open.finish(Outcome::Succeeded);
        assert!(matches!(*c.probe.0.lock().unwrap(), State::Complete(key, 2) if key == id));
        assert!(c.live.lock().unwrap().is_empty());
    });
}

#[test]
fn lost_or_unsuccessful_reads_never_count_as_completed() {
    on_large_stack(|| async {
        for (outcome, evict) in [
            (Some(Outcome::Cancelled("cancelled")), false),
            (
                Some(Outcome::Failed(lakespace_sql::ErrorCode::Internal)),
                false,
            ),
            (None, false),
            (Some(Outcome::Succeeded), true),
        ] {
            let (c, open, mut s) = setup().await;
            let id = open.query_id();
            STATEMENT
                .scope(
                    (c.clone(), id, open.merge.clone()),
                    s.execute("select 3 as n"),
                )
                .await
                .unwrap();
            let weak = match &*c.probe.0.lock().unwrap() {
                State::Planned(_, root) => root.clone(),
                _ => panic!("missing local plan"),
            };
            if evict {
                c.live.lock().unwrap().remove(&id);
            }
            match outcome {
                Some(end) => open.finish(end),
                None => drop(open),
            }
            assert!(matches!(*c.probe.0.lock().unwrap(), State::Rejected));
            assert!(c.live.lock().unwrap().is_empty());
            assert!(weak.upgrade().is_none());
        }
    });
}

#[test]
fn unrelated_scope_or_absent_local_execution_is_rejected() {
    on_large_stack(|| async {
        let (c, open, _) = setup().await;
        // Cache hits and remote success have no observed local root.
        open.finish(Outcome::Succeeded);
        assert!(matches!(*c.probe.0.lock().unwrap(), State::Rejected));
        for wrong_owner in [true, false] {
            let (c, open, mut s) = setup().await;
            let scope = if wrong_owner {
                (Coordinator::without_records(), open.query_id())
            } else {
                (c.clone(), Uuid::now_v7())
            };
            STATEMENT
                .scope(
                    (scope.0, scope.1, open.merge.clone()),
                    s.execute("select 1"),
                )
                .await
                .unwrap();
            open.finish(Outcome::Succeeded);
            assert!(matches!(*c.probe.0.lock().unwrap(), State::Rejected));
        }
    });
}

#[test]
fn planning_only_duplicate_and_equal_shape_substitution_are_rejected() {
    on_large_stack(|| async {
        use datafusion::execution::memory_pool::UnboundedMemoryPool;
        use datafusion::physical_plan::empty::EmptyExec;
        use lakespace_sql::plan::progress::TrackedMemory;

        for (duplicate, substitute) in [(false, false), (true, false), (false, true)] {
            let (c, open, _) = setup().await;
            let id = open.query_id();
            STATEMENT
                .scope((c.clone(), id, open.merge.clone()), async {
                    let empty = || -> Arc<dyn ExecutionPlan> {
                        Arc::new(EmptyExec::new(Arc::new(arrow::datatypes::Schema::empty())))
                    };
                    let capture = Capture(Arc::downgrade(&c));
                    let root = capture
                        .optimize(empty(), &ConfigOptions::default())
                        .unwrap();
                    if duplicate {
                        capture
                            .optimize(root.clone(), &ConfigOptions::default())
                            .unwrap();
                    }
                    let observed = if substitute { empty() } else { root.clone() };
                    let memory = TrackedMemory::new(Arc::new(UnboundedMemoryPool::default()));
                    c.planned(
                        &id.to_string(),
                        StatementPlan::new(observed, Arc::new(memory)),
                    );
                    assert_eq!(
                        c.live.lock().unwrap().contains_key(&id),
                        !duplicate && !substitute
                    );
                })
                .await;
            open.finish(Outcome::Succeeded);
            assert!(matches!(*c.probe.0.lock().unwrap(), State::Rejected));
        }
    });
}
