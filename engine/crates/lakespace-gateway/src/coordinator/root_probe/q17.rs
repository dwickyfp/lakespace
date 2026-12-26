//! Single-use, test-owned Q17 placement after ordinary local planning.
mod placement;
use super::*;
use datafusion::{catalog::Session, execution::context::QueryPlanner, logical_expr::LogicalPlan};
use placement::{Arm, Pins};

#[derive(Clone, Default)]
struct Gate(Arc<Mutex<Option<(Pins, Arm)>>>);

impl Gate {
    fn install(&self, session: &mut LakeSpaceSession, owner: Weak<Coordinator>) {
        session
            .with_state(|state| {
                let planner = Trial {
                    owner,
                    gate: self.clone(),
                    original: state.query_planner().clone(),
                };
                Ok(SessionStateBuilder::new_from_existing(state)
                    .with_query_planner(Arc::new(planner))
                    .build())
            })
            .expect("local test planner");
    }
    fn arm(&self, c: &Coordinator, pins: Pins, arm: Arm) {
        let mut state = c.probe.0.lock().unwrap();
        assert!(matches!(*state, State::Off));
        assert!(self.0.lock().unwrap().replace((pins, arm)).is_none());
        *state = State::Armed;
    }
}
struct Trial {
    owner: Weak<Coordinator>,
    gate: Gate,
    original: Arc<dyn QueryPlanner + Send + Sync>,
}
impl std::fmt::Debug for Trial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Q17Trial")
    }
}
async fn eligible(c: &Coordinator, id: Uuid, pins: &Pins) -> bool {
    if !c.has_records() || !admitted(c, id) {
        return false;
    }
    let Ok(Some(r)) = c.record(id).await else {
        return false;
    };
    if !placement::authorized(&r, &id.to_string()) {
        return false;
    }
    let Ok(map) = crate::query_history::pinned_sources() else {
        return false;
    };
    map.len()==2 && pins.iter().all(|(uuid,pin)|matches!(map.get(uuid),Some(Some(s)) if s.id==*pin && s.transaction.is_none()))
}

#[async_trait::async_trait]
impl QueryPlanner for Trial {
    async fn create_physical_plan(
        &self,
        p: &LogicalPlan,
        session: &dyn Session,
    ) -> datafusion::error::Result<Arc<dyn ExecutionPlan>> {
        let stock = self.original.create_physical_plan(p, session).await?;
        let Some(c) = self.owner.upgrade() else {
            return Ok(stock);
        };
        let id = match *c.probe.0.lock().unwrap() {
            State::Off => return Ok(stock),
            State::Begun(id) if admitted(&c, id) => Some(id),
            _ => None,
        };
        let request = self.gate.0.lock().unwrap().take();
        if let (Some(id), Some((pins, arm))) = (id, request)
            && eligible(&c, id, &pins).await
            && let Some(root) = placement::select(&stock, &pins, arm)
            && matches!(*c.probe.0.lock().unwrap(),State::Begun(k) if k==id)
            && admitted(&c, id)
        {
            let plan = Capture(self.owner.clone()).optimize(root, &ConfigOptions::default())?;
            if matches!(&*c.probe.0.lock().unwrap(),State::Captured(k,w) if *k==id && w.ptr_eq(&Arc::downgrade(&plan)))
            {
                return Ok(plan);
            }
        }
        *c.probe.0.lock().unwrap() = State::Rejected;
        Ok(stock)
    }
}

#[test]
fn missing_records_never_supply_a_root() {
    on_large_stack(|| async {
        for arm in [Arm::Stock, Arm::Single] {
            let c = Coordinator::without_records();
            let gate = Gate::default();
            let mut s = LakeSpaceSession::new();
            gate.install(&mut s, Arc::downgrade(&c));
            gate.arm(&c, [("a".into(), 1), ("b".into(), 2)], arm);
            let id = Uuid::now_v7();
            let open = c.begin(&super::super::tests::begin(id)).await.unwrap();
            s.set_statement_observer(c.clone());
            s.set_next_query_id(id);
            let rows = STATEMENT
                .scope(
                    (c.clone(), id, open.merge.clone()),
                    s.execute("SELECT 1 AS n"),
                )
                .await
                .unwrap();
            assert_eq!(rows.iter().map(|r| r.num_rows()).sum::<usize>(), 1);
            assert!(gate.0.lock().unwrap().is_none());
            open.finish(Outcome::Succeeded);
            assert!(matches!(*c.probe.0.lock().unwrap(), State::Rejected));
        }
    });
}

mod flight_case;
