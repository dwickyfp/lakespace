//! A single local query's planning budget. Scope only the admitted future:
//! cancelling it, or polling another session, cannot change session settings.
use datafusion::prelude::{DataFrame, SessionConfig};
use std::num::NonZeroUsize;

tokio::task_local! {
    static CURRENT: LocalReadBudget;
}

/// Cap for local query execution, supplied by the owning workload pool.
#[derive(Debug, Clone, Copy)]
pub struct LocalReadBudget {
    pub partitions: NonZeroUsize,
    pub sort_spill_reservation_bytes: usize,
}

impl LocalReadBudget {
    pub async fn scope<F: Future>(self, work: F) -> F::Output {
        CURRENT.scope(self, work).await
    }

    fn apply(self, config: &mut SessionConfig) {
        let limit = self.partitions.get();
        if limit < config.target_partitions() {
            let execution = &mut config.options_mut().execution;
            execution.target_partitions = limit;
            execution.sort_spill_reservation_bytes = self.sort_spill_reservation_bytes;
        }
    }
}

impl super::LakeSpaceSession {
    fn local_budget(&self) -> Option<LocalReadBudget> {
        if self.cluster.is_some() || self.in_transaction() {
            return None;
        }
        CURRENT.try_with(|b| *b).ok()
    }

    // Use exactly the same settings for pinning and physical plan reuse
    // as for the execution frame. A cached plan fixes repartitioning.
    pub(super) fn read_config(&self) -> SessionConfig {
        let mut config = self.ctx.copied_config();
        if let Some(budget) = self.local_budget() {
            budget.apply(&mut config);
        }
        config
    }

    pub(super) fn budget_frame(&self, frame: DataFrame) -> DataFrame {
        let Some(budget) = self.local_budget() else {
            return frame;
        };
        let (mut state, plan) = frame.into_parts();
        budget.apply(state.config_mut());
        DataFrame::new(state, plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn budget() -> LocalReadBudget {
        LocalReadBudget {
            partitions: NonZeroUsize::new(2).unwrap(),
            sort_spill_reservation_bytes: 123456,
        }
    }

    #[tokio::test]
    async fn statement_budget_does_not_bleed_between_polls() {
        let original = SessionConfig::new().with_target_partitions(4);
        let mut cfg = original.clone();
        let mut smaller = original.clone().with_target_partitions(1);
        let ((), ()) = tokio::join!(
            budget().scope(async {
                tokio::task::yield_now().await;
                CURRENT.with(|b| b.apply(&mut cfg));
                CURRENT.with(|b| b.apply(&mut smaller));
            }),
            async {
                assert!(CURRENT.try_with(|_| ()).is_err());
            }
        );
        assert!(CURRENT.try_with(|_| ()).is_err());
        assert_eq!(cfg.target_partitions(), 2);
        assert_eq!(cfg.options().execution.sort_spill_reservation_bytes, 123456);
        assert_eq!(original.target_partitions(), 4);
        assert_eq!(smaller.target_partitions(), 1);
        assert_eq!(
            smaller.options().execution.sort_spill_reservation_bytes,
            original.options().execution.sort_spill_reservation_bytes
        );
    }
}
