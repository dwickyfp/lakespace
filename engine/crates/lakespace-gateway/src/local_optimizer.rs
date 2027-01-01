//! Rules for plans that execute entirely inside the gateway. The planner's
//! own rules (`lakespace-sql`) apply to every session; these read the
//! gateway's scan types, so the gateway adds them to sessions without a
//! cluster.
use std::sync::Arc;

use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use lakespace_iceberg::LakeSpaceDistributedIcebergScanExec;

/// Both leaves produce the final projected rows. Keep the scan intact so
/// Iceberg still owns the snapshot, deletes, dynamic filters and decoding.
pub(crate) fn is_read_scan(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<DataSourceExec>().is_some()
        || plan
            .downcast_ref::<LakeSpaceDistributedIcebergScanExec>()
            .is_some_and(|scan| !scan.descriptor().for_write)
}

pub(crate) fn configure(mut builder: SessionStateBuilder) -> SessionStateBuilder {
    if let Some(optimizer) = builder.physical_optimizers() {
        crate::shared_build::install(&mut optimizer.rules);
    }
    builder
        .with_physical_optimizer_rule(Arc::new(crate::grouped_filter::GroupedFilter))
        .with_physical_optimizer_rule(Arc::new(crate::run_sum::RunSum))
}
