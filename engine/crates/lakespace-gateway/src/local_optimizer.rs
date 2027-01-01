//! Pool-specific rules for plans that execute entirely inside the gateway.
use std::sync::Arc;

use datafusion::datasource::source::DataSourceExec;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionConfig;
use lakespace_iceberg::LakeSpaceDistributedIcebergScanExec;

use crate::pools::Pool;

/// Both leaves produce the final projected rows. Keep the scan intact so
/// Iceberg still owns the snapshot, deletes, dynamic filters and decoding.
pub(crate) fn is_read_scan(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<DataSourceExec>().is_some()
        || plan
            .downcast_ref::<LakeSpaceDistributedIcebergScanExec>()
            .is_some_and(|scan| !scan.descriptor().for_write)
}

pub(crate) fn configure(
    pool: &Pool,
    mut builder: SessionStateBuilder,
    config: &mut SessionConfig,
) -> SessionStateBuilder {
    if let Some(limit) = pool.local_query_partitions {
        let target = config.target_partitions().min(limit);
        config.options_mut().execution.target_partitions = target;
    }
    if pool.large_join_filters {
        let options = &mut config.options_mut().optimizer;
        options.hash_join_inlist_pushdown_max_distinct_values = 2048;
        options.hash_join_inlist_pushdown_max_size = 512 * 1024;
    }
    if (pool.early_dimension || pool.local_shared_build)
        && let Some(optimizer) = builder.physical_optimizers()
    {
        crate::anti_build::install(
            &mut optimizer.rules,
            pool.early_dimension,
            pool.local_shared_build,
        );
    }
    if pool.early_dimension {
        builder = builder.with_optimizer_rule(Arc::new(crate::local_joins::EarlyDimension));
    }
    if pool.aggregate_reuse {
        builder = builder.with_optimizer_rule(Arc::new(crate::aggregate_reuse::AggregateReuse {
            immutable_parquet: pool.immutable_parquet_reuse,
        }));
    }
    if pool.grouped_join_filter {
        builder =
            builder.with_physical_optimizer_rule(Arc::new(crate::grouped_filter::GroupedFilter));
    }
    if pool.local_run_sum {
        builder = builder.with_physical_optimizer_rule(Arc::new(crate::run_sum::RunSum));
    }
    if pool.compact_sort_views {
        builder =
            builder.with_physical_optimizer_rule(Arc::new(crate::sort_views::CompactSortViews));
    }
    builder
}
