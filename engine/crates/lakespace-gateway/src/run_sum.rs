//! Local partial SUM for adjacent groups. A key can recur in the same
//! partition, in another batch, or in a different partition. DataFusion's
//! final aggregate already has to merge such repeats (including after a
//! spill). No ordering, uniqueness, or file metadata is trusted here.
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    Array, Decimal128Array, Decimal128Builder, Int64Array, Int64Builder, RecordBatch,
};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::functions_aggregate::sum::Sum;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, GroupClusteringMode};
use datafusion::physical_plan::execution_plan::Boundedness;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
};
use futures::TryStreamExt;

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(crate) struct RunSum;

impl PhysicalOptimizerRule for RunSum {
    fn name(&self) -> &str {
        "lakespace_run_sum"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        plan.transform_up(|node| Ok(rewrite(node))).data()
    }
}

fn rewrite(node: Plan) -> Transformed<Plan> {
    let Some(agg) = node.downcast_ref::<AggregateExec>() else {
        return Transformed::no(node);
    };
    let Some(columns) = Columns::for_partial(agg) else {
        return Transformed::no(node);
    };
    let input = agg.input().clone();
    let properties = Arc::new(
        node.properties()
            .as_ref()
            .clone()
            .with_emission_type(input.pipeline_behavior()),
    );
    Transformed::yes(Arc::new(RunSumExec {
        partial: node,
        input,
        columns,
        metrics: ExecutionPlanMetricsSet::new(),
        properties,
    }))
}

#[derive(Debug, Clone, Copy)]
struct Columns {
    key: usize,
    value: usize,
    precision: u8,
    scale: i8,
}

impl Columns {
    fn for_partial(agg: &AggregateExec) -> Option<Self> {
        let ([(key, _)], [sum]) = (agg.group_expr().expr(), agg.aggr_expr()) else {
            return None;
        };
        if *agg.mode() != AggregateMode::Partial
            || !agg.group_expr().is_single()
            || !matches!(agg.group_clustering_mode(), GroupClusteringMode::None)
            || agg.limit_options().is_some()
            || !agg.dynamic_expressions_produced().is_empty()
            || !sum.fun().inner().is::<Sum>()
            || sum.is_distinct()
            || !sum.order_bys().is_empty()
            || agg.filter_expr().iter().any(Option::is_some)
            || !matches!(agg.input().boundedness(), Boundedness::Bounded)
            || !crate::local_optimizer::is_read_scan(agg.input().as_ref())
        {
            return None;
        }
        let args = sum.expressions();
        let [arg] = args.as_slice() else {
            return None;
        };
        let key = key.downcast_ref::<Column>()?.index();
        let value = arg.downcast_ref::<Column>()?.index();
        let input = agg.input().schema();
        let &DataType::Decimal128(p, scale) = input.fields().get(value)?.data_type() else {
            return None;
        };
        // Restrict to DF's single widened nullable state. Ten extra digits
        // cover even the absolute sum of one full bounded run.
        if p == 0
            || p > 28
            || scale < 0
            || scale as u8 > p
            || *input.fields().get(key)?.data_type() != DataType::Int64
        {
            return None;
        }
        let precision = p + 10;
        let output = agg.schema();
        if output.fields().len() != 2
            || *output.field(0).data_type() != DataType::Int64
            || *output.field(1).data_type() != DataType::Decimal128(precision, scale)
            || !output.field(1).is_nullable()
        {
            return None;
        }
        Some(Self {
            key,
            value,
            precision,
            scale,
        })
    }

    fn combine(
        self,
        batch: RecordBatch,
        schema: SchemaRef,
        memory: &MemoryReservation,
    ) -> Result<RecordBatch> {
        let keys = batch
            .column(self.key)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| DataFusionError::Internal("invalid partial group column".into()))?;
        let values = batch
            .column(self.value)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .ok_or_else(|| DataFusionError::Internal("invalid partial sum column".into()))?;
        let n = batch.num_rows();
        // Each input row is already a valid one-row partial state.
        let passthrough = || -> Result<RecordBatch> {
            let widened = values
                .clone()
                .with_precision_and_scale(self.precision, self.scale)?;
            Ok(RecordBatch::try_new(
                schema.clone(),
                vec![batch.column(self.key).clone(), Arc::new(widened)],
            )?)
        };
        if !(2..=(1 << 20)).contains(&n) {
            return passthrough();
        }
        // Size both output buffers by adjacent runs. A null key groups
        // with another null, regardless of the underlying value buffer.
        let changes = if keys.null_count() == 0 {
            keys.values().windows(2).filter(|w| w[0] != w[1]).count()
        } else {
            keys.iter()
                .zip(keys.iter().skip(1))
                .filter(|(a, b)| a != b)
                .count()
        };
        let runs = changes + 1;
        if runs == n {
            return passthrough();
        }
        let scratch = memory.new_empty();
        // Int64 and Decimal128 values, both validity bitmaps and alignment.
        match scratch.try_grow(runs * 26 + 256) {
            Ok(()) => (),
            Err(DataFusionError::ResourcesExhausted(_)) => return passthrough(),
            Err(e) => return Err(e),
        }
        let mut groups = Int64Builder::with_capacity(runs);
        let mut sums = Decimal128Builder::with_capacity(runs)
            .with_data_type(DataType::Decimal128(self.precision, self.scale));
        let mut key = None;
        let mut sum: Option<i128> = None;
        for (i, (next, amount)) in keys.iter().zip(values.iter()).enumerate() {
            if i != 0 && next != key {
                groups.append_option(key);
                sums.append_option(sum.take());
            }
            key = next;
            if let Some(v) = amount {
                sum = Some(sum.unwrap_or_default().checked_add(v).ok_or_else(|| {
                    DataFusionError::Execution("decimal partial sum overflow".into())
                })?);
            }
        }
        groups.append_option(key);
        sums.append_option(sum);
        Ok(RecordBatch::try_new(
            schema,
            vec![Arc::new(groups.finish()), Arc::new(sums.finish())],
        )?)
    }
}

#[derive(Debug)]
struct RunSumExec {
    partial: Plan,
    input: Plan,
    columns: Columns,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DisplayAs for RunSumExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for RunSumExec {
    fn name(&self) -> &'static str {
        "RunSumExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.input]
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.partial.apply_expressions(f)
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        let updated = self.partial.clone().replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::ChildrenPropertiesMode::Recompute,
            ),
        )?;
        Ok(rewrite(updated).data)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let memory = MemoryConsumer::new(self.name()).register(context.memory_pool());
        let stream = self.input.execute(partition, context)?;
        let schema = self.schema();
        let columns = self.columns;
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema.clone(),
            stream.and_then(move |batch| {
                let _timer = metrics.elapsed_compute().timer();
                let output = columns.combine(batch, schema.clone(), &memory);
                if let Ok(batch) = &output {
                    metrics.record_output(batch.num_rows());
                }
                std::future::ready(output)
            }),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::ArrayRef;
    use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
    use datafusion::functions_aggregate::sum::sum_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::collect;
    use datafusion::prelude::SessionContext;

    fn batch() -> Result<RecordBatch> {
        let values = Decimal128Array::from(vec![
            Some(19),
            None,
            Some(-30),
            None,
            None,
            Some(7),
            Some(2),
            Some(1),
        ])
        .with_precision_and_scale(15, 2)?;
        let keys = Int64Array::from(vec![
            Some(2),
            Some(2),
            Some(1),
            Some(3),
            None,
            None,
            Some(2),
            Some(2),
        ]);
        Ok(RecordBatch::try_from_iter([
            ("amount", Arc::new(values) as ArrayRef),
            ("key", Arc::new(keys) as ArrayRef),
        ])?)
    }

    async fn example(ctx: &SessionContext, distinct: bool) -> Result<Plan> {
        let data = batch()?;
        let schema = data.schema();
        let input = ctx.read_batch(data)?.create_physical_plan().await?;
        let group = PhysicalGroupBy::new_single(vec![(col("key", &schema)?, "g".into())]);
        let sum = Arc::new(
            AggregateExprBuilder::new(sum_udaf(), vec![col("amount", &schema)?])
                .schema(schema.clone())
                .alias("total")
                .with_distinct(distinct)
                .build()?,
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            group.clone(),
            vec![sum.clone()],
            vec![None],
            input,
            schema.clone(),
        )?);
        Ok(Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            group.as_final(),
            vec![sum],
            vec![None],
            partial,
            schema,
        )?))
    }

    #[tokio::test]
    async fn final_sum_merges_noncontiguous_groups_and_nullable_values() -> Result<()> {
        let ctx = SessionContext::new();
        let original = example(&ctx, false).await?;
        let plan = RunSum.optimize(original.clone(), &ConfigOptions::default())?;
        assert_eq!(original.schema(), plan.schema());
        assert!(plan.children()[0].downcast_ref::<RunSumExec>().is_some());
        let mut outputs = Vec::new();
        for p in [original, plan] {
            let mut rows = vec![];
            for b in collect(p, ctx.task_ctx()).await? {
                let keys = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                let amounts = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<Decimal128Array>()
                    .unwrap();
                rows.extend(keys.iter().zip(amounts.iter()));
            }
            rows.sort();
            outputs.push(rows);
        }
        assert_eq!(outputs[0], outputs[1]);
        assert_eq!(
            outputs[1],
            vec![
                (None, Some(7)),
                (Some(1), Some(-30)),
                (Some(2), Some(22)),
                (Some(3), None)
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn distinct_keeps_datafusion_state() -> Result<()> {
        let ctx = SessionContext::new();
        let plan = RunSum.optimize(example(&ctx, true).await?, &ConfigOptions::default())?;
        assert!(plan.children()[0].downcast_ref::<AggregateExec>().is_some());
        Ok(())
    }

    #[tokio::test]
    async fn bounded_workspace_falls_back_to_one_state_per_row() -> Result<()> {
        let plan = example(&SessionContext::new(), false).await?;
        let partial = plan.children()[0].clone();
        let columns =
            Columns::for_partial(partial.downcast_ref::<AggregateExec>().unwrap()).unwrap();
        for (bytes, expected) in [(1, 8), (8192, 5)] {
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(bytes));
            let work = MemoryConsumer::new("test").register(&pool);
            let result = columns.combine(batch()?, partial.schema(), &work)?;
            assert_eq!(result.num_rows(), expected);
            assert_eq!(result.schema(), partial.schema());
            let empty = columns.combine(batch()?.slice(1, 0), partial.schema(), &work)?;
            assert_eq!(empty.num_rows(), 0);
            assert_eq!(pool.reserved(), 0);
        }
        Ok(())
    }
}
