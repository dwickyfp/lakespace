//! Consume an existing hash join filter on rows below a grouped average.
//!
//! Run after the final DataFusion pushdown. With Parquet's default options
//! even a filter accepted for pruning need never test individual rows. For
//! sparse keys spread across every row group, the aggregate then does all
//! its work. Only enable row tests for the *same* dynamic expression already
//! mapped by DataFusion through the join, projections and grouping columns.
//! Its producer owns the hash table, readiness, partition routing and reset.
//! The join and its residual predicate remain the authority for matches.

use std::sync::Arc;

use arrow::datatypes::{DataType, Schema};
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, NullEquality};
use datafusion::config::ConfigOptions;
use datafusion::datasource::physical_plan::{FileScanConfigBuilder, FileSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::Result;
use datafusion::functions_aggregate::average::Avg;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, ExecutionPlan, Partitioning, ReplaceChildrenOptions,
};
use lakespace_iceberg::LakeSpaceDistributedIcebergScanExec;

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
pub(crate) struct GroupedFilter;

impl PhysicalOptimizerRule for GroupedFilter {
    fn name(&self) -> &str {
        "lakespace_grouped_filter"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Plan, config: &ConfigOptions) -> Result<Plan> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some((key, id)) = producer(join) else {
                return Ok(Transformed::no(node));
            };
            let Some(probe) = rewrite(join.right(), key, id, false)? else {
                return Ok(Transformed::no(node));
            };
            let children = vec![join.left().clone(), probe];
            Ok(Transformed::yes(replace(node, children)?))
        })
        .data()
    }
}

fn replace(plan: Plan, children: Vec<Plan>) -> Result<Plan> {
    plan.replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
    )
}

fn producer(join: &HashJoinExec) -> Option<(usize, u64)> {
    let [(left, right)] = join.on() else {
        return None;
    };
    if !matches!(join.join_type(), JoinType::LeftSemi | JoinType::Inner)
        || join.filter().is_some_and(|f| {
            f.expression()
                .exists(|expr| Ok(expr.is_volatile_node()))
                .unwrap_or(true)
        })
        || join.null_aware
        || join.null_equality() != NullEquality::NullEqualsNothing
        || join.fetch().is_some()
        || left.downcast_ref::<Column>().is_none()
    {
        return None;
    }
    let key = right.downcast_ref::<Column>()?.index();
    let ty = right.data_type(&join.right().schema()).ok()?;
    if !matches!(ty, DataType::Int32 | DataType::Int64)
        || left.data_type(&join.left().schema()).ok()? != ty
    {
        return None;
    }
    let produced = join.dynamic_expressions_produced();
    let [filter] = produced.as_slice() else {
        return None;
    };
    Some((key, filter.expression_id()?))
}

// A projection can reorder the key and scale the average. Only accept a
// direct column or a decimal product whose full precision fits. Discarding
// an unmatched group must not suppress a cast error or a volatile call.
fn safe_projection(expr: &Arc<dyn PhysicalExpr>, schema: &Schema) -> bool {
    if expr.downcast_ref::<Column>().is_some() {
        return true;
    }
    let Some(product) = expr.downcast_ref::<BinaryExpr>() else {
        return false;
    };
    let (a, b) = (product.left(), product.right());
    if *product.op() != Operator::Multiply
        || !(a.downcast_ref::<Column>().is_some() && b.downcast_ref::<Literal>().is_some()
            || b.downcast_ref::<Column>().is_some() && a.downcast_ref::<Literal>().is_some())
    {
        return false;
    }
    matches!((a.data_type(schema), b.data_type(schema)),
        (Ok(DataType::Decimal128(p, s)), Ok(DataType::Decimal128(q, t)))
            if s >= 0 && t >= 0 && p + q < 38 && s + t <= 38)
}

// Follow the probe by output position. Only a raw aggregate may consume
// the scan. A final aggregate must lead to exactly one partial aggregate.
fn rewrite(plan: &Plan, key: usize, id: u64, partial: bool) -> Result<Option<Plan>> {
    if plan.fetch().is_some() {
        return Ok(None);
    }
    let child = if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let schema = projection.input().schema();
        let Some(input_key) = projection
            .expr()
            .get(key)
            .and_then(|entry| entry.expr.downcast_ref::<Column>())
        else {
            return Ok(None);
        };
        if partial
            || !projection
                .expr()
                .iter()
                .all(|p| safe_projection(&p.expr, &schema))
        {
            return Ok(None);
        }
        rewrite(projection.input(), input_key.index(), id, false)?
    } else if let Some(agg) = plan.downcast_ref::<AggregateExec>() {
        let ([(group, _)], [avg]) = (agg.group_expr().expr(), agg.aggr_expr()) else {
            return Ok(None);
        };
        let Some(column) = group.downcast_ref::<Column>() else {
            return Ok(None);
        };
        if key != 0
            || !agg.group_expr().is_single()
            || agg.limit_options().is_some()
            || !avg.fun().inner().is::<Avg>()
            || avg.is_distinct()
            || !avg.order_bys().is_empty()
            || agg.filter_expr().iter().any(Option::is_some)
        {
            return Ok(None);
        }
        match (agg.mode(), partial) {
            (AggregateMode::Final | AggregateMode::FinalPartitioned, false) => {
                rewrite(agg.input(), column.index(), id, true)?
            }
            (AggregateMode::Partial, true)
            | (AggregateMode::Single | AggregateMode::SinglePartitioned, false) => {
                let args = avg.expressions();
                let [arg] = args.as_slice() else {
                    return Ok(None);
                };
                let Ok(DataType::Decimal128(precision, scale)) =
                    arg.data_type(&agg.input().schema())
                else {
                    return Ok(None);
                };
                if arg.downcast_ref::<Column>().is_none() || scale < 0 || precision > 25 {
                    return Ok(None);
                }
                // DF 56 adds four digits of scale to AVG before dividing.
                // Even the absolute sum of all input rows must fit i128.
                let max_rows = (i128::MAX as u128) / 10u128.pow(u32::from(precision) + 4);
                filtered_scan(agg.input(), id, max_rows)?
            }
            _ => return Ok(None),
        }
    } else if let Some(exec) = plan.downcast_ref::<RepartitionExec>() {
        if !matches!(exec.partitioning(), Partitioning::Hash(exprs, _)
            if exprs.iter().all(|e| e.downcast_ref::<Column>().is_some()))
        {
            return Ok(None);
        }
        rewrite(exec.input(), key, id, partial)?
    } else if let Some(exec) = plan.downcast_ref::<CoalescePartitionsExec>() {
        rewrite(exec.input(), key, id, partial)?
    } else {
        return Ok(None);
    };
    child
        .map(|input| replace(plan.clone(), vec![input]))
        .transpose()
}

fn filtered_scan(input: &Plan, id: u64, max_rows: u128) -> Result<Option<Plan>> {
    if let Some((files, parquet)) = input
        .downcast_ref::<DataSourceExec>()
        .and_then(DataSourceExec::downcast_to_file_source::<ParquetSource>)
    {
        // A single matching root also excludes unrelated static predicates.
        if files.limit.is_some()
            || parquet.table_parquet_options().global.pushdown_filters
            || parquet.filter().and_then(|p| p.expression_id()) != Some(id)
        {
            return Ok(None);
        }
        // Per-file exact statistics survive DF's byte-range repartitioning.
        // Counting the entire file once per range is a safe upper bound.
        let count =
            files
                .file_groups
                .iter()
                .flat_map(|g| g.iter())
                .try_fold(0u128, |total, file| {
                    let Precision::Exact(n) = file.statistics.as_ref()?.num_rows else {
                        return None;
                    };
                    total.checked_add(n as u128)
                });
        if count.is_none_or(|n| n > max_rows) {
            return Ok(None);
        }
        let source = parquet.clone().with_pushdown_filters(true);
        let config = FileScanConfigBuilder::from(files.clone())
            .with_source(Arc::new(source))
            .build();
        return Ok(Some(DataSourceExec::from_data_source(config)));
    }
    if let Some(ice) = input.downcast_ref::<LakeSpaceDistributedIcebergScanExec>() {
        let [filter] = ice.dynamic_filters() else {
            return Ok(None);
        };
        let desc = ice.descriptor();
        if filter.expression_id() != Some(id)
            || desc.for_write
            || !desc.delete_files.is_empty()
            || !desc.predicate_json.is_empty()
            || !desc.names_stable
            || lakespace_iceberg::io_cache::decoded_cache_on()
        {
            return Ok(None);
        }
        let count = desc
            .partitions
            .iter()
            .flat_map(|p| &p.work)
            .try_fold(0u128, |total, work| {
                total.checked_add(u128::from(work.record_count?))
            });
        if count.is_some_and(|n| n <= max_rows) {
            // The non-decoded Iceberg path uses this predicate for pruning.
            // Its expression is already over the scan output's column order.
            return Ok(Some(Arc::new(FilterExec::try_new(
                filter.clone(),
                input.clone(),
            )?)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;
    use datafusion::common::{ScalarValue, Statistics};
    use datafusion::datasource::listing::PartitionedFile;
    use datafusion::datasource::object_store::ObjectStoreUrl;
    use datafusion::functions_aggregate::average::avg_udaf;
    use datafusion::physical_expr::aggregate::AggregateExprBuilder;
    use datafusion::physical_expr::expressions::{DynamicFilterPhysicalExpr, col, lit};
    use datafusion::physical_expr::projection::ProjectionExpr;
    use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
    use datafusion::physical_plan::aggregates::PhysicalGroupBy;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::execution_plan::reset_plan_states;
    use datafusion::physical_plan::joins::PartitionMode;

    // Build the actual DF plan without touching the filesystem. The key is
    // at position one on the probe, zero on the aggregate and one in the
    // scan. No matching by alias or by SQL text.
    fn example(kind: JoinType, op: Operator, rows: Precision<usize>) -> Result<Plan> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Decimal128(15, 2), true),
            Field::new("id", DataType::Int64, false),
        ]));
        let file = PartitionedFile::new("facts.parquet", 100).with_statistics(Arc::new(
            Statistics::new_unknown(&schema).with_num_rows(rows),
        ));
        let source = FileScanConfigBuilder::new(
            ObjectStoreUrl::local_filesystem(),
            Arc::new(ParquetSource::new(schema.clone())),
        )
        .with_file(file)
        .build();
        let input = DataSourceExec::from_data_source(source);
        let grouping = PhysicalGroupBy::new_single(vec![(col("id", &schema)?, "group_id".into())]);
        let avg = Arc::new(
            AggregateExprBuilder::new(avg_udaf(), vec![col("amount", &schema)?])
                .schema(schema.clone())
                .alias("mean")
                .build()?,
        );
        let partial = Arc::new(AggregateExec::try_new(
            AggregateMode::Partial,
            grouping.clone(),
            vec![avg.clone()],
            vec![None],
            input,
            schema.clone(),
        )?);
        let final_agg = Arc::new(AggregateExec::try_new(
            AggregateMode::Final,
            grouping.as_final(),
            vec![avg],
            vec![None],
            partial,
            schema.clone(),
        )?);
        let scale = Arc::new(BinaryExpr::new(
            lit(ScalarValue::Decimal128(Some(3), 1, 1)),
            op,
            col("mean", &final_agg.schema())?,
        ));
        let probe = Arc::new(ProjectionExec::try_new(
            [
                ProjectionExpr::new(scale, "v"),
                ProjectionExpr::new(col("group_id", &final_agg.schema())?, "k"),
            ],
            final_agg,
        )?);
        let on = vec![(col("id", &schema)?, col("k", &probe.schema())?)];
        let join = Arc::new(HashJoinExec::try_new(
            Arc::new(EmptyExec::new(schema)),
            probe,
            on,
            None,
            &kind,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )?);
        FilterPushdown::new_post_optimization().optimize(join, &ConfigOptions::default())
    }

    fn exact_consumer(plan: &Plan) -> Option<Arc<dyn PhysicalExpr>> {
        let join = plan.downcast_ref::<HashJoinExec>()?;
        let (_, id) = producer(join)?;
        let mut input = join.right();
        while let [child] = input.children().as_slice() {
            input = *child;
        }
        input
            .downcast_ref::<DataSourceExec>()
            .and_then(DataSourceExec::downcast_to_file_source::<ParquetSource>)
            .and_then(|(_, parquet)| parquet.exact_filter())
            .filter(|f| f.expression_id() == Some(id))
    }

    #[test]
    fn grouped_filter_uses_the_existing_remapped_filter_across_reuse() -> Result<()> {
        let control = example(
            JoinType::LeftSemi,
            Operator::Multiply,
            Precision::Exact(200),
        )?;
        let config = ConfigOptions::default();
        let optimized = GroupedFilter.optimize(control.clone(), &config)?;
        assert_eq!(control.schema(), optimized.schema());
        assert!(exact_consumer(&control).is_none());
        let consumer =
            exact_consumer(&optimized).expect("algebraically eligible AVGs are filtered");
        let again = GroupedFilter.optimize(optimized.clone(), &config)?;
        assert!(Arc::ptr_eq(&optimized, &again));
        // Simulate an empty build. Reset must clear the old predicate,
        // including the scan's remapped view of the shared filter.
        let produced = optimized.dynamic_expressions_produced();
        let build = produced[0]
            .downcast_ref::<DynamicFilterPhysicalExpr>()
            .unwrap();
        build.update(lit(false))?;
        build.mark_complete();
        let accepts = |expr: &dyn PhysicalExpr| -> Result<bool> {
            let value = expr
                .downcast_ref::<DynamicFilterPhysicalExpr>()
                .unwrap()
                .current()?;
            Ok(value.downcast_ref::<Literal>().unwrap().value()
                == &ScalarValue::Boolean(Some(true)))
        };
        assert!(!accepts(consumer.as_ref())?);
        let reset = reset_plan_states(optimized)?;
        assert!(accepts(exact_consumer(&reset).unwrap().as_ref())?);
        Ok(())
    }

    #[test]
    fn declines_unsafe_or_unproven_probes() -> Result<()> {
        for (kind, op, count) in [
            (JoinType::LeftAnti, Operator::Multiply, Precision::Exact(20)),
            (JoinType::Inner, Operator::Divide, Precision::Exact(20)),
            (JoinType::Inner, Operator::Multiply, Precision::Inexact(20)),
            (JoinType::Inner, Operator::Multiply, Precision::Absent),
        ] {
            let plan = example(kind, op, count)?;
            let after = GroupedFilter.optimize(plan.clone(), &ConfigOptions::default())?;
            assert!(Arc::ptr_eq(&plan, &after));
        }
        Ok(())
    }
}
