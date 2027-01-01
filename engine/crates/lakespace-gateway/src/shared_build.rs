//! Two to four local probe partitions can share one hash table for an
//! eligible inner, left semi or left anti join (TPC-H Q7, Q17 and Q18 at
//! SF5), instead of repartitioning a large probe. Only narrow integer-key
//! builds from an earlier join that probe a scan qualify; the join type,
//! residual and output are unchanged.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::Boundedness;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};
use lakespace_sql::plan::join_shape::{direct_keys, has_inequality, pass_through};

type Plan = Arc<dyn ExecutionPlan>;
type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// Places [`SharedBuild`] right after the planner's semi-join build
/// orientation, before distribution and dynamic filters.
pub(crate) fn install(rules: &mut Vec<Rule>) {
    let Some(i) = rules
        .iter()
        .position(|r| r.name() == "lakespace_semi_build")
    else {
        return;
    };
    if rules.iter().any(|r| r.name() == SharedBuild.name())
        || !rules[i..].iter().any(|r| r.name() == "EnsureRequirements")
    {
        return;
    }
    rules.insert(i + 1, Arc::new(SharedBuild));
}

#[derive(Debug)]
pub(crate) struct SharedBuild;

impl PhysicalOptimizerRule for SharedBuild {
    fn name(&self) -> &str {
        "lakespace_shared_build"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(&self, plan: Plan, config: &ConfigOptions) -> Result<Plan> {
        if !config.optimizer.join_reordering
            || !(2..=4).contains(&config.execution.target_partitions)
        {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if !can_share(join) {
                return Ok(Transformed::no(node));
            }
            let shared = join
                .builder()
                .with_partition_mode(PartitionMode::CollectLeft)
                .build()?;
            if shared.schema() != node.schema() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(Arc::new(shared) as Plan))
        })
        .data()
    }
}

// This is a cost heuristic, not a cardinality assumption. Limit it to
// narrow integer-key join outputs probing a scan. In particular, do not
// change arbitrary outer, null-aware or top-k joins, or swap either side.
fn can_share(join: &HashJoinExec) -> bool {
    use arrow::datatypes::DataType;
    if *join.partition_mode() != PartitionMode::Partitioned
        || !matches!(join.left().boundedness(), Boundedness::Bounded)
        || !matches!(join.right().boundedness(), Boundedness::Bounded)
        || join.left().schema().fields().len() > 4
    {
        return false;
    }
    let Some((a, b)) = direct_keys(join) else {
        return false;
    };
    let Some(previous) = pass_through(join.left()).downcast_ref::<HashJoinExec>() else {
        return false;
    };
    if !matches!(previous.join_type(), JoinType::Inner | JoinType::LeftSemi)
        || previous.fetch().is_some()
    {
        return false;
    }
    let Ok(key_type @ (DataType::Int32 | DataType::Int64)) = a.data_type(&join.left().schema())
    else {
        return false;
    };
    if b.data_type(&join.right().schema()).ok() != Some(key_type) {
        return false;
    }
    let right = pass_through(join.right());
    let filter = right.downcast_ref::<FilterExec>();
    let supported = match join.join_type() {
        JoinType::Inner => join.filter().is_none() && filter.is_some(),
        JoinType::LeftSemi | JoinType::LeftAnti => has_inequality(join),
        _ => false,
    };
    if !supported || filter.is_some_and(|f| f.fetch().is_some()) {
        return false;
    }
    let scan = filter.map_or(right, |f| pass_through(f.input()));
    crate::local_optimizer::is_read_scan(scan.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch};
    use datafusion::common::NullEquality;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, col};
    use datafusion::physical_plan::{collect, joins::utils::JoinFilter};
    use datafusion::prelude::SessionContext;

    async fn rows(ctx: &SessionContext, k: Vec<Option<i64>>, v: Vec<Option<i64>>) -> Result<Plan> {
        let batch = RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(k)) as arrow::array::ArrayRef),
            ("v", Arc::new(Int64Array::from(v)) as arrow::array::ArrayRef),
        ])?;
        ctx.read_batch(batch)?.create_physical_plan().await
    }

    fn join(left: Plan, right: Plan, kind: JoinType) -> Result<Plan> {
        let on = vec![(col("k", &left.schema())?, col("k", &right.schema())?)];
        let filter = if kind == JoinType::Inner {
            None
        } else {
            let s = left.schema();
            Some(JoinFilter::new(
                Arc::new(BinaryExpr::new(
                    col("k", &s)?,
                    Operator::NotEq,
                    col("v", &s)?,
                )),
                JoinFilter::build_column_indices(vec![1], vec![1]),
                s,
            ))
        };
        Ok(Arc::new(HashJoinExec::try_new(
            left,
            right,
            on,
            filter,
            &kind,
            Some(vec![0, 1]),
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )?))
    }

    #[test]
    fn placed_after_the_semi_build_before_distribution() {
        let session = lakespace_sql::plan::LakeSpaceSession::new();
        let mut rules = session.context().state().physical_optimizers().to_vec();
        install(&mut rules);
        install(&mut rules);
        let loc = |name: &str| rules.iter().position(|r| r.name() == name).unwrap();
        let count = rules
            .iter()
            .filter(|r| r.name() == SharedBuild.name())
            .count();
        assert_eq!(count, 1);
        assert_eq!(loc("lakespace_semi_build") + 1, loc(SharedBuild.name()));
        assert!(loc(SharedBuild.name()) < loc("EnsureRequirements"));
    }

    #[tokio::test]
    async fn shared_build_preserves_join_filter_and_respects_parallelism() -> Result<()> {
        let ctx = SessionContext::new();
        let input = rows(
            &ctx,
            vec![Some(1), Some(1), Some(2), None],
            vec![Some(2), Some(3), None, Some(4)],
        )
        .await?;
        let other = rows(
            &ctx,
            vec![Some(1), Some(2), Some(2)],
            vec![Some(2), None, Some(5)],
        )
        .await?;
        let left = join(input.clone(), other.clone(), JoinType::Inner)?;
        for kind in [JoinType::LeftSemi, JoinType::LeftAnti, JoinType::Inner] {
            let right = if kind == JoinType::Inner {
                Arc::new(FilterExec::try_new(
                    Arc::new(BinaryExpr::new(
                        col("k", &other.schema())?,
                        Operator::Lt,
                        col("v", &other.schema())?,
                    )),
                    other.clone(),
                )?) as Plan
            } else {
                other.clone()
            };
            let original = join(left.clone(), right, kind)?;
            let mut options = ConfigOptions::default();
            options.execution.target_partitions = 2;
            let shared = SharedBuild.optimize(original.clone(), &options)?;
            assert_eq!(
                *shared
                    .downcast_ref::<HashJoinExec>()
                    .unwrap()
                    .partition_mode(),
                PartitionMode::CollectLeft
            );
            assert_eq!(original.schema(), shared.schema());
            let mut results = Vec::new();
            for plan in [original.clone(), shared] {
                let mut result = vec![];
                for b in collect(plan, ctx.task_ctx()).await? {
                    let keys = b.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
                    let values = b.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
                    result.extend(keys.iter().zip(values.iter()));
                }
                result.sort();
                results.push(result);
            }
            assert_eq!(results[0], results[1]);
            for (n, reorder) in [(1, true), (8, true), (2, false)] {
                options.execution.target_partitions = n;
                options.optimizer.join_reordering = reorder;
                assert!(Arc::ptr_eq(
                    &SharedBuild.optimize(original.clone(), &options)?,
                    &original
                ));
            }
        }
        Ok(())
    }
}
