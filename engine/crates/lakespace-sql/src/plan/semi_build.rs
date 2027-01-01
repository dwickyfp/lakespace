//! A filtered semi-join can make a better build input for a following
//! anti-join than another scan of the fact table. Building the scan first
//! also retains its hash table while the entire semi-join is evaluated.
//!
//! Only change the orientation of an existing partitioned hash join. Do
//! not push predicates through the anti-join or infer uniqueness. The
//! residual inequality and the side that emits rows must both be swapped
//! by DataFusion, before distribution or dynamic filters are established.

use std::sync::Arc;

use super::join_shape::{direct_keys, has_inequality, pass_through};

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, Result};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::Boundedness;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

type Plan = Arc<dyn ExecutionPlan>;
type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

/// Places [`SemiBuild`] right after join selection. It must precede
/// distribution and dynamic filters, so without `EnsureRequirements` after
/// it the rules are returned unchanged.
pub(crate) fn install(mut rules: Vec<Rule>) -> Vec<Rule> {
    let Some(i) = rules.iter().position(|r| r.name() == "join_selection") else {
        return rules;
    };
    let pos = i + 1;
    if !rules[pos..]
        .iter()
        .any(|r| r.name() == "EnsureRequirements")
        || rules.iter().any(|r| r.name() == SemiBuild.name())
    {
        return rules;
    }
    rules.insert(pos, Arc::new(SemiBuild));
    rules
}

#[derive(Debug)]
pub(crate) struct SemiBuild;

impl PhysicalOptimizerRule for SemiBuild {
    fn name(&self) -> &str {
        "lakespace_semi_build"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(&self, plan: Plan, config: &ConfigOptions) -> Result<Plan> {
        if !config.optimizer.join_reordering {
            return Ok(plan);
        }
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if !eligible(join) {
                return Ok(Transformed::no(node));
            }
            let swapped = join.swap_inputs(PartitionMode::Partitioned)?;
            if swapped.schema() != node.schema() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(swapped))
        })
        .data()
    }
}

fn eligible(join: &HashJoinExec) -> bool {
    if *join.partition_mode() != PartitionMode::Partitioned
        || *join.join_type() != JoinType::RightAnti
        || direct_keys(join).is_none()
        || !has_inequality(join)
        || !matches!(join.left().boundedness(), Boundedness::Bounded)
        || !matches!(join.right().boundedness(), Boundedness::Bounded)
    {
        return false;
    }
    // This is a cost heuristic. Restrict it to a scan filtered by a
    // column comparison, opposite a semi-join over an inner join.
    let Some(filter) = pass_through(join.left()).downcast_ref::<FilterExec>() else {
        return false;
    };
    let Some(cmp) = filter.predicate().downcast_ref::<BinaryExpr>() else {
        return false;
    };
    if filter.fetch().is_some()
        || !filter.input().children().is_empty()
        || !matches!(
            cmp.op(),
            Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq
        )
        || cmp.left().downcast_ref::<Column>().is_none()
        || cmp.right().downcast_ref::<Column>().is_none()
    {
        return false;
    }
    let Some(semi) = pass_through(join.right()).downcast_ref::<HashJoinExec>() else {
        return false;
    };
    *semi.join_type() == JoinType::LeftSemi
        && direct_keys(semi).is_some()
        && has_inequality(semi)
        && pass_through(semi.left())
            .downcast_ref::<HashJoinExec>()
            .is_some_and(|j| *j.join_type() == JoinType::Inner && j.fetch().is_none())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int64Array, RecordBatch};
    use arrow::compute::concat_batches;
    use datafusion::common::NullEquality;
    use datafusion::physical_expr::expressions::col;
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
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
    fn placed_once_before_distribution() {
        let rules = install(install(PhysicalOptimizer::new().rules));
        let loc = |name: &str| rules.iter().position(|r| r.name() == name).unwrap();
        assert_eq!(loc(SemiBuild.name()), loc("join_selection") + 1);
        assert!(loc(SemiBuild.name()) < loc("EnsureRequirements"));
        assert_eq!(
            rules
                .iter()
                .filter(|r| r.name() == SemiBuild.name())
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn anti_build_preserves_residual_nulls_and_duplicates() -> Result<()> {
        let ctx = SessionContext::new();
        let x = rows(
            &ctx,
            vec![Some(1), Some(1), Some(2), Some(3), None],
            vec![Some(4), Some(4), Some(7), None, Some(2)],
        )
        .await?;
        let d = rows(
            &ctx,
            vec![Some(1), Some(2), Some(3)],
            vec![Some(1), Some(2), Some(3)],
        )
        .await?;
        let candidates = join(x, d, JoinType::Inner)?;
        let other = rows(
            &ctx,
            vec![Some(1), Some(2), Some(3)],
            vec![Some(3), Some(4), Some(6)],
        )
        .await?;
        let semi = join(candidates, other.clone(), JoinType::LeftSemi)?;
        let reject = rows(
            &ctx,
            vec![Some(1), Some(2), Some(2)],
            vec![Some(4), Some(4), None],
        )
        .await?;
        let filter = BinaryExpr::new(
            col("k", &reject.schema())?,
            Operator::Lt,
            col("v", &reject.schema())?,
        );
        let left = Arc::new(FilterExec::try_new(Arc::new(filter), reject)?);
        let plan = join(left.clone(), semi.clone(), JoinType::RightAnti)?;
        let mut options = ConfigOptions::default();
        let switched = SemiBuild.optimize(plan.clone(), &options)?;
        assert_eq!(switched.schema(), plan.schema());
        assert_eq!(
            *switched.downcast_ref::<HashJoinExec>().unwrap().join_type(),
            JoinType::LeftAnti
        );
        for p in [switched, plan.clone()] {
            let batches = collect(p.clone(), ctx.task_ctx()).await?;
            let out = concat_batches(&p.schema(), &batches)?;
            assert_eq!(out.num_rows(), 2);
            assert_eq!(out.column(0).as_ref(), &Int64Array::from(vec![1, 1]));
            assert_eq!(out.column(1).as_ref(), &Int64Array::from(vec![4, 4]));
        }
        for p in [
            join(left, semi.clone(), JoinType::RightSemi)?,
            join(other, semi, JoinType::RightAnti)?,
        ] {
            assert!(Arc::ptr_eq(&p, &SemiBuild.optimize(p.clone(), &options)?));
        }
        options.optimizer.join_reordering = false;
        assert!(Arc::ptr_eq(
            &plan,
            &SemiBuild.optimize(plan.clone(), &options)?
        ));
        Ok(())
    }
}
