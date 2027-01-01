//! A filtered semi-join can make a better build input for a following
//! anti-join than another scan of the fact table. Building the scan first
//! also retains its hash table while the entire semi-join is evaluated.
//!
//! Only change the orientation of an existing partitioned hash join. Do
//! not push predicates through the anti-join or infer uniqueness. The
//! residual inequality and the side that emits rows must both be swapped
//! by DataFusion, before distribution or dynamic filters are established.

use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion::common::{JoinType, NullEquality, Result};
use datafusion::config::ConfigOptions;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::Boundedness;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

type Plan = Arc<dyn ExecutionPlan>;
type Rule = Arc<dyn PhysicalOptimizerRule + Send + Sync>;

// Orient the build first, then choose whether probe streams can share
// it. Both decisions must precede distribution and dynamic filters.
pub(crate) fn install(rules: &mut Vec<Rule>, semi: bool, shared: bool) {
    let Some(i) = rules.iter().position(|r| r.name() == "join_selection") else {
        return;
    };
    let pos = i + 1;
    if !rules[pos..]
        .iter()
        .any(|r| r.name() == "EnsureRequirements")
    {
        return;
    }
    if semi && !rules.iter().any(|r| r.name() == SemiBuild.name()) {
        rules.insert(pos, Arc::new(SemiBuild));
    }
    if shared && !rules.iter().any(|r| r.name() == SharedBuild.name()) {
        let after_semi = usize::from(rules[pos].name() == SemiBuild.name());
        rules.insert(pos + after_semi, Arc::new(SharedBuild));
    }
}

#[derive(Debug)]
struct SemiBuild;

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

fn pass_through(input: &Plan) -> &Plan {
    let mut plan = input;
    while let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        if p.fetch().is_some()
            || !p
                .expr()
                .iter()
                .all(|e| e.expr.downcast_ref::<Column>().is_some())
        {
            break;
        }
        plan = p.input();
    }
    plan
}

fn direct_keys(join: &HashJoinExec) -> Option<(&Column, &Column)> {
    if join.null_aware
        || join.null_equality() != NullEquality::NullEqualsNothing
        || join.fetch().is_some()
        || !join.dynamic_expressions_produced().is_empty()
    {
        return None;
    }
    let [(a, b)] = join.on() else { return None };
    Some((a.downcast_ref::<Column>()?, b.downcast_ref::<Column>()?))
}

fn has_inequality(join: &HashJoinExec) -> bool {
    let Some(cmp) = join
        .filter()
        .and_then(|f| f.expression().downcast_ref::<BinaryExpr>())
    else {
        return false;
    };
    *cmp.op() == Operator::NotEq
        && cmp.left().downcast_ref::<Column>().is_some()
        && cmp.right().downcast_ref::<Column>().is_some()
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

#[derive(Debug)]
struct SharedBuild;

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
    use arrow::compute::concat_batches;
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
        let mut rules = PhysicalOptimizer::new().rules;
        install(&mut rules, true, false);
        install(&mut rules, false, true);
        install(&mut rules, true, true);
        assert_eq!(
            rules
                .iter()
                .filter(|r| r.name() == SharedBuild.name())
                .count(),
            1
        );
        let loc = |name: &str| rules.iter().position(|r| r.name() == name).unwrap();
        assert_eq!(loc(SemiBuild.name()), loc("join_selection") + 1);
        assert_eq!(loc(SemiBuild.name()) + 1, loc(SharedBuild.name()));
        assert!(loc(SharedBuild.name()) < loc("EnsureRequirements"));
        assert_eq!(
            rules
                .iter()
                .filter(|r| r.name() == SemiBuild.name())
                .count(),
            1
        );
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
