//! Shapes of physical hash joins that the join orientation rules read: the
//! planner's [`super::semi_build`] and the gateway's local shared build.

use datafusion::common::NullEquality;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use std::sync::Arc;

type Plan = Arc<dyn ExecutionPlan>;

/// `input` below projections that only pass columns through.
pub fn pass_through(input: &Plan) -> &Plan {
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

/// The single direct column pair of a plain equijoin, if it is one.
pub fn direct_keys(join: &HashJoinExec) -> Option<(&Column, &Column)> {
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

/// Whether the join's residual filter is `column <> column`.
pub fn has_inequality(join: &HashJoinExec) -> bool {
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
