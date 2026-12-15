//! Semi and anti joins moved below the inner joins they sit on.
//!
//! `IN (subquery)` and `EXISTS` become a semi join (`NOT EXISTS` an anti
//! join) over the whole join tree of the outer query, so the joins under it
//! run on every row first. TPC-H Q18 joins customer, orders and lineitem in
//! full, holding 1.5 million orders in a hash table at SF1, before its semi
//! join keeps 57 of them; at SF5 that hash table no longer fits a 2 GiB
//! pool, and a hash join's build side cannot spill.
//!
//! A semi or anti join only keeps or drops rows of its left input, so over an
//! inner join it can run on the side of the inner join that holds all of its
//! key columns: `(A ⋈ B) ⋉ S = (A ⋉ S) ⋈ B` when the keys are columns of
//! `A`. A projection that passes the keys through is crossed the same way.
//! Joins with a residual filter (which may read either side) and null-aware
//! anti joins (`NOT IN`) are left where they are.

use std::sync::Arc;

use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, Result};
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan, Projection};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

/// DataFusion's optimizer rules with [`PushSemiJoinsDown`] right after its
/// filter pushdown, which has by then made the outer query's joins inner
/// joins with their keys.
pub(crate) fn optimizer_rules(
    mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    let at = rules
        .iter()
        .position(|r| r.name() == "push_down_filter")
        .map_or(rules.len(), |p| p + 1);
    rules.insert(at, Arc::new(PushSemiJoinsDown));
    rules
}

/// The optimizer rule; see the module documentation.
#[derive(Debug, Default)]
pub(crate) struct PushSemiJoinsDown;

impl OptimizerRule for PushSemiJoinsDown {
    fn name(&self) -> &str {
        "lakespace_push_semi_joins_down"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Join(semi) = plan else {
            return Ok(Transformed::no(plan));
        };
        if !movable(&semi) {
            return Ok(Transformed::no(LogicalPlan::Join(semi)));
        }
        let keys: Vec<Column> = semi
            .on
            .iter()
            .flat_map(|(left, _)| left.column_refs())
            .cloned()
            .collect();
        let moved = match semi.left.as_ref() {
            LogicalPlan::Join(inner) if inner.join_type == JoinType::Inner => {
                below_inner(&semi, inner, &keys)?
            }
            LogicalPlan::Projection(projection) => below_projection(&semi, projection, &keys)?,
            _ => None,
        };
        Ok(match moved {
            Some(plan) => Transformed::yes(plan),
            None => Transformed::no(LogicalPlan::Join(semi)),
        })
    }
}

/// Whether `join` is a semi or anti join this rule may move.
fn movable(join: &Join) -> bool {
    matches!(join.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
        && !join.null_aware
        && join.filter.is_none()
        && !join.on.is_empty()
}

/// Whether every key is a column of `schema`.
fn holds(schema: &DFSchema, keys: &[Column]) -> bool {
    !keys.is_empty() && keys.iter().all(|k| schema.has_column(k))
}

/// `semi` with `left` in place of its left input.
fn semi_over(semi: &Join, left: Arc<LogicalPlan>) -> Result<LogicalPlan> {
    Ok(LogicalPlan::Join(Join::try_new(
        left,
        Arc::clone(&semi.right),
        semi.on.clone(),
        None,
        semi.join_type,
        semi.join_constraint,
        semi.null_equality,
        false,
    )?))
}

/// The inner join with the semi join on the side that holds all its keys.
fn below_inner(semi: &Join, inner: &Join, keys: &[Column]) -> Result<Option<LogicalPlan>> {
    let (in_left, in_right) = (
        holds(inner.left.schema(), keys),
        holds(inner.right.schema(), keys),
    );
    let (left, right) = match (in_left, in_right) {
        (true, false) => (
            Arc::new(semi_over(semi, Arc::clone(&inner.left))?),
            Arc::clone(&inner.right),
        ),
        (false, true) => (
            Arc::clone(&inner.left),
            Arc::new(semi_over(semi, Arc::clone(&inner.right))?),
        ),
        _ => return Ok(None),
    };
    // A semi join keeps its left input's schema, so the inner join's schema
    // is unchanged.
    let moved = Join::try_new(
        left,
        right,
        inner.on.clone(),
        inner.filter.clone(),
        JoinType::Inner,
        inner.join_constraint,
        inner.null_equality,
        inner.null_aware,
    )?
    .with_null_aware_value_keys(inner.null_aware_value_keys);
    Ok(Some(LogicalPlan::Join(moved)))
}

/// The projection over the semi join, when the projection passes every key
/// through as the same column.
fn below_projection(
    semi: &Join,
    projection: &Projection,
    keys: &[Column],
) -> Result<Option<LogicalPlan>> {
    let passed = |key: &Column| {
        projection
            .expr
            .iter()
            .any(|e| matches!(e, Expr::Column(c) if c == key))
    };
    if !holds(projection.input.schema(), keys) || !keys.iter().all(passed) {
        return Ok(None);
    }
    let input = semi_over(semi, Arc::clone(&projection.input))?;
    Ok(Some(LogicalPlan::Projection(Projection::try_new(
        projection.expr.clone(),
        Arc::new(input),
    )?)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::logical_plan::table_scan;
    use datafusion::logical_expr::{LogicalPlanBuilder, col};
    use datafusion::optimizer::{Optimizer, OptimizerContext};

    fn table(name: &str, columns: &[&str]) -> LogicalPlanBuilder {
        let schema = Schema::new(
            columns
                .iter()
                .map(|c| Field::new(*c, DataType::Int64, false))
                .collect::<Vec<_>>(),
        );
        table_scan(Some(name), &schema, None).unwrap()
    }

    fn optimized(plan: LogicalPlan) -> String {
        let optimizer = Optimizer::with_rules(vec![Arc::new(PushSemiJoinsDown)]);
        let plan = optimizer
            .optimize(plan, &OptimizerContext::new(), |_, _| {})
            .unwrap();
        plan.display_indent().to_string()
    }

    fn semi_over_inner(join_type: JoinType, key: &str) -> LogicalPlan {
        let orders = table("orders", &["o_orderkey", "o_custkey"])
            .build()
            .unwrap();
        let picked = table("picked", &["k"]).build().unwrap();
        table("customer", &["c_custkey"])
            .join(
                orders,
                JoinType::Inner,
                (vec!["customer.c_custkey"], vec!["orders.o_custkey"]),
                None,
            )
            .unwrap()
            .join(picked, join_type, (vec![key], vec!["picked.k"]), None)
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn the_rule_runs_right_after_the_filter_pushdown() {
        let rules = optimizer_rules(Optimizer::new().rules);
        let names: Vec<&str> = rules.iter().map(|r| r.name()).collect();
        let at = names.iter().position(|n| *n == "push_down_filter").unwrap();
        assert_eq!(names[at + 1], "lakespace_push_semi_joins_down");
    }

    #[test]
    fn a_semi_join_moves_to_the_side_holding_its_keys() {
        let plan = optimized(semi_over_inner(JoinType::LeftSemi, "orders.o_orderkey"));
        let lines: Vec<&str> = plan.lines().collect();
        assert!(lines[0].trim_start().starts_with("Inner Join"), "{plan}");
        let semi = lines
            .iter()
            .position(|l| l.contains("LeftSemi Join"))
            .unwrap();
        assert!(lines[semi + 1].contains("orders"), "{plan}");
    }

    #[test]
    fn an_anti_join_moves_too() {
        let plan = optimized(semi_over_inner(JoinType::LeftAnti, "orders.o_orderkey"));
        assert!(
            plan.lines().next().unwrap().contains("Inner Join"),
            "{plan}"
        );
    }

    #[test]
    fn keys_from_both_sides_keep_the_semi_join_on_top() {
        let orders = table("orders", &["o_orderkey", "o_custkey"])
            .build()
            .unwrap();
        let picked = table("picked", &["k", "j"]).build().unwrap();
        let plan = table("customer", &["c_custkey"])
            .join(
                orders,
                JoinType::Inner,
                (vec!["customer.c_custkey"], vec!["orders.o_custkey"]),
                None,
            )
            .unwrap()
            .join(
                picked,
                JoinType::LeftSemi,
                (
                    vec!["orders.o_orderkey", "customer.c_custkey"],
                    vec!["picked.k", "picked.j"],
                ),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        let plan = optimized(plan);
        assert!(
            plan.lines().next().unwrap().contains("LeftSemi Join"),
            "{plan}"
        );
    }

    #[test]
    fn a_projection_passing_the_key_is_crossed() {
        let picked = table("picked", &["k"]).build().unwrap();
        let plan = table("orders", &["o_orderkey", "o_custkey"])
            .project(vec![col("orders.o_orderkey")])
            .unwrap()
            .join(
                picked,
                JoinType::LeftSemi,
                (vec!["orders.o_orderkey"], vec!["picked.k"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        let plan = optimized(plan);
        assert!(
            plan.lines().next().unwrap().starts_with("Projection"),
            "{plan}"
        );
    }
}
