//! Join order for a star: one fact relation joined by inner equijoins to
//! several dimensions, each on the fact's own columns (SSB flights 2 to 4).
//!
//! DataFusion keeps the order the query's FROM list and its cross-join
//! elimination give. SSB Q4.1 lists `dates` first, so every fact row went
//! through the join with the unfiltered `dates` before the filtered
//! `customer`, `supplier` and `part` could drop any: six million rows
//! through the first join at SF1 where a filtered dimension first leaves a
//! fifth of them. Here the dimensions with a filter on their own scan are
//! joined first, in their written order, and the others after them.
//!
//! Only a pure star is reordered: every join is an inner equijoin without a
//! residual filter or null-aware semantics, every key pair joins the fact to
//! one dimension, and no dimension's columns appear in another join. Inner
//! joins that only ever meet on the fact's columns commute, so the rows, and
//! their duplicates, are the same in any order. The plan's qualified output
//! schema is restored exactly, or the rewrite is declined.

use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, JoinConstraint, NullEquality, Result};
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan, Projection};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// `rules` with [`StarOrder`] after them, once.
pub(crate) fn optimizer_rules(
    mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    if !rules.iter().any(|r| r.name() == StarOrder.name()) {
        rules.push(Arc::new(StarOrder));
    }
    rules
}

#[derive(Debug)]
pub(crate) struct StarOrder;

impl OptimizerRule for StarOrder {
    fn name(&self) -> &str {
        "lakespace_star_order"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // A chain is reordered from the first node above it that is neither
        // a join nor a projection passing columns on, so only a whole chain
        // moves: a join inside a longer chain that is not a star (TPC-H Q21,
        // whose `nation` joins `supplier`) keeps the order the rules around
        // it chose, even where a projection sits between its joins.
        if matches!(plan, LogicalPlan::Join(_)) || pass_through(&plan) {
            return Ok(Transformed::no(plan));
        }
        plan.map_children(|child| {
            Ok(match reordered(&child) {
                Some(new) => Transformed::yes(new),
                None => Transformed::no(child),
            })
        })
    }
}

fn direct(expr: &Expr) -> Option<&Column> {
    match expr {
        Expr::Column(c) if c.relation.is_some() => Some(c),
        _ => None,
    }
}

fn pass_through(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Projection(p) if p.expr.iter().all(|e| direct(e).is_some()))
}

/// `plan`, a chain's root under projections that pass columns on, with
/// the chain reordered; `None` when it is not a star that moves.
fn reordered(plan: &LogicalPlan) -> Option<LogicalPlan> {
    match plan {
        LogicalPlan::Join(join) => reorder(join),
        LogicalPlan::Projection(p) if pass_through(plan) => {
            let input = reordered(&p.input)?;
            Projection::try_new(p.expr.clone(), Arc::new(input))
                .ok()
                .map(LogicalPlan::Projection)
        }
        _ => None,
    }
}

fn plain_inner(join: &Join) -> bool {
    join.join_type == JoinType::Inner
        && join.join_constraint == JoinConstraint::On
        && join.filter.is_none()
        && !join.null_aware
        && !join.on.is_empty()
        && join
            .on
            .iter()
            .all(|(l, r)| direct(l).is_some() && direct(r).is_some())
}

/// One join of the chain: the relation it adds and its key pairs.
struct Step {
    on: Vec<(Column, Column)>,
    null_equality: NullEquality,
}

/// The relations of a left-deep chain of plain inner joins below `join`,
/// through projections that only pass columns on: the bottom-left relation
/// first, then the right side of each join going up, with the joins'
/// keys. `None` when the chain holds anything else.
fn chain(join: &Join) -> Option<(Vec<Arc<LogicalPlan>>, Vec<Step>)> {
    let mut leaves = Vec::new();
    let mut steps = Vec::new();
    let mut current = join;
    loop {
        if !plain_inner(current) {
            return None;
        }
        leaves.push(current.right.clone());
        steps.push(Step {
            on: current
                .on
                .iter()
                .map(|(l, r)| Some((direct(l)?.clone(), direct(r)?.clone())))
                .collect::<Option<_>>()?,
            null_equality: current.null_equality,
        });
        let mut left = current.left.as_ref();
        while let LogicalPlan::Projection(p) = left {
            if !p.expr.iter().all(|e| direct(e).is_some()) {
                return None;
            }
            left = p.input.as_ref();
        }
        match left {
            LogicalPlan::Join(j) if plain_inner(j) => current = j,
            _ => {
                leaves.push(Arc::new(left.clone()));
                break;
            }
        }
    }
    leaves.reverse();
    steps.reverse();
    Some((leaves, steps))
}

/// Whether `plan` is a scan with a filter of its own: a filter on the scan,
/// or pushed into it, under projections and an alias.
fn filtered(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::SubqueryAlias(a) => filtered(&a.input),
        LogicalPlan::Projection(p) => filtered(&p.input),
        LogicalPlan::Filter(f) => matches!(f.input.as_ref(), LogicalPlan::TableScan(_)),
        LogicalPlan::TableScan(t) => !t.filters.is_empty(),
        _ => false,
    }
}

fn reorder(join: &Join) -> Option<LogicalPlan> {
    let (leaves, steps) = chain(join)?;
    if leaves.len() < 3 {
        return None;
    }
    let owner = |c: &Column| -> Option<usize> {
        let mut found = leaves
            .iter()
            .enumerate()
            .filter(|(_, l)| l.schema().has_column(c));
        let (i, _) = found.next()?;
        found.next().is_none().then_some(i)
    };
    // The fact is the relation on one side of every key pair; each join
    // meets it and exactly one other relation.
    let mut pairs: Vec<Vec<(usize, Column, usize, Column)>> = Vec::with_capacity(steps.len());
    for step in &steps {
        let mut keys = Vec::new();
        for (l, r) in &step.on {
            keys.push((owner(l)?, l.clone(), owner(r)?, r.clone()));
        }
        pairs.push(keys);
    }
    let first = &pairs[0][0];
    let fact = [first.0, first.2].into_iter().find(|f| {
        pairs
            .iter()
            .flatten()
            .all(|(a, _, b, _)| (*a == *f) != (*b == *f))
    })?;
    // Each dimension in exactly one join, on the fact only.
    let mut dimension_of = Vec::with_capacity(steps.len());
    for keys in &pairs {
        let other =
            |(a, _, b, _): &(usize, Column, usize, Column)| if *a == fact { *b } else { *a };
        let dim = other(&keys[0]);
        if keys.iter().any(|k| other(k) != dim) {
            return None;
        }
        dimension_of.push(dim);
    }
    let mut seen = dimension_of.clone();
    seen.sort_unstable();
    seen.dedup();
    if seen.len() != dimension_of.len() || seen.contains(&fact) {
        return None;
    }
    // The joins in their current order, then filtered dimensions first.
    let mut order: Vec<usize> = (0..steps.len()).collect();
    order.sort_by_key(|&s| !filtered(&leaves[dimension_of[s]]));
    // The same dimensions in the same order: nothing to gain.
    if order.iter().enumerate().all(|(i, s)| i == *s) {
        return None;
    }
    let mut result = leaves[fact].clone();
    for s in order {
        let dim = dimension_of[s];
        let on = pairs[s]
            .iter()
            .map(|(a, l, _, r)| {
                let (f, d) = if *a == fact { (l, r) } else { (r, l) };
                (Expr::Column(f.clone()), Expr::Column(d.clone()))
            })
            .collect();
        result = Arc::new(LogicalPlan::Join(
            Join::try_new(
                result,
                leaves[dim].clone(),
                on,
                None,
                JoinType::Inner,
                JoinConstraint::On,
                steps[s].null_equality,
                false,
            )
            .ok()?,
        ));
    }
    let columns = join
        .schema
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    let output = Projection::try_new(columns, result).ok()?;
    (output.schema == join.schema).then_some(LogicalPlan::Projection(output))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::{
        LogicalPlanBuilder, col, lit, logical_plan::builder::table_scan,
    };

    fn scan(name: &str, columns: &[&str]) -> LogicalPlanBuilder {
        let schema = Schema::new(
            columns
                .iter()
                .map(|c| Field::new(*c, DataType::Int64, true))
                .collect::<Vec<_>>(),
        );
        table_scan(Some(name), &schema, None).unwrap()
    }

    fn fact() -> LogicalPlanBuilder {
        scan("f", &["d_key", "c_key", "s_key", "value"])
    }

    fn dim(name: &str, filtered: bool) -> LogicalPlan {
        let b = scan(name, &["key", "attr"]);
        let b = if filtered {
            b.filter(col(format!("{name}.attr")).eq(lit(1_i64)))
                .unwrap()
        } else {
            b
        };
        b.build().unwrap()
    }

    /// `dates ⋈ f ⋈ c ⋈ s` as cross-join elimination builds SSB Q4.1:
    /// the unfiltered dimension at the bottom left, the fact on its right.
    fn ssb_like() -> Join {
        let plan = LogicalPlanBuilder::from(dim("dates", false))
            .join(
                fact().build().unwrap(),
                JoinType::Inner,
                (vec!["dates.key"], vec!["f.d_key"]),
                None,
            )
            .unwrap()
            .join(
                dim("c", true),
                JoinType::Inner,
                (vec!["f.c_key"], vec!["c.key"]),
                None,
            )
            .unwrap()
            .project(vec![
                col("dates.attr"),
                col("f.value"),
                col("f.s_key"),
                col("c.attr"),
                col("dates.key"),
                col("f.d_key"),
                col("f.c_key"),
                col("c.key"),
            ])
            .unwrap()
            .join(
                dim("s", true),
                JoinType::Inner,
                (vec!["f.s_key"], vec!["s.key"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        let LogicalPlan::Join(j) = plan else {
            panic!("expected top join")
        };
        j
    }

    #[test]
    fn filtered_dimensions_join_the_fact_first_with_the_same_schema() {
        let original = ssb_like();
        let moved = reorder(&original).expect("a star with an unfiltered dimension first");
        assert_eq!(moved.schema(), &original.schema);
        let text = moved.display_indent().to_string();
        assert_eq!(text.matches("Inner Join:").count(), 3);
        let at = |s: &str| text.find(s).unwrap();
        // The outermost join is printed first: dates last, c first.
        assert!(at("f.d_key = dates.key") < at("f.s_key = s.key"));
        assert!(at("f.s_key = s.key") < at("f.c_key = c.key"));
        // Already in order: a second pass leaves it.
        let LogicalPlan::Projection(p) = moved else {
            panic!("expected the restoring projection")
        };
        let LogicalPlan::Join(j) = p.input.as_ref() else {
            panic!("expected a join")
        };
        assert!(reorder(j).is_none());
    }

    #[test]
    fn a_snowflake_or_a_join_with_a_residual_is_left_alone() {
        // s joins c, not the fact.
        let snowflake = fact()
            .join(
                dim("c", true),
                JoinType::Inner,
                (vec!["f.c_key"], vec!["c.key"]),
                None,
            )
            .unwrap()
            .join(
                dim("s", true),
                JoinType::Inner,
                (vec!["c.attr"], vec!["s.key"]),
                None,
            )
            .unwrap()
            .join(
                dim("dates", false),
                JoinType::Inner,
                (vec!["f.d_key"], vec!["dates.key"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        let LogicalPlan::Join(j) = snowflake else {
            panic!("expected top join")
        };
        assert!(reorder(&j).is_none());

        let mut residual = ssb_like();
        residual.filter = Some(col("f.value").gt(col("s.attr")));
        assert!(reorder(&residual).is_none());

        let mut outer = ssb_like();
        outer.join_type = JoinType::Left;
        assert!(reorder(&outer).is_none());
    }

    #[test]
    fn a_star_below_a_longer_chain_keeps_its_order() -> Result<()> {
        use datafusion::optimizer::OptimizerContext;
        let above = |b: LogicalPlanBuilder| b.filter(col("f.value").gt(lit(0_i64)))?.build();
        // f ⋈ dates ⋈ c is a star, but the next join meets c's columns, so
        // the chain as a whole is not, and nothing moves; not even through a
        // projection between the joins.
        for projected in [false, true] {
            let mut b = fact()
                .join(
                    dim("dates", false),
                    JoinType::Inner,
                    (vec!["f.d_key"], vec!["dates.key"]),
                    None,
                )?
                .join(
                    dim("c", true),
                    JoinType::Inner,
                    (vec!["f.c_key"], vec!["c.key"]),
                    None,
                )?;
            if projected {
                let columns: Vec<Expr> =
                    b.schema().columns().into_iter().map(Expr::Column).collect();
                b = b.project(columns)?;
            }
            let plan = above(b.join(
                dim("s", true),
                JoinType::Inner,
                (vec!["c.attr"], vec!["s.key"]),
                None,
            )?)?;
            let out =
                plan.transform_down(|node| StarOrder.rewrite(node, &OptimizerContext::new()))?;
            assert!(!out.transformed, "projected: {projected}");
        }
        // The same star as a whole chain is reordered from the node above it.
        let star = above(
            fact()
                .join(
                    dim("dates", false),
                    JoinType::Inner,
                    (vec!["f.d_key"], vec!["dates.key"]),
                    None,
                )?
                .join(
                    dim("c", true),
                    JoinType::Inner,
                    (vec!["f.c_key"], vec!["c.key"]),
                    None,
                )?
                .join(
                    dim("s", true),
                    JoinType::Inner,
                    (vec!["f.s_key"], vec!["s.key"]),
                    None,
                )?,
        )?;
        let out = StarOrder.rewrite(star.clone(), &OptimizerContext::new())?;
        assert!(out.transformed);
        assert_eq!(out.data.schema(), star.schema());
        Ok(())
    }

    #[test]
    fn a_star_already_in_order_is_not_rewritten() {
        let plan = fact()
            .join(
                dim("c", true),
                JoinType::Inner,
                (vec!["f.c_key"], vec!["c.key"]),
                None,
            )
            .unwrap()
            .join(
                dim("s", true),
                JoinType::Inner,
                (vec!["f.s_key"], vec!["s.key"]),
                None,
            )
            .unwrap()
            .join(
                dim("dates", false),
                JoinType::Inner,
                (vec!["f.d_key"], vec!["dates.key"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        let LogicalPlan::Join(j) = plan else {
            panic!("expected top join")
        };
        assert!(reorder(&j).is_none());
    }
}
