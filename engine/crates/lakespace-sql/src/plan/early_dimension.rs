//! Inner-join reassociation for a dimension with an equality filter: apply
//! the dimension before a chain of joins expands its input (TPC-H Q7). Keep
//! the full join (including duplicates), never substitute a semi join.

use datafusion::common::tree_node::Transformed;
use datafusion::common::{JoinConstraint, Result};
use datafusion::logical_expr::{Expr, Join, JoinType, LogicalPlan, Operator, Projection};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// DataFusion's optimizer rules with [`EarlyDimension`] last, after filter
/// pushdown has placed each dimension's equality filter on its scan.
pub(crate) fn optimizer_rules(
    mut rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>,
) -> Vec<Arc<dyn OptimizerRule + Send + Sync>> {
    if !rules.iter().any(|r| r.name() == EarlyDimension.name()) {
        rules.push(Arc::new(EarlyDimension));
    }
    rules
}

#[derive(Debug)]
pub(crate) struct EarlyDimension;

impl OptimizerRule for EarlyDimension {
    fn name(&self) -> &str {
        "lakespace_early_dimension"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Join(join) = &plan
            && let Some(new) = reassociate(join)
        {
            return Ok(Transformed::yes(new));
        }
        Ok(Transformed::no(plan))
    }
}

fn direct(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(c) if c.relation.is_some())
}

fn inner(join: &Join) -> bool {
    join.join_type == JoinType::Inner
        && join.join_constraint == JoinConstraint::On
        && join.filter.is_none()
        && !join.null_aware
        && !join.on.is_empty()
        && join.on.iter().all(|(l, r)| direct(l) && direct(r))
}

// Only accept equality to a constant or a bounded pair of alternatives
// on the very same column. Never split or distribute the predicate.
fn dimension_key(predicate: &Expr) -> Option<&datafusion::common::Column> {
    let Expr::BinaryExpr(eq) = predicate else {
        return None;
    };
    let Expr::Column(key) = eq.left.as_ref() else {
        return None;
    };
    (eq.op == Operator::Eq
        && key.relation.is_some()
        && matches!(eq.right.as_ref(), Expr::Literal(value, _) if !value.is_null()))
    .then_some(key)
}

fn dimension(plan: &LogicalPlan) -> bool {
    // The entire right relation moves as a unit. We do not cross aliases
    // or resolve unqualified names on the left of the join.
    let plan = match plan {
        LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
        other => other,
    };
    let plan = match plan {
        LogicalPlan::Projection(p) if p.expr.iter().all(direct) => p.input.as_ref(),
        other => other,
    };
    let LogicalPlan::Filter(f) = plan else {
        return false;
    };
    let Expr::BinaryExpr(eq) = &f.predicate else {
        return false;
    };
    let selected = dimension_key(&f.predicate).is_some()
        || (eq.op == Operator::Or
            && dimension_key(&eq.left).is_some_and(|key| dimension_key(&eq.right) == Some(key)));
    selected
        && matches!(&*f.input, LogicalPlan::TableScan(t) if t.fetch.is_none() && t.filters.iter().all(|e| e == &f.predicate))
}

fn over(join: &Join, left: Arc<LogicalPlan>) -> Option<LogicalPlan> {
    Join::try_new(
        left,
        join.right.clone(),
        join.on.clone(),
        None,
        join.join_type,
        join.join_constraint,
        join.null_equality,
        false,
    )
    .ok()
    .map(LogicalPlan::Join)
}

fn reassociate(join: &Join) -> Option<LogicalPlan> {
    if !inner(join) || !dimension(&join.right) {
        return None;
    }
    let [(Expr::Column(key), Expr::Column(rhs))] = join.on.as_slice() else {
        return None;
    };
    if !join.right.schema().has_column(rhs) || join.right.schema().has_column(key) {
        return None;
    }
    let mut path = Vec::new();
    let mut input = &join.left;
    let mut joins = 0;
    let mut last_was_dimension = false;
    // Walk only through unambiguous pass-through nodes. In particular,
    // never cross an alias, policy filter, limit, aggregate or outer join.
    loop {
        if !input.schema().has_column(key) {
            return None;
        }
        let child = match input.as_ref() {
            LogicalPlan::TableScan(t) if t.filters.is_empty() && t.fetch.is_none() => break,
            LogicalPlan::Projection(p) if p.expr.iter().all(direct) => &p.input,
            LogicalPlan::Join(j) if inner(j) && !j.right.schema().has_column(key) => {
                joins += 1;
                last_was_dimension = dimension(&j.right);
                &j.left
            }
            _ => return None,
        };
        path.push(input.as_ref());
        input = child;
    }
    // Don't displace a previously placed dimension on later passes.
    if joins < 2 || last_was_dimension {
        return None;
    }
    let extra = join.right.schema().columns();
    let mut result = over(join, input.clone())?;
    for step in path.into_iter().rev() {
        result = match step {
            LogicalPlan::Join(j) => over(j, Arc::new(result))?,
            LogicalPlan::Projection(p) => {
                let mut expressions = p.expr.clone();
                expressions.extend(extra.iter().cloned().map(Expr::Column));
                LogicalPlan::Projection(Projection::try_new(expressions, Arc::new(result)).ok()?)
            }
            _ => return None,
        };
    }
    // Restore the original qualified field order and metadata. Decline the
    // rewrite if building or resolving any intermediate schema failed.
    let columns = join
        .schema
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect();
    let output = Projection::try_new(columns, Arc::new(result)).ok()?;
    (output.schema == join.schema).then_some(LogicalPlan::Projection(output))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::{
        LogicalPlanBuilder, col, lit, logical_plan::builder::table_scan,
    };

    fn scan(name: &str) -> LogicalPlanBuilder {
        let schema = Schema::new(vec![
            Field::new("key", DataType::Int64, true),
            Field::new("value", DataType::Int64, true),
        ]);
        table_scan(Some(name), &schema, None).unwrap()
    }

    fn tree(kind: JoinType, limited: bool) -> Result<Join> {
        let mut left = scan("a")
            .join(
                scan("b").build()?,
                kind,
                (vec!["a.key"], vec!["b.key"]),
                None,
            )?
            .project(vec![col("a.value"), col("b.value")])?;
        if limited {
            left = left.limit(0, Some(5))?;
        }
        let d = scan("d")
            .filter(col("d.value").eq(lit(3_i64)))?
            .project(vec![col("d.key")])?
            .build()?;
        let plan = left
            .join(
                scan("c").build()?,
                JoinType::Inner,
                (vec!["b.value"], vec!["c.key"]),
                None,
            )?
            .join(d, JoinType::Inner, (vec!["a.value"], vec!["d.key"]), None)?
            .build()?;
        let LogicalPlan::Join(j) = plan else {
            panic!("expected top join")
        };
        Ok(j)
    }

    #[test]
    fn earlier_dimension_retains_every_join_and_the_qualified_schema() -> Result<()> {
        let original = tree(JoinType::Inner, false)?;
        let moved = reassociate(&original).expect("eligible filtered dimension");
        assert_eq!(moved.schema(), &original.schema);
        let plan = moved.display_indent().to_string();
        assert_eq!(plan.matches("Inner Join:").count(), 3);
        let location = |s: &str| plan.find(s).unwrap();
        assert!(location("b.value = c.key") < location("a.key = b.key"));
        assert!(location("a.key = b.key") < location("a.value = d.key"));
        // The top join now has an unfiltered RHS. A second pass is a no-op.
        let LogicalPlan::Projection(p) = moved else {
            panic!("expected restore projection")
        };
        let LogicalPlan::Join(j) = p.input.as_ref() else {
            panic!("expected join")
        };
        assert!(reassociate(j).is_none());
        Ok(())
    }

    #[test]
    fn leaves_barriers_non_equi_and_unfiltered_dimensions_untouched() -> Result<()> {
        assert!(reassociate(&tree(JoinType::Left, false)?).is_none());
        assert!(reassociate(&tree(JoinType::Inner, true)?).is_none());
        let mut j = tree(JoinType::Inner, false)?;
        j.filter = Some(col("a.value").gt(col("d.key")));
        assert!(reassociate(&j).is_none());
        j.filter = None;
        j.right = Arc::new(scan("d").build()?);
        assert!(reassociate(&j).is_none());
        Ok(())
    }

    #[test]
    fn aliased_dimension_moves_intact_only_with_one_filtered_column() -> Result<()> {
        let mut join = tree(JoinType::Inner, false)?;
        for (other, applies) in [("source.value", true), ("source.key", false)] {
            join.right = Arc::new(
                scan("source")
                    .filter(
                        col("source.value")
                            .eq(lit(7_i64))
                            .or(col(other).eq(lit(8_i64))),
                    )?
                    .project(vec![col("source.key")])?
                    .alias("d")?
                    .build()?,
            );
            let moved = reassociate(&join);
            assert_eq!(moved.is_some(), applies);
            if let Some(plan) = moved {
                assert_eq!(plan.schema(), &join.schema);
                let text = plan.display_indent().to_string();
                assert_eq!(text.matches("SubqueryAlias: d").count(), 1);
                assert_eq!(text.matches(" OR ").count(), 1);
                assert!(
                    text.find("a.key = b.key").unwrap() < text.find("a.value = d.key").unwrap()
                );
            }
        }
        Ok(())
    }
}
