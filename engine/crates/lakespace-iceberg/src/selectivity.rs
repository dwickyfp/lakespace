//! Refine the fallback cardinality of filters over ordered date columns.
//! No data reads, predicate changes or state shared across scans.

use datafusion::common::{Result, ScalarValue, Statistics, stats::Precision};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, InListExpr, Literal};
use datafusion::physical_expr::{PhysicalExpr, split_conjunction};
use datafusion::physical_plan::operator_statistics::{
    ExtendedStatistics, StatisticsProvider, StatisticsResult,
};
use datafusion::physical_plan::{ExecutionPlan, StatisticsArgs, filter::FilterExec};
use std::sync::Arc;

use crate::LakeSpaceDistributedIcebergScanExec;
use crate::io_stats::{Counter, add};

#[derive(Debug)]
pub struct OrderedDates;

impl StatisticsProvider for OrderedDates {
    fn matches(&self, plan: &dyn ExecutionPlan) -> bool {
        plan.downcast_ref::<FilterExec>().is_some_and(|f| {
            f.input()
                .downcast_ref::<LakeSpaceDistributedIcebergScanExec>()
                .is_some()
        })
    }

    fn compute_statistics(
        &self,
        plan: &dyn ExecutionPlan,
        children: &[ExtendedStatistics],
    ) -> Result<StatisticsResult> {
        let (Some(filter), [child]) = (plan.downcast_ref::<FilterExec>(), children) else {
            return Ok(StatisticsResult::Delegate);
        };
        let input = child.base();
        let Some(estimate) = estimate_rows(filter.predicate(), input) else {
            return Ok(StatisticsResult::Delegate);
        };
        let original = filter.statistics_from_inputs(
            std::slice::from_ref(child.base_arc()),
            &StatisticsArgs::new(),
        )?;
        let Precision::Inexact(rows) = original.num_rows else {
            return Ok(StatisticsResult::Delegate);
        };
        // Respect upstream interval analysis, fetch limits and stronger estimates.
        let fallback = input
            .num_rows
            .with_estimated_selectivity(f64::from(filter.default_selectivity()) / 100.0);
        if fallback.get_value() != Some(&rows) || estimate >= rows {
            return Ok(StatisticsResult::Delegate);
        }
        let mut stats = original.as_ref().clone();
        stats.num_rows = Precision::Inexact(estimate);
        for col in &mut stats.column_statistics {
            if let Precision::Inexact(n) = col.distinct_count {
                col.distinct_count = Precision::Inexact(n.min(estimate));
            }
            if let Precision::Inexact(n) = col.null_count {
                col.null_count = Precision::Inexact(n.min(estimate));
            }
        }
        add(Counter::DateFilterEstimates, 1);
        add(Counter::DateFilterRowsBefore, rows as u64);
        add(Counter::DateFilterRowsAfter, estimate as u64);
        Ok(StatisticsResult::Computed(ExtendedStatistics::new(stats)))
    }
}

type Expr = Arc<dyn PhysicalExpr>;

fn column(expr: &Expr) -> Option<usize> {
    Some(expr.downcast_ref::<Column>()?.index())
}

fn date(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Date32(Some(day)) => Some(i64::from(*day)),
        _ => None,
    }
}

fn category(expr: &Expr, depth: usize) -> Option<(usize, usize)> {
    if depth > 8 {
        return None;
    }
    if let Some(list) = expr.downcast_ref::<InListExpr>() {
        if list.negated() || list.list().is_empty() || list.list().len() > 32 {
            return None;
        }
        for item in list.list() {
            if item.downcast_ref::<Literal>()?.value().is_null() {
                return None;
            }
        }
        return Some((column(list.expr())?, list.list().len()));
    }
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    match binary.op() {
        Operator::Eq if !binary.right().downcast_ref::<Literal>()?.value().is_null() => {
            Some((column(binary.left())?, 1))
        }
        Operator::Or => {
            let (a, n) = category(binary.left(), depth + 1)?;
            let (b, m) = category(binary.right(), depth + 1)?;
            (a == b && n + m <= 32).then_some((a, n + m))
        }
        _ => None,
    }
}

fn estimate_rows(predicate: &Expr, stats: &Statistics) -> Option<usize> {
    let rows = *stats.num_rows.get_value()?;
    let mut edges = Vec::new();
    let mut window = None;
    let mut choice = None;
    let mut lower = None;
    let mut upper = None;
    for term in split_conjunction(predicate) {
        if let Some(pair) = category(term, 0) {
            if choice.replace(pair).is_some() {
                return None;
            }
            continue;
        }
        let binary = term.downcast_ref::<BinaryExpr>()?;
        let left = column(binary.left())?;
        if let Some(right) = column(binary.right()) {
            edges.push(match binary.op() {
                Operator::Lt => (left, right),
                Operator::Gt => (right, left),
                _ => return None,
            });
            if edges.len() > 3 {
                return None;
            }
            continue;
        }
        let day = date(binary.right().downcast_ref::<Literal>()?.value())?;
        if window.replace(left).is_some_and(|idx| idx != left) {
            return None;
        }
        match binary.op() {
            Operator::GtEq => lower = Some(day),
            Operator::Gt => lower = Some(day + 1),
            Operator::Lt => upper = Some(day),
            Operator::LtEq => upper = Some(day + 1),
            _ => return None,
        }
    }
    let idx = window?;
    let (category, values) = choice?;
    let distinct = *stats
        .column_statistics
        .get(category)?
        .distinct_count
        .get_value()?;
    if distinct <= values || edges.is_empty() || rows == 0 {
        return None;
    }
    let bounds = |i: usize| {
        let col = stats.column_statistics.get(i)?;
        Some((
            date(col.min_value.get_value()?)?,
            date(col.max_value.get_value()?)? + 1,
        ))
    };
    let (start, end) = bounds(idx)?;
    let width = upper?.min(end) - lower?.max(start);
    if width <= 0 || width >= end - start {
        return None;
    }

    // For overlapping domains, use the fraction of possible rank orders
    // satisfying a single chain. Avoid multiplying dependent comparisons.
    let mut current = idx;
    let mut chain = vec![idx];
    let mut orders = 1;
    while !edges.is_empty() {
        let pos = edges.iter().position(|&(_, to)| to == current)?;
        current = edges.swap_remove(pos).0;
        let (lo, hi) = bounds(current)?;
        if current == category
            || chain.contains(&current)
            || lo >= hi
            || 2 * (end.min(hi) - start.max(lo)) < (end - start).max(hi - lo)
        {
            return None;
        }
        chain.push(current);
        orders *= chain.len();
    }
    let fraction =
        width as f64 / (end - start) as f64 * values as f64 / distinct as f64 / orders as f64;
    Some(((rows as f64 * fraction).ceil() as usize).max(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::ColumnStatistics;
    use datafusion::physical_expr::{conjunction, expressions::lit};

    fn column_at(i: usize) -> Expr {
        Arc::new(Column::new(&format!("field{i}"), i))
    }

    fn binary(left: Expr, op: Operator, right: Expr) -> Expr {
        Arc::new(BinaryExpr::new(left, op, right))
    }

    fn example() -> (Expr, Statistics) {
        let day = |n| Arc::new(Literal::new(ScalarValue::Date32(Some(n)))) as Expr;
        let predicate = conjunction([
            binary(column_at(1), Operator::Lt, column_at(2)),
            binary(column_at(1), Operator::Gt, column_at(0)),
            binary(column_at(2), Operator::GtEq, day(800)),
            binary(column_at(2), Operator::Lt, day(1165)),
            binary(
                binary(column_at(3), Operator::Eq, lit("A")),
                Operator::Or,
                binary(column_at(3), Operator::Eq, lit("B")),
            ),
        ]);
        let mut columns = vec![
            ColumnStatistics {
                min_value: Precision::Exact(ScalarValue::Date32(Some(0))),
                max_value: Precision::Exact(ScalarValue::Date32(Some(2499))),
                ..ColumnStatistics::new_unknown()
            };
            3
        ];
        columns.push(ColumnStatistics {
            distinct_count: Precision::Inexact(7),
            ..ColumnStatistics::new_unknown()
        });
        (
            predicate,
            Statistics {
                num_rows: Precision::Exact(6_000_000),
                total_byte_size: Precision::Absent,
                column_statistics: columns,
            },
        )
    }

    #[test]
    fn datafusion_refines_the_filter_without_replacing_its_predicate() {
        use crate::{descriptor::ScanDescriptor, planner::encode_schema};
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::physical_plan::{
            StatisticsContext, operator_statistics::StatisticsRegistry,
        };
        let schema = Schema::new(vec![
            Field::new("field0", DataType::Date32, false),
            Field::new("field1", DataType::Date32, false),
            Field::new("field2", DataType::Date32, false),
            Field::new("field3", DataType::Utf8, false),
        ]);
        let (predicate, stats) = example();
        let scan = LakeSpaceDistributedIcebergScanExec::try_new(ScanDescriptor {
            table: Some(Default::default()),
            arrow_schema: encode_schema(&schema).unwrap(),
            ..Default::default()
        })
        .unwrap()
        .with_statistics(stats)
        .unwrap();
        let plan = FilterExec::try_new(predicate, Arc::new(scan)).unwrap();
        let args = StatisticsArgs::new();
        let base = StatisticsContext::new().compute(&plan, &args).unwrap();
        assert_eq!(base.num_rows, Precision::Inexact(1_200_000));
        let mut registry = StatisticsRegistry::new();
        registry.register(Arc::new(OrderedDates));
        let refined = StatisticsContext::new_with_registry(registry)
            .compute(&plan, &args)
            .unwrap();
        assert_eq!(refined.num_rows, Precision::Inexact(41_715));
    }

    #[test]
    fn rank_order_and_category_use_the_same_row_population() {
        let (predicate, stats) = example();
        let estimate = estimate_rows(&predicate, &stats).unwrap();
        assert_eq!(estimate, 41715);
        for (orderings, categories) in [(6, 7), (8, 7), (8, 14)] {
            let mut actual = 0;
            let mut rows = 0;
            for end in 0..2500 {
                for rank in 0..orderings {
                    let (start, mid) = match rank {
                        0 => (end - 2, end - 1),
                        1 => (end - 1, end - 2),
                        2 => (end - 1, end + 1),
                        3 => (end + 1, end - 1),
                        4 => (end + 1, end + 2),
                        _ => (end + 2, end + 1),
                    };
                    for n in 0..categories {
                        // Extra observations duplicate only the selected categories.
                        let category = if n < 7 { n } else { n % 2 };
                        rows += 1;
                        if start < mid && mid < end && (800..1165).contains(&end) && category < 2 {
                            actual += 1;
                        }
                    }
                }
            }
            let mut population = stats.clone();
            population.num_rows = Precision::Exact(rows);
            let n = estimate_rows(&predicate, &population).unwrap();
            let error = n.max(actual) as f64 / n.min(actual).max(1) as f64;
            assert!(error < 1.70, "{actual}: {error}");
        }
    }

    #[test]
    fn missing_stats_cycles_and_unrelated_domains_delegate() {
        let (predicate, mut stats) = example();
        let cycle = conjunction([
            predicate.clone(),
            binary(column_at(2), Operator::Lt, column_at(0)),
        ]);
        assert_eq!(estimate_rows(&cycle, &stats), None);
        stats.column_statistics[0].min_value = Precision::Exact(ScalarValue::Date32(Some(2400)));
        assert_eq!(estimate_rows(&predicate, &stats), None);
        let (predicate, mut stats) = example();
        stats.column_statistics[3].distinct_count = Precision::Absent;
        assert_eq!(estimate_rows(&predicate, &stats), None);
    }
}
