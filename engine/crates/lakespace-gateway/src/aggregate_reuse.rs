//! Reuse the SUM behind a qualifying semi join in a local read.
//!
//! (D SEMI (SELECT k FROM F GROUP BY k HAVING SUM(v) ...)) JOIN F
//! can carry the qualifying per-key SUM through D instead. Keep the
//! outer grouping and merge once per matching D row. No unique key on D
//! is assumed. The two accesses to F must be the very same governed read.
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, ExprSchema, JoinConstraint, NullEquality, Result};
use datafusion::datasource::listing::ListingTable;
use datafusion::datasource::source_as_provider;
use datafusion::functions_aggregate::sum::Sum;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, Aggregate, AggregateUDF, AggregateUDFImpl, Expr, GroupsAccumulator, Join,
    JoinType, LogicalPlan, Operator, Projection, Signature, TableScan, Volatility,
};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use lakespace_iceberg::LakeSpaceIcebergTableProvider;

#[derive(Debug)]
pub(crate) struct AggregateReuse {
    // Only fixtures whose input files are immutable for the entire run.
    pub(crate) immutable_parquet: bool,
}

impl OptimizerRule for AggregateReuse {
    fn name(&self) -> &str {
        "lakespace_aggregate_reuse"
    }
    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }
    fn rewrite(
        &self,
        plan: LogicalPlan,
        _: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        if let LogicalPlan::Aggregate(outer) = &plan
            && let Some(new) = reuse(outer, self.immutable_parquet)
        {
            return Ok(Transformed::yes(new));
        }
        Ok(Transformed::no(plan))
    }
}

// A normal SUM over the partial decimal would widen its precision again.
// Use DataFusion's own accumulator and state layout with the original
// return type, preserving its null, overflow, grouped and spill semantics.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MergeSum(Signature);

impl AggregateUDFImpl for MergeSum {
    fn name(&self) -> &str {
        "lakespace_merge_sum"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        match args {
            [ty @ DataType::Decimal128(_, _)] => Ok(ty.clone()),
            _ => datafusion::common::plan_err!("invalid partial SUM state"),
        }
    }
    fn accumulator(&self, args: AccumulatorArgs<'_>) -> Result<Box<dyn Accumulator>> {
        Sum::new().accumulator(args)
    }
    fn state_fields(&self, args: StateFieldsArgs<'_>) -> Result<Vec<FieldRef>> {
        Sum::new().state_fields(args)
    }
    fn groups_accumulator_supported(&self, args: AccumulatorArgs<'_>) -> bool {
        Sum::new().groups_accumulator_supported(args)
    }
    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs<'_>,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        Sum::new().create_groups_accumulator(args)
    }
}

fn direct(e: &Expr) -> Option<&Column> {
    if let Expr::Column(c) = e
        && c.relation.is_some()
    {
        Some(c)
    } else {
        None
    }
}

fn sum_input(agg: &Aggregate) -> Option<&Column> {
    let [Expr::AggregateFunction(fun)] = agg.aggr_expr.as_slice() else {
        return None;
    };
    let p = &fun.params;
    let [arg] = p.args.as_slice() else {
        return None;
    };
    if !fun.func.inner().is::<Sum>()
        || p.distinct
        || p.filter.is_some()
        || !p.order_by.is_empty()
        || p.null_treatment.is_some()
    {
        return None;
    }
    direct(arg)
}

fn equijoin(j: &Join, kind: JoinType) -> Option<(&Column, &Column)> {
    let [(left, right)] = j.on.as_slice() else {
        return None;
    };
    if j.join_type != kind
        || j.join_constraint != JoinConstraint::On
        || j.filter.is_some()
        || j.null_aware
        || j.null_equality != NullEquality::NullEqualsNothing
    {
        return None;
    }
    Some((direct(left)?, direct(right)?))
}

fn identical(a: &TableScan, b: &TableScan, immutable_parquet: bool) -> bool {
    if a.table_name != b.table_name
        || a.projected_schema != b.projected_schema
        || a.projection != b.projection
        || a.fetch.is_some()
        || b.fetch.is_some()
        || !a.filters.is_empty()
        || !b.filters.is_empty()
    {
        return false;
    }
    let (Ok(x), Ok(y)) = (source_as_provider(&a.source), source_as_provider(&b.source)) else {
        return false;
    };
    // Static Parquet tables registered by this gateway share a provider.
    if immutable_parquet && x.downcast_ref::<ListingTable>().is_some() && Arc::ptr_eq(&x, &y) {
        return true;
    }
    // Require the full binding, including file subset and exact snapshot,
    // even for compactions considered equivalent by the result cache.
    let (Some(x), Some(y)) = (
        x.downcast_ref::<LakeSpaceIcebergTableProvider>(),
        y.downcast_ref::<LakeSpaceIcebergTableProvider>(),
    ) else {
        return false;
    };
    !x.binding().table_uuid.is_empty()
        && !x.binding().metadata_location.is_empty()
        && x.binding().snapshot_id > 0
        && x.binding() == y.binding()
        && x.catalog_object_id() == y.catalog_object_id()
}

struct Reuse<'a> {
    fact: &'a TableScan,
    key: &'a Column,
    value: &'a Column,
    link: &'a Column,
    state: &'a DataType,
    immutable_parquet: bool,
}
fn project(expr: Vec<Expr>, input: LogicalPlan) -> Option<LogicalPlan> {
    Projection::try_new(expr, Arc::new(input))
        .ok()
        .map(LogicalPlan::Projection)
}

impl Reuse<'_> {
    // Walk just the path that carries the same direct join key. Do not
    // move through filters, limits, masks, computed aliases or outer joins.
    fn carry(&self, plan: &LogicalPlan) -> Option<LogicalPlan> {
        if plan.schema().has_column(self.value) || !plan.schema().has_column(self.link) {
            return None;
        }
        match plan {
            LogicalPlan::Projection(p) if p.expr.iter().all(|e| direct(e).is_some()) => {
                let mut expr = p.expr.clone();
                expr.push(Expr::Column(self.value.clone()));
                project(expr, self.carry(&p.input)?)
            }
            LogicalPlan::Join(j) if equijoin(j, JoinType::Inner).is_some() => {
                let (left, right) = match (
                    j.left.schema().has_column(self.link),
                    j.right.schema().has_column(self.link),
                ) {
                    (true, false) => (Arc::new(self.carry(&j.left)?), j.right.clone()),
                    (false, true) => (j.left.clone(), Arc::new(self.carry(&j.right)?)),
                    _ => return None,
                };
                Join::try_new(
                    left,
                    right,
                    j.on.clone(),
                    None,
                    JoinType::Inner,
                    JoinConstraint::On,
                    j.null_equality,
                    false,
                )
                .ok()
                .map(LogicalPlan::Join)
            }
            LogicalPlan::Join(j) => self.replace_semi(j),
            _ => None,
        }
    }

    fn replace_semi(&self, j: &Join) -> Option<LogicalPlan> {
        let (link, rhs) = equijoin(j, JoinType::LeftSemi)?;
        let LogicalPlan::SubqueryAlias(alias) = j.right.as_ref() else {
            return None;
        };
        if link != self.link || alias.schema.columns().as_slice() != [rhs.clone()] {
            return None;
        }
        let LogicalPlan::Projection(p) = alias.input.as_ref() else {
            return None;
        };
        let [key] = p.expr.as_slice() else {
            return None;
        };
        let LogicalPlan::Filter(having) = p.input.as_ref() else {
            return None;
        };
        let LogicalPlan::Aggregate(a) = having.input.as_ref() else {
            return None;
        };
        let LogicalPlan::TableScan(fact) = a.input.as_ref() else {
            return None;
        };
        let [group] = a.group_expr.as_slice() else {
            return None;
        };
        let Expr::BinaryExpr(cond) = &having.predicate else {
            return None;
        };
        let sum = a.schema.columns().get(1)?.clone();
        if direct(key)? != self.key
            || direct(group)? != self.key
            || sum_input(a)? != self.value
            || a.schema.field(1).data_type() != self.state
            || !identical(self.fact, fact, self.immutable_parquet)
            || !matches!(
                cond.op,
                Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq | Operator::Eq
            )
            || !matches!(cond.left.as_ref(),Expr::Column(c) if *c==sum)
            || !matches!(cond.right.as_ref(), Expr::Literal(_, _))
        {
            return None;
        }
        let join = Join::try_new(
            j.left.clone(),
            p.input.clone(),
            vec![(Expr::Column(link.clone()), key.clone())],
            None,
            JoinType::Inner,
            JoinConstraint::On,
            j.null_equality,
            false,
        )
        .ok()?;
        let mut cols: Vec<_> = j
            .left
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        cols.push(
            Expr::Column(sum).alias_qualified(self.value.relation.clone(), self.value.name.clone()),
        );
        project(cols, LogicalPlan::Join(join))
    }
}

fn reuse(outer: &Aggregate, immutable_parquet: bool) -> Option<LogicalPlan> {
    let value = sum_input(outer)?;
    let input = match outer.input.as_ref() {
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| direct(e).is_some()) => {
            p.input.as_ref()
        }
        other => other,
    };
    let LogicalPlan::Join(j) = input else {
        return None;
    };
    let (link, key) = equijoin(j, JoinType::Inner)?;
    let LogicalPlan::TableScan(fact) = j.right.as_ref() else {
        return None;
    };
    let ty = fact
        .projected_schema
        .field_from_column(value)
        .ok()?
        .data_type();
    if key == value
        || !fact.projected_schema.has_column(key)
        || !matches!(ty, DataType::Decimal128(_, _))
        || !outer
            .group_expr
            .iter()
            .all(|e| direct(e).is_some_and(|c| j.left.schema().has_column(c)))
        || !outer.group_expr.iter().any(|e| direct(e) == Some(link))
    {
        return None;
    }
    let (qualifier, field) = outer.schema.qualified_field(outer.group_expr.len());
    let state = field.data_type();
    let carried = Reuse {
        immutable_parquet,
        fact,
        key,
        value,
        link,
        state,
    }
    .carry(&j.left)?;
    let merge = AggregateUDF::new_from_impl(MergeSum(Signature::exact(
        vec![state.clone()],
        Volatility::Immutable,
    )));
    let merged = merge
        .call(vec![Expr::Column(value.clone())])
        .alias_qualified(qualifier.cloned(), field.name());
    let new = Aggregate::try_new(Arc::new(carried), outer.group_expr.clone(), vec![merged]).ok()?;
    if !new.schema.iter().eq(outer.schema.iter()) {
        return None;
    }
    Some(LogicalPlan::Aggregate(new))
}

#[cfg(test)]
#[path = "aggregate_reuse/tests.rs"]
mod tests;
