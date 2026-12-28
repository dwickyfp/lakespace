//! Aggregate state of a grouped stream pipeline (`refresh_mode`
//! `aggregate`).
//!
//! When every aggregate of the `GROUP BY` is `SUM` or `AVG` of whole
//! numbers or decimals, or `COUNT`, a group's result follows from a few
//! running totals: its row count, and for each aggregate its sum and its
//! count of non-NULL values. The target keeps those totals beside the
//! result, in hidden columns (named with the `lakespace$` prefix, after the
//! query's own columns, and left out of every read). A run then works out
//! the totals of the changed rows alone, signed (removed rows count
//! negative), adds them to the touched groups' stored totals and writes
//! those groups again; a group whose row count reaches zero is removed. The
//! sources are read only where the changed rows join them.
//!
//! The changed rows of each scan join the other scans as the telescoping
//! sum needs: scans before it read their new snapshots, scans after it
//! their old ones, so every changed combination of source rows is counted
//! exactly once.

use datafusion::arrow::array::Int64Array;
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::logical_expr::{Case, Cast, lit};

use super::*;

/// The hidden column with each group's row count; its presence among a
/// target's columns marks a pipeline that keeps aggregate state.
pub(crate) const ROWS: &str = lakespace_sql::plan::materialized::STATE_ROWS;
/// The prefix of every hidden state column.
pub(crate) const HIDDEN: &str = lakespace_sql::plan::materialized::HIDDEN_PREFIX;

fn sum_name(a: usize) -> String {
    format!("lakespace$sum{a}")
}

fn count_name(a: usize) -> String {
    format!("lakespace$count{a}")
}

/// One aggregate whose result follows from running totals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// `SUM(x)`: its result column holds the sum; a hidden column counts
    /// the non-NULL values, since a group of NULLs sums to NULL.
    Sum,
    /// `COUNT(x)`: its result column holds the count.
    Count,
    /// `COUNT(*)`: its result column holds the count.
    CountAll,
    /// `AVG(x)` of whole numbers or decimals (an exact `DECIMAL`): hidden
    /// sum and count columns.
    Avg,
}

/// `COUNT(*)`, as the planner spells it.
fn count_rows() -> Expr {
    count(lit(ScalarValue::Int64(Some(1))))
}

fn is_hidden(expr: &Expr) -> bool {
    matches!(expr, Expr::Alias(a) if a.name.starts_with(HIDDEN))
}

/// The kind of one aggregate expression, if it keeps exact running totals.
fn kind(expr: &Expr, input: &datafusion::common::DFSchema) -> Option<Kind> {
    let Expr::AggregateFunction(f) = expr.clone().unalias_nested().data else {
        return None;
    };
    let p = &f.params;
    if p.distinct || p.filter.is_some() || !p.order_by.is_empty() || p.null_treatment.is_some() {
        return None;
    }
    let [arg] = p.args.as_slice() else {
        return None;
    };
    let ty = arg.to_field(input).ok()?.1.data_type().clone();
    match f.func.name() {
        "count" => Some(match arg {
            Expr::Literal(v, _) if !v.is_null() => Kind::CountAll,
            _ => Kind::Count,
        }),
        "sum" if ty.is_integer() || matches!(ty, DataType::Decimal128(..)) => Some(Kind::Sum),
        "avg" if ty.is_integer() || matches!(ty, DataType::Decimal128(..)) => Some(Kind::Avg),
        _ => None,
    }
}

/// The aggregate `depth` nodes below the root of `plan`, and the kinds of
/// its own (not hidden) aggregates, when the pipeline over `plan` can keep
/// aggregate state: no `HAVING` or other filter above the aggregate, every
/// output column the plain value of a grouping expression or an aggregate,
/// and each `SUM` and `COUNT` among the output columns.
pub(crate) fn stateful(plan: &LogicalPlan) -> Option<(usize, Vec<Kind>)> {
    let chain = top_chain(plan).ok()?;
    let (last, above) = chain.split_last()?;
    let LogicalPlan::Aggregate(aggregate) = *last else {
        return None;
    };
    if aggregate.group_expr.is_empty() || !select_project_join(&aggregate.input) {
        return None;
    }
    if above.iter().any(|node| {
        !matches!(
            node,
            LogicalPlan::Projection(_) | LogicalPlan::SubqueryAlias(_) | LogicalPlan::Sort(_)
        )
    }) {
        return None;
    }
    let own = aggregate
        .aggr_expr
        .iter()
        .take_while(|e| !is_hidden(e))
        .count();
    if aggregate.aggr_expr[own..].iter().any(|e| !is_hidden(e)) {
        return None;
    }
    let input = aggregate.input.schema();
    let kinds = aggregate.aggr_expr[..own]
        .iter()
        .map(|e| kind(e, input))
        .collect::<Option<Vec<_>>>()?;
    let groups = aggregate.group_expr.len();
    let sources = group_columns(&chain, aggregate.schema.fields().len());
    if sources.iter().any(Option::is_none) {
        return None;
    }
    for (a, kind) in kinds.iter().enumerate() {
        if *kind != Kind::Avg && !sources.contains(&Some(groups + a)) {
            return None;
        }
    }
    Some((chain.len() - 1, kinds))
}

/// The hidden columns `augment` adds for `kinds`, in order.
pub(crate) fn hidden_columns(kinds: &[Kind]) -> Vec<String> {
    let mut names = vec![ROWS.to_owned()];
    for (a, kind) in kinds.iter().enumerate() {
        match kind {
            Kind::Sum => names.push(count_name(a)),
            Kind::Avg => {
                names.push(sum_name(a));
                names.push(count_name(a));
            }
            Kind::Count | Kind::CountAll => {}
        }
    }
    names
}

/// `plan` computing the hidden state columns too, after its own output
/// columns: the aggregate gains them and every node above passes them on.
pub(crate) fn augment(
    plan: &LogicalPlan,
    depth: usize,
    kinds: &[Kind],
) -> LakeSpaceResult<LogicalPlan> {
    let LogicalPlan::Aggregate(aggregate) = below(plan, depth) else {
        return Err(engine("the grouped pipeline lost its aggregate"));
    };
    let mut aggr_expr = aggregate.aggr_expr.clone();
    aggr_expr.push(count_rows().alias(ROWS));
    for (a, kind) in kinds.iter().enumerate() {
        let arg = || match aggregate.aggr_expr[a].clone().unalias_nested().data {
            Expr::AggregateFunction(f) => Ok(f.params.args[0].clone()),
            _ => Err(engine("a stream pipeline aggregate changed")),
        };
        match kind {
            Kind::Sum => aggr_expr.push(count(arg()?).alias(count_name(a))),
            Kind::Avg => {
                aggr_expr.push(sum(arg()?).alias(sum_name(a)));
                aggr_expr.push(count(arg()?).alias(count_name(a)));
            }
            Kind::Count | Kind::CountAll => {}
        }
    }
    let hidden = hidden_columns(kinds);
    let rebuilt = LogicalPlan::Aggregate(
        Aggregate::try_new(
            aggregate.input.clone(),
            aggregate.group_expr.clone(),
            aggr_expr,
        )
        .map_err(lakespace_sql::plan::engine_error)?,
    );
    passed_on(plan, depth, rebuilt, &hidden).map_err(lakespace_sql::plan::engine_error)
}

/// The nodes above the aggregate, rebuilt over `with`, each projection
/// passing the `hidden` columns on.
fn passed_on(
    plan: &LogicalPlan,
    depth: usize,
    with: LogicalPlan,
    hidden: &[String],
) -> datafusion::common::Result<LogicalPlan> {
    if depth == 0 {
        return Ok(with);
    }
    let child = passed_on(plan.inputs()[0], depth - 1, with, hidden)?;
    let mut exprs = plan.expressions();
    if let LogicalPlan::Projection(_) = plan {
        exprs.extend(
            hidden
                .iter()
                .map(|n| Expr::Column(Column::new_unqualified(n))),
        );
    }
    plan.with_new_exprs(exprs, vec![child])
}

/// The state layout: one row per group of signed totals.
fn key_name(i: usize) -> String {
    format!("lakespace$k{i}")
}
const R: &str = "lakespace$r";
fn s_name(a: usize) -> String {
    format!("lakespace$s{a}")
}
fn n_name(a: usize) -> String {
    format!("lakespace$n{a}")
}

fn column(name: &str) -> Expr {
    Expr::Column(Column::new_unqualified(name))
}

fn cast(expr: Expr, ty: &DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(expr), ty.clone()))
}

fn zero(ty: &DataType) -> Expr {
    cast(lit(ScalarValue::Int64(Some(0))), ty)
}

fn coalesce(expr: Expr, ty: &DataType) -> Expr {
    datafusion::functions::core::expr_fn::coalesce(vec![expr, zero(ty)])
}

fn signed(expr: Expr, sign: i64) -> Expr {
    if sign < 0 {
        Expr::Negative(Box::new(expr))
    } else {
        expr
    }
}

/// What one aggregate's totals are stored as: the target positions of its
/// sum and count, and the sum's type.
struct Totals {
    kind: Kind,
    sum: Option<(usize, DataType)>,
    count: usize,
}

/// The change of an `aggregate` run, from the netted source changes and
/// the target's rows as the visible publication left them (`target`).
#[allow(clippy::too_many_arguments)]
pub(super) async fn change(
    session: &LakeSpaceSession,
    plan: &LogicalPlan,
    depth: usize,
    keys: &[usize],
    kinds: &[Kind],
    scans: &[Occurrence],
    changed: &HashMap<TableReference, (Delta, Arc<dyn TableProvider>)>,
    target: Arc<dyn TableProvider>,
    output: &SchemaRef,
) -> LakeSpaceResult<Option<KeyedChange>> {
    let LogicalPlan::Aggregate(aggregate) = below(plan, depth) else {
        return Ok(None);
    };
    let chain = top_chain(plan).map_err(engine)?;
    let groups = aggregate.group_expr.len();
    let sources = group_columns(&chain, aggregate.schema.fields().len());
    let names: Vec<String> = output.fields().iter().map(|f| f.name().clone()).collect();
    let position = |name: &str| {
        names
            .iter()
            .position(|n| n == name)
            .ok_or_else(|| engine(format!("the stream pipeline target has no column {name}")))
    };
    let result_of = |a: usize| {
        sources
            .iter()
            .position(|s| *s == Some(groups + a))
            .ok_or_else(|| engine("a stream pipeline aggregate is not an output column"))
    };
    let mut totals = vec![];
    for (a, kind) in kinds.iter().enumerate() {
        totals.push(match kind {
            Kind::Sum => {
                let at = result_of(a)?;
                Totals {
                    kind: *kind,
                    sum: Some((at, output.field(at).data_type().clone())),
                    count: position(&count_name(a))?,
                }
            }
            Kind::Avg => {
                let at = position(&sum_name(a))?;
                Totals {
                    kind: *kind,
                    sum: Some((at, output.field(at).data_type().clone())),
                    count: position(&count_name(a))?,
                }
            }
            Kind::Count | Kind::CountAll => Totals {
                kind: *kind,
                sum: None,
                count: result_of(a)?,
            },
        });
    }
    let rows_at = position(ROWS)?;
    let key_types: Vec<DataType> = keys
        .iter()
        .map(|k| output.field(*k).data_type().clone())
        .collect();

    // The signed totals of the changed rows, per group.
    let old: HashMap<TableReference, Arc<dyn TableProvider>> = changed
        .iter()
        .map(|(name, (_, provider))| (name.clone(), provider.clone()))
        .collect();
    let mut partials = vec![];
    for (k, scan) in scans.iter().enumerate() {
        let Some((delta, _)) = changed.get(&scan.source) else {
            continue;
        };
        for (sign, batch) in [(-1i64, &delta.removed), (1, &delta.added)] {
            if batch.num_rows() == 0 {
                continue;
            }
            let term = telescoped(&aggregate.input, k, batch, &old, session)?;
            let mut aggr = vec![count_rows().alias(R)];
            for (a, t) in totals.iter().enumerate() {
                let arg = match aggregate.aggr_expr[a].clone().unalias_nested().data {
                    Expr::AggregateFunction(f) => f.params.args[0].clone(),
                    _ => return Ok(None),
                };
                if t.sum.is_some() {
                    aggr.push(sum(arg.clone()).alias(s_name(a)));
                }
                aggr.push(match t.kind {
                    Kind::CountAll => count_rows().alias(n_name(a)),
                    _ => count(arg).alias(n_name(a)),
                });
            }
            let grouped = LogicalPlan::Aggregate(
                Aggregate::try_new(Arc::new(term), aggregate.group_expr.clone(), aggr)
                    .map_err(lakespace_sql::plan::engine_error)?,
            );
            let mut layout: Vec<Expr> = key_types
                .iter()
                .enumerate()
                .map(|(i, ty)| {
                    cast(
                        Expr::Column(Column::from(grouped.schema().qualified_field(i))),
                        ty,
                    )
                    .alias(key_name(i))
                })
                .collect();
            layout.push(signed(column(R), sign).alias(R));
            for (a, t) in totals.iter().enumerate() {
                if let Some((_, ty)) = &t.sum {
                    layout.push(
                        signed(coalesce(cast(column(&s_name(a)), ty), ty), sign).alias(s_name(a)),
                    );
                }
                layout.push(signed(column(&n_name(a)), sign).alias(n_name(a)));
            }
            let projected = LogicalPlanBuilder::from(grouped)
                .project(layout)
                .and_then(|b| b.build())
                .map_err(lakespace_sql::plan::engine_error)?;
            partials.extend(collect(session, projected).await?);
        }
    }
    let partials: Vec<RecordBatch> = partials.into_iter().filter(|b| b.num_rows() > 0).collect();
    let key_names: Vec<String> = keys.iter().map(|k| names[*k].clone()).collect();
    let key_schema = Arc::new(Schema::new(
        keys.iter()
            .map(|k| output.field(*k).clone())
            .collect::<Vec<_>>(),
    ));
    if partials.is_empty() {
        return Ok(Some(KeyedChange {
            key_names,
            touched: vec![],
            rows: vec![],
        }));
    }
    // Plain fields for both inputs of the sum: the target's carry Parquet
    // field ids, the changes' none.
    let layout_schema = Arc::new(Schema::new(
        partials[0]
            .schema()
            .fields()
            .iter()
            .map(|f| {
                datafusion::arrow::datatypes::Field::new(f.name(), f.data_type().clone(), true)
            })
            .collect::<Vec<_>>(),
    ));
    let relabel = |batches: Vec<RecordBatch>| {
        batches
            .into_iter()
            .filter(|b| b.num_rows() > 0)
            .map(|b| {
                RecordBatch::try_new(layout_schema.clone(), b.columns().to_vec()).map_err(engine)
            })
            .collect::<LakeSpaceResult<Vec<_>>>()
    };
    let touched = partials
        .iter()
        .map(|b| {
            RecordBatch::try_new(key_schema.clone(), b.columns()[..keys.len()].to_vec())
                .map_err(engine)
        })
        .collect::<LakeSpaceResult<Vec<_>>>()?;

    // The touched groups' stored totals, in the same layout.
    let keys_table = restrict_to(&touched, &key_schema)?;
    let stored = (|| -> datafusion::common::Result<LogicalPlan> {
        let stored =
            LogicalPlanBuilder::scan("lakespace$pipeline_state", provider_as_source(target), None)?;
        let left: Vec<Expr> = keys.iter().map(|k| column(&names[*k])).collect();
        let right: Vec<Expr> = (0..keys.len())
            .map(|i| {
                Expr::Column(Column::new(
                    Some("lakespace$pipeline_keys"),
                    format!("lakespace$key{i}"),
                ))
            })
            .collect();
        let joined = stored
            .join_with_expr_keys(keys_table, JoinType::LeftSemi, (left, right), None)?
            .build()?;
        let joined = match joined {
            LogicalPlan::Join(mut join) => {
                join.null_equality = NullEquality::NullEqualsNull;
                LogicalPlan::Join(join)
            }
            other => other,
        };
        let mut layout: Vec<Expr> = key_types
            .iter()
            .enumerate()
            .map(|(i, ty)| cast(column(&names[keys[i]]), ty).alias(key_name(i)))
            .collect();
        layout.push(cast(column(ROWS), &DataType::Int64).alias(R));
        for (a, t) in totals.iter().enumerate() {
            if let Some((at, ty)) = &t.sum {
                layout.push(coalesce(column(&names[*at]), ty).alias(s_name(a)));
            }
            layout.push(cast(column(&names[t.count]), &DataType::Int64).alias(n_name(a)));
        }
        LogicalPlanBuilder::from(joined).project(layout)?.build()
    })()
    .map_err(lakespace_sql::plan::engine_error)?;
    let mut inputs = relabel(collect(session, stored).await?)?;
    inputs.extend(relabel(partials)?);
    let built = (|| -> datafusion::common::Result<LogicalPlan> {
        let unioned = LogicalPlanBuilder::scan(
            "lakespace$pipeline_totals",
            provider_as_source(Arc::new(MemTable::try_new(
                layout_schema.clone(),
                vec![inputs],
            )?)),
            None,
        )?
        .build()?;
        let mut totals_expr = vec![sum(column(R)).alias(R)];
        for (a, t) in totals.iter().enumerate() {
            if t.sum.is_some() {
                totals_expr.push(sum(column(&s_name(a))).alias(s_name(a)));
            }
            totals_expr.push(sum(column(&n_name(a))).alias(n_name(a)));
        }
        let summed = LogicalPlanBuilder::from(unioned)
            .aggregate((0..keys.len()).map(|i| column(&key_name(i))), totals_expr)?
            .build()?;
        // The target's columns, in order, from the summed totals.
        let mut result: Vec<Expr> = vec![lit(ScalarValue::Null); names.len()];
        for (i, k) in keys.iter().enumerate() {
            result[*k] = column(&key_name(i));
        }
        result[rows_at] = column(R);
        let positive = |a: usize| column(&n_name(a)).gt(lit(0i64));
        for (a, t) in totals.iter().enumerate() {
            let count_value = column(&n_name(a));
            match t.kind {
                Kind::Sum => {
                    let (at, _) = t.sum.as_ref().expect("a sum keeps its total");
                    result[*at] = Expr::Case(Case::new(
                        None,
                        vec![(Box::new(positive(a)), Box::new(column(&s_name(a))))],
                        None,
                    ));
                    result[t.count] = count_value;
                }
                Kind::Avg => {
                    // The average itself is worked out from the stored
                    // totals below, as the engine's own AVG divides.
                    let (at, _) = t.sum.as_ref().expect("an average keeps its total");
                    result[*at] = column(&s_name(a));
                    result[t.count] = count_value;
                }
                Kind::Count | Kind::CountAll => result[t.count] = count_value,
            }
        }
        let result = result
            .into_iter()
            .enumerate()
            .map(|(i, e)| e.alias(format!("lakespace$out{i}")))
            .collect::<Vec<_>>();
        LogicalPlanBuilder::from(summed).project(result)?.build()
    })()
    .map_err(lakespace_sql::plan::engine_error)?;
    let mut found = positional(&collect(session, built).await?, output)?;
    for (a, t) in totals.iter().enumerate() {
        if t.kind == Kind::Avg {
            let (at, _) = t.sum.as_ref().expect("an average keeps its total");
            let shown = result_of(a)?;
            found = found
                .iter()
                .map(|b| averaged(b, *at, t.count, shown))
                .collect::<LakeSpaceResult<_>>()?;
        }
    }
    // A group whose rows all went is removed: its key is touched and it
    // has no row. Fewer than no rows means the stored totals are wrong.
    let mut rows = vec![];
    for batch in found {
        let counts = batch
            .column(rows_at)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| engine("the stream pipeline row count is not a BIGINT"))?;
        if counts.iter().any(|n| n.unwrap_or(0) < 0) {
            return Err(LakeSpaceError::new(
                ErrorCode::Internal,
                "the stream pipeline's stored group totals do not match its sources",
            )
            .with_hint("ALTER STREAM PIPELINE ... REFRESH rebuilds them from the whole query"));
        }
        let keep = datafusion::arrow::compute::kernels::cmp::gt(counts, &Int64Array::new_scalar(0))
            .map_err(engine)?;
        rows.push(filter_record_batch(&batch, &keep).map_err(engine)?);
    }
    Ok(Some(KeyedChange {
        key_names,
        touched,
        rows,
    }))
}

/// `batch` with column `shown` the average of the stored sum (column
/// `sum`) over the stored count (column `count`): the sum scaled to the
/// average's scale, divided by the count and truncated, as the engine's
/// `AVG` of decimals divides; NULL for a count of zero.
fn averaged(
    batch: &RecordBatch,
    sum: usize,
    count: usize,
    shown: usize,
) -> LakeSpaceResult<RecordBatch> {
    use datafusion::arrow::array::Decimal128Array;
    let (DataType::Decimal128(_, sum_scale), DataType::Decimal128(precision, scale)) = (
        batch.schema().field(sum).data_type().clone(),
        batch.schema().field(shown).data_type().clone(),
    ) else {
        return Err(engine("a stream pipeline average is not a DECIMAL"));
    };
    let overflow = || {
        LakeSpaceError::new(
            ErrorCode::NumericOutOfRange,
            "a stream pipeline average does not fit its type",
        )
    };
    let factor = 10i128
        .checked_pow(u32::try_from(scale - sum_scale).map_err(|_| overflow())?)
        .ok_or_else(overflow)?;
    let sums = batch
        .column(sum)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| engine("a stream pipeline sum is not a DECIMAL"))?;
    let counts = batch
        .column(count)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| engine("a stream pipeline count is not a BIGINT"))?;
    let values = sums
        .iter()
        .zip(counts.iter())
        .map(|(s, n)| match (s, n) {
            (Some(s), Some(n)) if n > 0 => s
                .checked_mul(factor)
                .map(|v| Some(v / i128::from(n)))
                .ok_or_else(overflow),
            _ => Ok(None),
        })
        .collect::<LakeSpaceResult<Decimal128Array>>()?
        .with_precision_and_scale(precision, scale)
        .map_err(|_| overflow())?;
    let mut columns = batch.columns().to_vec();
    columns[shown] = Arc::new(values);
    RecordBatch::try_new(batch.schema(), columns).map_err(engine)
}

/// The touched keys as the `lakespace$pipeline_keys` scan `restrict` joins.
fn restrict_to(keys: &[RecordBatch], key_schema: &SchemaRef) -> LakeSpaceResult<LogicalPlan> {
    let renamed: Vec<_> = (0..key_schema.fields().len())
        .map(|i| {
            datafusion::arrow::datatypes::Field::new(
                format!("lakespace$key{i}"),
                key_schema.field(i).data_type().clone(),
                true,
            )
        })
        .collect();
    let keys_schema = Arc::new(Schema::new(renamed));
    let batch = concat_batches(key_schema, keys).map_err(engine)?;
    let batch =
        RecordBatch::try_new(keys_schema.clone(), batch.columns().to_vec()).map_err(engine)?;
    let table = MemTable::try_new(keys_schema, vec![vec![batch]])
        .map_err(lakespace_sql::plan::engine_error)?;
    LogicalPlanBuilder::scan(
        "lakespace$pipeline_keys",
        provider_as_source(Arc::new(table)),
        None,
    )
    .and_then(|b| b.build())
    .map_err(lakespace_sql::plan::engine_error)
}

/// `plan` with scan `delta_at` reading `rows`, the scans before it their
/// sources' new snapshots and the scans after it the old ones.
fn telescoped(
    plan: &LogicalPlan,
    delta_at: usize,
    rows: &RecordBatch,
    old: &HashMap<TableReference, Arc<dyn TableProvider>>,
    session: &LakeSpaceSession,
) -> LakeSpaceResult<LogicalPlan> {
    let (db, namespace) = session.current();
    let mut at = 0usize;
    plan.clone()
        .transform_up_with_subqueries(|node| {
            let LogicalPlan::TableScan(mut scan) = node else {
                return Ok(Transformed::no(node));
            };
            let index = at;
            at += 1;
            let provider = source_as_provider(&scan.source)?;
            if index == delta_at {
                let table = MemTable::try_new(provider.schema(), vec![vec![rows.clone()]])?;
                scan.source = provider_as_source(Arc::new(table));
            } else if index > delta_at {
                let resolved = scan.table_name.clone().resolve(&db, &namespace);
                let name = TableReference::full(resolved.catalog, resolved.schema, resolved.table);
                if let Some(previous) = old.get(&name) {
                    scan.source = provider_as_source(previous.clone());
                }
            }
            Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
        })
        .map(|t| t.data)
        .map_err(lakespace_sql::plan::engine_error)
}

/// Whether a target's declared columns hold aggregate state.
pub(crate) fn keeps_state(declared: &[serde_json::Value]) -> bool {
    declared.iter().any(|c| c["name"].as_str() == Some(ROWS))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Decimal128Array;
    use datafusion::arrow::datatypes::Field;
    use datafusion::prelude::SessionContext;

    async fn plan(sql: &str) -> LogicalPlan {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
        ]));
        ctx.register_table(
            "t",
            Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap()),
        )
        .unwrap();
        ctx.state().create_logical_plan(sql).await.unwrap()
    }

    #[tokio::test]
    async fn sums_counts_and_averages_keep_state() {
        let p = plan(
            "SELECT k, SUM(v) AS s, COUNT(*) AS n, COUNT(v) AS c, AVG(v) AS a FROM t GROUP BY k",
        )
        .await;
        let (depth, kinds) = stateful(&p).unwrap();
        assert_eq!(kinds, [Kind::Sum, Kind::CountAll, Kind::Count, Kind::Avg]);
        let augmented = augment(&p, depth, &kinds).unwrap();
        let names: Vec<String> = augmented
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(
            names,
            [
                "k",
                "s",
                "n",
                "c",
                "a",
                ROWS,
                "lakespace$count0",
                "lakespace$sum3",
                "lakespace$count3"
            ]
        );
        // The augmented plan is recognised as such, hidden columns aside.
        assert_eq!(stateful(&augmented).unwrap().1, kinds);
    }

    #[tokio::test]
    async fn other_aggregates_and_shapes_recompute_their_groups() {
        for sql in [
            "SELECT k, MAX(v) FROM t GROUP BY k",
            "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k",
            "SELECT k, SUM(f) FROM t GROUP BY k",
            "SELECT k, SUM(v) FROM t GROUP BY k HAVING SUM(v) > 1",
            "SELECT k, SUM(v) * 2 AS twice FROM t GROUP BY k",
            "SELECT k, COUNT(*) FROM t GROUP BY k LIMIT 3",
        ] {
            assert!(stateful(&plan(sql).await).is_none(), "{sql}");
        }
    }

    #[test]
    fn an_average_divides_its_total_as_the_engine_does() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Decimal128(38, 0), true),
            Field::new("n", DataType::Int64, true),
            Field::new("a", DataType::Decimal128(38, 4), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    Decimal128Array::from(vec![Some(2), Some(-2), None])
                        .with_precision_and_scale(38, 0)
                        .unwrap(),
                ),
                Arc::new(Int64Array::from(vec![Some(3), Some(3), Some(0)])),
                Arc::new(
                    Decimal128Array::from(vec![None::<i128>, None, None])
                        .with_precision_and_scale(38, 4)
                        .unwrap(),
                ),
            ],
        )
        .unwrap();
        let out = averaged(&batch, 0, 1, 2).unwrap();
        let a = out
            .column(2)
            .as_any()
            .downcast_ref::<Decimal128Array>()
            .unwrap();
        // 2/3 truncates to 0.6666, as the engine's AVG of decimals does.
        assert_eq!(
            a.iter().collect::<Vec<_>>(),
            [Some(6666), Some(-6666), None]
        );
    }
}
