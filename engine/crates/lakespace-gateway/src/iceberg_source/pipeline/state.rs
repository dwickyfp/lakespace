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
//!
//! `MIN` and `MAX` keep their result and a count of non-NULL values: added
//! rows move the extreme at once. When removed rows reach the stored
//! extreme and no added row passes it, the extreme may have gone, and the
//! run computes that group again from the sources, as a `grouped` run
//! would. A `HAVING` over the output columns is applied to each group's new
//! totals; a touched group the target does not hold may have been left out
//! by it, so the run computes it again too.

use datafusion::arrow::array::{BooleanArray, Int64Array};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Column, ScalarValue};
use datafusion::functions_aggregate::expr_fn::{count, max, min, sum};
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
    /// `MIN(x)`: its result column holds the least value; a hidden column
    /// counts the non-NULL values.
    Min,
    /// `MAX(x)`: as `MIN`, the greatest value.
    Max,
}

/// Whether `ty` orders as `MIN` and `MAX` compare: scalar types only.
fn ordered(ty: &DataType) -> bool {
    ty.is_primitive()
        || matches!(
            ty,
            DataType::Boolean
                | DataType::Utf8
                | DataType::LargeUtf8
                | DataType::Utf8View
                | DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::Decimal128(..)
                | DataType::Decimal256(..)
        )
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
        "min" if ordered(&ty) => Some(Kind::Min),
        "max" if ordered(&ty) => Some(Kind::Max),
        _ => None,
    }
}

/// The aggregate `depth` nodes below the root of `plan`, and the kinds of
/// its own (not hidden) aggregates, when the pipeline over `plan` can keep
/// aggregate state: at most a `HAVING` over output columns above the
/// aggregate, every output column the plain value of a grouping expression
/// or an aggregate, and each aggregate but `AVG` among the output columns.
pub(crate) fn stateful(plan: &LogicalPlan) -> Option<(usize, Vec<Kind>)> {
    let chain = top_chain(plan).ok()?;
    let (last, above) = chain.split_last()?;
    let LogicalPlan::Aggregate(aggregate) = *last else {
        return None;
    };
    if aggregate.group_expr.is_empty() || !select_project_join(&aggregate.input) {
        return None;
    }
    let (filters, rest) = match above.split_last() {
        Some((LogicalPlan::Filter(_), rest)) => (1, rest),
        _ => (0, above),
    };
    if rest.iter().any(|node| {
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
    if filters == 1 {
        let names: Vec<String> = plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        having(&chain, &names)?;
    }
    Some((chain.len() - 1, kinds))
}

/// The `HAVING` of `chain` (a filter right above its aggregate) over the
/// target's columns `names`, `None` when a column it reads is not one of
/// them; `Some(None)` without a `HAVING`.
fn having(chain: &[&LogicalPlan], names: &[String]) -> Option<Option<Expr>> {
    let (last, above) = chain.split_last()?;
    let Some(LogicalPlan::Filter(filter)) = above.last() else {
        return Some(None);
    };
    let sources = group_columns(chain, last.schema().fields().len());
    let schema = last.schema().clone();
    let mut unmapped = false;
    let rewritten = filter
        .predicate
        .clone()
        .transform_up(|e| {
            let Expr::Column(c) = &e else {
                return Ok(Transformed::no(e));
            };
            let at = schema
                .index_of_column(c)
                .ok()
                .and_then(|m| sources.iter().position(|s| *s == Some(m)))
                .and_then(|j| names.get(j));
            match at {
                Some(name) => Ok(Transformed::yes(column(name))),
                None => {
                    unmapped = true;
                    Ok(Transformed::no(e))
                }
            }
        })
        .ok()?
        .data;
    (!unmapped).then_some(Some(rewritten))
}

/// The hidden columns `augment` adds for `kinds`, in order.
pub(crate) fn hidden_columns(kinds: &[Kind]) -> Vec<String> {
    let mut names = vec![ROWS.to_owned()];
    for (a, kind) in kinds.iter().enumerate() {
        match kind {
            Kind::Sum | Kind::Min | Kind::Max => names.push(count_name(a)),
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
            Kind::Sum | Kind::Min | Kind::Max => aggr_expr.push(count(arg()?).alias(count_name(a))),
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
/// A `MIN`/`MAX`: the extreme of the added and stored values (`e`), of the
/// removed ones (`x`), and the stored one alone (`o`).
fn e_name(a: usize) -> String {
    format!("lakespace$e{a}")
}
fn x_name(a: usize) -> String {
    format!("lakespace$x{a}")
}
fn o_name(a: usize) -> String {
    format!("lakespace$o{a}")
}
/// 1 on a stored group's row, 0 on the changes': whether the target held it.
const STORED: &str = "lakespace$stored";
/// Whether the run computes a group again from the sources.
const REDO: &str = "lakespace$redo";

fn null_of(ty: &DataType) -> Expr {
    cast(lit(ScalarValue::Null), ty)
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
    /// A `MIN`/`MAX`'s result position and type.
    extreme: Option<(usize, DataType)>,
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
                    extreme: None,
                }
            }
            Kind::Avg => {
                let at = position(&sum_name(a))?;
                Totals {
                    kind: *kind,
                    sum: Some((at, output.field(at).data_type().clone())),
                    count: position(&count_name(a))?,
                    extreme: None,
                }
            }
            Kind::Min | Kind::Max => {
                let at = result_of(a)?;
                Totals {
                    kind: *kind,
                    sum: None,
                    count: position(&count_name(a))?,
                    extreme: Some((at, output.field(at).data_type().clone())),
                }
            }
            Kind::Count | Kind::CountAll => Totals {
                kind: *kind,
                sum: None,
                count: result_of(a)?,
                extreme: None,
            },
        });
    }
    let having = having(&chain, &names).ok_or_else(|| {
        engine("the stream pipeline HAVING reads a column the target does not hold")
    })?;
    let redo_needed = having.is_some() || totals.iter().any(|t| t.extreme.is_some());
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
                match t.kind {
                    Kind::Min => aggr.push(min(arg.clone()).alias(e_name(a))),
                    Kind::Max => aggr.push(max(arg.clone()).alias(e_name(a))),
                    _ => {}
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
            if having.is_some() {
                layout.push(lit(0i64).alias(STORED));
            }
            for (a, t) in totals.iter().enumerate() {
                if let Some((_, ty)) = &t.sum {
                    layout.push(
                        signed(coalesce(cast(column(&s_name(a)), ty), ty), sign).alias(s_name(a)),
                    );
                }
                layout.push(signed(column(&n_name(a)), sign).alias(n_name(a)));
                if let Some((_, ty)) = &t.extreme {
                    let value = cast(column(&e_name(a)), ty);
                    let (added, removed) = if sign > 0 {
                        (value, null_of(ty))
                    } else {
                        (null_of(ty), value)
                    };
                    layout.push(added.alias(e_name(a)));
                    layout.push(removed.alias(x_name(a)));
                    layout.push(null_of(ty).alias(o_name(a)));
                }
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
        if having.is_some() {
            layout.push(lit(1i64).alias(STORED));
        }
        for (a, t) in totals.iter().enumerate() {
            if let Some((at, ty)) = &t.sum {
                layout.push(coalesce(column(&names[*at]), ty).alias(s_name(a)));
            }
            layout.push(cast(column(&names[t.count]), &DataType::Int64).alias(n_name(a)));
            if let Some((at, ty)) = &t.extreme {
                let value = cast(column(&names[*at]), ty);
                layout.push(value.clone().alias(e_name(a)));
                layout.push(null_of(ty).alias(x_name(a)));
                layout.push(value.alias(o_name(a)));
            }
        }
        LogicalPlanBuilder::from(joined).project(layout)?.build()
    })()
    .map_err(lakespace_sql::plan::engine_error)?;
    let mut inputs = relabel(collect(session, stored).await?)?;
    // The groups the target holds now: each is rewritten or removed.
    let stored_keys = inputs
        .iter()
        .map(|b| {
            RecordBatch::try_new(key_schema.clone(), b.columns()[..keys.len()].to_vec())
                .map_err(engine)
        })
        .collect::<LakeSpaceResult<Vec<_>>>()?;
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
        if having.is_some() {
            totals_expr.push(max(column(STORED)).alias(STORED));
        }
        for (a, t) in totals.iter().enumerate() {
            if t.sum.is_some() {
                totals_expr.push(sum(column(&s_name(a))).alias(s_name(a)));
            }
            totals_expr.push(sum(column(&n_name(a))).alias(n_name(a)));
            let extreme = |e: Expr| if t.kind == Kind::Min { min(e) } else { max(e) };
            if t.extreme.is_some() {
                totals_expr.push(extreme(column(&e_name(a))).alias(e_name(a)));
                totals_expr.push(extreme(column(&x_name(a))).alias(x_name(a)));
                totals_expr.push(max(column(&o_name(a))).alias(o_name(a)));
            }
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
                Kind::Min | Kind::Max => {
                    let (at, _) = t.extreme.as_ref().expect("an extreme keeps its value");
                    result[*at] = Expr::Case(Case::new(
                        None,
                        vec![(Box::new(positive(a)), Box::new(column(&e_name(a))))],
                        None,
                    ));
                    result[t.count] = count_value;
                }
                Kind::Count | Kind::CountAll => result[t.count] = count_value,
            }
        }
        let mut result = result
            .into_iter()
            .enumerate()
            .map(|(i, e)| e.alias(format!("lakespace$out{i}")))
            .collect::<Vec<_>>();
        if redo_needed {
            // A group is computed again when the target may not hold it
            // (HAVING), or when removed values reached its extreme and no
            // added value passed them: the extreme may have gone.
            let mut redo = lit(false);
            if having.is_some() {
                redo = redo.or(datafusion::functions::core::expr_fn::coalesce(vec![
                    column(STORED),
                    lit(0i64),
                ])
                .eq(lit(0i64)));
            }
            for (a, t) in totals.iter().enumerate() {
                if t.extreme.is_none() {
                    continue;
                }
                let (e, x, o) = (column(&e_name(a)), column(&x_name(a)), column(&o_name(a)));
                let kept = if t.kind == Kind::Min {
                    e.clone().lt(x.clone())
                } else {
                    e.clone().gt(x.clone())
                };
                let lost = x
                    .is_not_null()
                    .and(o.is_null().or(e.is_null()).or(Expr::Not(Box::new(kept))));
                redo = redo.or(lost);
            }
            result.push(redo.alias(REDO));
        }
        LogicalPlanBuilder::from(summed).project(result)?.build()
    })()
    .map_err(lakespace_sql::plan::engine_error)?;
    let collected = collect(session, built).await?;
    let mut redo_keys = vec![];
    let mut kept = vec![];
    for batch in collected.into_iter().filter(|b| b.num_rows() > 0) {
        if !redo_needed {
            kept.push(batch);
            continue;
        }
        let last = batch.num_columns() - 1;
        let flags = batch
            .column(last)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| engine("the stream pipeline redo flag is not a BOOLEAN"))?
            .clone();
        let values = batch
            .project(&(0..last).collect::<Vec<_>>())
            .map_err(engine)?;
        let flags = datafusion::arrow::compute::kernels::boolean::is_not_null(&flags)
            .and_then(|valid| datafusion::arrow::compute::kernels::boolean::and(&valid, &flags))
            .map_err(engine)?;
        let redone = filter_record_batch(&values, &flags).map_err(engine)?;
        if redone.num_rows() > 0 {
            redo_keys.push(redone);
        }
        let others = datafusion::arrow::compute::kernels::boolean::not(&flags).map_err(engine)?;
        kept.push(filter_record_batch(&values, &others).map_err(engine)?);
    }
    let mut found = positional(&kept, output)?;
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
    if let Some(predicate) = having {
        let rows_now: Vec<RecordBatch> = rows.into_iter().filter(|b| b.num_rows() > 0).collect();
        rows = if rows_now.is_empty() {
            vec![]
        } else {
            let filtered = (|| -> datafusion::common::Result<LogicalPlan> {
                LogicalPlanBuilder::scan(
                    "lakespace$pipeline_having",
                    provider_as_source(Arc::new(MemTable::try_new(
                        output.clone(),
                        vec![rows_now],
                    )?)),
                    None,
                )?
                .filter(predicate)?
                .build()
            })()
            .map_err(lakespace_sql::plan::engine_error)?;
            positional(&collect(session, filtered).await?, output)?
        };
    }
    let redo_positional = positional(&redo_keys, output)?;
    let redo_keys = key_columns(&redo_positional, keys)?
        .into_iter()
        .map(|b| RecordBatch::try_new(key_schema.clone(), b.columns().to_vec()).map_err(engine))
        .collect::<LakeSpaceResult<Vec<_>>>()?;
    if !redo_keys.is_empty() {
        let restricted = restrict(plan, depth, &redo_keys, &key_schema)?;
        rows.extend(positional(&collect(session, restricted).await?, output)?);
    }
    // Only the groups the target holds or gets are written: a touched group
    // that was not stored and has no row now (left out by HAVING before and
    // after) changes nothing, and a commit that changes nothing fails.
    let mut touched = stored_keys;
    touched.extend(
        key_columns(&rows, keys)?
            .into_iter()
            .map(|b| RecordBatch::try_new(key_schema.clone(), b.columns().to_vec()).map_err(engine))
            .collect::<LakeSpaceResult<Vec<_>>>()?,
    );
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
            "SELECT k, MAX(v) + 1 FROM t GROUP BY k",
            "SELECT k, GREATEST(MAX(v), MIN(v)) FROM t GROUP BY k",
            "SELECT k, COUNT(DISTINCT v) FROM t GROUP BY k",
            "SELECT k, SUM(f) FROM t GROUP BY k",
            "SELECT k, SUM(v) FROM t GROUP BY k HAVING COUNT(*) > 1",
            "SELECT k, SUM(v) * 2 AS twice FROM t GROUP BY k",
            "SELECT k, COUNT(*) FROM t GROUP BY k LIMIT 3",
        ] {
            assert!(stateful(&plan(sql).await).is_none(), "{sql}");
        }
    }

    #[tokio::test]
    async fn extremes_and_a_having_over_output_columns_keep_state() {
        let p = plan(
            "SELECT k, MIN(v) AS low, MAX(f) AS high, MAX(k) AS last, COUNT(*) AS n \
             FROM t GROUP BY k HAVING COUNT(*) > 1 AND MIN(v) < 10",
        )
        .await;
        let (depth, kinds) = stateful(&p).unwrap();
        assert_eq!(kinds, [Kind::Min, Kind::Max, Kind::Max, Kind::CountAll]);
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
                "low",
                "high",
                "last",
                "n",
                ROWS,
                "lakespace$count0",
                "lakespace$count1",
                "lakespace$count2"
            ]
        );
        assert_eq!(stateful(&augmented).unwrap().1, kinds);
        // The HAVING reads the target's own columns.
        let chain = top_chain(&augmented).unwrap();
        let out: Vec<String> = names.clone();
        let predicate = having(&chain, &out).unwrap().unwrap();
        let read: Vec<String> = predicate
            .column_refs()
            .into_iter()
            .map(|c| c.name.clone())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect();
        assert_eq!(read, ["low", "n"]);
        // Without a HAVING there is none.
        let plain = plan("SELECT k, MIN(v) FROM t GROUP BY k").await;
        let chain = top_chain(&plain).unwrap();
        assert!(having(&chain, &["k".into(), "m".into()]).unwrap().is_none());
    }

    fn values(batches: &[RecordBatch]) -> Vec<Vec<String>> {
        use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
        let options = FormatOptions::default().with_null("NULL");
        let mut rows = vec![];
        for b in batches {
            let formatters: Vec<_> = b
                .columns()
                .iter()
                .map(|c| ArrayFormatter::try_new(c.as_ref(), &options).unwrap())
                .collect();
            for r in 0..b.num_rows() {
                rows.push(formatters.iter().map(|f| f.value(r).to_string()).collect());
            }
        }
        rows.sort();
        rows
    }

    fn source(rows: &[(Option<&str>, Option<i64>, Option<&str>)]) -> RecordBatch {
        use datafusion::arrow::array::StringArray;
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("k", DataType::Utf8, true),
                Field::new("v", DataType::Int64, true),
                Field::new("p", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(
                    rows.iter().map(|r| r.2).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap()
    }

    /// The augmented plan of `sql` over `rows` as table `t`, and its session.
    async fn over(
        sql: &str,
        rows: &RecordBatch,
    ) -> (LakeSpaceSession, LogicalPlan, usize, Vec<Kind>) {
        let session = LakeSpaceSession::new();
        session
            .context()
            .register_table(
                "t",
                Arc::new(MemTable::try_new(rows.schema(), vec![vec![rows.clone()]]).unwrap()),
            )
            .unwrap();
        let plan = session
            .context()
            .state()
            .create_logical_plan(sql)
            .await
            .unwrap();
        let (depth, kinds) = stateful(&plan).unwrap();
        let augmented = augment(&plan, depth, &kinds).unwrap();
        (session, augmented, depth, kinds)
    }

    /// One run from `old` to `new`: the target before and after, and the
    /// whole query over `new`.
    async fn run(
        sql: &str,
        target: Vec<RecordBatch>,
        old: &RecordBatch,
        new: &RecordBatch,
    ) -> (Vec<RecordBatch>, Vec<RecordBatch>) {
        let (session, plan, depth, kinds) = over(sql, new).await;
        let output: SchemaRef = Arc::new(plan.schema().as_arrow().clone());
        let Strategy::Aggregate { keys, .. } = super::super::analyze(&plan, &[], &BTreeMap::new())
        else {
            panic!("not aggregate");
        };
        let old_rows = values(std::slice::from_ref(old));
        let new_rows = values(std::slice::from_ref(new));
        let pick = |rows: &RecordBatch, keep: &dyn Fn(&Vec<String>) -> bool| {
            let mut indices = vec![];
            let mut by_row = (0..rows.num_rows())
                .map(|i| (values(&[rows.slice(i, 1)]).remove(0), i))
                .collect::<Vec<_>>();
            by_row.sort();
            for (row, i) in by_row {
                if keep(&row) {
                    indices.push(i as u32);
                }
            }
            take_record_batch(rows, &UInt32Array::from(indices)).unwrap()
        };
        let removed = pick(old, &|r| !new_rows.contains(r));
        let added = pick(new, &|r| !old_rows.contains(r));
        let mut changed = HashMap::new();
        changed.insert(
            TableReference::full("lakespace", "public", "t"),
            (
                Delta { removed, added },
                Arc::new(MemTable::try_new(old.schema(), vec![vec![old.clone()]]).unwrap())
                    as Arc<dyn TableProvider>,
            ),
        );
        let stored = Arc::new(MemTable::try_new(output.clone(), vec![target.clone()]).unwrap());
        let scans = occurrences(&session, &plan);
        let change = change(
            &session, &plan, depth, &keys, &kinds, &scans, &changed, stored, &output,
        )
        .await
        .unwrap()
        .unwrap();
        let touched: Vec<Vec<String>> = values(&change.touched);
        let mut after = vec![];
        for batch in target {
            let mut keep = vec![];
            for i in 0..batch.num_rows() {
                let key = values(&[batch.slice(i, 1).project(&keys).unwrap()]).remove(0);
                if !touched.contains(&key) {
                    keep.push(i as u32);
                }
            }
            after.push(take_record_batch(&batch, &UInt32Array::from(keep)).unwrap());
        }
        after.extend(change.rows);
        let whole = positional(&collect(&session, plan).await.unwrap(), &output).unwrap();
        (after, whole)
    }

    #[tokio::test]
    async fn extremes_and_having_follow_every_change() {
        let sql = "SELECT k, MIN(v) AS low, MAX(p) AS high, COUNT(*) AS n, SUM(v) AS total \
                   FROM t GROUP BY k HAVING COUNT(*) >= 2";
        let steps = [
            source(&[
                (Some("a"), Some(5), Some("x")),
                (Some("a"), Some(9), Some("y")),
                (Some("b"), Some(1), None),
                (None, Some(3), Some("q")),
                (None, None, Some("r")),
            ]),
            // A lower value, and b reaching the HAVING.
            source(&[
                (Some("a"), Some(5), Some("x")),
                (Some("a"), Some(9), Some("y")),
                (Some("a"), Some(2), Some("z")),
                (Some("b"), Some(1), None),
                (Some("b"), Some(4), Some("m")),
                (None, Some(3), Some("q")),
                (None, None, Some("r")),
            ]),
            // The least and greatest values deleted.
            source(&[
                (Some("a"), Some(5), Some("x")),
                (Some("a"), Some(9), Some("y")),
                (Some("b"), Some(1), None),
                (Some("b"), Some(4), Some("m")),
                (None, Some(3), Some("q")),
                (None, None, Some("r")),
            ]),
            // A least value deleted while a lower one arrives, a group
            // falling below the HAVING, and only NULL values left.
            source(&[
                (Some("a"), Some(0), Some("a")),
                (Some("a"), Some(9), Some("y")),
                (Some("b"), Some(1), None),
                (None, None, Some("q")),
                (None, None, Some("r")),
            ]),
            // Every row of a group moved to another.
            source(&[
                (Some("c"), Some(0), Some("a")),
                (Some("c"), Some(9), Some("y")),
                (Some("b"), Some(1), None),
                (Some("b"), Some(1), Some("n")),
                (None, None, Some("q")),
                (None, None, Some("r")),
            ]),
            // A group below the HAVING, then without rows.
            source(&[
                (Some("c"), Some(0), Some("a")),
                (Some("c"), Some(9), Some("y")),
                (Some("b"), Some(1), None),
                (None, None, Some("q")),
                (None, None, Some("r")),
            ]),
            source(&[
                (Some("c"), Some(0), Some("a")),
                (Some("c"), Some(9), Some("y")),
                (None, None, Some("q")),
                (None, None, Some("r")),
            ]),
        ];
        for sql in [
            sql,
            "SELECT k, MIN(v) AS low, MAX(p) AS high FROM t GROUP BY k",
        ] {
            let (session, plan, _, _) = over(sql, &steps[0]).await;
            let output: SchemaRef = Arc::new(plan.schema().as_arrow().clone());
            let mut target = positional(&collect(&session, plan).await.unwrap(), &output).unwrap();
            for pair in steps.windows(2) {
                let (after, whole) = run(sql, target, &pair[0], &pair[1]).await;
                assert_eq!(values(&after), values(&whole), "{sql}");
                target = after;
            }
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
