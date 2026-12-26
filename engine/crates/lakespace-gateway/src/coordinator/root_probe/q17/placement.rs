// Private to the explicitly armed Q17 fixture. No expression, identity or plan logging.
use datafusion::{
    arrow::datatypes::DataType::{Decimal128, Int64},
    common::{NullEquality, ScalarValue},
    functions_aggregate::{average::Avg, sum::Sum},
    logical_expr::{JoinType, Operator},
    physical_expr::{
        PhysicalExpr,
        expressions::{BinaryExpr, CastExpr, Column, Literal, UnKnownColumn},
    },
    physical_plan::{
        ChildrenPropertiesMode, ExecutionPlan, ExecutionPlanProperties, Partitioning,
        ReplaceChildrenOptions,
        aggregates::{AggregateExec as Agg, AggregateMode as Mode, GroupClusteringMode},
        filter::FilterExec,
        joins::{HashJoinExec, PartitionMode},
        projection::ProjectionExec,
        repartition::RepartitionExec,
    },
};
use lakespace_iceberg::LakeSpaceDistributedIcebergScanExec as Scan;
use lakespace_sql::plan::queries::QueryRow;
use std::sync::Arc;

type Plan = Arc<dyn ExecutionPlan>;
type Expr = Arc<dyn PhysicalExpr>;
pub(super) type Pins = [(String, i64); 2]; // LINEITEM, PART from the independent catalog reader
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Arm {
    Stock,
    Single,
}

pub(super) fn authorized(r: &QueryRow, id: &str) -> bool {
    r.query_id == id
        && r.kind == "read"
        && r.state == "running"
        && r.user == "alice"
        && r.role == "builder"
        && r.finished_at_ms.is_none()
        && r.error_code.is_none()
}

fn col(e: &Expr, name: &str, index: usize) -> bool {
    e.downcast_ref::<Column>()
        .is_some_and(|c| c.name() == name && c.index() == index)
}

fn scan<'a>(p: &'a Plan, pin: &(String, i64), ids: &[i32], dynamic: usize) -> Option<&'a Scan> {
    let s = p.downcast_ref::<Scan>()?;
    let d = s.descriptor();
    let b = d.table.as_ref()?;
    (pin.1 > 0
        && !pin.0.is_empty()
        && b.table_uuid == pin.0
        && b.snapshot_id == pin.1
        && !b.row_lineage
        && b.data_files.is_empty()
        && d.projected_field_ids == ids
        && d.names_stable
        && d.delete_files.is_empty()
        && !d.partitions.is_empty()
        && d.partitions
            .iter()
            .flat_map(|p| &p.work)
            .all(|w| w.delete_indexes.is_empty() && w.delete_file_count == 0)
        && s.dynamic_filters().len() == dynamic)
        .then_some(s)
}

fn unary<'a>(p: &'a Plan, name: &str) -> Option<&'a Plan> {
    let children = p.children();
    let [child] = children.as_slice() else {
        return None;
    };
    (p.name() == name && p.fetch().is_none()).then_some(*child)
}

fn ordinary(a: &Agg, mode: Mode) -> bool {
    a.mode() == &mode
        && a.group_expr().is_single()
        && a.limit_options().is_none()
        && a.group_clustering_mode() == &GroupClusteringMode::None
        && a.aggr_expr().len() == 1
        && a.filter_expr().iter().all(Option::is_none)
        && !a.aggr_expr()[0].is_distinct()
        && !a.aggr_expr()[0].ignore_nulls()
        && !a.aggr_expr()[0].is_reversed()
        && a.aggr_expr()[0].order_bys().is_empty()
}

fn avg(a: &Agg, mode: Mode) -> bool {
    ordinary(a, mode)
        && a.aggr_expr()[0]
            .fun()
            .inner()
            .downcast_ref::<Avg>()
            .is_some()
        && matches!(a.group_expr().expr(),[(e,_)] if col(e,"l_partkey",0))
        && matches!(a.aggr_expr()[0].expressions().as_slice(),[e] if col(e,"l_quantity",1))
}

fn eq_text(e: &Expr, name: &str, index: usize, value: &str) -> Option<()> {
    let b = e.downcast_ref::<BinaryExpr>()?;
    let v = b.right().downcast_ref::<Literal>()?.value();
    (b.op()==&Operator::Eq && col(b.left(),name,index) && matches!(v,ScalarValue::Utf8(Some(t))|ScalarValue::Utf8View(Some(t))|ScalarValue::LargeUtf8(Some(t)) if t==value)).then_some(())
}

fn sum(p: &Plan, mode: Mode) -> Option<&Plan> {
    let a = p.downcast_ref::<Agg>()?;
    (ordinary(a, mode)
        && a.group_expr().is_empty()
        && a.aggr_expr()[0]
            .fun()
            .inner()
            .downcast_ref::<Sum>()
            .is_some())
    .then_some(a.input())
}

// DF deliberately makes a projected-away hash key unequal even to itself.
// The semi-join drops this build key and the ungrouped partial SUM inherits it.
// Never treat this as usable key partitioning at the AVG or exchange.
fn projected_key(p: &Plan) -> Option<usize> {
    if !p
        .downcast_ref::<HashJoinExec>()
        .is_some_and(|j| j.join_type() == &JoinType::LeftSemi)
        && sum(p, Mode::Partial).is_none()
    {
        return None;
    }
    let Partitioning::Hash(keys, n) = p.output_partitioning() else {
        return None;
    };
    let [k] = keys.as_slice() else { return None };
    (k.downcast_ref::<UnKnownColumn>()?.name() == "p_partkey@2").then_some(*n)
}
fn compatible(old: &Plan, new: &Plan) -> bool {
    let x = old.output_partitioning();
    let y = new.output_partitioning();
    old.schema() == new.schema()
        && old.output_ordering().is_none()
        && new.output_ordering().is_none()
        && (x == y
            || matches!((projected_key(old),projected_key(new)), (Some(i),Some(j)) if i==j)
            || matches!((x,y),(Partitioning::UnknownPartitioning(i), Partitioning::UnknownPartitioning(j)) if i==j))
}

// Rebuild only the unary ancestors and the right edge of the original semi join.
fn replace(p: &Plan, target: &Plan, new: &Plan) -> Option<Plan> {
    if Arc::ptr_eq(p, target) {
        return Some(new.clone());
    }
    let mut kids = p.children().into_iter().cloned().collect::<Vec<_>>();
    let slot = kids.last_mut()?;
    *slot = replace(slot, target, new)?;
    let result = p
        .clone()
        .replace_children(
            kids,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .ok()?;
    if let Some(j) = p.downcast_ref::<HashJoinExec>() {
        let k = result.downcast_ref::<HashJoinExec>()?;
        if !Arc::ptr_eq(j.left(), k.left())
            || !Arc::ptr_eq(
                j.dynamic_expressions_produced().first()?,
                k.dynamic_expressions_produced().first()?,
            )
            || !Arc::ptr_eq(j.filter()?.expression(), k.filter()?.expression())
        {
            return None;
        }
    }
    compatible(p, &result).then_some(result)
}

// The original authorized planner must produce exactly this local, unmasked two-scan shape.
pub(super) fn select(root: &Plan, pins: &Pins, arm: Arm) -> Option<Plan> {
    let schema = root.schema();
    let [out] = schema.fields().as_ref() else {
        return None;
    };
    if out.name() != "avg_yearly"
        || out.data_type() != &Decimal128(30, 6)
        || !out.is_nullable()
        || pins[0].0 == pins[1].0
    {
        return None;
    }
    let div = root
        .downcast_ref::<ProjectionExec>()?
        .expr()
        .first()?
        .expr
        .downcast_ref::<BinaryExpr>()?;
    if div.op() != &Operator::Divide
        || div.right().downcast_ref::<Literal>()?.value()
            != &ScalarValue::Decimal128(Some(70), 2, 1)
    {
        return None;
    }
    let s = sum(unary(root, "ProjectionExec")?, Mode::Final)?;
    let semi =
        sum(unary(s, "CoalescePartitionsExec")?, Mode::Partial)?.downcast_ref::<HashJoinExec>()?;
    let residual = semi.filter()?.expression().downcast_ref::<BinaryExpr>()?;
    let cast = residual.left().downcast_ref::<CastExpr>()?;
    if !col(cast.expr(), "l_quantity", 0)
        || cast.cast_type() != &Decimal128(21, 7)
        || residual.right().downcast_ref::<Column>()?.index() != 1
        || semi.join_type() != &JoinType::LeftSemi
        || semi.partition_mode() != &PartitionMode::Partitioned
        || semi.null_equality() != NullEquality::NullEqualsNothing
        || residual.op() != &Operator::Lt
        || !matches!(semi.on(),[(l,r)] if col(l,"p_partkey",2) && col(r,"l_partkey",1))
        || semi.dynamic_expressions_produced().len() != 1
    {
        return None;
    }
    let inner = unary(semi.left(), "RepartitionExec")?.downcast_ref::<HashJoinExec>()?;
    if inner.join_type() != &JoinType::Inner
        || inner.filter().is_some()
        || inner.partition_mode() != &PartitionMode::CollectLeft
        || !matches!(inner.on(),[(l,r)] if col(l,"p_partkey",0) && col(r,"l_partkey",0))
    {
        return None;
    }
    let filtered = unary(inner.left(), "CoalescePartitionsExec")?;
    let pred = filtered
        .downcast_ref::<FilterExec>()?
        .predicate()
        .downcast_ref::<BinaryExpr>()?;
    if pred.op() != &Operator::And {
        return None;
    }
    eq_text(pred.left(), "p_brand", 1, "Brand#23")?;
    eq_text(pred.right(), "p_container", 2, "MED BOX")?;
    scan(unary(filtered, "FilterExec")?, &pins[1], &[1, 4, 7], 0)?;
    let outer = scan(inner.right(), &pins[0], &[2, 5, 6], 0)?;
    let probe = semi.right().downcast_ref::<ProjectionExec>()?;
    let mul = probe.expr().first()?.expr.downcast_ref::<BinaryExpr>()?;
    if probe.expr().len() != 2
        || !col(&probe.expr()[1].expr, "l_partkey", 0)
        || mul.right().downcast_ref::<Column>()?.index() != 1
        || mul.op() != &Operator::Multiply
        || mul.left().downcast_ref::<Literal>()?.value() != &ScalarValue::Decimal128(Some(2), 1, 1)
    {
        return None;
    }
    let target = unary(semi.right(), "ProjectionExec")?;
    let f = target.downcast_ref::<Agg>()?;
    let ex = f.input().downcast_ref::<RepartitionExec>()?;
    let a = ex.input().downcast_ref::<Agg>()?;
    let raw = a.input();
    let source = scan(raw, &pins[0], &[2, 5], 1)?;
    let r = raw.schema();
    // Only whole-file counts from the pinned direct AVG input bound this sum.
    let rows = source
        .descriptor()
        .partitions
        .iter()
        .flat_map(|p| &p.work)
        .try_fold(0u64, |n, w| n.checked_add(w.record_count?))?;
    if !(1..=30_000_000).contains(&rows)
        || target.schema().fields().len() != 2
        || source.descriptor().table != outer.descriptor().table
        || !avg(f, Mode::FinalPartitioned)
        || !avg(a, Mode::Partial)
        || r.fields().len() != 2
        || r.field(0).data_type() != &Int64
        || r.field(1).data_type() != &Decimal128(15, 2)
        || a.input_schema() != r
        || f.input_schema() != r
        || target.schema().field(1).data_type() != &Decimal128(19, 6)
        || !matches!(ex.partitioning(),Partitioning::Hash(v,n) if *n>1 && v.len()==1 && col(&v[0],"l_partkey",0))
        || ex.preserve_order()
        || raw.output_ordering().is_some()
    {
        return None;
    }
    if arm == Arm::Stock {
        return Some(root.clone());
    }
    let input = f
        .input()
        .clone()
        .replace_children(
            vec![raw.clone()],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .ok()?;
    if input.output_partitioning() != f.input().output_partitioning()
        || input.output_ordering().is_some()
        || !Arc::ptr_eq(input.downcast_ref::<RepartitionExec>()?.input(), raw)
    {
        return None;
    }
    let single = Agg::try_new(
        Mode::SinglePartitioned,
        a.group_expr().clone(),
        a.aggr_expr().to_vec(),
        a.filter_expr().to_vec(),
        input,
        r,
    )
    .ok()?;
    let new: Plan = Arc::new(single);
    if !compatible(target, &new) || !avg(new.downcast_ref::<Agg>()?, Mode::SinglePartitioned) {
        return None;
    }
    replace(root, target, &new)
}
