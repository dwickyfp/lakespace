//! Call only on the statement-identity-checked, drained, local unmasked fixture root.
//! One tuple per inner hash join, in pre-order. Reject unsupported joins and missing counters.
use datafusion::{
    common::JoinType,
    physical_plan::{ExecutionPlan, joins::HashJoinExec},
};
use std::sync::Arc;

pub fn inner_joins(root: &Arc<dyn ExecutionPlan>, expected: usize) -> Option<Vec<[usize; 3]>> {
    if !(1..=8).contains(&expected) {
        return None;
    }
    let mut pending = vec![root];
    let mut seen = Vec::new();
    let mut out = Vec::new();
    while let Some(plan) = pending.pop() {
        if seen.len() == 128 || seen.iter().any(|p| Arc::ptr_eq(p, plan)) {
            return None;
        }
        seen.push(plan.clone());
        let children = plan.children();
        if children.len() > 2 {
            return None;
        }
        if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
            if *j.join_type() != JoinType::Inner || out.len() == expected || children.len() != 2 {
                return None;
            }
            let m = plan.metrics()?;
            out.push([
                m.sum_by_name("build_input_rows")?.as_usize(),
                m.sum_by_name("input_rows")?.as_usize(),
                m.output_rows()?,
            ]);
        } else if children.len() > 1 {
            return None;
        }
        pending.extend(children.into_iter().rev());
    }
    (out.len() == expected).then_some(out)
}
