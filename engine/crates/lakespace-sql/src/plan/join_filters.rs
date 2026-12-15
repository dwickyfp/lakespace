//! Hash join dynamic filters only where they skip a grouped aggregate.
//!
//! A hash join that hands its build-side keys to a scan as a dynamic filter
//! keeps an accumulator of them, and in DataFusion 56 every probe partition
//! then waits until all build partitions have reported before it reads a
//! row. The scan then evaluates the filter on every row it decodes. Measured
//! on TPC-H (PERFORMANCE_HISTORY.md, rounds 7 and 8), a filter that only
//! meets the join's own hash probe costs about what it saves.
//!
//! The case where it pays is a probe side that groups on the join key before
//! the join (TPC-H Q17's `avg(l_quantity)` per `l_partkey` under a semi join
//! with 204 parts): DataFusion passes a filter on grouping columns through
//! the aggregate, so the scan below it drops the rows before they are
//! grouped. So the probe side of every hash join whose probe does not reach
//! a grouped aggregate is shielded while DataFusion's last filter pushdown
//! runs (its `Post` phase, where dynamic filters are made), and the shields
//! are removed right after. Those joins then find no consumer for their
//! filter and do not keep one. Static filters are untouched: they were
//! pushed down in the earlier phase.

use std::fmt;
use std::sync::Arc;

use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::Result;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
};

/// The default physical optimizer rules with the shields placed around
/// DataFusion's last filter pushdown.
pub(crate) fn optimizer_rules(
    rules: Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>>,
) -> Vec<Arc<dyn PhysicalOptimizerRule + Send + Sync>> {
    let post = rules
        .iter()
        .rposition(|r| r.name() == FilterPushdown::new_post_optimization().name());
    let Some(post) = post else {
        return rules;
    };
    let mut out = rules;
    out.insert(post, Arc::new(ShieldProbes));
    out.insert(post + 2, Arc::new(RemoveShields));
    out
}

/// Whether `plan` reaches a grouped aggregate through nodes that pass a
/// filter straight down (projections, repartitions, filters).
fn reaches_grouped_aggregate(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        return !aggregate.group_expr().expr().is_empty();
    }
    let passes = plan.downcast_ref::<ProjectionExec>().is_some()
        || plan.downcast_ref::<RepartitionExec>().is_some()
        || plan.downcast_ref::<CoalescePartitionsExec>().is_some()
        || plan.downcast_ref::<FilterExec>().is_some();
    match plan.children().as_slice() {
        [child] if passes => reaches_grouped_aggregate(child),
        _ => false,
    }
}

/// Wraps in a [`Shield`] the probe side of every hash join whose probe does
/// not reach a grouped aggregate.
#[derive(Debug)]
pub(crate) struct ShieldProbes;

impl PhysicalOptimizerRule for ShieldProbes {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if reaches_grouped_aggregate(join.right())
                || !join.dynamic_expressions_produced().is_empty()
            {
                return Ok(Transformed::no(node));
            }
            let children = vec![
                join.left().clone(),
                Arc::new(Shield {
                    input: join.right().clone(),
                }) as Arc<dyn ExecutionPlan>,
            ];
            Ok(Transformed::yes(node.clone().replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
            )?))
        })
        .data()
    }

    fn name(&self) -> &str {
        "lakespace_shield_probes"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Removes every [`Shield`], leaving its input in its place.
#[derive(Debug)]
pub(crate) struct RemoveShields;

impl PhysicalOptimizerRule for RemoveShields {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| match node.downcast_ref::<Shield>() {
            Some(shield) => Ok(Transformed::yes(shield.input.clone())),
            None => Ok(Transformed::no(node)),
        })
        .data()
    }

    fn name(&self) -> &str {
        "lakespace_remove_shields"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Passes its input through and takes no filter from its parents (the
/// default `gather_filters_for_pushdown`). It exists only between the two
/// rules above.
#[derive(Debug)]
struct Shield {
    input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for Shield {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Shield")
    }
}

impl ExecutionPlan for Shield {
    fn name(&self) -> &'static str {
        "Shield"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Shield {
            input: children.swap_remove(0),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;

    #[test]
    fn the_shields_go_around_the_last_filter_pushdown() {
        let rules = optimizer_rules(PhysicalOptimizer::new().rules);
        let names: Vec<&str> = rules.iter().map(|r| r.name()).collect();
        let post = FilterPushdown::new_post_optimization();
        let at = names.iter().rposition(|n| *n == post.name()).unwrap();
        assert_eq!(names[at - 1], "lakespace_shield_probes");
        assert_eq!(names[at + 1], "lakespace_remove_shields");
        assert_eq!(names.len(), PhysicalOptimizer::new().rules.len() + 2);
    }
}
