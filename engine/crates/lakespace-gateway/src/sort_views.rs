//! Optional local handoff from a hash join to a full sort. A join can
//! produce very few rows but carry every input string buffer into each
//! batch. DataFusion 56 reserves the retained and sliced size before it
//! can spill the first batch. Compact only strongly amplified Utf8Views.
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StringViewArray};
use arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream,
};
use futures::TryStreamExt;

#[derive(Debug)]
pub(crate) struct CompactSortViews;

impl PhysicalOptimizerRule for CompactSortViews {
    fn name(&self) -> &str {
        "lakespace_compact_sort_views"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(sort) = node.downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(node));
            };
            let input = sort.input();
            if sort.fetch().is_some()
                || input.downcast_ref::<HashJoinExec>().is_none()
                || !input
                    .schema()
                    .fields()
                    .iter()
                    .any(|f| *f.data_type() == DataType::Utf8View)
            {
                return Ok(Transformed::no(node));
            }
            let compact = Arc::new(Compact {
                input: input.clone(),
            });
            Ok(Transformed::yes(node.replace_children(
                vec![compact],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
            )?))
        })
        .data()
    }
}

#[derive(Debug)]
struct Compact {
    input: Arc<dyn ExecutionPlan>,
}

impl DisplayAs for Compact {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for Compact {
    fn name(&self) -> &'static str {
        "CompactSortViewsExec"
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
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children
            .try_into()
            .map_err(|_| DataFusionError::Internal("view compaction needs one input".into()))?;
        Ok(Arc::new(Self { input }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let workspace = MemoryConsumer::new(self.name()).register(context.memory_pool());
        let stream = self.input.execute(partition, context)?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream.schema(),
            stream.and_then(move |batch| std::future::ready(compact(batch, &workspace))),
        )))
    }
}

fn compact(batch: RecordBatch, workspace: &MemoryReservation) -> Result<RecordBatch> {
    // Arrow gc() writes 16-byte views and copies every non-inline value,
    // including repeated values. Skip dense or highly repeated columns.
    // The temporary reservation covers all copies until the batch is
    // handed to the sort, which accounts for its own input as usual.
    let scratch = workspace.new_empty();
    let mut columns = None;
    for (i, column) in batch.columns().iter().enumerate() {
        let Some(view) = column.as_any().downcast_ref::<StringViewArray>() else {
            continue;
        };
        let retained = view.data_buffers().iter().map(|b| b.len()).sum::<usize>();
        if retained < 1 << 20 {
            continue;
        }
        let copy = view
            .len()
            .saturating_mul(16)
            .saturating_add(view.total_buffer_bytes_used());
        if copy > retained / 4 {
            continue;
        }
        match scratch.try_grow(copy) {
            Ok(()) => (),
            Err(DataFusionError::ResourcesExhausted(_)) => continue,
            Err(other) => return Err(other),
        }
        columns.get_or_insert_with(|| batch.columns().to_vec())[i] = Arc::new(view.gc());
    }
    match columns {
        None => Ok(batch),
        Some(arrays) => Ok(RecordBatch::try_new(batch.schema(), arrays)?),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};

    fn reservation(limit: usize) -> (Arc<dyn MemoryPool>, MemoryReservation) {
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(limit));
        let reservation = MemoryConsumer::new("test").register(&pool);
        (pool, reservation)
    }

    #[test]
    fn sparse_views_keep_type_order_duplicates_nulls_and_metadata() {
        let big = "v".repeat(2 << 20);
        let views = StringViewArray::from(vec![
            Some(big.as_str()),
            None,
            Some("satu"),
            Some("日本語 テスト utf8"),
            Some("satu"),
        ]);
        let batch = RecordBatch::try_from_iter([("address", Arc::new(views) as _)])
            .unwrap()
            .slice(1, 4);
        let (pool, scratch) = reservation(1024);
        let small = compact(batch.clone(), &scratch).unwrap();
        assert_eq!(pool.reserved(), 0);
        assert_eq!(small, batch);
        assert_eq!(small.schema(), batch.schema());
        assert!(small.column(0).get_buffer_memory_size() < 1024);
        let (_, limited) = reservation(1);
        let fallback = compact(batch.clone(), &limited).unwrap();
        assert!(Arc::ptr_eq(batch.column(0), fallback.column(0)));
    }

    #[test]
    fn dense_views_keep_their_original_allocation() {
        let big = "v".repeat(2 << 20);
        let views = StringViewArray::from(vec![big.as_str()]);
        let batch = RecordBatch::try_from_iter([("x", Arc::new(views) as _)]).unwrap();
        let (_, scratch) = reservation(8 << 20);
        let kept = compact(batch.clone(), &scratch).unwrap();
        assert!(Arc::ptr_eq(batch.column(0), kept.column(0)));
    }
}
