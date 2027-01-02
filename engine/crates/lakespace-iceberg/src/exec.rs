//! `LakeSpaceDistributedIcebergScanExec`: a DataFusion leaf with one output partition
//! per planned group of row-group ranges (Master spec §6.3, steps 10-12).

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::parquet_read::FilterTrial;
use std::time::Instant;

use datafusion::arrow::compute::{CastOptions, cast_with_options};
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::common::Statistics;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{DynamicFilterTracking, EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning,
    PlanProperties, ReplaceChildrenOptions, SendableRecordBatchStream,
};
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::Runtime;
use iceberg::arrow::{ArrowReaderBuilder, ArrowReaderOptions, ParquetReadOptions, ScanMetrics};

use ballista_core::execution_plans::plan_algebra::{
    PartitionSliceable, PartitionSliceableResolver,
};

use crate::descriptor::{ScanDescriptor, ScanWork};
use crate::evidence::{EvidenceSink, ExecutorIdentity, PartitionEvidence, WorkEvidence};
use crate::planner::{decode_schema, ice};
use crate::storage::StorageProfiles;
use crate::task::TaskDecoder;

/// Bytes read from the end of a data file to find its Parquet footer.
pub const FOOTER_PREFETCH_BYTES: usize = 64 * 1024;
/// Rows per batch the scan reads.
pub const READ_BATCH_ROWS: usize = 8192;
/// Readers open at once for the ranges read through iceberg-rust's reader.
const APPLIED_READERS: usize = 4;
/// Files with deletes that share one reader, and so one credential and one
/// load of the delete files they have in common.
const DELETE_GROUP_FILES: usize = 4;

/// Splits the ranges read through iceberg-rust into groups that each open
/// with a credential of their own: one group per file without deletes, and
/// groups of up to [`DELETE_GROUP_FILES`] consecutive files with deletes.
fn credential_groups(
    tasks: Vec<iceberg::scan::FileScanTask>,
) -> Vec<Vec<iceberg::scan::FileScanTask>> {
    let mut groups: Vec<Vec<iceberg::scan::FileScanTask>> = Vec::new();
    let mut with_deletes: Vec<iceberg::scan::FileScanTask> = Vec::new();
    for task in tasks {
        if task.deletes().is_empty() {
            groups.push(vec![task]);
        } else {
            with_deletes.push(task);
            if with_deletes.len() == DELETE_GROUP_FILES {
                groups.push(std::mem::take(&mut with_deletes));
            }
        }
    }
    if !with_deletes.is_empty() {
        groups.push(with_deletes);
    }
    groups
}

/// The distributed Iceberg scan leaf.
pub struct LakeSpaceDistributedIcebergScanExec {
    descriptor: Arc<ScanDescriptor>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    /// Planner statistics; unknown for an exec decoded from the wire.
    statistics: Arc<Statistics>,
    /// Dynamic filters a parent pushed down (a hash join's build-side keys,
    /// a TopK's bound), over this exec's output columns. They prune the
    /// delete-free ranges' row groups and pages only; the parent still
    /// applies them. They stay in this process: an exec sent to an executor
    /// is decoded without them.
    dynamic: Vec<Arc<dyn PhysicalExpr>>,
    /// How well `dynamic` has paid for itself, shared by every partition.
    trial: Arc<FilterTrial>,
}

impl LakeSpaceDistributedIcebergScanExec {
    /// Builds the exec from a descriptor, validating its shape.
    pub fn try_new(descriptor: ScanDescriptor) -> Result<Self> {
        if descriptor.table.is_none() {
            return Err(DataFusionError::Internal(
                "scan descriptor has no table".into(),
            ));
        }
        for (i, p) in descriptor.partitions.iter().enumerate() {
            if p.partition_id as usize != i {
                return Err(DataFusionError::Internal(
                    "scan descriptor partitions are not numbered 0..n".into(),
                ));
            }
        }
        if descriptor.partitions.len() > descriptor.total_partitions as usize
            || descriptor
                .partitions
                .iter()
                .any(|p| p.global_partition_id >= descriptor.total_partitions)
        {
            return Err(DataFusionError::Internal(
                "scan descriptor partition ids are out of range".into(),
            ));
        }
        let schema = decode_schema(&descriptor.arrow_schema)?;
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            // A scan with nothing to read (an empty table, or every file
            // pruned) still has one empty partition: operators that merge or
            // require a single partition refuse an input with none.
            Partitioning::UnknownPartitioning(descriptor.partitions.len().max(1)),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Self {
            descriptor: Arc::new(descriptor),
            statistics: Arc::new(Statistics::new_unknown(&schema)),
            schema,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
            dynamic: Vec::new(),
            trial: Arc::default(),
        })
    }

    /// The dynamic filters pushed down to this scan.
    pub fn dynamic_filters(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.dynamic
    }

    /// This scan with `filters` added to its dynamic filters, fresh metrics.
    fn with_dynamic(&self, filters: Vec<Arc<dyn PhysicalExpr>>) -> Self {
        let mut dynamic = self.dynamic.clone();
        dynamic.extend(filters);
        Self {
            descriptor: self.descriptor.clone(),
            schema: self.schema.clone(),
            properties: self.properties.clone(),
            metrics: ExecutionPlanMetricsSet::new(),
            statistics: self.statistics.clone(),
            dynamic,
            trial: Arc::default(),
        }
    }

    /// Attaches the planner's statistics for the optimizer. They must have
    /// one column entry per output column.
    pub fn with_statistics(mut self, statistics: Statistics) -> Result<Self> {
        if statistics.column_statistics.len() != self.schema.fields().len() {
            return Err(DataFusionError::Internal(
                "scan statistics do not match the scan schema".into(),
            ));
        }
        self.statistics = Arc::new(statistics);
        Ok(self)
    }

    pub fn descriptor(&self) -> &ScanDescriptor {
        &self.descriptor
    }
}

impl fmt::Debug for LakeSpaceDistributedIcebergScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let t = self.descriptor.table.as_ref().expect("validated");
        f.debug_struct("LakeSpaceDistributedIcebergScanExec")
            .field("table", &t.table_ident)
            .field("snapshot_id", &t.snapshot_id)
            .field("partitions", &self.descriptor.partitions.len())
            .finish()
    }
}

impl DisplayAs for LakeSpaceDistributedIcebergScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let t = self.descriptor.table.as_ref().expect("validated");
        let works: usize = self
            .descriptor
            .partitions
            .iter()
            .map(|p| p.work.len())
            .sum();
        write!(
            f,
            "LakeSpaceDistributedIcebergScanExec: table={}, snapshot={}, partitions={}, ranges={}",
            t.table_ident,
            t.snapshot_id,
            self.descriptor.partitions.len(),
            works
        )?;
        if !self.dynamic.is_empty() {
            write!(f, ", dynamic_filters={}", self.dynamic.len())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for LakeSpaceDistributedIcebergScanExec {
    fn name(&self) -> &'static str {
        "LakeSpaceDistributedIcebergScanExec"
    }

    /// Per partition: `output_rows`, `elapsed_compute` (time spent polling
    /// the reader, including decode), `scan_wall_time` (first poll to end,
    /// including waits on storage) and `bytes_scanned`.
    /// The whole scan's statistics; per partition they are not known.
    fn partition_statistics(&self, partition: Option<usize>) -> Result<Arc<Statistics>> {
        match partition {
            None => Ok(self.statistics.clone()),
            Some(_) => Ok(Arc::new(Statistics::new_unknown(&self.schema))),
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    /// The dynamic filters this scan keeps. A hash join fills its filter
    /// from the build side only when it finds the filter in its probe
    /// subtree's expressions: without them here, a filter that reached only
    /// this scan stayed `true`.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let mut recursion = TreeNodeRecursion::Continue;
        for filter in &self.dynamic {
            recursion = f(filter)?;
            if recursion == TreeNodeRecursion::Stop {
                break;
            }
        }
        Ok(recursion)
    }

    fn replace_children(
        self: Arc<Self>,
        _: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    /// Keeps the dynamic filters a parent pushes down after optimization
    /// (`FilterPushdownPhase::Post`) to prune with; reports every filter as
    /// not applied, so the parent keeps applying it.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let dynamic: Vec<Arc<dyn PhysicalExpr>> = if phase == FilterPushdownPhase::Post {
            child_pushdown_result
                .parent_filters
                .iter()
                .map(|f| f.filter.clone())
                .filter(|f| DynamicFilterTracking::classify(f).contains_dynamic_filter())
                .collect()
        } else {
            Vec::new()
        };
        let mut propagation = FilterPushdownPropagation::all_unsupported(child_pushdown_result);
        if !dynamic.is_empty() {
            propagation.updated_node = Some(Arc::new(self.with_dynamic(dynamic)) as _);
        }
        Ok(propagation)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    /// The same scan for one more run (a kept plan reused): fresh metrics
    /// and a fresh judgement of its dynamic filters, which their producer
    /// resets.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.with_dynamic(Vec::new())))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition == 0 && self.descriptor.partitions.is_empty() {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream::empty(),
            )));
        }
        let part = self.descriptor.partitions.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!("scan partition {partition} does not exist"))
        })?;
        let table = self.descriptor.table.as_ref().expect("validated");

        // Storage is resolved here, from this process's own profiles. A vended
        // profile loads the table's credentials when the stream first polls.
        let profiles = StorageProfiles::from_config(context.session_config())?;
        profiles.check_location(&table.storage_profile, &table.metadata_location)?;

        // Ranges without deletes of a table whose column names cannot have
        // changed are plain Parquet: DataFusion's reader takes them
        // (`parquet_read`). With the decoded cache on, so do ranges whose
        // columns are found by field id (`ids_mapped`). The rest go through
        // iceberg-rust's reader.
        let (direct, applied): (Vec<&ScanWork>, Vec<&ScanWork>) = part.work.iter().partition(|w| {
            w.delete_indexes.is_empty()
                && (self.descriptor.names_stable
                    || (self.descriptor.ids_mapped && crate::io_cache::decoded_cache_on()))
        });
        let direct: Vec<ScanWork> = direct.into_iter().cloned().collect();
        let mut tasks = Vec::with_capacity(applied.len());
        // The data block cache serves a file only at the size its manifest
        // records (io_cache). A scan feeding a write is served blocks but
        // adds none while it runs.
        for work in part.work.iter() {
            crate::io_cache::note_data_file(&work.data_file_path, work.file_size_in_bytes);
        }
        let fills = scan_fills(&self.descriptor, context.session_config());
        let writing = (!fills).then(|| {
            crate::io_cache::reading_for_write(part.work.iter().map(|w| w.data_file_path.as_str()))
        });
        for work in &direct {
            profiles.check_location(&table.storage_profile, &work.data_file_path)?;
        }
        let predicate: Option<iceberg::expr::Predicate> =
            if direct.is_empty() || self.descriptor.predicate_json.is_empty() {
                None
            } else {
                Some(
                    serde_json::from_str(&self.descriptor.predicate_json)
                        .map_err(|e| DataFusionError::Internal(format!("scan predicate: {e}")))?,
                )
            };
        // The decoder parses the table's schema and partition specs: only
        // ranges read through iceberg-rust need it.
        if !applied.is_empty() {
            let decoder = TaskDecoder::new(&self.descriptor)?;
            for work in applied {
                profiles.check_location(&table.storage_profile, &work.data_file_path)?;
                let task = decoder.task(work)?;
                for d in task.deletes() {
                    profiles.check_location(&table.storage_profile, d.file_path())?;
                }
                tasks.push(task);
            }
        }

        let runtime = Runtime::try_current().map_err(ice)?;
        // One planned range opens its file once, so a large footer prefetch is
        // paid per range. Footers here are tens of KiB; 64 KiB covers them and
        // the parquet reader fetches more when a footer is larger.
        // 8192-row batches (the reader's default is 1024) and page-index row
        // selection for scans with a predicate.
        let options = ArrowReaderOptions::builder()
            .with_batch_size(READ_BATCH_ROWS)
            .with_row_selection_enabled(true)
            .with_data_file_concurrency_limit(1)
            .with_parquet_options(
                ParquetReadOptions::builder()
                    .with_metadata_size_hint(FOOTER_PREFETCH_BYTES)
                    .build(),
            )
            .build();
        let scan_metrics: Arc<std::sync::Mutex<Vec<ScanMetrics>>> = Arc::default();
        let plain_plan: Arc<OnceLock<Arc<dyn ExecutionPlan>>> = Arc::new(OnceLock::new());
        crate::io_stats::add(
            crate::io_stats::Counter::RowGroupsPlanned,
            part.work.iter().map(|w| u64::from(w.row_group_count)).sum(),
        );
        let direct_bytes = Arc::new(AtomicU64::new(0));
        let opened = {
            let direct_bytes = direct_bytes.clone();
            let scan_metrics = scan_metrics.clone();
            let plain_plan = plain_plan.clone();
            let (profile, ident, location) = (
                table.storage_profile.clone(),
                table.table_ident.clone(),
                table.metadata_location.clone(),
            );
            let descriptor = self.descriptor.clone();
            let (dynamic, output) = (self.dynamic.clone(), self.schema.clone());
            let trial = self.trial.clone();
            let context = context.clone();
            async move {
                let plain = if direct.is_empty() {
                    None
                } else {
                    let file_io = profiles.table_file_io(&profile, &ident, &location).await?;
                    let works: Vec<&ScanWork> = direct.iter().collect();
                    let (stream, plan) = crate::parquet_read::read_partition(
                        &descriptor,
                        &works,
                        predicate.as_ref(),
                        &dynamic,
                        &trial,
                        &output,
                        crate::parquet_read::PartitionIo {
                            io: file_io,
                            bytes: direct_bytes,
                            vended: Some(crate::parquet_read::VendedTable {
                                profiles: profiles.clone(),
                                profile: profile.clone(),
                                ident: ident.clone(),
                                location: location.clone(),
                            }),
                            by_name: None,
                        },
                        READ_BATCH_ROWS,
                        FOOTER_PREFETCH_BYTES,
                        context,
                    )?;
                    let _ = plain_plan.set(plan);
                    Some(stream)
                };
                // Each group of files opens with the table's current
                // credential, as a plain range does per file, so a partition
                // that reads past its credential's life vends a fresh one.
                // A file without deletes is a group of its own; files with
                // deletes share a reader in small groups, so a delete file
                // they have in common is loaded once.
                let groups = credential_groups(tasks);
                let applied = stream::iter(groups)
                    .map(move |group| {
                        let (profiles, profile, ident, location) = (
                            profiles.clone(),
                            profile.clone(),
                            ident.clone(),
                            location.clone(),
                        );
                        let (options, runtime) = (options.clone(), runtime.clone());
                        let scan_metrics = scan_metrics.clone();
                        async move {
                            let file_io =
                                profiles.table_file_io(&profile, &ident, &location).await?;
                            let result = ArrowReaderBuilder::new(file_io, runtime)
                                .with_options(options)
                                .build()
                                .read(Box::pin(stream::iter(group.into_iter().map(Ok))))
                                .map_err(ice)?;
                            if let Ok(mut all) = scan_metrics.lock() {
                                all.push(result.metrics().clone());
                            }
                            Ok::<_, DataFusionError>(result.stream().map_err(ice))
                        }
                    })
                    .buffer_unordered(APPLIED_READERS)
                    .try_flatten_unordered(APPLIED_READERS);
                let plain = stream::iter(plain).flatten();
                Ok::<_, DataFusionError>(plain.chain(applied))
            }
        };
        // The write's mark lasts as long as the scan's stream.
        let batches = Box::pin(stream::once(opened).try_flatten().map(move |batch| {
            let _ = &writing;
            batch
        }));

        let schema = self.schema.clone();
        let rows = Arc::new(AtomicU64::new(0));
        let batches_seen = Arc::new(AtomicU64::new(0));
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let wall = MetricBuilder::new(&self.metrics).subset_time("scan_wall_time", partition);
        let bytes = MetricBuilder::new(&self.metrics).counter("bytes_scanned", partition);
        // What DataFusion's reader skipped in the delete-free ranges; shown
        // by EXPLAIN ANALYZE on this scan.
        let pruned_metrics = [
            "row_groups_pruned",
            "row_groups_pruned_dynamic",
            "page_index_rows_pruned",
            "row_filter_rows_pruned",
            "page_index_pages_pruned",
            "rows_decoded",
        ]
        .map(|name| MetricBuilder::new(&self.metrics).counter(name, partition));
        let counted = {
            let schema = schema.clone();
            let rows = rows.clone();
            let batches_seen = batches_seen.clone();
            let baseline = baseline.clone();
            let produced = baseline.output_rows().clone();
            let mut batches = batches;
            // Times each poll of the reader (decode and planning work done on
            // this task), not the time spent waiting between polls.
            stream::poll_fn(move |cx| {
                let _timer = baseline.elapsed_compute().timer();
                batches.poll_next_unpin(cx)
            })
            .and_then(move |batch| {
                let out = conform(&schema, batch);
                if let Ok(b) = &out {
                    // Counted as batches go, so a running query's progress
                    // moves while the scan reads.
                    produced.add(b.num_rows());
                    rows.fetch_add(b.num_rows() as u64, Ordering::Relaxed);
                    batches_seen.fetch_add(1, Ordering::Relaxed);
                }
                futures::future::ready(out)
            })
        };

        let started = Instant::now();
        let sink = context.session_config().get_extension::<EvidenceSink>();
        let identity = context.session_config().get_extension::<ExecutorIdentity>();
        let evidence = PartitionEvidence {
            executor: identity
                .map(|i| i.label.clone())
                .unwrap_or_else(|| "unlabelled".into()),
            pid: std::process::id(),
            task: context.task_id(),
            table: table.table_ident.clone(),
            snapshot_id: table.snapshot_id,
            partition: part.global_partition_id as usize,
            partitions: self.descriptor.total_partitions as usize,
            works: part
                .work
                .iter()
                .map(|w| WorkEvidence {
                    file: w.data_file_path.clone(),
                    start: w.start,
                    length: w.length,
                    first_row_group: w.first_row_group,
                    row_group_count: w.row_group_count,
                    delete_files: w.delete_file_count,
                })
                .collect(),
            rows: 0,
            batches: 0,
            elapsed_micros: 0,
            bytes_read: 0,
        };
        let finish = stream::once(async move {
            let bytes_read = direct_bytes.load(Ordering::Relaxed).saturating_add(
                scan_metrics
                    .lock()
                    .map_or(0, |all| all.iter().map(ScanMetrics::bytes_read).sum()),
            );
            if let Some(plan) = plain_plan.get() {
                let pruned = crate::parquet_read::Pruned::of(plan.as_ref());
                pruned.count();
                for (metric, n) in pruned_metrics.iter().zip([
                    pruned.row_groups,
                    pruned.row_groups_dynamic,
                    pruned.page_rows,
                    pruned.filter_rows,
                    pruned.pages,
                    pruned.rows_decoded(),
                ]) {
                    metric.add(n as usize);
                }
            }
            wall.add_duration(started.elapsed());
            bytes.add(bytes_read as usize);
            baseline.done();
            if let Some(sink) = sink {
                let mut evidence = evidence;
                evidence.rows = rows.load(Ordering::Relaxed);
                evidence.batches = batches_seen.load(Ordering::Relaxed);
                evidence.elapsed_micros = started.elapsed().as_micros();
                evidence.bytes_read = bytes_read;
                sink.record(&evidence);
            }
        })
        .filter_map(|_| futures::future::ready(None));

        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            counted.chain(finish),
        )))
    }
}

impl PartitionSliceable for LakeSpaceDistributedIcebergScanExec {
    /// Keeps only the planned partitions a Ballista task runs, so each task
    /// (and each executor) receives the ranges it reads and nothing else.
    fn restrict_to_partitions(
        &self,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "LakeSpace scan has no children".into(),
            ));
        }
        if self.descriptor.partitions.is_empty() && partitions == [0] {
            return Ok(Arc::new(Self::try_new((*self.descriptor).clone())?));
        }
        let mut descriptor = (*self.descriptor).clone();
        let mut kept = Vec::with_capacity(partitions.len());
        for (i, &p) in partitions.iter().enumerate() {
            let mut part = self.descriptor.partitions.get(p).cloned().ok_or_else(|| {
                DataFusionError::Internal(format!("scan has no partition {p} to restrict to"))
            })?;
            part.partition_id = i as u32;
            kept.push(part);
        }
        descriptor.partitions = kept;
        Ok(Arc::new(Self::try_new(descriptor)?))
    }
}

/// Lets the Ballista scheduler restrict LakeSpace scans; register it with
/// `SessionConfig::with_ballista_partition_sliceable_resolver`.
#[derive(Debug, Default)]
pub struct LakeSpaceSliceableResolver;

impl PartitionSliceableResolver for LakeSpaceSliceableResolver {
    fn restrict_to_partitions(
        &self,
        plan: &Arc<dyn ExecutionPlan>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        partitions: &[usize],
    ) -> Option<Result<Arc<dyn ExecutionPlan>>> {
        plan.downcast_ref::<LakeSpaceDistributedIcebergScanExec>()
            .map(|scan| scan.restrict_to_partitions(children, partitions))
    }
}

/// Rebuilds a reader batch with the exec's declared schema.
fn conform(schema: &SchemaRef, batch: RecordBatch) -> Result<RecordBatch> {
    if batch.num_columns() != schema.fields().len() {
        return Err(DataFusionError::Internal(format!(
            "reader returned {} columns where the scan declares {}",
            batch.num_columns(),
            schema.fields().len()
        )));
    }
    // The reader may return a different physical encoding for a column (for
    // example run-end encoding for constant metadata columns); cast it to the
    // declared type. A cast that would change values fails instead.
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(col, field)| {
            if col.data_type() == field.data_type() {
                Ok(col.clone())
            } else {
                Ok(cast_with_options(
                    col,
                    field.data_type(),
                    &CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                )?)
            }
        })
        .collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    Ok(RecordBatch::try_new_with_options(
        schema.clone(),
        columns,
        &options,
    )?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_without_deletes_each_open_with_their_own_credential() {
        use iceberg::scan::{FileScanTask, FileScanTaskDeleteFile};
        use iceberg::spec::{DataContentType, DataFileFormat, Schema as IceSchema};
        let schema = Arc::new(IceSchema::builder().build().unwrap());
        let delete = FileScanTaskDeleteFile::builder()
            .with_file_path("d".to_string())
            .with_file_size_in_bytes(10)
            .with_file_type(DataContentType::PositionDeletes)
            .with_file_format(DataFileFormat::Parquet)
            .with_partition_spec_id(0)
            .build()
            .unwrap();
        let task = |path: &str, deletes: bool| -> FileScanTask {
            FileScanTask::builder()
                .with_file_size_in_bytes(100)
                .with_start(0)
                .with_length(100)
                .with_data_file_path(path.to_string())
                .with_data_file_format(DataFileFormat::Parquet)
                .with_schema(schema.clone())
                .with_project_field_ids(vec![])
                .with_case_sensitive(true)
                .with_deletes(if deletes {
                    vec![delete.clone()]
                } else {
                    vec![]
                })
                .build()
                .unwrap()
        };
        let tasks = vec![
            task("a", false),
            task("b", true),
            task("c", false),
            task("d1", true),
            task("d2", true),
            task("d3", true),
            task("d4", true),
        ];
        let groups: Vec<Vec<String>> = credential_groups(tasks)
            .into_iter()
            .map(|g| g.iter().map(|t| t.data_file_path().to_string()).collect())
            .collect();
        assert_eq!(
            groups,
            [
                vec!["a"],
                vec!["c"],
                vec!["b", "d1", "d2", "d3"],
                vec!["d4"],
            ]
        );
        assert!(credential_groups(vec![]).is_empty());
    }
    use crate::descriptor::TableBinding;
    use crate::planner::encode_schema;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::catalog::{Session, TableProvider};
    use datafusion::datasource::TableType;
    use datafusion::logical_expr::Expr;
    use datafusion::prelude::SessionContext;

    /// The scan an empty table plans: a table and no partitions.
    #[derive(Debug)]
    struct Empty(SchemaRef);

    #[async_trait::async_trait]
    impl TableProvider for Empty {
        fn schema(&self) -> SchemaRef {
            self.0.clone()
        }
        fn table_type(&self) -> TableType {
            TableType::Base
        }
        async fn scan(
            &self,
            _: &dyn Session,
            projection: Option<&[usize]>,
            _: &[Expr],
            _: Option<usize>,
        ) -> Result<Arc<dyn ExecutionPlan>> {
            let schema = match projection {
                Some(p) => self.0.project(p)?,
                None => self.0.as_ref().clone(),
            };
            let descriptor = ScanDescriptor {
                table: Some(TableBinding::default()),
                arrow_schema: encode_schema(&schema)?,
                ..ScanDescriptor::default()
            };
            Ok(Arc::new(LakeSpaceDistributedIcebergScanExec::try_new(
                descriptor,
            )?))
        }
    }

    /// A table without rows reads as no rows under every operator, including
    /// those that merge partitions, rather than failing the statement.
    #[tokio::test]
    async fn an_empty_scan_reads_as_no_rows() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let ctx = SessionContext::new();
        ctx.register_table("t", Arc::new(Empty(schema))).unwrap();
        for sql in [
            "SELECT id, v FROM t",
            "SELECT id, v FROM t ORDER BY id",
            "SELECT count(*) FROM t",
            "SELECT id FROM t GROUP BY id ORDER BY id LIMIT 3",
        ] {
            let batches = ctx
                .sql(sql)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            assert_eq!(rows, usize::from(sql.contains("count")), "{sql}");
        }
    }

    /// The empty partition survives a distributed scheduler restricting the
    /// scan to it, and no other partition is invented.
    #[test]
    fn an_empty_scan_restricts_to_its_one_partition() {
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let exec = LakeSpaceDistributedIcebergScanExec::try_new(ScanDescriptor {
            table: Some(TableBinding::default()),
            arrow_schema: encode_schema(&schema).unwrap(),
            ..ScanDescriptor::default()
        })
        .unwrap();
        assert_eq!(exec.properties().partitioning.partition_count(), 1);
        let only = exec.restrict_to_partitions(vec![], &[0]).unwrap();
        assert_eq!(only.properties().partitioning.partition_count(), 1);
        assert!(exec.restrict_to_partitions(vec![], &[1]).is_err());
    }

    /// After optimization the scan keeps the dynamic filters a parent pushes
    /// down, and only those, and reports none as applied so the parent keeps
    /// applying every filter.
    #[test]
    fn the_scan_keeps_dynamic_filters_and_reports_none_applied() {
        use datafusion::physical_expr::expressions::{
            Column, DynamicFilterPhysicalExpr, lit as plit,
        };
        use datafusion::physical_plan::filter_pushdown::{ChildFilterPushdownResult, PushedDown};
        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let exec = LakeSpaceDistributedIcebergScanExec::try_new(ScanDescriptor {
            table: Some(TableBinding::default()),
            arrow_schema: encode_schema(&schema).unwrap(),
            ..ScanDescriptor::default()
        })
        .unwrap();
        let id: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
        let dynamic: Arc<dyn PhysicalExpr> =
            Arc::new(DynamicFilterPhysicalExpr::new(vec![id.clone()], plit(true)));
        let fixed: Arc<dyn PhysicalExpr> =
            Arc::new(datafusion::physical_expr::expressions::IsNullExpr::new(id));
        let result = |filters: &[Arc<dyn PhysicalExpr>]| ChildPushdownResult {
            parent_filters: filters
                .iter()
                .map(|f| ChildFilterPushdownResult {
                    filter: f.clone(),
                    child_results: vec![],
                })
                .collect(),
            self_filters: vec![],
        };
        let config = ConfigOptions::default();
        let both = [fixed.clone(), dynamic.clone()];

        let post = exec
            .handle_child_pushdown_result(FilterPushdownPhase::Post, result(&both), &config)
            .unwrap();
        assert!(post.filters.iter().all(|p| matches!(p, PushedDown::No)));
        assert_eq!(post.filters.len(), 2);
        let node = post.updated_node.expect("the scan kept the dynamic filter");
        let scan = node
            .downcast_ref::<LakeSpaceDistributedIcebergScanExec>()
            .unwrap();
        assert_eq!(scan.dynamic_filters().len(), 1);
        assert!(
            datafusion::physical_plan::displayable(node.as_ref())
                .one_line()
                .to_string()
                .contains("dynamic_filters=1")
        );

        // Before optimization, or with no dynamic filter, nothing changes.
        let pre = exec
            .handle_child_pushdown_result(FilterPushdownPhase::Pre, result(&both), &config)
            .unwrap();
        assert!(pre.updated_node.is_none());
        let fixed_only = exec
            .handle_child_pushdown_result(FilterPushdownPhase::Post, result(&[fixed]), &config)
            .unwrap();
        assert!(fixed_only.updated_node.is_none());
    }
}

/// Whether a scan may add data blocks to the cache: not when it feeds a
/// write, as the plan says on an executor ([`ScanDescriptor::for_write`]) and
/// the session says on the gateway.
fn scan_fills(descriptor: &ScanDescriptor, config: &datafusion::prelude::SessionConfig) -> bool {
    !descriptor.for_write
        && config
            .get_extension::<crate::io_cache::CacheFill>()
            .is_none_or(|fill| fill.0)
}

#[cfg(test)]
mod fill_tests {
    use super::*;
    use prost::Message;

    #[test]
    fn a_write_scan_does_not_fill_on_an_executor() {
        // An executor's session has no CacheFill: the plan carries it.
        let executor = datafusion::prelude::SessionConfig::new();
        let read = ScanDescriptor::default();
        assert!(scan_fills(&read, &executor));
        let write = ScanDescriptor {
            for_write: true,
            ..ScanDescriptor::default()
        };
        let shipped = ScanDescriptor::decode(write.encode_to_vec().as_slice()).unwrap();
        assert!(shipped.for_write);
        assert!(!scan_fills(&shipped, &executor));
        // The gateway's own session still decides for a local plan.
        let gateway = datafusion::prelude::SessionConfig::new()
            .with_extension(Arc::new(crate::io_cache::CacheFill(false)));
        assert!(!scan_fills(&read, &gateway));
    }
}
