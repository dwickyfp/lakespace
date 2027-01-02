//! Stream pipelines (grammar/pipelines.md §7): a dynamic table whose runs
//! follow its sources' commits and apply their changes by key.
//!
//! A run reads, for each source, the changes after the snapshot the visible
//! publication read through the snapshot it reads now (the change records
//! of [`changes::read_changes`]). The events are netted by row value: a row
//! inserted and deleted in the range cancels out. The before images
//! (`removed`) are rows of the old snapshot, the after images (`added`) rows
//! of the new one. The sources' own snapshots are the state: no operator
//! state is kept beside them.
//!
//! - **Keyed** (filters, projections and inner joins, with a declared
//!   `PRIMARY KEY`): every output row that changed holds a changed source
//!   row. For each scan of the query, the query is run once with that scan
//!   reading the removed rows and every other scan the old snapshot, and
//!   once with the added rows and the new snapshots. The keys of both are
//!   the touched keys; the second gives the current rows of those keys,
//!   since a key is unique in every snapshot.
//! - **Grouped** (`GROUP BY` over such a query, its keys among the output
//!   columns): the same runs below the aggregate give the touched groups;
//!   the query then runs over the new snapshots restricted (a semi join) to
//!   those groups, so every aggregate is exact, `MIN`, `MAX` and `COUNT
//!   (DISTINCT ...)` included.
//!
//! The target's rows of the touched keys are replaced in one commit
//! ([`lakespace_iceberg_write::pipeline::keyed_refresh_write`]). Whatever
//! cannot run this way (another query shape, an expired or unaccounted
//! range, a changed source schema or policy) falls back to the dynamic
//! table's own refresh: an append of new files or a full recomputation.
//!
//! A source row filter or mask applies to the change rows as to the table:
//! the changes replace the scan's provider below the policy the plan was
//! governed with.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, UInt32Array};
use datafusion::arrow::compute::{cast, concat_batches, take_record_batch};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use datafusion::catalog::TableProvider;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, JoinType, NullEquality, TableReference};
use datafusion::datasource::{MemTable, provider_as_source, source_as_provider};
use datafusion::logical_expr::{Aggregate, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder};
use lakespace_iceberg::{BindOptions, ReadSchema};
use lakespace_iceberg_write::changes::{self, ACTION, DELETE};
use lakespace_sql::error::{ErrorCode, LakeSpaceError, Result as LakeSpaceResult};
use lakespace_sql::plan::LakeSpaceSession;
use lakespace_sql::plan::dynamic::PipelineOptions;

use crate::dynamic_refresh::{BoundSource, PreparedRefresh, SourceSnapshot};

pub(crate) mod state;

/// How a stream pipeline applies its sources' changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Strategy {
    /// The dynamic table's own append of new files (one source, row-local).
    Append,
    /// Rows by the declared key: the output columns at these positions.
    Keyed(Vec<usize>),
    /// Groups: the aggregate `depth` nodes below the root, and for each of
    /// its grouping expressions the output column that holds it.
    Grouped { depth: usize, keys: Vec<usize> },
    /// Groups whose aggregates follow from running totals the target keeps
    /// ([`state`]): as `Grouped`, with the kind of each aggregate.
    Aggregate {
        depth: usize,
        keys: Vec<usize>,
        kinds: Vec<state::Kind>,
    },
    /// `APPLY CHANGES`: the keys at these output positions of the change
    /// query; each run folds the touched keys' changes again.
    Changes {
        key: Vec<usize>,
        spec: lakespace_sql::plan::changes::ChangesSpec,
    },
    /// Full recomputation, and why.
    Full(String),
}

impl Strategy {
    /// The mode `CREATE` records and `DESCRIBE` shows.
    pub(crate) fn mode(&self) -> &'static str {
        match self {
            Strategy::Append => "incremental",
            Strategy::Keyed(_) | Strategy::Changes { .. } => "keyed",
            Strategy::Grouped { .. } => "grouped",
            Strategy::Aggregate { .. } => "aggregate",
            Strategy::Full(_) => "full",
        }
    }
}

fn has_subquery(expr: &Expr) -> bool {
    expr.exists(|e| {
        Ok(matches!(
            e,
            Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::ScalarSubquery(_)
                | Expr::OuterReferenceColumn(..)
                | Expr::GroupingSet(_)
        ))
    })
    .unwrap_or(true)
}

fn plain_exprs(plan: &LogicalPlan) -> bool {
    plan.expressions().iter().all(|e| !has_subquery(e))
}

/// Filters, projections and inner joins over scans: the shapes whose
/// changed rows each hold a changed source row.
fn select_project_join(plan: &LogicalPlan) -> bool {
    if !plain_exprs(plan) {
        return false;
    }
    match plan {
        LogicalPlan::TableScan(scan) => scan.fetch.is_none() && scan.filters.is_empty(),
        LogicalPlan::Projection(p) => select_project_join(&p.input),
        LogicalPlan::Filter(f) => select_project_join(&f.input),
        LogicalPlan::SubqueryAlias(a) => select_project_join(&a.input),
        LogicalPlan::Join(j) if j.join_type == JoinType::Inner && !j.null_aware => {
            select_project_join(&j.left) && select_project_join(&j.right)
        }
        _ => false,
    }
}

/// The nodes above the first aggregate, join or scan: each with one input.
fn top_chain(plan: &LogicalPlan) -> std::result::Result<Vec<&LogicalPlan>, String> {
    let mut chain = vec![];
    let mut node = plan;
    loop {
        if !plain_exprs(node) {
            return Err("the query has a subquery".into());
        }
        node = match node {
            LogicalPlan::Projection(p) => {
                chain.push(node);
                &p.input
            }
            LogicalPlan::Filter(f) => {
                chain.push(node);
                &f.input
            }
            LogicalPlan::SubqueryAlias(a) => {
                chain.push(node);
                &a.input
            }
            LogicalPlan::Sort(s) if s.fetch.is_none() => {
                chain.push(node);
                &s.input
            }
            LogicalPlan::Aggregate(_) | LogicalPlan::Join(_) | LogicalPlan::TableScan(_) => {
                chain.push(node);
                return Ok(chain);
            }
            LogicalPlan::Limit(_) | LogicalPlan::Sort(_) => {
                return Err("the query has a LIMIT".into());
            }
            LogicalPlan::Window(_) => return Err("the query has a window function".into()),
            LogicalPlan::Union(_) => return Err("the query has a UNION".into()),
            LogicalPlan::Distinct(_) => return Err("the query has DISTINCT".into()),
            _ => return Err("the query shape cannot be maintained by key".into()),
        };
    }
}

/// For each output column of `chain[0]`, the grouping expression of the
/// aggregate at the chain's end it passes through unchanged.
fn group_columns(chain: &[&LogicalPlan], groups: usize) -> Vec<Option<usize>> {
    let Some((aggregate, above)) = chain.split_last() else {
        return vec![];
    };
    let mut mapping: Vec<Option<usize>> = (0..aggregate.schema().fields().len())
        .map(|i| (i < groups).then_some(i))
        .collect();
    for node in above.iter().rev() {
        mapping = match node {
            LogicalPlan::Projection(p) => p
                .expr
                .iter()
                .map(|e| match e.clone().unalias_nested().data {
                    Expr::Column(c) => p
                        .input
                        .schema()
                        .index_of_column(&c)
                        .ok()
                        .and_then(|i| mapping.get(i).copied().flatten()),
                    _ => None,
                })
                .collect(),
            _ => mapping,
        };
    }
    mapping
}

/// Chooses how the pipeline over `plan` (planned and governed) applies
/// changes. `key` holds the declared `PRIMARY KEY` output positions.
pub(crate) fn analyze(
    plan: &LogicalPlan,
    key: &[usize],
    sources: &BTreeMap<TableReference, BoundSource>,
) -> Strategy {
    if sources.values().any(|s| s.dynamic) {
        return Strategy::Full("a source is a dynamic table or stream pipeline".into());
    }
    let chain = match top_chain(plan) {
        Ok(chain) => chain,
        Err(reason) => return Strategy::Full(reason),
    };
    match chain.last() {
        Some(LogicalPlan::Aggregate(a)) => {
            if a.group_expr.is_empty() {
                return Strategy::Full("an aggregate without GROUP BY".into());
            }
            if !select_project_join(&a.input) {
                return Strategy::Full(
                    "the aggregate reads more than filters, projections and inner joins".into(),
                );
            }
            let mapping = group_columns(&chain, a.group_expr.len());
            let mut keys = vec![];
            for group in 0..a.group_expr.len() {
                match mapping.iter().position(|m| *m == Some(group)) {
                    Some(column) => keys.push(column),
                    None => {
                        return Strategy::Full(
                            "a GROUP BY expression is not an output column".into(),
                        );
                    }
                }
            }
            // A target that keeps aggregate state plans with its hidden
            // columns ([`state::augment`]); without them it is created
            // grouped, and CREATE then adds them where they apply.
            if plan
                .schema()
                .fields()
                .iter()
                .any(|f| f.name() == state::ROWS)
                && let Some((depth, kinds)) = state::stateful(plan)
            {
                return Strategy::Aggregate { depth, keys, kinds };
            }
            Strategy::Grouped {
                depth: chain.len() - 1,
                keys,
            }
        }
        _ if !select_project_join(plan) => {
            Strategy::Full("the query reads more than filters, projections and inner joins".into())
        }
        _ if !key.is_empty() => Strategy::Keyed(key.to_vec()),
        _ if sources.len() == 1 && crate::dynamic_refresh::append_local(plan) => Strategy::Append,
        _ => Strategy::Full("a query without GROUP BY needs a PRIMARY KEY".into()),
    }
}

/// Chooses how an `APPLY CHANGES` pipeline over the change query `plan`
/// applies changes: by the touched keys where the query's changes can be
/// found row by row.
pub(crate) fn analyze_changes(
    plan: &LogicalPlan,
    spec: &lakespace_sql::plan::changes::ChangesSpec,
    sources: &BTreeMap<TableReference, BoundSource>,
) -> LakeSpaceResult<Strategy> {
    let key = lakespace_sql::plan::changes::key_positions(plan, spec)?;
    Ok(if sources.values().any(|s| s.dynamic) {
        Strategy::Full("a source is a dynamic table or stream pipeline".into())
    } else if !select_project_join(plan) {
        Strategy::Full(
            "the change query reads more than filters, projections and inner joins".into(),
        )
    } else {
        Strategy::Changes {
            key,
            spec: spec.clone(),
        }
    })
}

/// The rows a source lost and gained between two snapshots, as sets of
/// row values in the scan's schema.
struct Delta {
    removed: RecordBatch,
    added: RecordBatch,
}

fn engine(e: impl std::fmt::Display) -> LakeSpaceError {
    LakeSpaceError::new(ErrorCode::Internal, format!("stream pipeline: {e}"))
}

fn as_schema(batch: &RecordBatch, schema: &SchemaRef) -> LakeSpaceResult<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            let c = batch.column_by_name(f.name()).ok_or_else(|| {
                LakeSpaceError::new(
                    ErrorCode::TypeMismatch,
                    format!("the change records have no column {}", f.name()),
                )
            })?;
            cast(c, f.data_type()).map_err(engine)
        })
        .collect::<LakeSpaceResult<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(schema.clone(), columns).map_err(engine)
}

/// Nets `events` (the change records, in commit order) by row value.
fn net(events: &RecordBatch, schema: &SchemaRef) -> LakeSpaceResult<Delta> {
    let rows = as_schema(events, schema)?;
    let converter = RowConverter::new(
        schema
            .fields()
            .iter()
            .map(|f| SortField::new(f.data_type().clone()))
            .collect(),
    )
    .map_err(engine)?;
    let encoded = converter.convert_columns(rows.columns()).map_err(engine)?;
    let action = events
        .column_by_name(ACTION)
        .ok_or_else(|| engine("the change records have no action"))?
        .as_string::<i32>();
    let mut counts: HashMap<OwnedRow, (i64, u32)> = HashMap::new();
    for i in 0..rows.num_rows() {
        let sign = if action.value(i) == DELETE { -1 } else { 1 };
        counts
            .entry(encoded.row(i).owned())
            .or_insert((0, i as u32))
            .0 += sign;
    }
    let mut removed: Vec<u32> = counts
        .values()
        .filter(|(n, _)| *n < 0)
        .map(|(_, i)| *i)
        .collect();
    let mut added: Vec<u32> = counts
        .values()
        .filter(|(n, _)| *n > 0)
        .map(|(_, i)| *i)
        .collect();
    removed.sort_unstable();
    added.sort_unstable();
    let pick =
        |indices: Vec<u32>| take_record_batch(&rows, &UInt32Array::from(indices)).map_err(engine);
    Ok(Delta {
        removed: pick(removed)?,
        added: pick(added)?,
    })
}

/// One scan of the query: the source it reads and its providers.
struct Occurrence {
    source: TableReference,
}

/// Which snapshot the scans of a term read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Old,
    New,
}

/// The scans of `plan` in plan order.
fn occurrences(session: &LakeSpaceSession, plan: &LogicalPlan) -> Vec<Occurrence> {
    let (db, namespace) = session.current();
    let mut found = vec![];
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            let resolved = scan.table_name.clone().resolve(&db, &namespace);
            found.push(Occurrence {
                source: TableReference::full(resolved.catalog, resolved.schema, resolved.table),
            });
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    });
    found
}

/// `plan` with scan `delta_at` reading `rows` and every other scan its
/// source on `side`.
fn substitute(
    plan: &LogicalPlan,
    delta_at: usize,
    rows: &RecordBatch,
    side: Side,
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
            let schema = provider.schema();
            if index == delta_at {
                let table = MemTable::try_new(schema, vec![vec![rows.clone()]])?;
                scan.source = provider_as_source(Arc::new(table));
            } else if side == Side::Old {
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

/// The node `depth` single-input nodes below `plan`.
fn below(plan: &LogicalPlan, depth: usize) -> &LogicalPlan {
    let mut node = plan;
    for _ in 0..depth {
        node = node.inputs()[0];
    }
    node
}

/// `plan` with the node `depth` single-input nodes below it replaced.
fn replace_below(
    plan: &LogicalPlan,
    depth: usize,
    with: LogicalPlan,
) -> datafusion::common::Result<LogicalPlan> {
    if depth == 0 {
        return Ok(with);
    }
    let child = replace_below(plan.inputs()[0], depth - 1, with)?;
    plan.with_new_exprs(plan.expressions(), vec![child])
}

async fn collect(
    session: &LakeSpaceSession,
    plan: LogicalPlan,
) -> LakeSpaceResult<Vec<RecordBatch>> {
    session
        .context()
        .execute_logical_plan(plan)
        .await
        .map_err(lakespace_sql::plan::engine_error)?
        .collect()
        .await
        .map_err(lakespace_sql::plan::engine_error)
}

/// The rows of `batches` as `output` columns, bound by position.
fn positional(batches: &[RecordBatch], output: &SchemaRef) -> LakeSpaceResult<Vec<RecordBatch>> {
    batches
        .iter()
        .filter(|b| b.num_rows() > 0)
        .map(|b| {
            if b.num_columns() != output.fields().len() {
                return Err(LakeSpaceError::new(
                    ErrorCode::TypeMismatch,
                    "the stream pipeline result column count changed",
                ));
            }
            let columns = b
                .columns()
                .iter()
                .zip(output.fields())
                .map(|(c, f)| {
                    datafusion::arrow::compute::cast_with_options(
                        c,
                        f.data_type(),
                        &datafusion::arrow::compute::CastOptions {
                            safe: false,
                            ..Default::default()
                        },
                    )
                    .map_err(|_| {
                        LakeSpaceError::new(
                            ErrorCode::TypeMismatch,
                            format!("a stream pipeline value of {} cannot be stored", f.name()),
                        )
                    })
                })
                .collect::<LakeSpaceResult<Vec<_>>>()?;
            RecordBatch::try_new(output.clone(), columns).map_err(engine)
        })
        .collect()
}

/// The columns at `positions` of target rows, named as the target's.
fn key_columns(batches: &[RecordBatch], positions: &[usize]) -> LakeSpaceResult<Vec<RecordBatch>> {
    batches
        .iter()
        .map(|b| b.project(positions).map_err(engine))
        .collect()
}

/// The touched keys and the current rows of a run, ready for the keyed
/// write; `None` when the run cannot apply changes and recomputes.
pub(crate) struct KeyedChange {
    pub key_names: Vec<String>,
    pub touched: Vec<RecordBatch>,
    pub rows: Vec<RecordBatch>,
}

impl super::IcebergDdl {
    /// The sources' netted changes since `previous`, by source name.
    /// `Ok(None)` when a range cannot be read incrementally.
    async fn source_changes(
        &self,
        prepared: &PreparedRefresh,
        previous: &BTreeMap<String, SourceSnapshot>,
        expected: &BTreeMap<TableReference, BoundSource>,
        schemas: &HashMap<TableReference, SchemaRef>,
    ) -> LakeSpaceResult<Option<HashMap<TableReference, (Delta, Arc<dyn TableProvider>)>>> {
        let mut out = HashMap::new();
        for (name, source) in expected {
            let stamp = prepared
                .sources
                .get(&source.object_id)
                .ok_or_else(crate::dynamic_refresh::unverifiable)?;
            let Some(prior) = previous.get(&source.object_id) else {
                return Ok(None);
            };
            if prior.table_uuid != stamp.table_uuid
                || prior.schema_id != stamp.schema_id
                || prior.policy_digest != stamp.policy_digest
            {
                return Ok(None);
            }
            if prior.snapshot_id == stamp.snapshot_id {
                continue;
            }
            let (Some(from), Some(to)) = (prior.snapshot_id, stamp.snapshot_id) else {
                return Ok(None);
            };
            let Some(schema) = schemas.get(name) else {
                return Ok(None);
            };
            let (writer, ident) = self.writer(name)?;
            let table = writer
                .coordinator
                .load(&ident)
                .await
                .map_err(|_| super::unavailable("read the stream pipeline source"))?;
            if table.metadata().uuid().to_string() != stamp.table_uuid {
                return Err(crate::dynamic_refresh::unverifiable());
            }
            let events =
                match changes::read_changes(&table, Some(from), Some(to), changes::ChangeMode::All)
                    .await
                {
                    Ok(events) => events,
                    Err(e) => {
                        log::info!("stream pipeline source {name}: recomputing, {e}");
                        return Ok(None);
                    }
                };
            let delta = match net(&events, schema) {
                Ok(delta) => delta,
                Err(e) => {
                    log::info!("stream pipeline source {name}: recomputing, {}", e.message);
                    return Ok(None);
                }
            };
            let source = self
                .sources
                .get(name.catalog().unwrap_or_default())
                .ok_or_else(crate::dynamic_refresh::unverifiable)?;
            let location = table
                .metadata_location()
                .ok_or_else(crate::dynamic_refresh::unverifiable)?;
            let options = BindOptions {
                snapshot_id: Some(from),
                schema: ReadSchema::Current,
                ..Default::default()
            };
            let old = source
                .bind_at(
                    &format!("{}.{}", ident.namespace().join("."), ident.name()),
                    location,
                    &options,
                )
                .await
                .map_err(|_| super::unavailable("read the stream pipeline source history"))?;
            if old.schema().fields() != schema.fields() {
                return Ok(None);
            }
            out.insert(
                name.clone(),
                (delta, Arc::new(old) as Arc<dyn TableProvider>),
            );
        }
        Ok(Some(out))
    }

    /// The change of one keyed or grouped run, `Ok(None)` to recompute.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn pipeline_change(
        &self,
        session: &LakeSpaceSession,
        prepared: &PreparedRefresh,
        previous: &BTreeMap<String, SourceSnapshot>,
        expected: &BTreeMap<TableReference, BoundSource>,
        strategy: &Strategy,
        output: &SchemaRef,
        target: Option<Arc<dyn TableProvider>>,
    ) -> LakeSpaceResult<Option<KeyedChange>> {
        let plan = &prepared.plan;
        let scans = occurrences(session, plan);
        let mut schemas = HashMap::new();
        let _ = plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node
                && let Ok(provider) = source_as_provider(&scan.source)
            {
                let (db, namespace) = session.current();
                let r = scan.table_name.clone().resolve(&db, &namespace);
                schemas.insert(
                    TableReference::full(r.catalog, r.schema, r.table),
                    provider.schema(),
                );
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        });
        let Some(changed) = self
            .source_changes(prepared, previous, expected, &schemas)
            .await?
        else {
            return Ok(None);
        };
        if let Strategy::Aggregate { depth, keys, kinds } = strategy {
            let Some(target) = target else {
                return Ok(None);
            };
            return state::change(
                session, plan, *depth, keys, kinds, &scans, &changed, target, output,
            )
            .await;
        }
        let old: HashMap<TableReference, Arc<dyn TableProvider>> = changed
            .iter()
            .map(|(name, (_, provider))| (name.clone(), provider.clone()))
            .collect();
        if let Strategy::Changes { key, spec } = strategy {
            return changes_change(session, plan, key, spec, &scans, &changed, &old, output)
                .await
                .map(Some);
        }
        let names: Vec<String> = output.fields().iter().map(|f| f.name().clone()).collect();
        let (key, input, depth) = match strategy {
            Strategy::Keyed(key) => (key.clone(), plan, None),
            Strategy::Grouped { depth, keys } => {
                (keys.clone(), below(plan, *depth).inputs()[0], Some(*depth))
            }
            _ => return Ok(None),
        };
        let key_names: Vec<String> = key.iter().map(|i| names[*i].clone()).collect();
        let key_schema = Arc::new(Schema::new(
            key.iter()
                .map(|i| output.field(*i).clone())
                .collect::<Vec<_>>(),
        ));
        let mut touched = vec![];
        let mut rows = vec![];
        for (k, scan) in scans.iter().enumerate() {
            let Some((delta, _)) = changed.get(&scan.source) else {
                continue;
            };
            for (side, batch) in [(Side::Old, &delta.removed), (Side::New, &delta.added)] {
                if batch.num_rows() == 0 {
                    continue;
                }
                let term = substitute(input, k, batch, side, &old, session)?;
                match (strategy, depth) {
                    (Strategy::Grouped { .. }, Some(depth)) => {
                        let LogicalPlan::Aggregate(aggregate) = below(plan, depth) else {
                            return Ok(None);
                        };
                        let groups = LogicalPlan::Aggregate(
                            Aggregate::try_new(
                                Arc::new(term),
                                aggregate.group_expr.clone(),
                                vec![],
                            )
                            .map_err(lakespace_sql::plan::engine_error)?,
                        );
                        let found = collect(session, groups).await?;
                        touched.extend(positional(&found, &key_schema)?);
                    }
                    _ => {
                        let found = positional(&collect(session, term).await?, output)?;
                        touched.extend(key_columns(&found, &key)?);
                        if side == Side::New {
                            rows.extend(found);
                        }
                    }
                }
            }
        }
        let touched: Vec<RecordBatch> = touched
            .into_iter()
            .map(|b| RecordBatch::try_new(key_schema.clone(), b.columns().to_vec()).map_err(engine))
            .collect::<LakeSpaceResult<_>>()?;
        if let Some(depth) = depth {
            rows = if touched.iter().all(|b| b.num_rows() == 0) {
                vec![]
            } else {
                let restricted = restrict(plan, depth, &touched, &key_schema)?;
                positional(&collect(session, restricted).await?, output)?
            };
        } else {
            rows = unique_by_key(rows, &key, output)?;
        }
        Ok(Some(KeyedChange {
            key_names,
            touched,
            rows,
        }))
    }
}

type Writer = super::Writer;

fn table_name(ident: &iceberg::TableIdent) -> String {
    format!("{}.{}", ident.namespace().join("."), ident.name())
}

/// Where a replay from `from_ms` starts on one source whose history runs
/// back from `current` through `snapshot` (its timestamp and parent): the
/// older of `prior` and the newest snapshot at or before `from_ms`. `None`
/// when the history ends before either (the source is read in full).
fn replay_start(
    current: Option<i64>,
    prior: Option<i64>,
    from_ms: i64,
    snapshot: impl Fn(i64) -> Option<(i64, Option<i64>)>,
) -> Option<i64> {
    let mut cursor = current;
    let mut passed_prior = false;
    while let Some(id) = cursor {
        let (at, parent) = snapshot(id)?;
        passed_prior |= Some(id) == prior;
        if at <= from_ms {
            // The instant is after the previous input: nothing before it
            // is replayed.
            return if passed_prior || prior.is_none() {
                Some(id)
            } else {
                prior
            };
        }
        cursor = parent;
    }
    // The instant is older than the source's first snapshot: every change
    // is replayed.
    None
}

#[cfg(test)]
mod replay_tests {
    use super::replay_start;

    /// Snapshots 1 (t=10) <- 2 (t=20) <- 3 (t=30); 1 may have expired.
    fn history(expired: bool) -> impl Fn(i64) -> Option<(i64, Option<i64>)> {
        move |id| match id {
            1 if !expired => Some((10, None)),
            2 => Some((20, Some(1))),
            3 => Some((30, Some(2))),
            _ => None,
        }
    }

    #[test]
    fn a_replay_starts_at_the_older_of_its_instant_and_the_previous_input() {
        let h = history(false);
        // Before the previous input: from the snapshot at the instant.
        assert_eq!(replay_start(Some(3), Some(3), 25, &h), Some(2));
        assert_eq!(replay_start(Some(3), Some(3), 10, &h), Some(1));
        // After it: from the previous input.
        assert_eq!(replay_start(Some(3), Some(2), 35, &h), Some(2));
        assert_eq!(replay_start(Some(3), Some(1), 25, &h), Some(1));
        // On it.
        assert_eq!(replay_start(Some(3), Some(2), 20, &h), Some(2));
    }

    #[test]
    fn a_replay_past_the_history_reads_everything() {
        // Older than the first snapshot, or than what has not expired.
        assert_eq!(replay_start(Some(3), Some(3), 5, history(false)), None);
        assert_eq!(replay_start(Some(3), Some(3), 15, history(true)), None);
        assert_eq!(replay_start(None, None, 15, history(false)), None);
    }
}

impl super::IcebergDdl {
    /// The inputs a replay from `from_ms` reads changes after: for each
    /// source, the older of its previous input and its last snapshot at or
    /// before `from_ms`. A source without a previous input, or whose
    /// history before `from_ms` has expired, reads from no snapshot, which
    /// recomputes the pipeline in full.
    pub(super) async fn replay_inputs(
        &self,
        writer: &Writer,
        expected: &BTreeMap<TableReference, BoundSource>,
        prepared: &PreparedRefresh,
        mut previous: BTreeMap<String, SourceSnapshot>,
        from_ms: i64,
    ) -> LakeSpaceResult<BTreeMap<String, SourceSnapshot>> {
        for (name, source) in expected {
            let Some(prior) = previous.get_mut(&source.object_id) else {
                continue;
            };
            let stamp = prepared
                .sources
                .get(&source.object_id)
                .ok_or_else(crate::dynamic_refresh::unverifiable)?;
            let (_, ident) = self.writer(name)?;
            let table = writer
                .coordinator
                .load(&ident)
                .await
                .map_err(|_| super::unavailable("read the stream pipeline source history"))?;
            let metadata = table.metadata();
            if metadata.uuid().to_string() != stamp.table_uuid {
                return Err(crate::dynamic_refresh::unverifiable());
            }
            prior.snapshot_id = replay_start(stamp.snapshot_id, prior.snapshot_id, from_ms, |id| {
                metadata
                    .snapshot_by_id(id)
                    .map(|s| (s.timestamp_ms(), s.parent_snapshot_id()))
            });
        }
        Ok(previous)
    }

    /// A source table's UUID, current snapshot and schema, for a stream
    /// pipeline's check of its sources.
    pub async fn current_snapshot(
        &self,
        name: &TableReference,
    ) -> LakeSpaceResult<(Option<String>, Option<i64>, i32)> {
        let (writer, ident) = self.writer(name)?;
        let table = writer
            .coordinator
            .load(&ident)
            .await
            .map_err(|_| super::unavailable("read the stream pipeline source"))?;
        let md = table.metadata();
        Ok((
            Some(md.uuid().to_string()),
            md.current_snapshot_id(),
            md.current_schema_id(),
        ))
    }

    /// A `compact` occurrence: rewrites the target's small and
    /// delete-heavy files and publishes the result with the visible
    /// publication's source snapshots, since its rows are unchanged.
    pub(super) async fn compact_pipeline(
        &self,
        session: &LakeSpaceSession,
        claim: &crate::objects::dynamic::RefreshClaim,
        writer: &Writer,
        ident: &iceberg::TableIdent,
        prepared: &PreparedRefresh,
    ) -> LakeSpaceResult<()> {
        let table = writer
            .coordinator
            .load(ident)
            .await
            .map_err(|_| super::unavailable("load the stream pipeline target"))?;
        if lakespace_iceberg::legacy::get(
            table.metadata().properties(),
            lakespace_iceberg_write::producer::DYNAMIC_OBJECT,
        ) != Some(&claim.object_id)
        {
            return Err(crate::dynamic_refresh::unverifiable());
        }
        let base = lakespace_iceberg_write::producer::WriteBase::from_table(&table);
        let Some(previous) = writer.objects.previous_inputs(&claim.object_id).await? else {
            return writer.objects.finish_pipeline_run(claim, true).await;
        };
        let options = lakespace_iceberg_write::compaction::CompactionOptions::default();
        let name = table_name(ident);
        let groups =
            lakespace_iceberg_write::compaction::plan(&writer.coordinator, &name, &options)
                .await
                .map_err(|_| super::unavailable("plan the stream pipeline compaction"))?;
        if groups.is_empty() {
            return writer.objects.finish_pipeline_run(claim, true).await;
        }
        let unchanged = PreparedRefresh {
            plan: LogicalPlan::EmptyRelation(datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(datafusion::common::DFSchema::empty()),
            }),
            context: prepared.context.clone(),
            sources: previous,
        };
        writer
            .objects
            .prepare_refresh_write(claim, &unchanged, &base, "compact")
            .await?;
        let occurrence =
            uuid::Uuid::parse_str(&claim.id).map_err(|_| crate::dynamic_refresh::unverifiable())?;
        let report = lakespace_iceberg_write::compaction::refresh_compaction(
            &writer.coordinator,
            &name,
            base,
            occurrence,
            &options,
        )
        .await
        .map_err(|e| super::write_failed(&e))?
        .ok_or_else(|| super::unavailable("compact the stream pipeline target"))?;
        if session.refresh_context()? != unchanged.context {
            return Err(crate::dynamic_refresh::unverifiable());
        }
        publish(writer, claim, &report).await
    }

    /// Applies the pipeline's schema evolution to this run's query
    /// output. `true` when the target gained columns, so the run rebuilds
    /// it.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn evolve_pipeline(
        &self,
        session: &LakeSpaceSession,
        claim: &crate::objects::dynamic::RefreshClaim,
        writer: &Writer,
        ident: &iceberg::TableIdent,
        definition: &mut crate::objects::dynamic::RefreshDefinition,
        prepared: &mut PreparedRefresh,
        options: &PipelineOptions,
    ) -> LakeSpaceResult<bool> {
        let fields = session.dynamic_output_fields(&prepared.plan)?;
        let declared: Vec<(String, String)> = definition
            .columns
            .as_array()
            .ok_or_else(crate::dynamic_refresh::unverifiable)?
            .iter()
            .map(|c| {
                (
                    c["name"].as_str().unwrap_or_default().to_owned(),
                    c["type"].as_str().unwrap_or_default().to_owned(),
                )
            })
            .collect();
        let names: Vec<String> = declared.iter().map(|(n, _)| n.clone()).collect();
        let positions_of = |names: &[String]| -> Vec<usize> {
            names
                .iter()
                .filter_map(|n| fields.iter().position(|f| f.name() == n))
                .collect()
        };
        match evolution(&fields, &declared, options)? {
            Evolution::Same => Ok(false),
            Evolution::Project(positions) => {
                prepared.plan = project(prepared.plan.clone(), &positions, &names)?;
                Ok(false)
            }
            Evolution::Add(added) => {
                // A run that added the columns to the target and then
                // stopped before recording them (a crash, a lost lease)
                // left them on the table: they are recorded now, not added
                // twice, or every later run fails the same way.
                let target = writer
                    .coordinator
                    .load(ident)
                    .await
                    .map_err(|_| super::unavailable("load the stream pipeline target"))?;
                let present = target.metadata().current_schema().clone();
                let mut changes = vec![];
                let mut columns = definition.columns.as_array().cloned().unwrap_or_default();
                let mut all = names.clone();
                for (name, field) in &added {
                    let ty = lakespace_sql::plan::types::lakespace_type(field).ok_or_else(|| {
                        LakeSpaceError::new(
                            ErrorCode::FeatureUnsupported,
                            format!("the new stream pipeline column {name} has a type the target cannot add"),
                        )
                    })?;
                    if present.field_by_name(name).is_none() {
                        changes.push(super::SchemaChange::AddColumn {
                            name: name.clone(),
                            ty: super::primitive(&ty)?,
                            required: false,
                            doc: None,
                            default: None,
                            declared: super::declared_type(&ty)?,
                        });
                    }
                    columns.push(serde_json::json!({
                        "name": name,
                        "type": lakespace_sql::plan::types::type_name(field),
                        "nullable": true,
                    }));
                    all.push(name.clone());
                }
                let table = table_name(ident);
                if !changes.is_empty() {
                    super::alter_schema(&writer.coordinator, &table, &changes)
                        .await
                        .map_err(|_| {
                            super::unavailable("add the new columns to the stream pipeline target")
                        })?;
                }
                let columns = serde_json::Value::Array(columns);
                writer.objects.evolve_columns(claim, &columns).await?;
                definition.columns = columns;
                prepared.plan = project(prepared.plan.clone(), &positions_of(&all), &all)?;
                Ok(true)
            }
        }
    }

    /// Writes a keyed or grouped run. `false` when the run cannot apply
    /// changes and falls back to the dynamic table's own refresh.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn keyed_pipeline_run(
        &self,
        session: &LakeSpaceSession,
        claim: &crate::objects::dynamic::RefreshClaim,
        writer: &Writer,
        ident: &iceberg::TableIdent,
        prepared: &PreparedRefresh,
        previous: &BTreeMap<String, SourceSnapshot>,
        expected: &BTreeMap<TableReference, BoundSource>,
        base: &lakespace_iceberg_write::producer::RefreshBase,
        output: &SchemaRef,
        options: &PipelineOptions,
        declared: &[serde_json::Value],
        replay: bool,
    ) -> LakeSpaceResult<bool> {
        let names: Vec<&str> = declared
            .iter()
            .map(|c| c["name"].as_str().unwrap_or_default())
            .collect();
        let key: Vec<usize> = options
            .primary_key
            .iter()
            .filter_map(|k| names.iter().position(|n| n == k))
            .collect();
        let strategy = match &options.changes {
            Some(spec) => analyze_changes(&prepared.plan, spec, expected)?,
            None => analyze(&prepared.plan, &key, expected),
        };
        if !matches!(
            strategy,
            Strategy::Keyed(_)
                | Strategy::Grouped { .. }
                | Strategy::Aggregate { .. }
                | Strategy::Changes { .. }
        ) {
            return Ok(false);
        }
        // Running totals would count the replayed changes twice.
        if replay && matches!(strategy, Strategy::Aggregate { .. }) {
            return Ok(false);
        }
        // An aggregate run adds to the totals the visible publication left.
        let target = match (&strategy, base.snapshot_id) {
            (Strategy::Aggregate { .. }, Some(snapshot)) => Some(
                self.pipeline_target(writer, &claim.name.database, ident, snapshot)
                    .await?,
            ),
            _ => None,
        };
        let Some(change) = self
            .pipeline_change(
                session, prepared, previous, expected, &strategy, output, target,
            )
            .await?
        else {
            return Ok(false);
        };
        // Nothing to apply (a REFRESH with no source change, changes that
        // cancel out, or a source's compaction, which changes no row).
        let nothing = change.touched.iter().all(|b| b.num_rows() == 0);
        // The rows the run writes meet the pipeline's expectations, or are
        // left out or fail the run as each says.
        let expectations =
            super::expect::Expectations::compile(&options.expectations, output).await?;
        let rows = change
            .rows
            .iter()
            .map(|b| expectations.check(b))
            .collect::<LakeSpaceResult<Vec<_>>>()?;
        // Nothing to apply, or no row left to write for keys the target
        // does not hold (a new key whose row an expectation leaves out, a
        // new key's delete): the run publishes the target it found with
        // the sources' current snapshots, since a commit needs a change.
        let unchanged = match base.snapshot_id {
            Some(snapshot) if nothing => Some(snapshot),
            Some(snapshot) if rows.iter().all(|b| b.num_rows() == 0) => {
                let target = self
                    .pipeline_target(writer, &claim.name.database, ident, snapshot)
                    .await?;
                (!holds_any(session, target, &change.key_names, &change.touched).await?)
                    .then_some(snapshot)
            }
            _ => None,
        };
        writer
            .objects
            .prepare_refresh_write(claim, prepared, base, strategy.mode())
            .await?;
        writer
            .objects
            .record_expectations(claim, &expectations.counts())
            .await?;
        // The failing rows reach their quarantine tables before the target
        // changes; a run that then fails leaves them, tagged with its ID.
        self.write_quarantined(session, &claim.id, expectations.take_quarantined())
            .await?;
        if let Some(snapshot) = unchanged {
            if session.refresh_context()? != prepared.context {
                return Err(crate::dynamic_refresh::unverifiable());
            }
            writer
                .objects
                .publish_refresh(claim, &format!("unchanged:{}", claim.id), snapshot)
                .await?;
            return Ok(true);
        }
        let occurrence =
            uuid::Uuid::parse_str(&claim.id).map_err(|_| crate::dynamic_refresh::unverifiable())?;
        let report = lakespace_iceberg_write::pipeline::keyed_refresh_write(
            &writer.coordinator,
            &table_name(ident),
            base.clone(),
            occurrence,
            &change.key_names,
            change.touched,
            rows,
        )
        .await
        .map_err(|e| super::write_failed(&e))?;
        if session.refresh_context()? != prepared.context {
            return Err(crate::dynamic_refresh::unverifiable());
        }
        publish(writer, claim, &report).await?;
        Ok(true)
    }
}

impl super::IcebergDdl {
    /// The stream pipeline target at `snapshot`, as stored (its hidden
    /// state columns included).
    async fn pipeline_target(
        &self,
        writer: &Writer,
        database: &str,
        ident: &iceberg::TableIdent,
        snapshot: i64,
    ) -> LakeSpaceResult<Arc<dyn TableProvider>> {
        let table = writer
            .coordinator
            .load(ident)
            .await
            .map_err(|_| super::unavailable("load the stream pipeline target"))?;
        let location = table
            .metadata_location()
            .ok_or_else(crate::dynamic_refresh::unverifiable)?;
        let source = self
            .sources
            .get(database)
            .ok_or_else(crate::dynamic_refresh::unverifiable)?;
        let provider = source
            .bind_at(
                &table_name(ident),
                location,
                &BindOptions {
                    snapshot_id: Some(snapshot),
                    schema: ReadSchema::Current,
                    ..Default::default()
                },
            )
            .await
            .map_err(|_| super::unavailable("read the stream pipeline target"))?;
        Ok(Arc::new(provider))
    }
}

async fn publish(
    writer: &Writer,
    claim: &crate::objects::dynamic::RefreshClaim,
    report: &lakespace_iceberg_write::txn::CommitReport,
) -> LakeSpaceResult<()> {
    if !matches!(
        report.state,
        lakespace_iceberg_write::intent::TxnState::Done
            | lakespace_iceberg_write::intent::TxnState::Committed
    ) {
        return Err(super::unavailable("verify the stream pipeline commit"));
    }
    writer
        .objects
        .publish_refresh(
            claim,
            &report.txn_id,
            report
                .snapshot_id
                .ok_or_else(crate::dynamic_refresh::unverifiable)?,
        )
        .await
}

/// The aggregate `depth` below `plan` reading only the groups of `keys`:
/// its input semi-joined, null-safely, with them.
fn restrict(
    plan: &LogicalPlan,
    depth: usize,
    keys: &[RecordBatch],
    key_schema: &SchemaRef,
) -> LakeSpaceResult<LogicalPlan> {
    let LogicalPlan::Aggregate(aggregate) = below(plan, depth) else {
        return Err(engine("the grouped pipeline lost its aggregate"));
    };
    let built = (|| -> datafusion::common::Result<LogicalPlan> {
        let joined = semi_join(
            aggregate.input.as_ref(),
            aggregate.group_expr.clone(),
            keys,
            key_schema,
        )?;
        let new_aggregate = LogicalPlan::Aggregate(Aggregate::try_new(
            Arc::new(joined),
            aggregate.group_expr.clone(),
            aggregate.aggr_expr.clone(),
        )?);
        replace_below(plan, depth, new_aggregate)
    })();
    built.map_err(lakespace_sql::plan::engine_error)
}

/// `plan`'s rows whose output columns at `positions` are among `keys`.
fn restrict_rows(
    plan: &LogicalPlan,
    positions: &[usize],
    keys: &[RecordBatch],
    key_schema: &SchemaRef,
) -> LakeSpaceResult<LogicalPlan> {
    let left: Vec<Expr> = positions
        .iter()
        .map(|i| {
            Expr::Column(datafusion::common::Column::from(
                plan.schema().qualified_field(*i),
            ))
        })
        .collect();
    semi_join(plan, left, keys, key_schema).map_err(lakespace_sql::plan::engine_error)
}

/// `input`'s rows whose `left` expressions equal a row of `keys`, `NULL`
/// matching `NULL`.
fn semi_join(
    input: &LogicalPlan,
    left: Vec<Expr>,
    keys: &[RecordBatch],
    key_schema: &SchemaRef,
) -> datafusion::common::Result<LogicalPlan> {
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
    let batch = concat_batches(key_schema, keys)?;
    let batch = RecordBatch::try_new(keys_schema.clone(), batch.columns().to_vec())?;
    let table = MemTable::try_new(keys_schema.clone(), vec![vec![batch]])?;
    {
        let keys_plan = LogicalPlanBuilder::scan(
            "lakespace$pipeline_keys",
            provider_as_source(Arc::new(table)),
            None,
        )?
        .build()?;
        // The keys arrive as the output column types; compare as the
        // key expressions' own types.
        let input_schema = input.schema();
        let right: Vec<Expr> = left
            .iter()
            .enumerate()
            .map(|(i, e)| {
                let ty = e
                    .to_field(input_schema)
                    .map(|(_, f)| f.data_type().clone())?;
                Ok(Expr::Cast(datafusion::logical_expr::Cast::new(
                    Box::new(datafusion::logical_expr::col(format!(
                        "lakespace$pipeline_keys.lakespace$key{i}"
                    ))),
                    ty,
                )))
            })
            .collect::<datafusion::common::Result<_>>()?;
        let joined = LogicalPlanBuilder::from(input.clone())
            .join_with_expr_keys(keys_plan, JoinType::LeftSemi, (left, right), None)?
            .build()?;
        Ok(match joined {
            LogicalPlan::Join(mut join) => {
                join.null_equality = NullEquality::NullEqualsNull;
                LogicalPlan::Join(join)
            }
            other => other,
        })
    }
}

/// Whether `target` holds a row of one of `keys` (columns `names`).
async fn holds_any(
    session: &LakeSpaceSession,
    target: Arc<dyn TableProvider>,
    names: &[String],
    keys: &[RecordBatch],
) -> LakeSpaceResult<bool> {
    let Some(first) = keys.first() else {
        return Ok(false);
    };
    let key_schema = first.schema();
    let scan = LogicalPlanBuilder::scan("lakespace$target", provider_as_source(target), None)
        .and_then(|b| b.build())
        .map_err(lakespace_sql::plan::engine_error)?;
    let positions = names
        .iter()
        .map(|n| {
            scan.schema()
                .fields()
                .iter()
                .position(|f| f.name() == n)
                .ok_or_else(|| engine(format!("the target has no key column {n}")))
        })
        .collect::<LakeSpaceResult<Vec<_>>>()?;
    let stored = restrict_rows(&scan, &positions, keys, &key_schema)?;
    let limited = LogicalPlanBuilder::from(stored)
        .limit(0, Some(1))
        .and_then(|b| b.build())
        .map_err(lakespace_sql::plan::engine_error)?;
    Ok(collect(session, limited)
        .await?
        .iter()
        .any(|b| b.num_rows() > 0))
}

/// An `APPLY CHANGES` run's change: the keys the sources' changes touch,
/// and the fold of those keys' change rows.
#[allow(clippy::too_many_arguments)]
async fn changes_change(
    session: &LakeSpaceSession,
    plan: &LogicalPlan,
    key: &[usize],
    spec: &lakespace_sql::plan::changes::ChangesSpec,
    scans: &[Occurrence],
    changed: &HashMap<TableReference, (Delta, Arc<dyn TableProvider>)>,
    old: &HashMap<TableReference, Arc<dyn TableProvider>>,
    output: &SchemaRef,
) -> LakeSpaceResult<KeyedChange> {
    let key_names: Vec<String> = key
        .iter()
        .map(|i| plan.schema().field(*i).name().clone())
        .collect();
    let key_schema = Arc::new(Schema::new(
        key_names
            .iter()
            .map(|n| output.field_with_name(n).cloned().map_err(engine))
            .collect::<LakeSpaceResult<Vec<_>>>()?,
    ));
    let mut touched = vec![];
    for (k, scan) in scans.iter().enumerate() {
        let Some((delta, _)) = changed.get(&scan.source) else {
            continue;
        };
        for (side, batch) in [(Side::Old, &delta.removed), (Side::New, &delta.added)] {
            if batch.num_rows() == 0 {
                continue;
            }
            let term = substitute(plan, k, batch, side, old, session)?;
            for found in key_columns(&collect(session, term).await?, key)? {
                touched.push(
                    RecordBatch::try_new(key_schema.clone(), found.columns().to_vec())
                        .map_err(engine)?,
                );
            }
        }
    }
    let rows = if touched.iter().all(|b| b.num_rows() == 0) {
        vec![]
    } else {
        let restricted = restrict_rows(plan, key, &touched, &key_schema)?;
        let folded = lakespace_sql::plan::changes::fold(&restricted, spec).await?;
        positional(&collect(session, folded).await?, output)?
    };
    Ok(KeyedChange {
        key_names,
        touched,
        rows,
    })
}

/// `rows` without repeats; two different rows of one key fail the run.
fn unique_by_key(
    rows: Vec<RecordBatch>,
    key: &[usize],
    output: &SchemaRef,
) -> LakeSpaceResult<Vec<RecordBatch>> {
    if rows.is_empty() {
        return Ok(rows);
    }
    let all = concat_batches(output, &rows).map_err(engine)?;
    let sort = |fields: &[usize]| {
        RowConverter::new(
            fields
                .iter()
                .map(|i| SortField::new(output.field(*i).data_type().clone()))
                .collect(),
        )
        .map_err(engine)
    };
    let keys = sort(key)?
        .convert_columns(
            &key.iter()
                .map(|i| all.column(*i).clone())
                .collect::<Vec<_>>(),
        )
        .map_err(engine)?;
    let every: Vec<usize> = (0..output.fields().len()).collect();
    let values = sort(&every)?
        .convert_columns(all.columns())
        .map_err(engine)?;
    let mut seen: HashMap<OwnedRow, OwnedRow> = HashMap::new();
    let mut kept = vec![];
    let mut repeats = HashSet::new();
    for i in 0..all.num_rows() {
        let value = values.row(i).owned();
        match seen.get(&keys.row(i).owned()) {
            Some(existing) if *existing == value => {
                repeats.insert(i);
            }
            Some(_) => {
                return Err(LakeSpaceError::new(
                    ErrorCode::ConstraintViolation,
                    "two rows of the stream pipeline have the same PRIMARY KEY",
                )
                .with_hint("declare a PRIMARY KEY that is unique in the query's result"));
            }
            None => {
                seen.insert(keys.row(i).owned(), value);
                kept.push(i as u32);
            }
        }
    }
    if repeats.is_empty() {
        return Ok(vec![all]);
    }
    Ok(vec![
        take_record_batch(&all, &UInt32Array::from(kept)).map_err(engine)?,
    ])
}

/// What schema evolution does with a run's query output.
pub(crate) enum Evolution {
    /// The output matches the declared columns.
    Same,
    /// Only these output columns, in this order, are stored (`OFF`: new
    /// source columns are left out).
    Project(Vec<usize>),
    /// The target gains these columns and the run rebuilds it (`ON`).
    Add(Vec<(String, datafusion::arrow::datatypes::FieldRef)>),
}

/// Compares the query's output `fields` with the `declared` columns
/// (name, type name). A declared column the query no longer produces stops
/// the pipeline either way: no column is dropped from the target.
pub(crate) fn evolution(
    fields: &datafusion::arrow::datatypes::Fields,
    declared: &[(String, String)],
    options: &PipelineOptions,
) -> LakeSpaceResult<Evolution> {
    let types: Vec<String> = fields
        .iter()
        .map(|f| lakespace_sql::plan::types::type_name(f))
        .collect();
    if fields.len() == declared.len()
        && declared
            .iter()
            .zip(&types)
            .all(|((_, declared), actual)| declared == actual)
    {
        return Ok(Evolution::Same);
    }
    let stopped = |what: String| {
        LakeSpaceError::new(
            ErrorCode::TypeMismatch,
            format!("the stream pipeline query no longer produces {what}"),
        )
        .with_hint("drop the stream pipeline and create it again for the new query result")
    };
    let mut positions = vec![];
    for (name, ty) in declared {
        let found = fields.iter().position(|f| f.name() == name);
        match found {
            Some(i) if types[i] == *ty => positions.push(i),
            Some(_) => return Err(stopped(format!("column {name} with its type"))),
            None => return Err(stopped(format!("column {name}"))),
        }
    }
    if !options.schema_evolution {
        return Ok(Evolution::Project(positions));
    }
    let added = fields
        .iter()
        .enumerate()
        .filter(|(i, _)| !positions.contains(i))
        .map(|(_, f)| (f.name().clone(), f.clone()))
        .collect::<Vec<_>>();
    if added.is_empty() {
        return Ok(Evolution::Project(positions));
    }
    Ok(Evolution::Add(added))
}

/// `plan` reduced to the output columns at `positions`, renamed as the
/// declared columns are.
pub(crate) fn project(
    plan: LogicalPlan,
    positions: &[usize],
    names: &[String],
) -> LakeSpaceResult<LogicalPlan> {
    let schema = plan.schema().clone();
    let exprs: Vec<Expr> = positions
        .iter()
        .zip(names)
        .map(|(i, name)| {
            Expr::Column(datafusion::common::Column::from(schema.qualified_field(*i)))
                .alias(name.clone())
        })
        .collect();
    LogicalPlanBuilder::from(plan)
        .project(exprs)
        .and_then(|b| b.build())
        .map_err(|e: DataFusionError| lakespace_sql::plan::engine_error(e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field};

    fn events(ids: &[i64], actions: &[&str]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new(ACTION, DataType::Utf8, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(StringArray::from(actions.to_vec())),
            ],
        )
        .unwrap()
    }

    fn ids(b: &RecordBatch) -> Vec<i64> {
        b.column(0)
            .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
            .values()
            .to_vec()
    }

    #[test]
    fn netting_cancels_rows_inserted_and_removed_in_one_range() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        // 1 updated to 2 and back to 1 again; 3 inserted then deleted; 4
        // deleted; 5 inserted.
        let e = events(
            &[1, 2, 2, 1, 3, 3, 4, 5],
            &[
                "DELETE", "INSERT", "DELETE", "INSERT", "INSERT", "DELETE", "DELETE", "INSERT",
            ],
        );
        let d = net(&e, &schema).unwrap();
        assert_eq!(ids(&d.removed), vec![4]);
        assert_eq!(ids(&d.added), vec![5]);
    }

    #[test]
    fn unique_by_key_drops_repeats_and_refuses_conflicts() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]));
        let batch = |k: Vec<i64>, v: Vec<i64>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(k)), Arc::new(Int64Array::from(v))],
            )
            .unwrap()
        };
        let kept =
            unique_by_key(vec![batch(vec![1, 2, 1], vec![10, 20, 10])], &[0], &schema).unwrap();
        assert_eq!(kept[0].num_rows(), 2);
        let refused = unique_by_key(vec![batch(vec![1, 1], vec![10, 11])], &[0], &schema);
        assert_eq!(refused.unwrap_err().code, ErrorCode::ConstraintViolation);
    }

    #[test]
    fn evolution_off_keeps_the_declared_columns() {
        let fields: datafusion::arrow::datatypes::Fields = vec![
            Field::new("id", DataType::Int64, true),
            Field::new("extra", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
        ]
        .into();
        let declared = vec![
            ("id".to_owned(), "BIGINT".to_owned()),
            ("amount".to_owned(), "BIGINT".to_owned()),
        ];
        let mut options = PipelineOptions {
            schema_evolution: false,
            auto_compact: true,
            compact_every: 32,
            check_interval: 1,
            primary_key: vec![],
            expectations: vec![],
            changes: None,
        };
        match evolution(&fields, &declared, &options).unwrap() {
            Evolution::Project(p) => assert_eq!(p, vec![0, 2]),
            _ => panic!("expected a projection"),
        }
        options.schema_evolution = true;
        match evolution(&fields, &declared, &options).unwrap() {
            Evolution::Add(a) => assert_eq!(a[0].0, "extra"),
            _ => panic!("expected an added column"),
        }
        let missing = vec![("gone".to_owned(), "BIGINT".to_owned())];
        assert_eq!(
            evolution(&fields, &missing, &options).err().unwrap().code,
            ErrorCode::TypeMismatch
        );
    }
}
