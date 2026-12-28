//! Keyed writes of stream pipelines to their managed refresh target
//! (grammar/pipelines.md §7).
//!
//! One run of a pipeline knows the output keys its sources' changes touched
//! and the current rows of those keys. [`keyed_refresh_write`] removes
//! every target row whose key is among them and adds the current rows, in
//! one merge-on-read commit under the run's idempotency key: a retry of the
//! run observes its first writer, and
//! [`reconcile_refresh`](crate::actions::reconcile_refresh) settles a lost
//! one. Keys compare null-safely, so a `NULL` group is one key.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use iceberg::Result;

use crate::actions::{Dml, RowPredicate, execute_begun_dml, or_abort};
use crate::files::{self, err};
use crate::producer::{RefreshBase, live_files};
use crate::row_level::{self, RowLevelMode};
use crate::txn::{Begun, CommitReport, Coordinator};

/// The operation label of a pipeline's keyed write.
pub const PIPELINE_KEYED: &str = "merge-mor";

/// Converts the key columns of target-shaped batches to comparable rows.
struct Keys {
    names: Vec<String>,
    types: Vec<DataType>,
    converter: RowConverter,
}

impl Keys {
    fn new(target: &SchemaRef, names: &[String]) -> Result<Self> {
        let types = names
            .iter()
            .map(|n| {
                target
                    .field_with_name(n)
                    .map(|f| f.data_type().clone())
                    .map_err(|_| err(format!("the target has no key column '{n}'")))
            })
            .collect::<Result<Vec<_>>>()?;
        let converter =
            RowConverter::new(types.iter().map(|t| SortField::new(t.clone())).collect())
                .map_err(err)?;
        Ok(Self {
            names: names.to_vec(),
            types,
            converter,
        })
    }

    fn rows(&self, batch: &RecordBatch) -> Result<Vec<OwnedRow>> {
        let columns = self
            .names
            .iter()
            .zip(&self.types)
            .map(|(n, t)| {
                let c = batch
                    .column_by_name(n)
                    .ok_or_else(|| err(format!("a keyed batch has no column '{n}'")))?;
                cast(c, t).map_err(err)
            })
            .collect::<Result<Vec<ArrayRef>>>()?;
        let rows = self.converter.convert_columns(&columns).map_err(err)?;
        Ok(rows.iter().map(|r| r.owned()).collect())
    }
}

/// A filter over the key columns implied by membership in `touched`: each
/// key column's range, when no touched key is `NULL` there. Files whose
/// statistics fall outside it are not read.
fn prune(keys: &Keys, touched: &[RecordBatch]) -> Result<Option<datafusion::logical_expr::Expr>> {
    use datafusion::common::Column;
    use datafusion::logical_expr::{Between, Expr, lit};
    let mut ranges = Vec::new();
    'columns: for (name, ty) in keys.names.iter().zip(&keys.types) {
        let mut bounds: Option<(
            datafusion::common::ScalarValue,
            datafusion::common::ScalarValue,
        )> = None;
        for batch in touched {
            let Some(values) = batch.column_by_name(name) else {
                continue 'columns;
            };
            let values = cast(values, ty).map_err(err)?;
            if values.null_count() > 0 {
                continue 'columns;
            }
            if values.is_empty() {
                continue;
            }
            let Some((low, high)) = crate::merge::value_range(&values) else {
                continue 'columns;
            };
            bounds = Some(match bounds {
                None => (low, high),
                Some((min, max)) => (
                    if low < min { low } else { min },
                    if high > max { high } else { max },
                ),
            });
        }
        if let Some((low, high)) = bounds {
            ranges.push(Expr::Between(Between::new(
                Box::new(Expr::Column(Column::new_unqualified(name))),
                false,
                Box::new(lit(low)),
                Box::new(lit(high)),
            )));
        }
    }
    Ok(ranges.into_iter().reduce(Expr::and))
}

/// `batch`'s columns named for `target`'s, in its order and types.
fn as_target(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch> {
    let columns = target
        .fields()
        .iter()
        .map(|f| {
            let c = batch
                .column_by_name(f.name())
                .ok_or_else(|| err(format!("a pipeline row has no column '{}'", f.name())))?;
            cast(c, f.data_type()).map_err(err)
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new(target.clone(), columns).map_err(err)
}

/// Replaces the target rows of the keys in `touched` (batches holding the
/// `keys` columns) with `rows` (target rows; each key of `rows` must be in
/// `touched`). Returns the commit; an occurrence already written returns
/// its first writer's report.
pub async fn keyed_refresh_write(
    c: &Coordinator,
    table: &str,
    base: RefreshBase,
    occurrence: uuid::Uuid,
    keys: &[String],
    touched: Vec<RecordBatch>,
    rows: Vec<RecordBatch>,
) -> Result<CommitReport> {
    let key = crate::actions::refresh_key(&base.table_uuid, occurrence);
    let mut txn = match c.begin_idempotent(table, "dynamic-refresh", &key).await? {
        Begun::New(txn) => *txn,
        Begun::Existing(intent) => return Ok(crate::txn::report(&intent, 0)),
    };
    if crate::producer::WriteBase::from_table(&txn.base) != base {
        c.abort(&mut txn, "the refresh target changed before publication")
            .await?;
        return Err(err("the refresh target changed before publication"));
    }
    let prepared = async {
        let target = files::arrow_schema(txn.base.metadata().current_schema())?;
        let converter = Keys::new(&target, keys)?;
        let mut set: HashSet<OwnedRow> = HashSet::new();
        for batch in &touched {
            set.extend(converter.rows(batch)?);
        }
        let rows = rows
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(|b| as_target(b, &target))
            .collect::<Result<Vec<_>>>()?;
        for batch in &rows {
            if converter.rows(batch)?.iter().any(|r| !set.contains(r)) {
                return Err(err("a pipeline row's key was not among the touched keys"));
            }
        }
        let live = live_files(&txn.base).await?;
        row_level::check(
            txn.base.metadata(),
            RowLevelMode::MergeOnRead,
            &live.deletes,
        )?;
        let prune = prune(&converter, &touched)?;
        Ok((converter, set, rows, live, prune))
    }
    .await;
    let (converter, set, rows, live, prune) = or_abort(c, &mut txn, prepared).await?;
    let set = Arc::new(set);
    let converter = Arc::new(converter);
    let pred: RowPredicate = {
        let (set, converter) = (set.clone(), converter.clone());
        Arc::new(move |batch: &RecordBatch| {
            let keys = converter.rows(batch)?;
            Ok(BooleanArray::from(
                keys.iter().map(|k| set.contains(k)).collect::<Vec<_>>(),
            ))
        })
    };
    let dml = Dml {
        op: PIPELINE_KEYED,
        pred,
        update: None,
        rewrite: None,
        after: Some(Box::new(rows.into_iter().map(Ok))),
        write_base: Some(base),
        observer: None,
        prune,
    };
    if set.is_empty() {
        // Nothing to delete: an append of no rows still records the run.
        return execute_begun_dml(c, txn, vec![], vec![], dml, true).await;
    }
    execute_begun_dml(c, txn, live.data, live.deletes, dml, true).await
}
