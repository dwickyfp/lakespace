//! Delete-free ranges read with DataFusion's Parquet reader.
//!
//! A range with no delete file to apply is plain Parquet: DataFusion's
//! `ParquetSource` reads it with row group and page pruning from the scan's
//! predicate, and decodes only the projected columns. Ranges with delete
//! files stay on iceberg-rust's reader, which applies them.
//!
//! The reader matches columns by name, so a scan takes this path only when
//! names cannot disagree with field ids ([`eligible`]): the table has only
//! ever had one schema, has no name mapping (files written elsewhere), reads
//! no row lineage, and every column read has a plain type both readers
//! decode alike. The planner records that in the descriptor
//! (`names_stable`).
//!
//! Bytes come through the same `FileIO` as every other read: the storage
//! profile's credential, the read counters and the footer cache. A file is
//! read through one `FileRead` from footer to pages, and its decoded footer
//! is kept in the process cache ([`crate::io_cache`]).
//!
//! The predicate prunes row groups and pages. Row-level filtering inside the
//! reader (`pushdown_filters`) costs a second decode pass and made TPC-H Q6
//! 1.7 times slower, so it is used only when the predicate has an equality
//! on a column ([`selective`]). Filters are applied again above the scan
//! either way.
//!
//! Dynamic filters (a hash join's build-side keys, a TopK's current bound)
//! that reached the scan join the predicate here, so they prune row groups
//! and pages with the values known when a file is opened. They are used for
//! pruning only: the operator that made them still applies them.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use datafusion::arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, ScalarValue};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::{
    FileGroup, FileScanConfigBuilder, ParquetFileReaderFactory, ParquetSource,
};
use datafusion::datasource::source::DataSourceExec;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::{Expr, col, lit};
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::ParquetError;
use datafusion::parquet::file::metadata::{
    PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use datafusion::physical_expr::execution_props::ExecutionProps;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::utils::reassign_expr_columns;
use datafusion::physical_expr::{PhysicalExpr, conjunction_opt, create_physical_expr};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use iceberg::expr::{Predicate, PredicateOperator};
use iceberg::io::{FileIO, FileRead};
use iceberg::spec::{Datum, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Type};

use crate::descriptor::{ScanDescriptor, ScanWork};
use crate::io_stats::{Counter, add};
use crate::planner::ice;

/// Whether a scan of `schema` reading `field_ids` may read delete-free
/// ranges by column name. `history` is every schema the table has had.
///
/// Reading by name is right when every data file holds each read column
/// under the name and type the scan expects. A table whose schema evolved
/// qualifies for the columns that evolution did not touch: each read column
/// is a plain top-level column with the same id, name, type and nullability
/// in every schema, and no schema gave its name to another id (a column
/// dropped and added again under the same name). A column added later, or
/// renamed, or promoted, sends the scan to the field-id reader.
pub fn eligible<'a>(
    history: impl IntoIterator<Item = &'a Schema>,
    schema: &Schema,
    field_ids: &[i32],
    name_mapping: bool,
    row_lineage: bool,
) -> bool {
    if name_mapping || row_lineage || field_ids.is_empty() {
        return false;
    }
    let top = schema.as_struct().fields();
    let read: Vec<&NestedField> = match field_ids
        .iter()
        .map(|id| top.iter().find(|f| f.id == *id).map(|f| f.as_ref()))
        .collect::<Option<Vec<_>>>()
    {
        Some(read) => read,
        None => return false,
    };
    if !read
        .iter()
        .all(|f| matches!(f.field_type.as_ref(), Type::Primitive(p) if plain(p)))
    {
        return false;
    }
    history.into_iter().all(|old| {
        let fields = old.as_struct().fields();
        read.iter().all(|f| {
            fields.iter().all(|o| (o.id == f.id) == (o.name == f.name))
                && fields.iter().any(|o| {
                    o.id == f.id && o.field_type == f.field_type && o.required == f.required
                })
        })
    })
}

/// Whether a scan of `schema` reading `field_ids` may read delete-free
/// ranges through the decoded column cache, which finds each column in a
/// data file by its field id ([`crate::decoded`]). `history` is every schema
/// the table has had.
///
/// Every read column is a plain top-level column of `schema`, and in every
/// earlier schema the field with its id is missing (added later: a file
/// without it reads its initial default, or null) or has a type the
/// current one promotes without loss (`int` to `long`, `float` to `double`,
/// a decimal to more digits at the same scale). Its name may have changed.
/// A name mapping (files written without field ids) or row lineage keeps
/// the scan on the field-id reader.
pub fn mapped_by_id<'a>(
    history: impl IntoIterator<Item = &'a Schema>,
    schema: &Schema,
    field_ids: &[i32],
    identity_sources: &[i32],
    name_mapping: bool,
    row_lineage: bool,
) -> bool {
    if name_mapping || row_lineage || field_ids.is_empty() {
        return false;
    }
    let top = schema.as_struct().fields();
    let Some(read) = field_ids
        .iter()
        .map(|id| top.iter().find(|f| f.id == *id).map(|f| f.as_ref()))
        .collect::<Option<Vec<&NestedField>>>()
    else {
        return false;
    };
    let primitive = |f: &NestedField| match f.field_type.as_ref() {
        Type::Primitive(p) => Some(p.clone()),
        _ => None,
    };
    if !read
        .iter()
        .all(|f| primitive(f).is_some_and(|p| plain(&p)) && default_is_plain(f))
    {
        return false;
    }
    history.into_iter().all(|old| {
        let fields = old.as_struct().fields();
        read.iter()
            .all(|f| match fields.iter().find(|o| o.id == f.id) {
                // A file written before the column existed lacks it. For an
                // identity partition source the value then comes from the
                // file's partition data, which only the general reader has.
                None => !identity_sources.contains(&f.id),
                Some(o) => match (primitive(o), primitive(f)) {
                    (Some(from), Some(to)) => promotes(&from, &to),
                    _ => false,
                },
            })
    })
}

fn default_is_plain(f: &NestedField) -> bool {
    matches!(
        &f.initial_default,
        None | Some(iceberg::spec::Literal::Primitive(_))
    )
}

/// Whether values written as `from` read as `to` exactly.
fn promotes(from: &PrimitiveType, to: &PrimitiveType) -> bool {
    match (from, to) {
        (a, b) if a == b => true,
        (PrimitiveType::Int, PrimitiveType::Long) => true,
        (PrimitiveType::Float, PrimitiveType::Double) => true,
        (
            PrimitiveType::Decimal {
                precision: p1,
                scale: s1,
            },
            PrimitiveType::Decimal {
                precision: p2,
                scale: s2,
            },
        ) => s1 == s2 && p1 <= p2,
        _ => false,
    }
}

fn plain(p: &PrimitiveType) -> bool {
    matches!(
        p,
        PrimitiveType::Boolean
            | PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::Float
            | PrimitiveType::Double
            | PrimitiveType::Decimal { .. }
            | PrimitiveType::Date
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz
            | PrimitiveType::String
    )
}

/// Whether row-level filtering in the reader pays: the predicate has an
/// equality on a column at its top level (a point lookup), not only ranges.
pub fn selective(predicate: &Predicate) -> bool {
    match predicate {
        Predicate::Binary(b) => b.op() == PredicateOperator::Eq,
        Predicate::And(and) => and.inputs().iter().any(|p| selective(p)),
        _ => false,
    }
}

/// The predicate as a DataFusion expression over `schema`, and whether it is
/// exact. Parts it cannot express are left out of a conjunction (which only
/// widens it); anything else it cannot express gives `None`.
fn to_expr(predicate: &Predicate, schema: &SchemaRef) -> Option<(Expr, bool)> {
    match predicate {
        Predicate::AlwaysTrue => Some((lit(true), true)),
        Predicate::AlwaysFalse => Some((lit(false), true)),
        Predicate::And(and) => {
            let [a, b] = and.inputs();
            match (to_expr(a, schema), to_expr(b, schema)) {
                (Some((a, ea)), Some((b, eb))) => Some((a.and(b), ea && eb)),
                (Some((a, _)), None) | (None, Some((a, _))) => Some((a, false)),
                (None, None) => None,
            }
        }
        Predicate::Or(or) => {
            let [a, b] = or.inputs();
            let (a, ea) = to_expr(a, schema)?;
            let (b, eb) = to_expr(b, schema)?;
            Some((a.or(b), ea && eb))
        }
        Predicate::Not(not) => {
            let [inner] = not.inputs();
            match to_expr(inner, schema)? {
                (e, true) => Some((!e, true)),
                (_, false) => None,
            }
        }
        Predicate::Unary(u) => {
            let column = column(u.term().name(), schema)?;
            match u.op() {
                PredicateOperator::IsNull => Some((column.0.is_null(), true)),
                PredicateOperator::NotNull => Some((column.0.is_not_null(), true)),
                _ => None,
            }
        }
        Predicate::Binary(b) => {
            let (column, ty) = column(b.term().name(), schema)?;
            let value = lit(scalar(b.literal(), &ty)?);
            let e = match b.op() {
                PredicateOperator::LessThan => column.lt(value),
                PredicateOperator::LessThanOrEq => column.lt_eq(value),
                PredicateOperator::GreaterThan => column.gt(value),
                PredicateOperator::GreaterThanOrEq => column.gt_eq(value),
                PredicateOperator::Eq => column.eq(value),
                PredicateOperator::NotEq => column.not_eq(value),
                _ => return None,
            };
            Some((e, true))
        }
        Predicate::Set(s) => {
            let (column, ty) = column(s.term().name(), schema)?;
            let values = s
                .literals()
                .iter()
                .map(|d| scalar(d, &ty).map(lit))
                .collect::<Option<Vec<_>>>()?;
            match s.op() {
                PredicateOperator::In => Some((column.in_list(values, false), true)),
                PredicateOperator::NotIn => Some((column.in_list(values, true), true)),
                _ => None,
            }
        }
    }
}

fn column(name: &str, schema: &SchemaRef) -> Option<(Expr, DataType)> {
    let field = schema.field_with_name(name).ok()?;
    Some((col(format!("\"{name}\"")), field.data_type().clone()))
}

/// An Iceberg literal as a scalar of the column's Arrow type.
fn scalar(datum: &Datum, ty: &DataType) -> Option<ScalarValue> {
    scalar_of(datum.data_type(), datum.literal(), ty)
}

/// `literal` of Iceberg type `primitive` as a value of Arrow type `ty`, when
/// it converts exactly.
pub(crate) fn scalar_of(
    primitive: &PrimitiveType,
    literal: &PrimitiveLiteral,
    ty: &DataType,
) -> Option<ScalarValue> {
    let value = match (primitive, literal) {
        (PrimitiveType::Boolean, PrimitiveLiteral::Boolean(v)) => ScalarValue::Boolean(Some(*v)),
        (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => ScalarValue::Int32(Some(*v)),
        (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => ScalarValue::Int64(Some(*v)),
        (PrimitiveType::Float, PrimitiveLiteral::Float(v)) => ScalarValue::Float32(Some(v.0)),
        (PrimitiveType::Double, PrimitiveLiteral::Double(v)) => ScalarValue::Float64(Some(v.0)),
        (PrimitiveType::Decimal { precision, scale }, PrimitiveLiteral::Int128(v)) => {
            ScalarValue::Decimal128(
                Some(*v),
                u8::try_from(*precision).ok()?,
                i8::try_from(*scale).ok()?,
            )
        }
        (PrimitiveType::Date, PrimitiveLiteral::Int(v)) => ScalarValue::Date32(Some(*v)),
        (PrimitiveType::Timestamp, PrimitiveLiteral::Long(v)) => {
            ScalarValue::TimestampMicrosecond(Some(*v), None)
        }
        (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(v)) => {
            ScalarValue::TimestampMicrosecond(Some(*v), Some("+00:00".into()))
        }
        (PrimitiveType::String, PrimitiveLiteral::String(v)) => ScalarValue::Utf8(Some(v.clone())),
        _ => return None,
    };
    // A literal that does not fit the column's type exactly is left out.
    let cast = value.cast_to(ty).ok()?;
    (cast.cast_to(&value.data_type()).ok()? == value).then_some(cast)
}

/// A filter over the scan's output columns rewritten over the file's
/// columns, when every column it reads has the same name and type in both.
/// Otherwise `None`: the filter is not used for pruning.
fn over_table(
    filter: &Arc<dyn PhysicalExpr>,
    output: &SchemaRef,
    table: &SchemaRef,
) -> Option<Arc<dyn PhysicalExpr>> {
    let mut same = true;
    let _ = filter.apply(|e| {
        if let Some(column) = e.downcast_ref::<Column>() {
            let o = output.fields().get(column.index());
            let t = table.field_with_name(column.name()).ok();
            same &= matches!((o, t), (Some(o), Some(t))
                if o.name() == column.name() && o.data_type() == t.data_type());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    if !same {
        return None;
    }
    reassign_expr_columns(filter.clone(), table).ok()
}

/// Where a range's bytes come from: the data file's full path, which the
/// object-store path of a `PartitionedFile` cannot hold (`s3://...`).
#[derive(Debug, Clone)]
struct DataPath(String);

#[derive(Debug, Clone)]
pub(crate) struct PartitionIo {
    pub(crate) io: FileIO,
    pub(crate) bytes: Arc<AtomicU64>,
    /// The vended table `io` came from: each file is then opened with the
    /// table's current credential. A partition reads many files, and a
    /// credential vended when it started can expire before its last one.
    pub(crate) vended: Option<VendedTable>,
    /// The `(name, field id)` of every column a by-name read takes from the
    /// partition's files, checked against each file's footer.
    pub(crate) by_name: Option<Arc<Vec<(String, i32)>>>,
}

/// Whether a file's footer holds the columns `expected` names under the
/// field ids the scan expects. A by-name read is chosen from the table's
/// schema history ([`eligible`]); a writer that removed old schemas from the
/// metadata hides a rename or a column dropped and added again under the
/// same name, and reading such a file by name returns another column's
/// values or none. The read fails rather than return them. A column the file
/// does not hold (added after it was written) reads as null, as it should.
fn check_by_name(
    expected: &[(String, i32)],
    metadata: &ParquetMetaData,
    path: &str,
) -> std::result::Result<(), ParquetError> {
    let roots = metadata
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    for (name, id) in expected {
        let named = roots.iter().find(|f| f.name() == name);
        let mismatch = match named {
            Some(f) => {
                let info = f.get_basic_info();
                info.has_id() && info.id() != *id
            }
            None => roots.iter().any(|f| {
                let info = f.get_basic_info();
                info.has_id() && info.id() == *id
            }),
        };
        if mismatch {
            return Err(ParquetError::General(format!(
                "data file {path} holds column {name} under another field id than the table's \
                 schema: the table's schema history is incomplete; reading it by name would \
                 return wrong values"
            )));
        }
    }
    Ok(())
}

/// Where a partition's credential is vended again ([`PartitionIo::vended`]).
#[derive(Debug, Clone)]
pub(crate) struct VendedTable {
    pub(crate) profiles: Arc<crate::StorageProfiles>,
    pub(crate) profile: String,
    pub(crate) ident: String,
    pub(crate) location: String,
}

impl PartitionIo {
    /// Storage access to open a file with now: the cached credential while
    /// it is fresh, vended again once it is about to expire.
    async fn current(&self) -> std::result::Result<FileIO, ParquetError> {
        match &self.vended {
            None => Ok(self.io.clone()),
            Some(v) => {
                // A speculative file open may stop being polled while an
                // earlier file is consumed. A pending refresh must keep
                // making progress to release its per-table cache slot.
                // Cached lookups still finish inline.
                let v = v.clone();
                let mut load = async move {
                    v.profiles
                        .table_file_io(&v.profile, &v.ident, &v.location)
                        .await
                }
                .boxed();
                let result = match load.as_mut().now_or_never() {
                    Some(result) => result,
                    None => tokio::spawn(load).await.map_err(external)?,
                };
                result.map_err(external)
            }
        }
    }
}

/// Opens each data file through the scan's `FileIO`.
#[derive(Debug)]
struct FileIoReaderFactory {
    file_io: PartitionIo,
}

impl ParquetFileReaderFactory for FileIoReaderFactory {
    fn create_reader(
        &self,
        _partition_index: usize,
        file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        _metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let path = file
            .extensions
            .get::<DataPath>()
            .ok_or_else(|| DataFusionError::Internal("a range without its data file".into()))?
            .0
            .clone();
        Ok(Box::new(FileIoReader::new(
            self.file_io.clone(),
            path,
            file.object_meta.size,
            metadata_size_hint,
        )))
    }
}

/// One data file, read through one `FileRead` opened on first use.
pub(crate) struct FileIoReader {
    footer_access: crate::io_cache::FooterAccess,
    file_io: PartitionIo,
    path: String,
    size: u64,
    hint: Option<usize>,
    read: Option<Box<dyn FileRead>>,
    /// The footer, once read: data reads are counted as uncompressed bytes
    /// through it.
    metadata: Option<Arc<ParquetMetaData>>,
}

/// `range`'s bytes scaled by the uncompressed to compressed ratio of the
/// column chunk it starts in; its own length outside any chunk.
fn uncompressed(metadata: &ParquetMetaData, range: &Range<u64>) -> u64 {
    let length = range.end - range.start;
    for row_group in metadata.row_groups() {
        for chunk in row_group.columns() {
            let (start, size) = chunk.byte_range();
            if range.start >= start && range.start < start + size {
                let compressed = chunk.compressed_size().max(1) as u128;
                let plain = chunk.uncompressed_size().max(0) as u128;
                return (length as u128 * plain / compressed) as u64;
            }
        }
    }
    length
}

/// A plan range's first and end byte as DataFusion takes them; an error,
/// not a wrap, when a range from a decoded plan does not fit.
pub(crate) fn byte_range(start: u64, length: u64) -> Result<(i64, i64)> {
    let end = start.checked_add(length);
    match (i64::try_from(start), end.map(i64::try_from)) {
        (Ok(start), Some(Ok(end))) => Ok((start, end)),
        _ => Err(DataFusionError::Internal(format!(
            "a scan range does not fit: {start} + {length}"
        ))),
    }
}

fn external(e: impl std::error::Error + Send + Sync + 'static) -> ParquetError {
    ParquetError::External(Box::new(e))
}

impl FileIoReader {
    pub(crate) fn new(file_io: PartitionIo, path: String, size: u64, hint: Option<usize>) -> Self {
        FileIoReader {
            footer_access: crate::io_cache::FooterAccess::new(
                crate::io_cache::scope(file_io.io.config()),
                &path,
                Some(size),
            ),
            file_io,
            path,
            size,
            hint,
            read: None,
            metadata: None,
        }
    }

    /// A reader of a file whose footer is already decoded.
    pub(crate) fn with_metadata(mut self, metadata: Arc<ParquetMetaData>) -> Self {
        self.metadata = Some(metadata);
        self
    }

    async fn reader(&mut self) -> std::result::Result<&dyn FileRead, ParquetError> {
        if self.read.is_none() {
            let io = self.file_io.current().await?;
            let input = io.new_input(&self.path).map_err(external)?;
            self.read = Some(
                crate::io_stats::DIRECT_READ
                    .scope(
                        crate::io_stats::DirectRead {
                            bytes: self.file_io.bytes.clone(),
                            file_size: self.size,
                            footer_access: self.footer_access,
                        },
                        input.reader(),
                    )
                    .await
                    .map_err(external)?,
            );
        }
        Ok(self.read.as_deref().expect("opened above"))
    }
}

/// Byte ranges closer than this are fetched as one read.
const COALESCE_BYTES: u64 = 1024 * 1024;
/// Reads of one file in flight at once.
const FETCH_CONCURRENCY: usize = 8;

impl AsyncFileReader for FileIoReader {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Bytes>> {
        async move {
            if let Some(m) = &self.metadata {
                add(Counter::DecompressedBytes, uncompressed(m, &range));
            }
            let expected = range.end.saturating_sub(range.start);
            let bytes = self.reader().await?.read(range).await.map_err(external)?;
            if (bytes.len() as u64) < expected {
                return Err(ParquetError::EOF(
                    "a data file is shorter than its manifest records".into(),
                ));
            }
            Ok(bytes)
        }
        .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, datafusion::parquet::errors::Result<Vec<Bytes>>> {
        async move {
            if let Some(m) = &self.metadata {
                let n = ranges.iter().map(|r| uncompressed(m, r)).sum();
                add(Counter::DecompressedBytes, n);
            }
            let merged = merge(&ranges);
            let read = self.reader().await?;
            let fetched: Vec<Bytes> = futures::stream::iter(merged.iter().cloned())
                .map(|r| async move { read.read(r).await.map_err(external) })
                .buffered(FETCH_CONCURRENCY)
                .try_collect()
                .await?;
            ranges
                .iter()
                .map(|r| {
                    let i = merged.partition_point(|m| m.start <= r.start) - 1;
                    let start = (r.start - merged[i].start) as usize;
                    let end = (r.end - merged[i].start) as usize;
                    if end > fetched[i].len() {
                        return Err(ParquetError::EOF(
                            "a data file is shorter than its manifest records".into(),
                        ));
                    }
                    Ok(fetched[i].slice(start..end))
                })
                .collect()
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, datafusion::parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let column = options.map_or(PageIndexPolicy::Skip, |o| o.column_index_policy());
            let offset = options.map_or(PageIndexPolicy::Skip, |o| o.offset_index_policy());
            let key = (
                self.footer_access.scope(),
                self.path.clone(),
                column != PageIndexPolicy::Skip,
                offset != PageIndexPolicy::Skip,
            );
            use crate::io_cache::footer_fills::Turn;
            // Custom metadata options need not be equivalent even when
            // page-index flags match. Only coordinate the default reader.
            let turn = if options.is_none() {
                self.footer_access.default_footer(&key, self.hint)
            } else {
                self.footer_access.parquet_metadata_get(&key).map(Turn::Hit)
            };
            let mut leader = None;
            let cached = match turn {
                Some(Turn::Hit(m)) => Some(m),
                Some(Turn::Read(guard)) => {
                    leader = Some(guard);
                    None
                }
                Some(Turn::Wait(mut done)) => {
                    if let Ok(Ok(())) =
                        tokio::time::timeout(std::time::Duration::from_secs(1), done.changed())
                            .await
                    {
                        // Use only our own admitted hit, and only if this
                        // fill published it. A replacement may have won.
                        self.footer_access
                            .parquet_metadata_get(&key)
                            .filter(|m| done.borrow().ptr_eq(&Arc::downgrade(m)))
                    } else {
                        None
                    }
                }
                None => None,
            };
            if let Some(m) = cached {
                add(Counter::FooterCacheHits, 1);
                if let Some(expected) = &self.file_io.by_name {
                    check_by_name(expected, &m, &self.path)?;
                }
                self.metadata = Some(m.clone());
                return Ok(m);
            }
            let mut reader = ParquetMetaDataReader::new()
                .with_prefetch_hint(self.hint)
                .with_column_index_policy(column)
                .with_offset_index_policy(offset);
            if let Some(o) = options {
                reader = reader.with_metadata_options(Some(o.metadata_options().clone()));
            }
            let size = self.size;
            let metadata = Arc::new(reader.load_and_finish(&mut *self, size).await?);
            self.footer_access
                .parquet_metadata_put(key, metadata.clone());
            if let Some(mut guard) = leader {
                guard.published(&metadata);
            }
            if let Some(expected) = &self.file_io.by_name {
                check_by_name(expected, &metadata, &self.path)?;
            }
            self.metadata = Some(metadata.clone());
            Ok(metadata)
        }
        .boxed()
    }
}

/// `ranges` sorted and merged where they are closer than [`COALESCE_BYTES`].
fn merge(ranges: &[Range<u64>]) -> Vec<Range<u64>> {
    let mut sorted = ranges.to_vec();
    sorted.sort_by_key(|r| r.start);
    let mut out: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for r in sorted {
        match out.last_mut() {
            Some(last) if r.start <= last.end.saturating_add(COALESCE_BYTES) => {
                last.end = last.end.max(r.end);
            }
            _ => out.push(r),
        }
    }
    out
}

/// What DataFusion's reader skipped while reading some ranges: row groups
/// (statistics, bloom filters, a limit), row groups a dynamic filter skipped,
/// rows the page index skipped and rows its row filter removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pruned {
    pub row_groups: u64,
    pub row_groups_dynamic: u64,
    pub page_rows: u64,
    pub filter_rows: u64,
    pub pages: u64,
    /// Rows the reader returned.
    pub rows_out: u64,
}

impl Pruned {
    /// Rows the reader decoded: those it returned and those its row filter
    /// removed after decoding them.
    pub fn rows_decoded(&self) -> u64 {
        self.rows_out + self.filter_rows
    }
}

impl Pruned {
    /// Read from the metrics of the plan [`read`] returned, once its stream
    /// has ended.
    pub fn of(plan: &dyn ExecutionPlan) -> Pruned {
        use datafusion::physical_plan::metrics::MetricValue;
        let mut found = Pruned::default();
        for metric in plan.metrics().iter().flat_map(|set| set.iter()) {
            match metric.value() {
                MetricValue::PruningMetrics {
                    name,
                    pruning_metrics,
                } => {
                    let pruned = pruning_metrics.pruned() as u64;
                    match name.as_ref() {
                        "row_groups_pruned_statistics"
                        | "row_groups_pruned_bloom_filter"
                        | "limit_pruned_row_groups" => found.row_groups += pruned,
                        "page_index_rows_pruned" => found.page_rows += pruned,
                        "page_index_pages_pruned" => found.pages += pruned,
                        _ => {}
                    }
                }
                MetricValue::Count { name, count } => match name.as_ref() {
                    "row_groups_pruned_dynamic_filter" => {
                        found.row_groups_dynamic += count.value() as u64
                    }
                    "pushdown_rows_pruned" => found.filter_rows += count.value() as u64,
                    _ => {}
                },
                MetricValue::OutputRows(count) => found.rows_out += count.value() as u64,
                _ => {}
            }
        }
        found
    }

    /// Adds these to the process's read counters.
    pub fn count(&self) {
        add(Counter::RowGroupsPruned, self.row_groups);
        add(Counter::RowGroupsPrunedDynamic, self.row_groups_dynamic);
        add(Counter::PageRowsPruned, self.page_rows);
        add(Counter::FilterRowsPruned, self.filter_rows);
        add(Counter::PagesPruned, self.pages);
        add(Counter::RowsDecoded, self.rows_decoded());
        add(Counter::RowsOut, self.rows_out);
    }
}

/// Rows a scan's dynamic filters have been evaluated on, and those they
/// dropped, across all of the scan's partitions (the exec holds one per set
/// of filters). Once enough rows have been evaluated and the filters dropped
/// too few to pay for themselves, no partition evaluates them any more.
#[derive(Debug, Default)]
pub struct FilterTrial {
    pub(crate) seen: AtomicU64,
    pub(crate) dropped: AtomicU64,
}

/// Reads `works` (delete-free ranges) of a scan described by `descriptor`
/// through `file_io`, projected to the descriptor's columns in order. The
/// plan is returned with its stream so its metrics can be read once the
/// stream ends ([`Pruned::of`]). `dynamic` are the dynamic filters pushed to
/// the scan, over its `output` columns, and `trial` how well they have
/// paid for themselves so far.
#[allow(clippy::too_many_arguments)]
pub fn read(
    descriptor: &ScanDescriptor,
    works: &[&ScanWork],
    predicate: Option<&Predicate>,
    dynamic: &[Arc<dyn PhysicalExpr>],
    trial: &Arc<FilterTrial>,
    output: &SchemaRef,
    file_io: FileIO,
    batch_size: usize,
    footer_hint: usize,
    context: Arc<TaskContext>,
) -> Result<(SendableRecordBatchStream, Arc<dyn ExecutionPlan>)> {
    read_partition(
        descriptor,
        works,
        predicate,
        dynamic,
        trial,
        output,
        PartitionIo {
            io: file_io,
            bytes: Arc::default(),
            vended: None,
            by_name: None,
        },
        batch_size,
        footer_hint,
        context,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn read_partition(
    descriptor: &ScanDescriptor,
    works: &[&ScanWork],
    predicate: Option<&Predicate>,
    dynamic: &[Arc<dyn PhysicalExpr>],
    trial: &Arc<FilterTrial>,
    output: &SchemaRef,
    file_io: PartitionIo,
    batch_size: usize,
    footer_hint: usize,
    context: Arc<TaskContext>,
) -> Result<(SendableRecordBatchStream, Arc<dyn ExecutionPlan>)> {
    let schema: Schema = serde_json::from_str(&descriptor.iceberg_schema_json)
        .map_err(|e| DataFusionError::Internal(format!("scan schema: {e}")))?;
    let table_schema: SchemaRef =
        Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).map_err(ice)?);
    let ids: Vec<i32> = schema.as_struct().fields().iter().map(|f| f.id).collect();
    let projection = descriptor
        .projected_field_ids
        .iter()
        .map(|id| {
            ids.iter().position(|i| i == id).ok_or_else(|| {
                DataFusionError::Internal(format!("projected field {id} is not in the schema"))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let physical = match predicate.and_then(|p| to_expr(p, &table_schema)) {
        Some((expr, _)) => {
            let df_schema = DFSchema::try_from(table_schema.as_ref().clone())?;
            Some(create_physical_expr(
                &expr,
                &df_schema,
                &ExecutionProps::new(),
                &PhysicalPlanningContext::default(),
            )?)
        }
        None => None,
    };
    let dynamic: Vec<Arc<dyn PhysicalExpr>> = dynamic
        .iter()
        .filter_map(|f| over_table(f, output, &table_schema))
        .collect();
    let mut file_io = file_io;
    // A table whose names may have changed is read through the decoded
    // cache, which finds each file's columns by field id.
    let by_id = (!descriptor.names_stable)
        .then(|| {
            descriptor
                .projected_field_ids
                .iter()
                .map(|id| {
                    let field = schema.as_struct().fields().iter().find(|f| f.id == *id);
                    let default = field.and_then(|f| {
                        let Some(iceberg::spec::Literal::Primitive(value)) = &f.initial_default
                        else {
                            return None;
                        };
                        let Type::Primitive(p) = f.field_type.as_ref() else {
                            return None;
                        };
                        let ty = table_schema.field_with_name(&f.name).ok()?.data_type();
                        scalar_of(p, value, ty)
                    });
                    match (field, &field.and_then(|f| f.initial_default.as_ref())) {
                        (Some(_), Some(_)) if default.is_none() => Err(DataFusionError::Internal(
                            format!("the initial default of field {id} does not convert"),
                        )),
                        (Some(_), _) => Ok(crate::decoded::ById { id: *id, default }),
                        (None, _) => Err(DataFusionError::Internal(format!(
                            "projected field {id} is not in the schema"
                        ))),
                    }
                })
                .collect::<Result<Vec<_>>>()
        })
        .transpose()?;
    if by_id.is_some() && !crate::io_cache::decoded_cache_on() {
        return Err(DataFusionError::Internal(
            "a scan whose column names may have changed needs the decoded cache to read by \
             field id"
                .into(),
        ));
    }
    file_io.by_name = descriptor.names_stable.then(|| {
        Arc::new(
            descriptor
                .projected_field_ids
                .iter()
                .filter_map(|id| {
                    schema
                        .as_struct()
                        .fields()
                        .iter()
                        .find(|f| f.id == *id)
                        .map(|f| (f.name.clone(), f.id))
                })
                .collect(),
        )
    });
    add(Counter::PlainRanges, works.len() as u64);
    if crate::io_cache::decoded_cache_on() {
        let ranges = works
            .iter()
            .map(|w| crate::decoded::Range {
                path: w.data_file_path.clone(),
                size: w.file_size_in_bytes,
                start: w.start,
                length: w.length,
            })
            .collect();
        let stream = crate::decoded::read(
            file_io,
            ranges,
            table_schema.clone(),
            &projection,
            by_id.map(Arc::new),
            physical,
            dynamic,
            trial.clone(),
            batch_size,
            footer_hint,
        )?;
        // No DataFusion reader ran: its metrics are empty, and the decoded
        // path counts what it skipped itself.
        let plan: Arc<dyn ExecutionPlan> = Arc::new(
            datafusion::physical_plan::empty::EmptyExec::new(stream.schema()),
        );
        return Ok((stream, plan));
    }
    let mut source = ParquetSource::new(table_schema.clone())
        .with_metadata_size_hint(footer_hint)
        .with_enable_page_index(true)
        .with_parquet_file_reader_factory(Arc::new(FileIoReaderFactory { file_io }));
    let row_filter = predicate.is_some_and(selective);
    let filters: Vec<Arc<dyn PhysicalExpr>> = physical.into_iter().chain(dynamic).collect();
    if let Some(predicate) = conjunction_opt(filters) {
        source = source
            .with_predicate(predicate)
            .with_pushdown_filters(row_filter)
            .with_reorder_filters(true);
    }
    let files = works
        .iter()
        .map(|w| {
            let (start, end) = byte_range(w.start, w.length)?;
            let mut file = PartitionedFile::new(w.data_file_path.clone(), w.file_size_in_bytes)
                .with_range(start, end);
            file.extensions.insert(DataPath(w.data_file_path.clone()));
            Ok(file)
        })
        .collect::<Result<Vec<_>>>()?;
    // The object store is never asked for bytes: every file is opened by
    // the factory above. The URL only satisfies the scan's lookup.
    let config = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), Arc::new(source))
        .with_projection_indices(Some(projection))?
        .with_file_group(FileGroup::new(files))
        .with_batch_size(Some(batch_size))
        .build();
    let plan: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(config);
    let stream = plan.execute(0, context)?;
    Ok((stream, plan))
}

#[cfg(test)]
mod tests {
    use iceberg::expr::Reference;

    use super::*;

    /// A by-name read refuses a file whose column carries another field id
    /// (dropped and added again), or whose field id is under another name
    /// (renamed); a column the file lacks reads as null.
    #[test]
    fn a_by_name_read_checks_each_file_s_field_ids() {
        use datafusion::arrow::array::{ArrayRef, Int32Array};
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        use datafusion::arrow::record_batch::RecordBatch;
        use datafusion::parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
        use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};

        let field = Field::new("a", DataType::Int32, true)
            .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_string(), "1".to_string())]);
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![field])),
            vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef],
        )
        .unwrap();
        let mut w = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        let file = Bytes::from(w.into_inner().unwrap());
        let metadata = SerializedFileReader::new(file).unwrap().metadata().clone();
        let check = |name: &str, id: i32| check_by_name(&[(name.to_owned(), id)], &metadata, "f");
        assert!(check("a", 1).is_ok());
        assert!(check("a", 5).is_err(), "same name, another column");
        assert!(check("b", 1).is_err(), "renamed column");
        assert!(check("c", 9).is_ok(), "added after the file was written");
    }

    #[tokio::test]
    async fn only_identical_current_default_footers_share_a_fill() {
        use crate::io_cache::{evict_file, note_data_file, reading_for_write};
        use datafusion::arrow::{
            array::{ArrayRef, Int32Array},
            record_batch::RecordBatch,
        };
        use datafusion::parquet::arrow::ArrowWriter;
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};
        use std::sync::atomic::Ordering::Relaxed;

        struct Probe(Bytes, Arc<AtomicU64>);
        #[async_trait::async_trait]
        impl FileRead for Probe {
            async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
                self.1.fetch_add(1, Relaxed);
                tokio::task::yield_now().await;
                Ok(self.0.slice(range.start as usize..range.end as usize))
            }
        }
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        let mut w = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        let data = Bytes::from(w.into_inner().unwrap());
        let size = data.len() as u64;
        let path = "memory://footer-fill/main.parquet";
        let other = "memory://footer-fill/other.parquet";
        let calls = Arc::new(AtomicU64::new(0));
        let open = |file: &str, profile: &str, payload: Bytes| {
            let io = FileIOBuilder::new(Arc::new(MemoryStorageFactory))
                .with_prop("fixture", profile)
                .build();
            let mut r = FileIoReader::new(
                PartitionIo {
                    io,
                    bytes: Arc::default(),
                    vended: None,
                    by_name: None,
                },
                file.into(),
                size,
                Some(65536),
            );
            r.read = Some(Box::new(Probe(payload, calls.clone())));
            r
        };
        note_data_file(other, size);
        for case in [
            "same", "file", "scope", "options", "writer", "unknown", "cancel", "error", "replace",
        ] {
            evict_file(path);
            if case != "unknown" {
                note_data_file(path, size);
            }
            let _writer = (case == "writer").then(|| reading_for_write([path]));
            calls.store(0, Relaxed);
            let mut first = open(
                path,
                "a",
                if case == "error" {
                    Bytes::from(vec![0; data.len()])
                } else {
                    data.clone()
                },
            );
            let mut second = open(
                if case == "file" { other } else { path },
                if case == "scope" { "b" } else { "a" },
                data.clone(),
            );
            let opts = ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
            let mut lead = first.get_metadata(None);
            let mut wait = second.get_metadata((case == "options").then_some(&opts));
            assert!(futures::poll!(&mut lead).is_pending());
            assert!(futures::poll!(&mut wait).is_pending());
            let joins = matches!(case, "same" | "cancel" | "error" | "replace");
            assert_eq!(calls.load(Relaxed), if joins { 1 } else { 2 }, "{case}");
            if case == "replace" {
                evict_file(path);
                note_data_file(path, size);
                let mut current = open(path, "a", data.clone());
                current.get_metadata(None).await.unwrap();
            }
            let loaded = match case {
                "cancel" => {
                    drop(lead);
                    None
                }
                "error" => {
                    assert!(lead.await.is_err());
                    None
                }
                _ => Some(lead.await.unwrap()),
            };
            let result = wait.await.unwrap();
            assert_eq!(result.file_metadata().num_rows(), 1);
            assert_eq!(
                loaded.is_some_and(|m| Arc::ptr_eq(&m, &result)),
                case == "same",
                "{case}"
            );
            if case == "replace" {
                assert_eq!(calls.load(Relaxed), 3);
            }
        }
        evict_file(path);
        evict_file(other);
    }

    #[tokio::test]
    async fn single_and_merged_ranges_reject_short_reads() {
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};

        struct Truncated;
        #[async_trait::async_trait]
        impl FileRead for Truncated {
            async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
                let end = range.end.min(99);
                Ok(Bytes::from(vec![
                    1;
                    end.saturating_sub(range.start) as usize
                ]))
            }
        }

        let mut reader = FileIoReader::new(
            PartitionIo {
                io: FileIOBuilder::new(Arc::new(MemoryStorageFactory)).build(),
                bytes: Arc::default(),
                vended: None,
                by_name: None,
            },
            "memory://warehouse/data/truncated.parquet".into(),
            100,
            None,
        );
        reader.read = Some(Box::new(Truncated));
        assert_eq!(reader.get_bytes(90..99).await.unwrap().len(), 9);
        assert!(reader.get_bytes(100..100).await.unwrap().is_empty());
        assert!(matches!(
            reader.get_byte_ranges(vec![90..95, 95..100]).await,
            Err(ParquetError::EOF(_))
        ));
        assert!(matches!(
            reader.get_bytes(90..100).await,
            Err(ParquetError::EOF(_))
        ));
    }

    #[tokio::test]
    async fn partitions_sharing_file_io_count_only_their_own_reads() {
        use iceberg::io::{FileIOBuilder, LocalFsStorageFactory};
        use std::io::Write;
        use std::sync::atomic::Ordering;

        let path =
            std::env::temp_dir().join(format!("lakespace-counter-{}.parquet", std::process::id()));
        let mut file = std::fs::File::create_new(&path).unwrap();
        file.write_all(&[1; 100]).unwrap();
        let io = FileIOBuilder::new(Arc::new(crate::io_stats::CountedFactory::new(Arc::new(
            LocalFsStorageFactory,
        ))))
        .build();
        let reader = |bytes| {
            FileIoReader::new(
                PartitionIo {
                    io: io.clone(),
                    bytes,
                    vended: None,
                    by_name: None,
                },
                path.to_string_lossy().into_owned(),
                100,
                None,
            )
        };
        let a = Arc::new(AtomicU64::new(0));
        let b = Arc::new(AtomicU64::new(0));
        let (mut left, mut right) = (reader(a.clone()), reader(b.clone()));
        let (first, second) = tokio::join!(left.get_bytes(0..10), right.get_bytes(10..30));
        first.unwrap();
        second.unwrap();
        left.get_bytes(40..45).await.unwrap();
        let cold = Arc::new(AtomicU64::new(0));
        reader(cold.clone()).get_bytes(0..10).await.unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(
            cold.load(Ordering::Relaxed),
            10,
            "data must not enter the footer cache"
        );
        assert_eq!(a.load(Ordering::Relaxed), 15);
        assert_eq!(b.load(Ordering::Relaxed), 20);
    }

    #[tokio::test]
    async fn late_footer_cannot_replace_current_metadata() {
        use crate::io_cache::{evict_file, note_data_file, reading_for_write};
        use datafusion::arrow::{
            array::{ArrayRef, Int32Array},
            record_batch::RecordBatch,
        };
        use datafusion::parquet::arrow::{ArrowWriter, ParquetRecordBatchStreamBuilder};
        use iceberg::io::{FileIOBuilder, MemoryStorageFactory};

        struct Delayed(Bytes);
        #[async_trait::async_trait]
        impl FileRead for Delayed {
            async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
                tokio::task::yield_now().await;
                Ok(self.0.slice(range.start as usize..range.end as usize))
            }
        }

        let fixture = |value| {
            let batch = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int32Array::from(vec![value])) as ArrayRef,
            )])
            .unwrap();
            let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
            writer.write(&batch).unwrap();
            (batch, Bytes::from(writer.into_inner().unwrap()))
        };
        let (_, old) = fixture(1_i32);
        let (expected, new) = fixture(2_i32);
        assert_eq!(old.len(), new.len());
        let size = new.len() as u64;
        let path = "memory://warehouse/footer-generation/data.parquet";
        let io = FileIOBuilder::new(Arc::new(crate::io_stats::CountedFactory::new(Arc::new(
            MemoryStorageFactory,
        ))))
        .build();
        let open = || {
            FileIoReader::new(
                PartitionIo {
                    io: io.clone(),
                    bytes: Arc::default(),
                    vended: None,
                    by_name: None,
                },
                path.into(),
                size,
                Some(65536),
            )
        };
        note_data_file(path, size);
        let mut reader = open();
        reader.read = Some(Box::new(Delayed(old)));
        let mut pending = reader.get_metadata(None);
        assert!(futures::poll!(&mut pending).is_pending());
        evict_file(path);
        note_data_file(path, size);
        assert!(open().get_metadata(None).await.is_err());
        io.new_output(path).unwrap().write(new).await.unwrap();
        note_data_file(path, size);
        let current = open().get_metadata(None).await.unwrap();
        let late = pending.await.unwrap();
        assert!(!Arc::ptr_eq(&late, &current));
        assert!(Arc::ptr_eq(
            &current,
            &open().get_metadata(None).await.unwrap()
        ));
        let batches = ParquetRecordBatchStreamBuilder::new(open())
            .await
            .unwrap()
            .build()
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(batches, vec![expected]);

        let writer = reading_for_write([path]);
        let mut during = open();
        drop(writer);
        assert!(!Arc::ptr_eq(
            &current,
            &during.get_metadata(None).await.unwrap()
        ));
        assert!(Arc::ptr_eq(
            &current,
            &open().get_metadata(None).await.unwrap()
        ));
        note_data_file(path, size + 1);
        note_data_file(path, size);
        let fresh = open().get_metadata(None).await.unwrap();
        assert!(!Arc::ptr_eq(&current, &fresh));
        evict_file(path);
    }

    fn schema() -> Schema {
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::optional(3, "tags", Type::Primitive(PrimitiveType::Binary)).into(),
            ])
            .build()
            .unwrap()
    }

    /// A filter over the scan's columns is moved onto the file's columns by
    /// name; one reading a column whose type differs is not used.
    #[test]
    fn filters_move_onto_the_file_columns_by_name() {
        use datafusion::arrow::datatypes::{Field, Schema as ArrowSchema};
        use datafusion::logical_expr::Operator;
        use datafusion::physical_expr::expressions::{BinaryExpr, lit as plit};
        let table: SchemaRef = Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let output: SchemaRef = Arc::new(ArrowSchema::new(vec![Field::new(
            "name",
            DataType::Utf8,
            true,
        )]));
        let on = || -> Arc<dyn PhysicalExpr> {
            Arc::new(BinaryExpr::new(
                Arc::new(Column::new("name", 0)),
                Operator::Eq,
                plit(ScalarValue::Utf8(Some("a".into()))),
            ))
        };
        let moved = over_table(&on(), &output, &table).expect("same type");
        let mut columns = vec![];
        let _ = moved.apply(|e| {
            if let Some(c) = e.downcast_ref::<Column>() {
                columns.push((c.name().to_owned(), c.index()));
            }
            Ok(TreeNodeRecursion::Continue)
        });
        assert_eq!(columns, vec![("name".to_owned(), 1)]);

        let viewed: SchemaRef = Arc::new(ArrowSchema::new(vec![Field::new(
            "name",
            DataType::Utf8View,
            true,
        )]));
        assert!(over_table(&on(), &viewed, &table).is_none());
    }

    #[test]
    fn only_stable_plain_columns_are_eligible() {
        let s = schema();
        assert!(eligible([&s], &s, &[1, 2], false, false));
        assert!(!eligible([&s], &s, &[1, 2], true, false), "name mapping");
        assert!(!eligible([&s], &s, &[1, 2], false, true), "row lineage");
        assert!(!eligible([&s], &s, &[1, 3], false, false), "binary column");
        assert!(
            !eligible([&s], &s, &[1, 2_147_483_646], false, false),
            "metadata column"
        );
        assert!(!eligible([&s], &s, &[], false, false));
    }

    fn evolved(fields: Vec<NestedField>) -> Schema {
        Schema::builder()
            .with_fields(fields.into_iter().map(Arc::new).collect::<Vec<_>>())
            .build()
            .unwrap()
    }

    /// An evolved table reads by name the columns evolution left alone.
    #[test]
    fn untouched_columns_of_an_evolved_table_are_eligible() {
        let long = || Type::Primitive(PrimitiveType::Long);
        let int = || Type::Primitive(PrimitiveType::Int);
        let string = || Type::Primitive(PrimitiveType::String);
        let first = evolved(vec![
            NestedField::required(1, "id", long()),
            NestedField::optional(2, "name", string()),
        ]);
        // Column 4 added later.
        let added = evolved(vec![
            NestedField::required(1, "id", long()),
            NestedField::optional(2, "name", string()),
            NestedField::optional(4, "score", int()),
        ]);
        let history = [&first, &added];
        assert!(eligible(history, &added, &[1, 2], false, false));
        assert!(
            !eligible(history, &added, &[1, 4], false, false),
            "older files lack the added column"
        );

        // Column 2 renamed.
        let renamed = evolved(vec![
            NestedField::required(1, "id", long()),
            NestedField::optional(2, "label", string()),
        ]);
        let history = [&first, &renamed];
        assert!(eligible(history, &renamed, &[1], false, false));
        assert!(!eligible(history, &renamed, &[2], false, false), "renamed");

        // Column 2 dropped, a new column 5 takes its name.
        let reused = evolved(vec![
            NestedField::required(1, "id", long()),
            NestedField::optional(5, "name", string()),
        ]);
        let history = [&first, &reused];
        assert!(eligible(history, &reused, &[1], false, false));
        assert!(
            !eligible(history, &reused, &[5], false, false),
            "older files hold another column under the name"
        );

        // Column 4 promoted from int to long.
        let promoted = evolved(vec![
            NestedField::required(1, "id", long()),
            NestedField::optional(2, "name", string()),
            NestedField::optional(4, "score", long()),
        ]);
        let history = [&first, &added, &promoted];
        assert!(
            !eligible(history, &promoted, &[4], false, false),
            "promoted"
        );
        assert!(eligible(history, &promoted, &[1, 2], false, false));

        // Made optional.
        let optional = evolved(vec![
            NestedField::optional(1, "id", long()),
            NestedField::optional(2, "name", string()),
        ]);
        let history = [&first, &optional];
        assert!(!eligible(history, &optional, &[1], false, false));
        assert!(eligible(history, &optional, &[2], false, false));
    }

    /// With the decoded cache, every column an evolved table has is found
    /// by field id: added, renamed, promoted, reused names and columns made
    /// optional. A narrowing or an unrelated type change is not.
    #[test]
    fn evolved_columns_are_mapped_by_id() {
        let long = || Type::Primitive(PrimitiveType::Long);
        let int = || Type::Primitive(PrimitiveType::Int);
        let string = || Type::Primitive(PrimitiveType::String);
        let decimal =
            |precision, scale| Type::Primitive(PrimitiveType::Decimal { precision, scale });
        let first = evolved(vec![
            NestedField::required(1, "id", long()),
            NestedField::optional(2, "name", string()),
            NestedField::optional(3, "score", int()),
            NestedField::optional(6, "price", decimal(9, 2)),
        ]);
        let now = evolved(vec![
            NestedField::optional(1, "id", long()),
            NestedField::optional(2, "label", string()),
            NestedField::optional(3, "score", long()),
            NestedField::optional(5, "name", string()),
            NestedField::optional(6, "price", decimal(12, 2)),
            NestedField::optional(7, "tier", string())
                .with_initial_default(iceberg::spec::Literal::string("basic")),
        ]);
        let history = [&first, &now];
        assert!(mapped_by_id(
            history,
            &now,
            &[1, 2, 3, 5, 6, 7],
            &[],
            false,
            false
        ));
        assert!(
            !mapped_by_id(history, &now, &[1], &[], true, false),
            "name mapping"
        );
        assert!(
            !mapped_by_id(history, &now, &[1], &[], false, true),
            "row lineage"
        );
        assert!(!mapped_by_id(history, &now, &[], &[], false, false));

        let narrowed = evolved(vec![NestedField::optional(3, "score", int())]);
        let wide = evolved(vec![NestedField::optional(3, "score", long())]);
        assert!(!mapped_by_id(
            [&wide, &narrowed],
            &narrowed,
            &[3],
            &[],
            false,
            false
        ));
        let rescaled = evolved(vec![NestedField::optional(6, "price", decimal(12, 3))]);
        assert!(!mapped_by_id(
            [&first, &rescaled],
            &rescaled,
            &[6],
            &[],
            false,
            false
        ));
        let retyped = evolved(vec![NestedField::optional(2, "name", long())]);
        assert!(!mapped_by_id(
            [&first, &retyped],
            &retyped,
            &[2],
            &[],
            false,
            false
        ));
        // tier is missing from the first files: as an identity partition
        // source its value would come from their partition data.
        assert!(!mapped_by_id(history, &now, &[1, 7], &[7], false, false));
        assert!(mapped_by_id(history, &now, &[1, 7], &[1], false, false));
    }

    #[test]
    fn only_equalities_filter_rows_in_the_reader() {
        let id = Reference::new("id");
        let range = id.clone().greater_than(Datum::long(5));
        let point = Reference::new("name").equal_to(Datum::string("a"));
        assert!(!selective(&range));
        assert!(selective(&point));
        assert!(selective(&range.clone().and(point.clone())));
        assert!(!selective(&range.or(point)));
    }

    #[test]
    fn predicates_become_expressions_over_the_columns() {
        let arrow: SchemaRef = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema()).unwrap());
        let p = Reference::new("id")
            .greater_than(Datum::long(5))
            .and(Reference::new("name").is_in([Datum::string("a"), Datum::string("b")]));
        let (e, exact) = to_expr(&p, &arrow).unwrap();
        assert!(exact);
        let text = e.to_string();
        assert!(text.contains("id > Int64(5)"), "{text}");
        assert!(text.contains("IN"), "{text}");
        // A part it cannot express widens a conjunction, and makes a
        // negation unusable.
        let unknown = Reference::new("name").starts_with(Datum::string("x"));
        let (e, exact) = to_expr(
            &Reference::new("id")
                .less_than(Datum::long(9))
                .and(unknown.clone()),
            &arrow,
        )
        .unwrap();
        assert!(!exact);
        assert_eq!(e.to_string(), "id < Int64(9)");
        assert!(
            to_expr(
                &!(Reference::new("id").less_than(Datum::long(9)).and(unknown)),
                &arrow
            )
            .is_none()
        );
    }

    #[test]
    fn nearby_ranges_are_merged() {
        assert_eq!(merge(&[0..10, 20..30]), vec![0..30]);
        assert_eq!(
            merge(&[5_000_000..5_000_010, 0..10]),
            vec![0..10, 5_000_000..5_000_010]
        );
    }
}
