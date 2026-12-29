//! Auto Loader: `COPY INTO` with schema inference and evolution
//! (grammar/pipelines.md §2, "Auto Loader options").
//!
//! - **On with `SCHEMA_EVOLUTION_MODE`.** The mode turns the load into an
//!   Auto Loader load: the files' columns go to the table's by name,
//!   ignoring case, and the options below apply. Without it they are
//!   `LAKESPACE_INVALID_PROPERTY`.
//! - **Inference.** A table that does not exist is created from up to
//!   [`SAMPLE_FILES`] of the files the load would read, oldest first, the
//!   columns in the order the files first give them. CSV and JSON columns
//!   are `VARCHAR` unless `INFER_COLUMN_TYPES = TRUE`; Parquet columns keep
//!   their types. `SCHEMA_HINTS = 'name TYPE, ...'` sets the type of a
//!   column, or adds it when no file has it. Creating needs `CREATE` on the
//!   schema, and the creating role owns the table.
//! - **New columns.** A file column the table lacks: `ADD_NEW_COLUMNS`
//!   adds it to the table (nullable, its type as inference gives it) and
//!   loads the file in the same statement; `RESCUE` keeps its value in the
//!   rescued data column; `FAIL_ON_NEW_COLUMNS` fails the file (under
//!   `ON_ERROR`); `NONE` leaves it out.
//! - **Rescued data.** With `ADD_NEW_COLUMNS` and `RESCUE`, and with any
//!   mode that names `RESCUED_DATA_COLUMN`, the table has a `VARCHAR`
//!   column (`_rescued_data` unless named) that keeps, as one JSON object
//!   per row, the values that did not fit: a value that does not cast to
//!   its column and a column the table does not take, with the file's path
//!   under `_file_path`. A row with nothing to rescue has `NULL` there.
//! - **File metadata.** `INCLUDE_METADATA = TRUE` fills `_file_path` (the
//!   path below the stage) and `_file_modified` (`TIMESTAMPTZ`).
//! - **Columns LakeSpace fills.** A rescued data or metadata column the
//!   table lacks is added to it, as are new columns, which needs `ALTER` on
//!   the table (or its ownership). A column never changes type and is never
//!   dropped.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, StringArray};
use arrow::datatypes::{DataType, Field};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::common::{ScalarValue, TableReference};
use datafusion::logical_expr::{
    ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    TryCast, Volatility, col, lit,
};
use datafusion::prelude::DataFrame;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::ast::{Property, PropertyValue};
use crate::dialect::LakeSpaceDialect;
use crate::error::{ErrorCode, LakeSpaceError, Result};
use crate::types::LakeSpaceType;

use super::ddl::NewColumn;
use super::dml::InsertColumn;
use super::engine_error;
use super::stages::{FormatType, StagedFile};

/// The most files a table's columns are inferred from.
pub const SAMPLE_FILES: usize = 100;

/// The rescued data column unless `RESCUED_DATA_COLUMN` names another.
pub const RESCUED: &str = "_rescued_data";

/// The column `INCLUDE_METADATA` fills with the file's path.
pub const FILE_PATH: &str = "_file_path";

/// The column `INCLUDE_METADATA` fills with the file's last modification.
pub const FILE_MODIFIED: &str = "_file_modified";

/// What a load does with a file column the table does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Evolution {
    AddNewColumns,
    /// `ADD_NEW_COLUMNS`, and a column whose files give a wider type it
    /// can be promoted to in place takes that type.
    AddNewColumnsWithTypeWidening,
    Rescue,
    FailOnNewColumns,
    None,
}

impl Evolution {
    pub fn as_str(self) -> &'static str {
        match self {
            Evolution::AddNewColumns => "ADD_NEW_COLUMNS",
            Evolution::AddNewColumnsWithTypeWidening => "ADD_NEW_COLUMNS_WITH_TYPE_WIDENING",
            Evolution::Rescue => "RESCUE",
            Evolution::FailOnNewColumns => "FAIL_ON_NEW_COLUMNS",
            Evolution::None => "NONE",
        }
    }

    /// Whether the mode adds the file columns a table lacks.
    pub fn adds_columns(self) -> bool {
        matches!(
            self,
            Evolution::AddNewColumns | Evolution::AddNewColumnsWithTypeWidening
        )
    }
}

/// The Auto Loader options of one `COPY INTO`.
#[derive(Debug, Clone, PartialEq)]
pub struct AutoLoad {
    pub mode: Evolution,
    /// `SCHEMA_HINTS`, in order.
    pub hints: Vec<(String, LakeSpaceType)>,
    pub infer_types: bool,
    /// The rescued data column, when the load keeps one.
    pub rescued: Option<String>,
    pub include_metadata: bool,
    /// `PARTITION_COLUMNS`: the Hive-style folder names (`name=value`) the
    /// load fills from each file's path, besides those the table has.
    pub partition_columns: Vec<String>,
}

/// The Auto Loader options as the properties give them.
#[derive(Debug, Default)]
pub(super) struct AutoOptions {
    mode: Option<Evolution>,
    hints: Option<Vec<(String, LakeSpaceType)>>,
    infer_types: Option<bool>,
    rescued: Option<String>,
    include_metadata: Option<bool>,
    partition_columns: Option<Vec<String>>,
}

fn invalid(message: impl Into<String>) -> LakeSpaceError {
    LakeSpaceError::new(ErrorCode::InvalidProperty, message)
}

impl AutoOptions {
    /// Takes `p` when it is an Auto Loader option.
    pub(super) fn take(&mut self, p: &Property) -> Result<bool> {
        match (p.key.as_str(), &p.value) {
            ("SCHEMA_EVOLUTION_MODE", PropertyValue::Name(n)) => {
                self.mode = Some(match n.to_string().to_ascii_uppercase().as_str() {
                    "ADD_NEW_COLUMNS" => Evolution::AddNewColumns,
                    "ADD_NEW_COLUMNS_WITH_TYPE_WIDENING" => {
                        Evolution::AddNewColumnsWithTypeWidening
                    }
                    "RESCUE" => Evolution::Rescue,
                    "FAIL_ON_NEW_COLUMNS" => Evolution::FailOnNewColumns,
                    "NONE" => Evolution::None,
                    other => {
                        return Err(invalid(format!(
                            "SCHEMA_EVOLUTION_MODE is ADD_NEW_COLUMNS, \
                             ADD_NEW_COLUMNS_WITH_TYPE_WIDENING, RESCUE, \
                             FAIL_ON_NEW_COLUMNS or NONE, not {other}"
                        )));
                    }
                });
            }
            ("SCHEMA_HINTS", PropertyValue::String(s)) => self.hints = Some(parse_hints(s)?),
            ("INFER_COLUMN_TYPES", PropertyValue::Boolean(b)) => self.infer_types = Some(*b),
            ("RESCUED_DATA_COLUMN", PropertyValue::Name(n)) => {
                let [part] = n.0.as_slice() else {
                    return Err(invalid("RESCUED_DATA_COLUMN names one column"));
                };
                let ident = part
                    .as_ident()
                    .ok_or_else(|| invalid("RESCUED_DATA_COLUMN names one column"))?;
                self.rescued = Some(ident.value.clone());
            }
            ("INCLUDE_METADATA", PropertyValue::Boolean(b)) => self.include_metadata = Some(*b),
            ("PARTITION_COLUMNS", PropertyValue::List(items)) => {
                let mut names: Vec<String> = vec![];
                for item in items {
                    let PropertyValue::String(name) = item else {
                        return Err(invalid("PARTITION_COLUMNS is a list of column names"));
                    };
                    let name = name.trim();
                    if name.is_empty() || name.contains(['=', '/']) {
                        return Err(invalid(format!(
                            "PARTITION_COLUMNS names a folder key, not '{name}'"
                        )));
                    }
                    if names.iter().any(|n| n.eq_ignore_ascii_case(name)) {
                        return Err(LakeSpaceError::new(
                            ErrorCode::PropertyConflict,
                            format!("PARTITION_COLUMNS names {name} twice"),
                        ));
                    }
                    names.push(name.to_owned());
                }
                self.partition_columns = Some(names);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    /// The load's Auto Loader options; `None` without
    /// `SCHEMA_EVOLUTION_MODE`.
    pub(super) fn finish(self) -> Result<Option<AutoLoad>> {
        let Some(mode) = self.mode else {
            for (given, key) in [
                (self.hints.is_some(), "SCHEMA_HINTS"),
                (self.infer_types.is_some(), "INFER_COLUMN_TYPES"),
                (self.rescued.is_some(), "RESCUED_DATA_COLUMN"),
                (self.include_metadata.is_some(), "INCLUDE_METADATA"),
                (self.partition_columns.is_some(), "PARTITION_COLUMNS"),
            ] {
                if given {
                    return Err(invalid(format!("{key} needs SCHEMA_EVOLUTION_MODE"))
                        .with_hint("add SCHEMA_EVOLUTION_MODE = ADD_NEW_COLUMNS"));
                }
            }
            return Ok(None);
        };
        let include_metadata = self.include_metadata.unwrap_or(false);
        let rescued = match (self.rescued, mode) {
            (Some(name), _) => Some(name),
            (
                None,
                Evolution::AddNewColumns
                | Evolution::AddNewColumnsWithTypeWidening
                | Evolution::Rescue,
            ) => Some(RESCUED.to_owned()),
            (None, Evolution::FailOnNewColumns | Evolution::None) => None,
        };
        if let Some(r) = &rescued
            && include_metadata
            && [FILE_PATH, FILE_MODIFIED]
                .iter()
                .any(|m| m.eq_ignore_ascii_case(r))
        {
            return Err(invalid(format!(
                "RESCUED_DATA_COLUMN cannot be {r}: INCLUDE_METADATA fills it"
            )));
        }
        let hints = self.hints.unwrap_or_default();
        let partition_columns = self.partition_columns.unwrap_or_default();
        if let Some(p) = partition_columns.iter().find(|p| {
            rescued
                .as_deref()
                .is_some_and(|r| r.eq_ignore_ascii_case(p))
                || (include_metadata
                    && [FILE_PATH, FILE_MODIFIED]
                        .iter()
                        .any(|m| m.eq_ignore_ascii_case(p)))
        }) {
            return Err(invalid(format!(
                "PARTITION_COLUMNS cannot name {p}: the load fills it"
            )));
        }
        if let Some(r) = &rescued
            && hints.iter().any(|(h, _)| h.eq_ignore_ascii_case(r))
        {
            return Err(invalid(format!(
                "SCHEMA_HINTS cannot type the rescued data column {r}"
            )));
        }
        Ok(Some(AutoLoad {
            mode,
            hints,
            infer_types: self.infer_types.unwrap_or(false),
            rescued,
            include_metadata,
            partition_columns,
        }))
    }
}

/// `name TYPE, name TYPE, ...`.
fn parse_hints(text: &str) -> Result<Vec<(String, LakeSpaceType)>> {
    let bad = || {
        invalid("SCHEMA_HINTS is a list of columns and types, such as 'id BIGINT, ts TIMESTAMP'")
    };
    let dialect = LakeSpaceDialect::new();
    let mut parser = Parser::new(&dialect)
        .try_with_sql(text)
        .map_err(|_| bad())?;
    let mut hints: Vec<(String, LakeSpaceType)> = vec![];
    loop {
        let name = parser.parse_identifier().map_err(|_| bad())?;
        let t = crate::types::parse_type(&mut parser).map_err(|e| match e.code {
            ErrorCode::SyntaxError => {
                bad().with_hint(format!("column {}: {}", name.value, e.message))
            }
            _ => e,
        })?;
        super::ddl::storable(&t)?;
        if hints
            .iter()
            .any(|(h, _)| h.eq_ignore_ascii_case(&name.value))
        {
            return Err(LakeSpaceError::new(
                ErrorCode::PropertyConflict,
                format!("SCHEMA_HINTS names column {} twice", name.value),
            ));
        }
        hints.push((name.value, t));
        match parser.next_token().token {
            Token::Comma => continue,
            Token::EOF => break,
            _ => return Err(bad()),
        }
    }
    Ok(hints)
}

impl AutoLoad {
    /// Whether `name` is a column the load fills itself.
    pub fn reserved(&self, name: &str) -> bool {
        self.rescued
            .as_deref()
            .is_some_and(|r| r.eq_ignore_ascii_case(name))
            || (self.include_metadata
                && [FILE_PATH, FILE_MODIFIED]
                    .iter()
                    .any(|m| m.eq_ignore_ascii_case(name)))
    }

    fn hint(&self, name: &str) -> Option<&LakeSpaceType> {
        self.hints
            .iter()
            .find(|(h, _)| h.eq_ignore_ascii_case(name))
            .map(|(_, t)| t)
    }

    /// The table type of a file column: its hint, else what inference
    /// gives it.
    pub fn column_type(&self, field: &Field, format: FormatType) -> LakeSpaceType {
        if let Some(t) = self.hint(field.name()) {
            return t.clone();
        }
        if !self.infer_types && matches!(format, FormatType::Csv | FormatType::Json) {
            return LakeSpaceType::Varchar(None);
        }
        inferred_type(field)
    }

    /// The columns LakeSpace fills itself, which the table must have.
    pub fn filled_columns(&self) -> Vec<NewColumn> {
        let mut out = vec![];
        if let Some(r) = &self.rescued {
            out.push(new_column(r, LakeSpaceType::Varchar(None)));
        }
        if self.include_metadata {
            out.push(new_column(FILE_PATH, LakeSpaceType::Varchar(None)));
            out.push(new_column(
                FILE_MODIFIED,
                LakeSpaceType::TimestampTz { nanos: false },
            ));
        }
        out
    }

    /// A new table's columns from the sampled files' columns (in the order
    /// the files first give them), the hints and the columns LakeSpace
    /// fills.
    pub fn table_columns(
        &self,
        files: &[Vec<Field>],
        format: FormatType,
    ) -> Result<Vec<NewColumn>> {
        let mut columns: Vec<NewColumn> = vec![];
        for field in files.iter().flatten() {
            if self.reserved(field.name())
                || columns
                    .iter()
                    .any(|c| c.name.eq_ignore_ascii_case(field.name()))
            {
                continue;
            }
            columns.push(new_column(field.name(), self.column_type(field, format)));
        }
        for (name, t) in &self.hints {
            if !columns.iter().any(|c| c.name.eq_ignore_ascii_case(name)) {
                columns.push(new_column(name, t.clone()));
            }
        }
        if columns.is_empty() {
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectNotFound,
                "no file to infer the table's columns from",
            )
            .with_hint(
                "put a file in the stage folder, give SCHEMA_HINTS, or create the table first",
            ));
        }
        columns.extend(self.filled_columns());
        super::ddl::distinct_columns(&columns)?;
        Ok(columns)
    }

    /// The file columns, of `fields`, that the table lacks: by name,
    /// ignoring case, leaving out the ones LakeSpace fills.
    pub fn new_columns<'a>(&self, fields: &'a [Field], target: &[InsertColumn]) -> Vec<&'a Field> {
        fields
            .iter()
            .filter(|f| {
                !self.reserved(f.name())
                    && !target.iter().any(|t| t.name.eq_ignore_ascii_case(f.name()))
            })
            .collect()
    }

    /// A file's plan shaped for the table, and the target column of each of
    /// its columns. A file column goes to the table column of its name; a
    /// value that does not cast to it, and (unless the mode adds or fails
    /// on them) a column the table lacks, go to the rescued data column
    /// when the table keeps one. `INCLUDE_METADATA` fills the file's path
    /// and modification time.
    pub(super) fn file_plan(
        &self,
        df: DataFrame,
        target: &[InsertColumn],
        file: &StagedFile,
    ) -> Result<(LogicalPlan, Vec<usize>)> {
        let slot_of = |name: &str| {
            target
                .iter()
                .position(|t| t.name.eq_ignore_ascii_case(name))
        };
        let rescued = self.rescued.as_deref().and_then(slot_of);
        let mut exprs: Vec<Expr> = vec![];
        let mut slots: Vec<usize> = vec![];
        // The rescue arguments: per value, the value and whether it is kept.
        let mut kept_names: Vec<String> = vec![];
        let mut kept: Vec<Expr> = vec![];
        let fields: Vec<Field> = df
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        for field in &fields {
            let value = col(datafusion::common::Column::from_name(field.name().clone()));
            if self.reserved(field.name()) {
                continue;
            }
            match slot_of(field.name()) {
                Some(slot) => {
                    if slots.contains(&slot) {
                        return Err(LakeSpaceError::new(
                            ErrorCode::AmbiguousName,
                            format!("file {} has column {} twice", file.path, field.name()),
                        ));
                    }
                    let t = &target[slot];
                    let same = t.data_type == *field.data_type()
                        || (is_text(&t.data_type) && is_text(field.data_type()));
                    let out = match rescued {
                        Some(_) if t.extension.is_empty() && !same => {
                            let cast = Expr::TryCast(TryCast::new(
                                Box::new(value.clone()),
                                t.data_type.clone(),
                            ));
                            kept_names.push(field.name().clone());
                            kept.push(value.clone());
                            kept.push(value.clone().is_not_null().and(cast.clone().is_null()));
                            cast
                        }
                        _ => value,
                    };
                    exprs.push(out.alias(format!("lakespace$c{slot}")));
                    slots.push(slot);
                }
                None if rescued.is_some() => {
                    kept_names.push(field.name().clone());
                    kept.push(value.clone());
                    kept.push(value.is_not_null());
                }
                None => {}
            }
        }
        if let Some(slot) = rescued {
            let json = if kept.is_empty() {
                lit(ScalarValue::Utf8(None))
            } else {
                let udf = ScalarUDF::new_from_impl(Rescue {
                    names: kept_names,
                    signature: Signature::variadic_any(Volatility::Immutable),
                });
                let mut args = vec![lit(file.path.clone())];
                args.extend(kept);
                udf.call(args)
            };
            exprs.push(json.alias(format!("lakespace$c{slot}")));
            slots.push(slot);
        }
        if self.include_metadata {
            let filled = [
                (FILE_PATH, lit(file.path.clone())),
                (
                    FILE_MODIFIED,
                    lit(ScalarValue::TimestampMicrosecond(
                        file.last_modified.and_then(|m| {
                            m.duration_since(std::time::UNIX_EPOCH)
                                .ok()
                                .and_then(|d| i64::try_from(d.as_micros()).ok())
                        }),
                        Some("UTC".into()),
                    )),
                ),
            ];
            for (name, value) in filled {
                if let Some(slot) = slot_of(name) {
                    exprs.push(value.alias(format!("lakespace$c{slot}")));
                    slots.push(slot);
                }
            }
        }
        if slots.is_empty() {
            return Err(LakeSpaceError::new(
                ErrorCode::ColumnNotFound,
                format!("file {} has no column of the table", file.path),
            ));
        }
        let df = df.select(exprs).map_err(engine_error)?;
        Ok((df.into_unoptimized_plan(), slots))
    }
}

impl AutoLoad {
    /// Whether the files give their columns' types (Parquet, or JSON with
    /// `INFER_COLUMN_TYPES`), so a wider one can widen a column.
    pub fn types_given(&self, format: FormatType) -> bool {
        format == FormatType::Parquet || (format == FormatType::Json && self.infer_types)
    }

    /// Whether the load fills the folder key `key` from the files' paths:
    /// a key `PARTITION_COLUMNS` names, or one the table has a column of
    /// (`creating`: every key, for a table made from the files).
    pub fn fills_partition(&self, key: &str, target: &[InsertColumn], creating: bool) -> bool {
        !self.reserved(key)
            && (creating && self.partition_columns.is_empty()
                || self
                    .partition_columns
                    .iter()
                    .any(|p| p.eq_ignore_ascii_case(key))
                || (!creating && target.iter().any(|t| t.name.eq_ignore_ascii_case(key))))
    }

    /// `df` with the Hive-style folder values of `file`'s path below `base`
    /// (`name=value`) the load fills as columns, after the file's own
    /// columns; a column the file has keeps the file's value. With `typed`,
    /// a value that reads as a whole number is a `BIGINT` and one that
    /// reads as a date a `DATE`, for inference; otherwise values are text.
    pub(super) fn with_partitions(
        &self,
        df: DataFrame,
        file: &StagedFile,
        base: Option<&str>,
        typed: bool,
        fills: impl Fn(&str) -> bool,
    ) -> Result<DataFrame> {
        let mut df = df;
        for (key, value) in partition_values(&file.path, base) {
            if !fills(&key)
                || df
                    .schema()
                    .fields()
                    .iter()
                    .any(|f| f.name().eq_ignore_ascii_case(&key))
            {
                continue;
            }
            let value = match value {
                None => lit(ScalarValue::Utf8(None)),
                Some(v) if typed => typed_value(&v),
                Some(v) => lit(v),
            };
            df = df.with_column(&key, value).map_err(engine_error)?;
        }
        Ok(df)
    }
}

/// The Hive-style folders (`name=value`) of `path` below `base`, outermost
/// first; a value that is empty or `__HIVE_DEFAULT_PARTITION__` is `NULL`.
/// Names and values are percent-decoded.
pub fn partition_values(path: &str, base: Option<&str>) -> Vec<(String, Option<String>)> {
    let below = base
        .and_then(|b| path.strip_prefix(b.trim_end_matches('/')))
        .map(|rest| rest.trim_start_matches('/'))
        .unwrap_or(path);
    let mut folders: Vec<&str> = below.split('/').collect();
    folders.pop(); // the file's own name
    let mut out: Vec<(String, Option<String>)> = vec![];
    for folder in folders {
        let Some((key, value)) = folder.split_once('=') else {
            continue;
        };
        let key = percent_decoded(key);
        if key.is_empty() || out.iter().any(|(k, _)| k.eq_ignore_ascii_case(&key)) {
            continue;
        }
        let value = percent_decoded(value);
        let value = (!value.is_empty() && value != "__HIVE_DEFAULT_PARTITION__").then_some(value);
        out.push((key, value));
    }
    out
}

fn percent_decoded(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(b) = u8::from_str_radix(hex, 16)
        {
            out.push(b);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| text.to_owned())
}

/// A folder value as inference types it.
fn typed_value(value: &str) -> Expr {
    if let Ok(n) = value.parse::<i64>() {
        return lit(n);
    }
    if let Ok(d) = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap_or_default();
        if let Ok(days) = i32::try_from((d - epoch).num_days()) {
            return lit(ScalarValue::Date32(Some(days)));
        }
    }
    lit(value.to_owned())
}

/// A nullable column without a default.
pub fn new_column(name: &str, data_type: LakeSpaceType) -> NewColumn {
    NewColumn {
        name: name.to_owned(),
        data_type,
        nullable: true,
        comment: None,
        default: None,
    }
}

fn is_text(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

/// The table type of a file column whose type the file gives: its LakeSpace
/// type, widened to one a table stores, else `VARCHAR`.
pub fn inferred_type(field: &Field) -> LakeSpaceType {
    use arrow::datatypes::TimeUnit;
    let widened = match field.data_type() {
        DataType::Int8 => Some(LakeSpaceType::SmallInt),
        DataType::UInt8 | DataType::UInt16 => Some(LakeSpaceType::Int),
        DataType::UInt32 => Some(LakeSpaceType::BigInt),
        DataType::UInt64 => Some(LakeSpaceType::Decimal {
            precision: 20,
            scale: 0,
        }),
        DataType::Float16 => Some(LakeSpaceType::Real),
        DataType::Date64 => Some(LakeSpaceType::Timestamp { nanos: false }),
        DataType::Timestamp(TimeUnit::Second | TimeUnit::Millisecond, zone) => Some(match zone {
            None => LakeSpaceType::Timestamp { nanos: false },
            Some(_) => LakeSpaceType::TimestampTz { nanos: false },
        }),
        _ => None,
    };
    widened
        .or_else(|| super::types::lakespace_type(field))
        .filter(|t| super::ddl::storable(t).is_ok())
        .unwrap_or(LakeSpaceType::Varchar(None))
}

/// The rescued data of each row: a JSON object of the values kept, with
/// the file's path, or `NULL` when nothing is kept. Its arguments are the
/// path, then per value the value and whether it is kept.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Rescue {
    names: Vec<String>,
    signature: Signature,
}

impl ScalarUDFImpl for Rescue {
    fn name(&self) -> &str {
        "lakespace$rescued_data"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(
        &self,
        args: ScalarFunctionArgs,
    ) -> datafusion::error::Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<datafusion::error::Result<Vec<ArrayRef>>>()?;
        let Some((path, values)) = arrays.split_first() else {
            return Ok(ColumnarValue::Scalar(ScalarValue::Utf8(None)));
        };
        let path = arrow::compute::cast(path, &DataType::Utf8)?;
        let path = path.as_string::<i32>();
        let options = FormatOptions::default();
        let pairs: Vec<(&ArrayRef, &arrow::array::BooleanArray, ArrayFormatter)> = values
            .chunks(2)
            .map(|pair| {
                let flag = pair[1].as_boolean();
                ArrayFormatter::try_new(pair[0].as_ref(), &options).map(|f| (&pair[0], flag, f))
            })
            .collect::<std::result::Result<_, _>>()?;
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let mut object = serde_json::Map::new();
            for ((value, flag, formatter), name) in pairs.iter().zip(&self.names) {
                if flag.is_null(row) || !flag.value(row) || value.is_null(row) {
                    continue;
                }
                let text = formatter.value(row).to_string();
                object.insert(name.clone(), json_value(value.data_type(), text));
            }
            out.push((!object.is_empty()).then(|| {
                object.insert(
                    FILE_PATH.to_owned(),
                    serde_json::Value::String(path.value(row).to_owned()),
                );
                serde_json::Value::Object(object).to_string()
            }));
        }
        Ok(ColumnarValue::Array(Arc::new(StringArray::from(out))))
    }
}

/// A value as JSON: numbers and booleans as themselves, anything else as
/// its text.
fn json_value(t: &DataType, text: String) -> serde_json::Value {
    if (t.is_numeric() || *t == DataType::Boolean)
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(&text)
        && (v.is_number() || v.is_boolean())
    {
        return v;
    }
    serde_json::Value::String(text)
}

/// The reference a pipe or a load names its new table by, for messages.
pub fn created_notice(table: &TableReference, columns: usize) -> String {
    format!("table {table} was created with {columns} columns inferred from the files")
}
