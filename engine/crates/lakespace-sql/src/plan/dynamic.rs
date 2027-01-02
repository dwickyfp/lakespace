//! SQL admission for native dynamic tables.
use super::{LakeSpaceSession, ddl, policy, views};
use crate::ast::{Create, CreateBody, Duration, DurationUnit, Property, PropertyValue};
use crate::error::{ErrorCode, LakeSpaceError, Result};
use datafusion::common::TableReference;
use std::collections::BTreeMap;
use std::time::SystemTime;

pub struct DynamicDefinition {
    pub table: ddl::NewTable,
    pub query: String,
    pub sources: BTreeMap<String, TableReference>,
    pub owner: String,
    pub role: String,
    pub purpose: Option<String>,
    pub lag: Option<i64>,
    pub mode: String,
    pub initialize: String,
    /// Set for a stream pipeline (pipelines.md §7).
    pub pipeline: Option<PipelineOptions>,
}

/// The options of a stream pipeline, kept with its dynamic-table record.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PipelineOptions {
    /// New query output columns are added to the target (`SCHEMA_EVOLUTION = ON`).
    pub schema_evolution: bool,
    /// The pipeline compacts its own target (`AUTO_COMPACT = ON`).
    pub auto_compact: bool,
    /// Commits between automatic compactions (`COMPACT_EVERY`).
    pub compact_every: i64,
    /// Seconds between checks of the sources (`CHECK_INTERVAL`).
    pub check_interval: i64,
    /// The declared `PRIMARY KEY` output columns, in order.
    pub primary_key: Vec<String>,
    /// The `EXPECT` conditions, in order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expectations: Vec<ExpectationSpec>,
    /// `APPLY CHANGES`: the target folds the query's change rows by key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<super::changes::ChangesSpec>,
}

/// One recorded `EXPECT` of a stream pipeline: its name, its condition as
/// LakeSpace SQL over the result columns, and `keep`, `drop` or `fail`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExpectationSpec {
    pub name: String,
    pub condition: String,
    pub action: String,
    /// For `quarantine`, the table (database.schema.table) failing rows go to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quarantine: Option<String>,
}

/// The table a row condition (an `EXPECT` condition, an `APPLY AS DELETE`
/// condition) reads: the rows it is checked against, and nothing else.
pub const ROWS: &str = "lakespace_rows";

/// `condition` (LakeSpace SQL) as a `BOOLEAN` expression over rows of
/// `rows`, whose columns it names as `ROWS.<column>`, with the schema it is
/// planned against. It reads no table: the session that plans it holds only
/// an empty one of `rows`.
pub async fn row_condition(
    condition: &str,
    rows: &arrow::datatypes::SchemaRef,
) -> Result<(
    datafusion::logical_expr::Expr,
    datafusion::common::DFSchemaRef,
)> {
    use datafusion::logical_expr::{ExprSchemable, LogicalPlan};
    let session = LakeSpaceSession::new();
    session
        .context()
        .register_table(
            ROWS,
            std::sync::Arc::new(datafusion::catalog::empty::EmptyTable::new(rows.clone())),
        )
        .map_err(super::engine_error)?;
    let statement = crate::parse(&format!("SELECT ({condition}) FROM {ROWS}"))?
        .pop()
        .ok_or_else(|| LakeSpaceError::new(ErrorCode::SyntaxError, "an empty condition"))?;
    crate::validate(&statement, &crate::ValidationContext::default())?;
    let plan = session.plan(&statement).await?;
    let LogicalPlan::Projection(projection) = &plan else {
        return Err(LakeSpaceError::new(
            ErrorCode::SyntaxError,
            "it is not one condition",
        ));
    };
    let ([expr], LogicalPlan::TableScan(_)) =
        (projection.expr.as_slice(), projection.input.as_ref())
    else {
        return Err(LakeSpaceError::new(
            ErrorCode::FeatureUnsupported,
            "it reads more than the result row",
        ));
    };
    let schema = projection.input.schema().clone();
    let expr = expr.clone().unalias();
    let ty = expr.get_type(&schema).map_err(super::engine_error)?;
    if ty != arrow::datatypes::DataType::Boolean {
        return Err(LakeSpaceError::new(
            ErrorCode::TypeMismatch,
            format!("it is {ty}, not BOOLEAN"),
        ));
    }
    Ok((expr, schema))
}

/// The commits between compactions without `COMPACT_EVERY`.
pub const DEFAULT_COMPACT_EVERY: i64 = 32;

fn on_off(value: &PropertyValue, key: &str) -> Result<bool> {
    match value {
        PropertyValue::Name(v) if v.to_string().eq_ignore_ascii_case("ON") => Ok(true),
        PropertyValue::Name(v) if v.to_string().eq_ignore_ascii_case("OFF") => Ok(false),
        _ => Err(LakeSpaceError::new(
            ErrorCode::InvalidProperty,
            format!("{} takes ON or OFF", key.to_lowercase()),
        )),
    }
}

fn seconds(d: &Duration, key: &str) -> Result<i64> {
    let scale = match d.unit {
        DurationUnit::Second => 1,
        DurationUnit::Minute => 60,
        DurationUnit::Hour => 3600,
        DurationUnit::Day => 86400,
    };
    d.amount
        .checked_mul(scale)
        .and_then(|s| i64::try_from(s).ok())
        .filter(|s| *s > 0 && !d.negative)
        .ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::InvalidProperty,
                format!("{key} must be a positive duration"),
            )
        })
}

impl PipelineOptions {
    /// Applies `SET` properties of `ALTER STREAM PIPELINE` or `CREATE`.
    pub fn apply(&mut self, properties: &[Property]) -> Result<Vec<Property>> {
        let mut rest = vec![];
        for property in properties {
            match (property.key.as_str(), &property.value) {
                ("SCHEMA_EVOLUTION", v) => self.schema_evolution = on_off(v, &property.key)?,
                ("AUTO_COMPACT", v) => self.auto_compact = on_off(v, &property.key)?,
                ("COMPACT_EVERY", PropertyValue::Number(n)) => {
                    self.compact_every = n.parse().ok().filter(|n| *n > 0).ok_or_else(|| {
                        LakeSpaceError::new(
                            ErrorCode::InvalidProperty,
                            "COMPACT_EVERY must be a positive number of commits",
                        )
                    })?
                }
                ("CHECK_INTERVAL", PropertyValue::Duration(d)) => {
                    self.check_interval = seconds(d, "CHECK_INTERVAL")?
                }
                _ => rest.push(property.clone()),
            }
        }
        if self.schema_evolution && self.changes.is_some() {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "SCHEMA_EVOLUTION is not supported on an APPLY CHANGES stream pipeline",
            )
            .with_hint("list the columns the target keeps in its query"));
        }
        Ok(rest)
    }
}

impl LakeSpaceSession {
    /// Declares refresh columns after LakeSpace applies its type rules, including integer SUM widening.
    pub fn dynamic_output_fields(
        &self,
        plan: &datafusion::logical_expr::LogicalPlan,
    ) -> Result<arrow::datatypes::Fields> {
        let state = self.context().state();
        let analyzed = state
            .analyzer()
            .execute_and_check(plan.clone(), state.config_options(), |_, _| {})
            .map_err(super::engine_error)?;
        Ok(analyzed.schema().fields().clone())
    }

    /// A refresh's owner role may insert into `table` (a quarantine table).
    pub async fn authorize_refresh_insert(&self, table: &TableReference) -> Result<()> {
        self.refresh_context()?;
        self.authorize(
            policy::Privilege::Insert,
            &policy::Securable::Table(table.clone()),
        )
        .await
    }

    pub async fn authorize_refresh_owner(&self, target: &TableReference) -> Result<()> {
        self.refresh_context()?;
        self.authorize(
            policy::Privilege::Ownership,
            &policy::Securable::DynamicTable(target.clone()),
        )
        .await
    }
    pub(super) async fn create_dynamic(&self, c: &Create) -> Result<()> {
        let (spec, pipeline) = match &c.body {
            CreateBody::DynamicTable(spec) => (
                Spec {
                    columns: &spec.columns,
                    partition_by: &spec.partition_by,
                    cluster_by: &spec.cluster_by,
                    properties: spec.properties.clone(),
                    query: &spec.query,
                },
                None,
            ),
            CreateBody::StreamPipeline(spec) => {
                let mut options = PipelineOptions {
                    schema_evolution: false,
                    auto_compact: true,
                    compact_every: DEFAULT_COMPACT_EVERY,
                    check_interval: 1,
                    primary_key: spec.primary_key.iter().map(ddl::column_name).collect(),
                    expectations: vec![],
                    changes: spec.changes.as_ref().map(super::changes::ChangesSpec::new),
                };
                if options.changes.is_some() {
                    if !spec.primary_key.is_empty() {
                        return Err(LakeSpaceError::new(
                            ErrorCode::InvalidProperty,
                            "an APPLY CHANGES stream pipeline takes its key from KEYS, not PRIMARY KEY",
                        ));
                    }
                    if !spec.columns.is_empty() {
                        return Err(LakeSpaceError::new(
                            ErrorCode::InvalidProperty,
                            "an APPLY CHANGES stream pipeline takes its columns from its query",
                        )
                        .with_hint("name the columns in the SELECT list"));
                    }
                }
                for e in &spec.expectations {
                    let name = ddl::column_name(&e.name);
                    if options.expectations.iter().any(|x| x.name == name) {
                        return Err(LakeSpaceError::new(
                            ErrorCode::ObjectExists,
                            format!("the stream pipeline has two expectations named {name}"),
                        ));
                    }
                    let quarantine = match &e.quarantine {
                        Some(table) => {
                            let table = self.full_name(table)?;
                            // The pipeline's owner role writes the failing rows.
                            self.authorize(
                                policy::Privilege::Insert,
                                &policy::Securable::Table(table.clone()),
                            )
                            .await?;
                            Some(table.to_string())
                        }
                        None => None,
                    };
                    options.expectations.push(ExpectationSpec {
                        name,
                        condition: e.condition.to_string(),
                        action: e.action.word().to_owned(),
                        quarantine,
                    });
                }
                let properties = options.apply(&spec.properties)?;
                (
                    Spec {
                        columns: &spec.columns,
                        partition_by: &spec.partition_by,
                        cluster_by: &[],
                        properties,
                        query: &spec.query,
                    },
                    Some(options),
                )
            }
            _ => unreachable!(),
        };
        let what = if pipeline.is_some() {
            "CREATE STREAM PIPELINE"
        } else {
            "CREATE DYNAMIC TABLE"
        };
        let reference = self.full_name(&c.name)?;
        let hook = self
            .table_ddl
            .as_ref()
            .ok_or_else(|| ddl::unsupported(what))?;
        let (owner, role, _) = self.refresh_context()?;
        self.authorize(
            policy::Privilege::CreateDynamicTable,
            &policy::Securable::Schema {
                database: reference.catalog().unwrap().into(),
                schema: reference.schema().unwrap().into(),
            },
        )
        .await?;
        if c.or_replace {
            return Err(ddl::unsupported(if pipeline.is_some() {
                "replacing a stream pipeline"
            } else {
                "replacing a dynamic table"
            }));
        }
        if !spec.cluster_by.is_empty() {
            return Err(ddl::unsupported("CLUSTER BY on a dynamic table"));
        }
        let mut lag = pipeline.as_ref().map(|p| p.check_interval);
        let mut mode = "auto".to_owned();
        let mut initialize = "on_create".to_owned();
        let mut table_props = vec![];
        for property in &spec.properties {
            match (property.key.as_str(), &property.value) {
                ("TARGET_LAG", PropertyValue::Duration(d)) => {
                    lag = Some(seconds(d, "TARGET_LAG")?);
                }
                ("TARGET_LAG", PropertyValue::Name(_)) => {}
                ("REFRESH_MODE", PropertyValue::Name(v)) => {
                    mode = v.to_string().to_ascii_lowercase()
                }
                ("INITIALIZE", PropertyValue::Name(v)) => {
                    initialize = v.to_string().to_ascii_lowercase()
                }
                ("COMMENT" | "RETENTION", _) => table_props.push(property.clone()),
                _ => return Err(ddl::unsupported("this dynamic table property")),
            }
        }
        let query = spec.query.to_string();
        let plan = self
            .plan(&crate::LakeSpaceParser::new().parse_one(&query)?)
            .await?;
        let plan = match pipeline.as_ref().and_then(|p| p.changes.as_ref()) {
            Some(changes) => super::changes::fold(&plan, changes).await?,
            None => plan,
        };
        let fields = self.dynamic_output_fields(&plan)?;
        if let Some(options) = &pipeline {
            for key in &options.primary_key {
                let named = |i: usize, f: &arrow::datatypes::Field| {
                    spec.columns
                        .get(i)
                        .map(|c| ddl::column_name(&c.name))
                        .unwrap_or_else(|| f.name().clone())
                        == *key
                };
                if !fields.iter().enumerate().any(|(i, f)| named(i, f)) {
                    return Err(LakeSpaceError::new(
                        ErrorCode::InvalidProperty,
                        format!("the PRIMARY KEY column {key} is not a column of the pipeline"),
                    ));
                }
            }
        }
        if !spec.columns.is_empty() && spec.columns.len() != fields.len() {
            return Err(LakeSpaceError::new(
                ErrorCode::TypeMismatch,
                "the dynamic table column list must match its query",
            ));
        }
        let mut columns = Vec::new();
        for (i, field) in fields.iter().enumerate() {
            let name = spec
                .columns
                .get(i)
                .map(|c| ddl::column_name(&c.name))
                .unwrap_or_else(|| field.name().clone());
            if columns.iter().any(|c: &ddl::NewColumn| c.name == name) {
                return Err(LakeSpaceError::new(
                    ErrorCode::InvalidProperty,
                    "dynamic table output column names must be unique",
                ));
            }
            let data_type = super::types::lakespace_type(field)
                .ok_or_else(|| ddl::unsupported("this dynamic table column type"))?;
            columns.push(ddl::NewColumn {
                name,
                data_type,
                nullable: field.is_nullable(),
                default: None,
                comment: spec.columns.get(i).and_then(|c| c.comment.clone()),
            });
        }
        let options = ddl::schema_properties(&table_props)?;
        let table = ddl::NewTable {
            columns,
            partition_by: spec
                .partition_by
                .iter()
                .map(ddl::partition)
                .collect::<Result<_>>()?,
            owner_role: Some(role.clone()),
            comment: options.comment,
            retention_days: options.retention_days,
            parquet_compression: None,
            primary_key: vec![],
            cluster_by: vec![],
            checks: vec![],
        };
        let mut sources = BTreeMap::new();
        for name in views::table_names(spec.query) {
            let source = self.full_name(&name)?;
            if source.catalog() != reference.catalog() {
                return Err(ddl::unsupported(
                    "a refresh source in another catalog database",
                ));
            }
            sources.insert(name.to_string(), source);
        }
        hook.create_dynamic(
            &reference,
            self,
            DynamicDefinition {
                table,
                query,
                sources,
                owner,
                role,
                purpose: self.service_purpose.clone(),
                lag,
                mode,
                initialize,
                pipeline,
            },
            c.if_not_exists,
        )
        .await
    }
}

/// The parts of `CREATE DYNAMIC TABLE` and `CREATE STREAM PIPELINE` they share.
struct Spec<'a> {
    columns: &'a [crate::ast::ViewColumn],
    partition_by: &'a [crate::ast::PartitionTransform],
    cluster_by: &'a [sqlparser::ast::Ident],
    properties: Vec<Property>,
    query: &'a sqlparser::ast::Query,
}

pub enum DynamicChange {
    Refresh,
    Suspend(bool),
    Drop,
    /// `ALTER STREAM PIPELINE ... SET`: the pipeline's new options.
    SetPipeline(PipelineOptions),
    /// `ALTER STREAM PIPELINE ... REPLAY FROM TIMESTAMP => t`: a run that
    /// reads the sources' changes again from their snapshots at `t`
    /// (milliseconds since the Unix epoch).
    Replay(i64),
}

pub struct DynamicStatus {
    pub id: String,
    pub name: TableReference,
    pub lifecycle: String,
    pub suspended: bool,
    pub requested: String,
    pub chosen: String,
    pub target_lag: Option<i64>,
    pub visible: Option<i64>,
    pub effective_lag: Option<i64>,
    pub breaches: i64,
    pub last_state: Option<String>,
    pub last_reason: Option<String>,
    pub last_mode: Option<String>,
    /// Set for a stream pipeline.
    pub pipeline: Option<PipelineOptions>,
}

/// One recorded refresh of a dynamic table or stream pipeline, for
/// `SHOW PIPELINE EVENTS`. Never a value the refresh read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshEvent {
    pub run_id: String,
    /// The object's ID.
    pub id: String,
    /// The dynamic table's or pipeline's current name.
    pub name: TableReference,
    /// `create`, `manual`, `lag`, `downstream`, `change`, `compact` or
    /// `evolve`.
    pub reason: String,
    /// `pending`, `running`, `reconciling`, `succeeded`, `failed`,
    /// `cancelled` or `up_to_date`.
    pub state: String,
    /// The refresh's mode once chosen (`full`, `incremental`, ...).
    pub mode: Option<String>,
    pub run_as_user: String,
    pub run_as_role: String,
    pub requested_by: Option<String>,
    pub created_at: SystemTime,
    pub started_at: Option<SystemTime>,
    pub finished_at: Option<SystemTime>,
    pub error_code: Option<String>,
    /// For each expectation of a stream pipeline: its name, action and the
    /// result rows the refresh found failing it.
    pub expectations: Vec<(String, String, i64)>,
    /// For a published refresh, the milliseconds from the oldest source
    /// change it had not yet applied to its publication.
    pub lag_ms: Option<i64>,
}

/// Which kind of maintained table a statement names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Maintained {
    DynamicTable,
    StreamPipeline,
}

impl Maintained {
    fn noun(self) -> &'static str {
        match self {
            Maintained::DynamicTable => "dynamic table",
            Maintained::StreamPipeline => "stream pipeline",
        }
    }
    fn holds(self, row: &DynamicStatus) -> bool {
        row.pipeline.is_some() == (self == Maintained::StreamPipeline)
    }
}

/// The instant of `REPLAY FROM TIMESTAMP => '<instant>'`, in milliseconds
/// since the Unix epoch: RFC 3339 with an offset, not in the future.
pub fn replay_instant(text: &str) -> Result<i64> {
    let invalid = || {
        LakeSpaceError::new(
            ErrorCode::InvalidProperty,
            "REPLAY FROM TIMESTAMP takes an RFC 3339 instant with an offset",
        )
        .with_hint("for example REPLAY FROM TIMESTAMP => '2026-12-06T09:00:00Z'")
    };
    let instant = chrono::DateTime::parse_from_rfc3339(text.trim()).map_err(|_| invalid())?;
    if instant > chrono::Utc::now() {
        return Err(LakeSpaceError::new(
            ErrorCode::InvalidProperty,
            "REPLAY FROM TIMESTAMP names an instant in the future",
        ));
    }
    Ok(instant.timestamp_millis())
}

impl LakeSpaceSession {
    pub(super) async fn change_dynamic(
        &self,
        name: &sqlparser::ast::ObjectName,
        change: DynamicChange,
        if_exists: bool,
    ) -> Result<()> {
        self.change_maintained(name, change, if_exists, Maintained::DynamicTable)
            .await
    }

    /// `ALTER | DROP STREAM PIPELINE`. `SET` merges the properties into
    /// the pipeline's options.
    pub(super) async fn change_pipeline(
        &self,
        name: &sqlparser::ast::ObjectName,
        action: &crate::ast::AlterAction,
        if_exists: bool,
    ) -> Result<()> {
        let change = match action {
            crate::ast::AlterAction::Refresh(None) => DynamicChange::Refresh,
            crate::ast::AlterAction::Replay(instant) => {
                DynamicChange::Replay(replay_instant(instant)?)
            }
            crate::ast::AlterAction::Suspend => DynamicChange::Suspend(true),
            crate::ast::AlterAction::Resume => DynamicChange::Suspend(false),
            crate::ast::AlterAction::Set(properties) => {
                let target = self.full_name(name)?;
                let current = match &self.table_ddl {
                    Some(hook) => hook
                        .dynamic_status(target.catalog().unwrap_or_default(), Some(&target))
                        .await?
                        .into_iter()
                        .find_map(|row| row.pipeline),
                    None => None,
                };
                let mut options = match current {
                    Some(options) => options,
                    None if if_exists => return Ok(()),
                    None => {
                        return Err(LakeSpaceError::new(
                            ErrorCode::ObjectNotFound,
                            format!("stream pipeline {target} does not exist"),
                        ));
                    }
                };
                if !options.apply(properties)?.is_empty() {
                    return Err(ddl::unsupported(
                        "changing this stream pipeline property after creation",
                    )
                    .with_hint(
                        "SET takes SCHEMA_EVOLUTION, AUTO_COMPACT, COMPACT_EVERY and CHECK_INTERVAL",
                    ));
                }
                DynamicChange::SetPipeline(options)
            }
            _ => return Err(ddl::unsupported("this ALTER STREAM PIPELINE action")),
        };
        self.change_maintained(name, change, if_exists, Maintained::StreamPipeline)
            .await
    }

    pub(super) async fn change_maintained_drop(
        &self,
        name: &sqlparser::ast::ObjectName,
        if_exists: bool,
    ) -> Result<()> {
        self.change_maintained(
            name,
            DynamicChange::Drop,
            if_exists,
            Maintained::StreamPipeline,
        )
        .await
    }

    async fn change_maintained(
        &self,
        name: &sqlparser::ast::ObjectName,
        change: DynamicChange,
        if_exists: bool,
        kind: Maintained,
    ) -> Result<()> {
        let target = self.full_name(name)?;
        let (actor, _, revision) = self.refresh_context()?;
        let privilege = match change {
            DynamicChange::Drop => policy::Privilege::Ownership,
            _ => policy::Privilege::Operate,
        };
        let exists = async {
            Ok(match &self.table_ddl {
                Some(hook) => hook
                    .dynamic_status(target.catalog().unwrap_or_default(), Some(&target))
                    .await?
                    .iter()
                    .any(|row| kind.holds(row)),
                None => false,
            })
        };
        if !self
            .authorize_drop(
                privilege,
                &policy::Securable::DynamicTable(target.clone()),
                if_exists && matches!(change, DynamicChange::Drop),
                exists,
            )
            .await?
        {
            return Ok(());
        }
        let hook = self
            .table_ddl
            .as_ref()
            .ok_or_else(|| ddl::unsupported("ALTER DYNAMIC TABLE"))?;
        let current = hook
            .dynamic_status(target.catalog().unwrap_or_default(), Some(&target))
            .await?;
        let Some(row) = current.iter().find(|row| kind.holds(row)) else {
            if if_exists {
                return Ok(());
            }
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectNotFound,
                format!("{} {target} does not exist", kind.noun()),
            ));
        };
        hook.change_dynamic(&target, &row.id, change, &actor, &revision)
            .await
    }

    /// The rows of `SHOW DYNAMIC TABLES` (before `LIMIT` and the server
    /// limit; also `information_schema.dynamic_tables`), or of the one
    /// dynamic table `name`.
    pub(super) async fn dynamic_rows(
        &self,
        show: Option<&crate::ast::Show>,
        name: Option<&sqlparser::ast::ObjectName>,
    ) -> Result<arrow::record_batch::RecordBatch> {
        self.maintained_rows(show, name, Maintained::DynamicTable)
            .await
    }

    /// The rows of `SHOW STREAM PIPELINES`, or of one stream pipeline.
    pub(super) async fn pipeline_rows(
        &self,
        show: Option<&crate::ast::Show>,
        name: Option<&sqlparser::ast::ObjectName>,
    ) -> Result<arrow::record_batch::RecordBatch> {
        self.maintained_rows(show, name, Maintained::StreamPipeline)
            .await
    }

    async fn maintained_rows(
        &self,
        show: Option<&crate::ast::Show>,
        name: Option<&sqlparser::ast::ObjectName>,
        kind: Maintained,
    ) -> Result<arrow::record_batch::RecordBatch> {
        use super::discovery::Within;
        use arrow::array::{Array, ArrayRef, BooleanArray, Int64Array, StringArray};
        let (db, namespace) = self.current();
        let name = name.map(|n| self.full_name(n)).transpose()?;
        let scope = match show {
            Some(s) => super::discovery::object_scope(s, (&db, &namespace))?,
            None => Within::Database(
                name.as_ref()
                    .and_then(|n| n.catalog())
                    .unwrap_or(&db)
                    .to_owned(),
            ),
        };
        let databases = match &scope {
            Within::Account => self.ctx.catalog_names(),
            Within::Database(db) | Within::Schema(db, _) | Within::Table(db, _, _) => {
                vec![db.clone()]
            }
        };
        let mut rows = vec![];
        if let Some(hook) = &self.table_ddl {
            for db in databases {
                for row in hook.dynamic_status(&db, name.as_ref()).await? {
                    if matches!(&scope,Within::Schema(_,s) if row.name.schema()!=Some(s.as_str()))
                        || !kind.holds(&row)
                    {
                        continue;
                    }
                    let object = policy::Securable::DynamicTable(row.name.clone());
                    let mut visible = false;
                    for p in [policy::Privilege::Monitor, policy::Privilege::Operate] {
                        match self.authorize(p, &object).await {
                            Ok(()) => {
                                visible = true;
                                break;
                            }
                            Err(e) if e.code == ErrorCode::PermissionDenied => {}
                            Err(e) => return Err(e),
                        }
                    }
                    if visible {
                        rows.push(row);
                    }
                }
            }
        }
        if name.is_some() && rows.is_empty() {
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectNotFound,
                format!("the {} is not visible", kind.noun()),
            ));
        }
        rows.sort_by(|a, b| a.name.cmp(&b.name));
        if let Some(pattern) = show.and_then(|s| s.like.as_ref()) {
            let names = StringArray::from_iter_values(rows.iter().map(|r| r.name.table()));
            let matched = arrow::compute::kernels::comparison::ilike(
                &names,
                &StringArray::new_scalar(pattern.as_str()),
            )
            .map_err(|e| super::engine_error(e.into()))?;
            let mut i = 0;
            rows.retain(|_| {
                let ok = matched.is_valid(i) && matched.value(i);
                i += 1;
                ok
            });
        }
        let text = |f: fn(&DynamicStatus) -> Option<&str>| -> ArrayRef {
            std::sync::Arc::new(StringArray::from_iter(rows.iter().map(f)))
        };
        let number = |f: fn(&DynamicStatus) -> Option<i64>| -> ArrayRef {
            std::sync::Arc::new(Int64Array::from_iter(rows.iter().map(f)))
        };
        if kind == Maintained::StreamPipeline {
            let option = |f: fn(&PipelineOptions) -> String| -> ArrayRef {
                std::sync::Arc::new(StringArray::from_iter(
                    rows.iter().map(|r| r.pipeline.as_ref().map(f)),
                ))
            };
            fn on(b: bool) -> String {
                if b { "ON" } else { "OFF" }.to_owned()
            }
            return arrow::record_batch::RecordBatch::try_from_iter([
                ("name", text(|r| Some(r.name.table()))),
                ("database_name", text(|r| r.name.catalog())),
                ("schema_name", text(|r| r.name.schema())),
                ("state", text(|r| Some(&r.lifecycle))),
                (
                    "suspended",
                    std::sync::Arc::new(BooleanArray::from_iter(
                        rows.iter().map(|r| Some(r.suspended)),
                    )) as ArrayRef,
                ),
                ("requested_mode", text(|r| Some(&r.requested))),
                ("refresh_mode", text(|r| Some(&r.chosen))),
                ("primary_key", option(|p| p.primary_key.join(", "))),
                (
                    "apply_changes",
                    option(|p| {
                        p.changes
                            .as_ref()
                            .map(|c| c.to_string())
                            .unwrap_or_default()
                    }),
                ),
                (
                    "expectations",
                    option(|p| {
                        p.expectations
                            .iter()
                            .map(|e| match &e.quarantine {
                                Some(q) => {
                                    format!(
                                        "{} EXPECT ({}) quarantine into {q}",
                                        e.name, e.condition
                                    )
                                }
                                None => format!("{} EXPECT ({}) {}", e.name, e.condition, e.action),
                            })
                            .collect::<Vec<_>>()
                            .join("; ")
                    }),
                ),
                ("schema_evolution", option(|p| on(p.schema_evolution))),
                ("auto_compact", option(|p| on(p.auto_compact))),
                ("compact_every", option(|p| p.compact_every.to_string())),
                ("check_interval_seconds", number(|r| r.target_lag)),
                ("visible_snapshot", number(|r| r.visible)),
                ("lag_seconds", number(|r| r.effective_lag)),
                ("last_state", text(|r| r.last_state.as_deref())),
                ("refresh_reason", text(|r| r.last_reason.as_deref())),
                ("last_refresh_mode", text(|r| r.last_mode.as_deref())),
            ])
            .map_err(|e| super::engine_error(e.into()));
        }
        let batch = arrow::record_batch::RecordBatch::try_from_iter([
            ("name", text(|r| Some(r.name.table()))),
            ("database_name", text(|r| r.name.catalog())),
            ("schema_name", text(|r| r.name.schema())),
            ("state", text(|r| Some(&r.lifecycle))),
            (
                "suspended",
                std::sync::Arc::new(BooleanArray::from_iter(
                    rows.iter().map(|r| Some(r.suspended)),
                )) as ArrayRef,
            ),
            ("requested_mode", text(|r| Some(&r.requested))),
            ("refresh_mode", text(|r| Some(&r.chosen))),
            ("target_lag_seconds", number(|r| r.target_lag)),
            ("visible_snapshot", number(|r| r.visible)),
            ("effective_lag_seconds", number(|r| r.effective_lag)),
            ("sla_breach_count", number(|r| Some(r.breaches))),
            ("last_state", text(|r| r.last_state.as_deref())),
            ("refresh_reason", text(|r| r.last_reason.as_deref())),
            ("last_refresh_mode", text(|r| r.last_mode.as_deref())),
        ])
        .map_err(|e| super::engine_error(e.into()))?;
        Ok(batch)
    }
}

/// The properties `CREATE STREAM PIPELINE` gives and their defaults.
pub(super) const PIPELINE_GIVEN: &[super::discovery::Given] = &[
    ("requested_mode", Some("auto")),
    ("schema_evolution", Some("OFF")),
    ("auto_compact", Some("ON")),
    ("compact_every", Some("32")),
    ("check_interval_seconds", Some("1")),
];

/// The properties `CREATE DYNAMIC TABLE` gives and their defaults.
pub(super) const GIVEN: &[super::discovery::Given] = &[
    ("requested_mode", Some("auto")),
    ("target_lag_seconds", None),
];
