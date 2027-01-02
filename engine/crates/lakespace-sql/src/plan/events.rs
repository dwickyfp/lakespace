//! `SHOW PIPELINE EVENTS [LIKE '...'] [IN ACCOUNT | DATABASE d | SCHEMA s]
//! [LIMIT n]` and `information_schema.pipeline_events` (grammar/pipelines.md
//! §8): one newest-first list of what the pipelines did.
//!
//! - **What it lists.** Task, pipe and alert runs (`SHOW TASK RUNS`), loads
//!   (`SHOW LOADS`), refreshes of dynamic tables and stream pipelines, and
//!   notification deliveries. Each row is one event: when, its kind, the
//!   object, what started it, its state and its error code. Never a value a
//!   run read, a statement's text or a message.
//! - **Who sees what.** Each source keeps its own rule: runs of the tasks,
//!   pipes and alerts the role may monitor or operate; loads the user made
//!   or of pipes the role may monitor; refreshes of the dynamic tables and
//!   pipelines the role may monitor or operate; messages of the
//!   integrations the role may use. An event of an object the role may not
//!   see never takes a visible event's place: each source is filtered
//!   before the newest are kept.
//! - **Scope.** `IN DATABASE` and `IN SCHEMA` keep events of objects there; a
//!   message keeps its source's place, and a message sent outside a run is
//!   listed only `IN ACCOUNT`. `LIKE` matches the object's name.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{Array, ArrayRef, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::ast::Show;
use crate::error::{ErrorCode, Result};

use super::discovery::Within;
use super::{LakeSpaceSession, engine_error, policy};

/// One event of `SHOW PIPELINE EVENTS`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineEvent {
    pub at: SystemTime,
    /// `task`, `pipe`, `alert`, `load`, `dynamic_table`, `stream_pipeline`
    /// `freshness` or `notification`.
    pub kind: &'static str,
    pub database: Option<String>,
    pub schema: Option<String>,
    /// The object's name, or the integration's for a notification.
    pub name: String,
    /// What started it: a run's trigger, a refresh's reason, `load`, or a
    /// message's source.
    pub event: String,
    pub state: String,
    pub error_code: Option<String>,
    /// The role the run, load or refresh ran as.
    pub role: Option<String>,
    /// The run, load, refresh or message ID.
    pub id: String,
    /// For an `expectation` event, the result rows that failed it.
    pub rows: Option<i64>,
    /// For a run, load or refresh that finished, how long it ran.
    pub duration_ms: Option<i64>,
    /// For a published refresh, how far behind its sources the target was:
    /// the milliseconds from the oldest source change it had not applied.
    pub lag_ms: Option<i64>,
}

/// The milliseconds from `start` to `end`, when both are known.
fn duration_ms(start: Option<SystemTime>, end: Option<SystemTime>) -> Option<i64> {
    let ran = end?.duration_since(start?).ok()?;
    i64::try_from(ran.as_millis()).ok()
}

impl LakeSpaceSession {
    /// `SHOW PIPELINE EVENTS`.
    pub(crate) async fn show_pipeline_events(&self, show: &Show) -> Result<RecordBatch> {
        let cap = self.show_limit.saturating_add(1);
        let listed = self.list_pipeline_events(show, cap).await?;
        super::discovery::limited(listed, show.limit, self.show_limit)
    }

    /// The events of `SHOW PIPELINE EVENTS`, newest first, at most `cap`;
    /// also `information_schema.pipeline_events`.
    pub(crate) async fn list_pipeline_events(
        &self,
        show: &Show,
        cap: usize,
    ) -> Result<RecordBatch> {
        let mut events = vec![];
        for run in self.task_run_records(show, cap).await? {
            events.push(PipelineEvent {
                at: run
                    .finished_at
                    .or(run.started_at)
                    .unwrap_or(run.scheduled_at),
                kind: run.kind.noun(),
                database: run.name.catalog().map(str::to_owned),
                schema: run.name.schema().map(str::to_owned),
                name: run.name.table().to_owned(),
                event: run.trigger,
                state: run.state,
                error_code: run.error_code,
                role: Some(run.run_as_role),
                id: run.run_id,
                rows: None,
                duration_ms: duration_ms(run.started_at, run.finished_at),
                lag_ms: None,
            });
        }
        for load in self.load_records(show, cap).await? {
            let object = load.pipe.as_ref().unwrap_or(&load.table);
            events.push(PipelineEvent {
                at: load.finished_at,
                kind: "load",
                database: object.catalog().map(str::to_owned),
                schema: object.schema().map(str::to_owned),
                name: object.table().to_owned(),
                event: if load.pipe.is_some() { "pipe" } else { "copy" }.to_owned(),
                state: load.state,
                error_code: load.error_code,
                role: Some(load.role),
                id: load.load_id,
                rows: None,
                duration_ms: duration_ms(Some(load.started_at), Some(load.finished_at)),
                lag_ms: None,
            });
        }
        events.extend(self.refresh_events(show, cap).await?);
        events.extend(self.delivery_events(show, cap).await?);
        for row in self.visible_freshness(show).await? {
            if let Some(at) = row.late_since {
                events.push(PipelineEvent {
                    at,
                    kind: "freshness",
                    database: row.name.catalog().map(str::to_owned),
                    schema: row.name.schema().map(str::to_owned),
                    name: row.name.table().to_owned(),
                    event: "deadline".into(),
                    state: "late".into(),
                    error_code: None,
                    role: Some(row.set_role),
                    id: format!(
                        "freshness:{}:{}",
                        row.id,
                        at.duration_since(SystemTime::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_micros()
                    ),
                    rows: None,
                    duration_ms: None,
                    lag_ms: None,
                });
            }
        }
        if let Some(pattern) = &show.like {
            let names =
                StringArray::from(events.iter().map(|e| e.name.clone()).collect::<Vec<_>>());
            let matched = arrow::compute::kernels::comparison::ilike(
                &names,
                &StringArray::new_scalar(pattern.as_str()),
            )
            .map_err(|e| engine_error(e.into()))?;
            let mut keep = (0..matched.len()).map(|i| matched.is_valid(i) && matched.value(i));
            events.retain(|_| keep.next().unwrap_or(false));
        }
        events.sort_by(|a, b| b.at.cmp(&a.at).then_with(|| b.id.cmp(&a.id)));
        events.truncate(cap);
        batch(&events)
    }

    /// The databases a scope covers.
    fn event_databases(&self, within: &Within) -> Vec<String> {
        match within {
            Within::Account => {
                let mut d = self.ctx.catalog_names();
                d.retain(|d| !d.starts_with("lakespace$"));
                d.sort();
                d
            }
            Within::Database(d) | Within::Schema(d, _) | Within::Table(d, _, _) => vec![d.clone()],
        }
    }

    /// Refreshes of the dynamic tables and stream pipelines in scope that
    /// the role may monitor or operate.
    async fn refresh_events(&self, show: &Show, cap: usize) -> Result<Vec<PipelineEvent>> {
        let Some(hook) = self.table_ddl.clone() else {
            return Ok(vec![]);
        };
        let (database, schema) = self.current();
        let within = super::discovery::object_scope(show, (&database, &schema))?;
        let mut events = vec![];
        for database in self.event_databases(&within) {
            let mut ids = vec![];
            let mut pipelines = BTreeMap::new();
            for row in hook.dynamic_status(&database, None).await? {
                if let Within::Schema(_, s) = &within
                    && row.name.schema() != Some(s.as_str())
                {
                    continue;
                }
                if !self.may_watch_dynamic(&row.name).await? {
                    continue;
                }
                pipelines.insert(row.id.clone(), row.pipeline.is_some());
                ids.push(row.id);
            }
            if ids.is_empty() {
                continue;
            }
            for r in hook.dynamic_refreshes(&database, &ids, cap).await? {
                let pipeline = pipelines.get(&r.id).copied().unwrap_or(false);
                let at = r.finished_at.or(r.started_at).unwrap_or(r.created_at);
                // One event per expectation a refresh found rows failing.
                for (name, action, rows) in &r.expectations {
                    if *rows == 0 {
                        continue;
                    }
                    events.push(PipelineEvent {
                        at,
                        kind: "expectation",
                        database: r.name.catalog().map(str::to_owned),
                        schema: r.name.schema().map(str::to_owned),
                        name: r.name.table().to_owned(),
                        event: name.clone(),
                        state: action.clone(),
                        error_code: None,
                        role: Some(r.run_as_role.clone()),
                        id: r.run_id.clone(),
                        rows: Some(*rows),
                        duration_ms: None,
                        lag_ms: None,
                    });
                }
                events.push(PipelineEvent {
                    at,
                    kind: if pipeline {
                        "stream_pipeline"
                    } else {
                        "dynamic_table"
                    },
                    database: r.name.catalog().map(str::to_owned),
                    schema: r.name.schema().map(str::to_owned),
                    name: r.name.table().to_owned(),
                    event: r.reason,
                    state: r.state,
                    error_code: r.error_code,
                    role: Some(r.run_as_role),
                    id: r.run_id,
                    rows: None,
                    duration_ms: duration_ms(r.started_at, r.finished_at),
                    lag_ms: r.lag_ms,
                });
            }
        }
        Ok(events)
    }

    async fn may_watch_dynamic(&self, name: &datafusion::common::TableReference) -> Result<bool> {
        let object = policy::Securable::DynamicTable(name.clone());
        for p in [policy::Privilege::Monitor, policy::Privilege::Operate] {
            match self.authorize(p, &object).await {
                Ok(()) => return Ok(true),
                Err(e) if e.code == ErrorCode::PermissionDenied => {}
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    /// Messages to the integrations the role may use, placed where their
    /// task or alert is.
    async fn delivery_events(&self, show: &Show, cap: usize) -> Result<Vec<PipelineEvent>> {
        let Some(catalog) = self.notifications.clone() else {
            return Ok(vec![]);
        };
        let role = self.role.as_deref();
        let usable: Vec<String> = catalog
            .integrations(None)
            .await?
            .into_iter()
            .filter(|i| i.usable_by(role))
            .map(|i| i.name)
            .collect();
        if usable.is_empty() {
            return Ok(vec![]);
        }
        let (database, schema) = self.current();
        let within = super::discovery::object_scope(show, (&database, &schema))?;
        let mut events = vec![];
        for d in catalog.deliveries(cap).await? {
            if !usable.contains(&d.integration) {
                continue;
            }
            let parts: Vec<&str> = if d.source == "call" {
                vec![]
            } else {
                d.source_id.splitn(3, '.').collect()
            };
            let (db, sc) = match parts.as_slice() {
                [db, sc, _] => (Some((*db).to_owned()), Some((*sc).to_owned())),
                _ => (None, None),
            };
            let keep = match &within {
                Within::Account => true,
                Within::Database(w) => db.as_deref() == Some(w.as_str()),
                Within::Schema(w, s) | Within::Table(w, s, _) => {
                    db.as_deref() == Some(w.as_str()) && sc.as_deref() == Some(s.as_str())
                }
            };
            if !keep {
                continue;
            }
            events.push(PipelineEvent {
                at: d.sent_at.unwrap_or(d.created_at),
                kind: "notification",
                database: db,
                schema: sc,
                name: d.integration,
                event: d.source,
                state: d.state,
                error_code: d.last_error,
                role: None,
                id: d.id,
                rows: None,
                duration_ms: None,
                lag_ms: None,
            });
        }
        Ok(events)
    }
}

/// `SHOW PIPELINE EVENTS` columns.
pub(crate) fn schema() -> Arc<Schema> {
    let text = |n: &str, nullable: bool| Field::new(n, DataType::Utf8, nullable);
    Arc::new(Schema::new(vec![
        Field::new(
            "event_at",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            false,
        ),
        text("kind", false),
        text("database_name", true),
        text("schema_name", true),
        text("name", false),
        text("event", false),
        text("state", false),
        text("error_code", true),
        text("role", true),
        text("id", false),
        Field::new("row_count", DataType::Int64, true),
        Field::new("duration_ms", DataType::Int64, true),
        Field::new("lag_ms", DataType::Int64, true),
    ]))
}

fn batch(rows: &[PipelineEvent]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&PipelineEvent) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let at: ArrayRef = Arc::new(
        TimestampMicrosecondArray::from(
            rows.iter()
                .map(|r| {
                    r.at.duration_since(SystemTime::UNIX_EPOCH)
                        .map(|d| d.as_micros() as i64)
                        .unwrap_or_default()
                })
                .collect::<Vec<_>>(),
        )
        .with_timezone("UTC"),
    );
    let columns: Vec<ArrayRef> = vec![
        at,
        text(&|r| Some(r.kind.to_owned())),
        text(&|r| r.database.clone()),
        text(&|r| r.schema.clone()),
        text(&|r| Some(r.name.clone())),
        text(&|r| Some(r.event.clone())),
        text(&|r| Some(r.state.clone())),
        text(&|r| r.error_code.clone()),
        text(&|r| r.role.clone()),
        text(&|r| Some(r.id.clone())),
        Arc::new(arrow::array::Int64Array::from(
            rows.iter().map(|r| r.rows).collect::<Vec<_>>(),
        )),
        Arc::new(arrow::array::Int64Array::from(
            rows.iter().map(|r| r.duration_ms).collect::<Vec<_>>(),
        )),
        Arc::new(arrow::array::Int64Array::from(
            rows.iter().map(|r| r.lag_ms).collect::<Vec<_>>(),
        )),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| engine_error(e.into()))
}
