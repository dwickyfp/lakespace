//! Freshness targets of tables (grammar/ddl.md §3, `ALTER TABLE ... SET
//! FRESHNESS`) and `SHOW FRESHNESS [LIKE '...'] [IN ACCOUNT | DATABASE d |
//! SCHEMA s] [LIMIT n]`, also `information_schema.table_freshness`.
//!
//! - **The target.** `ALTER TABLE t SET FRESHNESS = 1 HOUR` says a commit
//!   is expected at least once an hour. The table is late once its last
//!   commit, or before its first commit the moment the target was set, is
//!   older than that. `FRESHNESS_INTEGRATION = ops` reports the table to
//!   the notification integration `ops` once each time it turns late, as
//!   the role that set it, which must be able to use the integration.
//! - **Who checks.** The engine reads each table's last commit when it would
//!   turn late, and at least every five minutes; every minute while it is
//!   late. A late table is reported once, however many engines check it.
//! - **Who sees what.** `SHOW FRESHNESS` lists the targets of the tables the
//!   role may read or alter. A row holds the commit time alone, never data.

use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{Array, ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use datafusion::common::TableReference;

use crate::ast::Show;
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::discovery::Within;
use super::{LakeSpaceSession, engine_error, policy};

/// The longest freshness target: 365 days.
pub const MAX_TARGET_SECONDS: u64 = 365 * 86_400;

/// One table's freshness target and what the engine last saw of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshnessStatus {
    /// The table's object ID.
    pub id: String,
    pub name: TableReference,
    pub target_seconds: i64,
    pub integration: Option<String>,
    /// The role the target was set as; a late table's message is sent as it.
    pub set_role: String,
    pub set_at: SystemTime,
    /// The table's last commit when it was last checked; `None` before its
    /// first commit or its first check.
    pub last_commit_at: Option<SystemTime>,
    pub checked_at: Option<SystemTime>,
    /// When the table turned late; `None` while it is on time.
    pub late_since: Option<SystemTime>,
}

impl FreshnessStatus {
    /// `pending` before the first check, then `late` or `on_time`.
    pub fn state(&self) -> &'static str {
        if self.late_since.is_some() {
            "late"
        } else if self.checked_at.is_none() {
            "pending"
        } else {
            "on_time"
        }
    }
}

/// A duration in seconds as `SHOW` prints it: `1 hour`, `90 minutes`.
pub fn target_text(seconds: i64) -> String {
    let (n, unit) = match seconds {
        s if s % 86_400 == 0 => (s / 86_400, "day"),
        s if s % 3_600 == 0 => (s / 3_600, "hour"),
        s if s % 60 == 0 => (s / 60, "minute"),
        s => (s, "second"),
    };
    if n == 1 {
        format!("1 {unit}")
    } else {
        format!("{n} {unit}s")
    }
}

impl LakeSpaceSession {
    /// Checks an `ALTER TABLE ... SET | UNSET FRESHNESS[_INTEGRATION]` and
    /// records the role it is made as: an integration it names must be one
    /// the active role may use.
    pub(crate) async fn freshness_change(
        &self,
        changes: &mut super::ddl::PropertyChanges,
    ) -> Result<()> {
        let Some(role) = self.role.clone().filter(|r| !r.is_empty()) else {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "a freshness target is set with an active role",
            ));
        };
        if let Some(Some(name)) = &changes.freshness_integration {
            self.usable_integration(name, Some(&role)).await?;
        }
        changes.freshness_role = Some(role);
        Ok(())
    }

    /// `SHOW FRESHNESS`.
    pub(crate) async fn show_freshness(&self, show: &Show) -> Result<RecordBatch> {
        let listed = self.list_freshness(show).await?;
        super::discovery::limited(listed, show.limit, self.show_limit)
    }

    /// The rows of `SHOW FRESHNESS` without its `LIMIT`; also
    /// `information_schema.table_freshness`.
    pub(crate) async fn list_freshness(&self, show: &Show) -> Result<RecordBatch> {
        batch(&self.visible_freshness(show).await?)
    }

    pub(super) async fn visible_freshness(&self, show: &Show) -> Result<Vec<FreshnessStatus>> {
        let Some(hook) = self.table_ddl.clone() else {
            return Ok(vec![]);
        };
        let (database, schema) = self.current();
        let within = super::discovery::object_scope(show, (&database, &schema))?;
        let databases = match &within {
            Within::Account => {
                let mut d = self.ctx.catalog_names();
                d.retain(|d| !d.starts_with("lakespace$"));
                d.sort();
                d
            }
            Within::Database(d) | Within::Schema(d, _) | Within::Table(d, _, _) => vec![d.clone()],
        };
        let mut rows = vec![];
        for database in databases {
            for row in hook.freshness(&database).await? {
                if let Within::Schema(_, s) = &within
                    && row.name.schema() != Some(s.as_str())
                {
                    continue;
                }
                if self.may_see_freshness(&row.name).await? {
                    rows.push(row);
                }
            }
        }
        if let Some(pattern) = &show.like {
            let names = StringArray::from(
                rows.iter()
                    .map(|r| r.name.table().to_owned())
                    .collect::<Vec<_>>(),
            );
            let matched = arrow::compute::kernels::comparison::ilike(
                &names,
                &StringArray::new_scalar(pattern.as_str()),
            )
            .map_err(|e| engine_error(e.into()))?;
            let mut keep = (0..matched.len()).map(|i| matched.is_valid(i) && matched.value(i));
            rows.retain(|_| keep.next().unwrap_or(false));
        }
        rows.sort_by_key(|r| r.name.to_string());
        Ok(rows)
    }

    /// The role may read or alter the table.
    async fn may_see_freshness(&self, name: &TableReference) -> Result<bool> {
        let object = policy::Securable::Table(name.clone());
        for p in [policy::Privilege::Select, policy::Privilege::Alter] {
            match self.authorize(p, &object).await {
                Ok(()) => return Ok(true),
                Err(e) if e.code == ErrorCode::PermissionDenied => {}
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }
}

/// `SHOW FRESHNESS` columns.
pub(crate) fn schema() -> Arc<Schema> {
    let text = |n: &str, nullable: bool| Field::new(n, DataType::Utf8, nullable);
    let at = |n: &str| {
        Field::new(
            n,
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        )
    };
    Arc::new(Schema::new(vec![
        text("database_name", false),
        text("schema_name", false),
        text("table_name", false),
        text("target", false),
        Field::new("target_seconds", DataType::Int64, false),
        text("state", false),
        at("last_commit_at"),
        at("late_since"),
        at("checked_at"),
        text("integration", true),
        text("set_role", false),
    ]))
}

fn micros(t: Option<SystemTime>) -> Option<i64> {
    t.map(|t| {
        t.duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_micros() as i64)
            .unwrap_or_default()
    })
}

fn batch(rows: &[FreshnessStatus]) -> Result<RecordBatch> {
    let text = |f: &dyn Fn(&FreshnessStatus) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let at = |f: &dyn Fn(&FreshnessStatus) -> Option<SystemTime>| -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from(rows.iter().map(|r| micros(f(r))).collect::<Vec<_>>())
                .with_timezone("UTC"),
        )
    };
    let columns: Vec<ArrayRef> = vec![
        text(&|r| r.name.catalog().map(str::to_owned)),
        text(&|r| r.name.schema().map(str::to_owned)),
        text(&|r| Some(r.name.table().to_owned())),
        text(&|r| Some(target_text(r.target_seconds))),
        Arc::new(Int64Array::from(
            rows.iter().map(|r| r.target_seconds).collect::<Vec<_>>(),
        )),
        text(&|r| Some(r.state().to_owned())),
        at(&|r| r.last_commit_at),
        at(&|r| r.late_since),
        at(&|r| r.checked_at),
        text(&|r| r.integration.clone()),
        text(&|r| Some(r.set_role.clone())),
    ];
    RecordBatch::try_new(schema(), columns).map_err(|e| engine_error(e.into()))
}
