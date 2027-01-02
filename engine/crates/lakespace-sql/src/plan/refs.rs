//! `SHOW BRANCHES IN TABLE t` (grammar/ddl.md §3 (branches and tags)): the branches and tags
//! of a table the role may read, one row each.

use std::sync::Arc;

use arrow::array::{Int64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};

use super::LakeSpaceSession;
use crate::ast::{RefKind, Scope, Show};
use crate::error::{ErrorCode, LakeSpaceError, Result};

/// One branch or tag of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRef {
    pub name: String,
    pub kind: RefKind,
    pub snapshot_id: i64,
    /// When the snapshot it names was committed, in ms since the epoch.
    pub committed_at_ms: Option<i64>,
    /// How long it is kept, in ms; `None`: until it is dropped.
    pub retain_ms: Option<i64>,
}

fn batch(rows: &[TableRef]) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("kind", DataType::Utf8, false),
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new(
            "committed_at",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            true,
        ),
        Field::new("retain_seconds", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.name.as_str()),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.kind.to_string()),
            )),
            Arc::new(Int64Array::from_iter_values(
                rows.iter().map(|r| r.snapshot_id),
            )),
            Arc::new(
                TimestampMillisecondArray::from(
                    rows.iter().map(|r| r.committed_at_ms).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(Int64Array::from(
                rows.iter()
                    .map(|r| r.retain_ms.map(|ms| ms / 1_000))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .map_err(|e| super::engine_error(e.into()))
}

impl LakeSpaceSession {
    pub(super) async fn show_branches(&self, show: &Show) -> Result<RecordBatch> {
        let Some(Scope::Table(name)) = &show.scope else {
            return Err(LakeSpaceError::new(
                ErrorCode::SyntaxError,
                "SHOW BRANCHES names its table",
            )
            .with_hint("write SHOW BRANCHES IN TABLE <table>"));
        };
        let Some(hook) = &self.table_ddl else {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "this database has no branches or tags",
            ));
        };
        let reference = self.full_name(name)?;
        self.readable(&reference).await?;
        let mut rows = hook.table_refs(&reference).await?;
        if let Some(pattern) = &show.like {
            rows.retain(|r| super::lower::ilike(pattern, &r.name));
        }
        rows.sort_by(|a, b| a.name.cmp(&b.name));
        super::discovery::limited(batch(&rows)?, show.limit, self.show_limit)
    }
}
