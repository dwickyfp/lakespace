//! Zero-copy clones (grammar/ddl.md §3, NSQL-DDL-029): the share groups the
//! orphan sweep keeps files for, and the retention rule `UNDROP` and the
//! sweep share.
//!
//! A clone's data files stay in its source's data folder
//! ([`lakespace_iceberg_write::clone`]). [`CloneShares`] names, for the
//! table that owns a folder, the other tables whose files live there, from
//! `lakespace_engine.table_clones` and the object records:
//!
//! - a live clone in the swept table's database is a member: the sweep
//!   keeps what it references;
//! - a live clone in another database, or a dropped one still inside its
//!   retention (it can be restored), cannot be read by the sweep: the run
//!   aborts and deletes nothing;
//! - a dropped clone past its retention is gone for good: its files no
//!   longer count;
//! - a clone without any record (its creation stopped after the catalog
//!   registered it, before its record) is looked up by the name it was
//!   created under.

use std::time::{Duration, SystemTime};

use iceberg::{Error, ErrorKind};
use lakespace_iceberg_write::orphan::{ShareMember, SharedFiles};
use lakespace_sql::error::Result;

use crate::iceberg_source::DEFAULT_RETENTION_DAYS;
use crate::objects::{Object, ObjectCatalog};

/// Until when the dropped object `o` can be restored: its own `RETENTION`,
/// else its schema's, else [`DEFAULT_RETENTION_DAYS`] after its drop.
/// `None` for a live object.
pub(crate) async fn restorable_until(
    objects: &ObjectCatalog,
    o: &Object,
) -> Result<Option<SystemTime>> {
    let Some(dropped_at) = o.dropped_at else {
        return Ok(None);
    };
    let days = match o.retention_days {
        Some(d) => Some(d),
        None => objects
            .schema(&o.name.database, &o.name.schema)
            .await?
            .and_then(|s| s.retention_days),
    };
    let days = days.map_or(DEFAULT_RETENTION_DAYS, |d| d.max(0) as u64);
    Ok(Some(dropped_at + Duration::from_secs(days * 86_400)))
}

/// The share groups of one database's tables, for its orphan sweep.
pub struct CloneShares {
    objects: ObjectCatalog,
    database: String,
}

impl CloneShares {
    pub async fn connect(db: &str, database: &str) -> Result<Self> {
        Ok(Self {
            objects: ObjectCatalog::connect(db).await?,
            database: database.to_owned(),
        })
    }

    async fn members_of(&self, data_home: &str, table_uuid: &str) -> Result<Vec<ShareMember>> {
        let aborted = |why: String| {
            lakespace_sql::error::LakeSpaceError::new(
                lakespace_sql::error::ErrorCode::DependentObjects,
                why,
            )
        };
        let mut members = vec![];
        for (clone, record) in self.objects.clones_of(data_home, table_uuid).await? {
            match record {
                Some(o) if o.dropped_at.is_none() => {
                    if o.name.database != self.database {
                        return Err(aborted(format!(
                            "the clone {} in another database shares this table's files",
                            o.name
                        )));
                    }
                    members.push(ShareMember {
                        table: format!("{}.{}", o.name.schema, o.name.name),
                        table_uuid: clone.table_uuid,
                        recorded: true,
                    });
                }
                Some(o) => {
                    let until = restorable_until(&self.objects, &o).await?;
                    if until.is_some_and(|u| SystemTime::now() < u) {
                        return Err(aborted(format!(
                            "the dropped clone {} can still be restored and shares this table's files",
                            o.name
                        )));
                    }
                }
                None => {
                    if clone.name.database != self.database {
                        return Err(aborted(format!(
                            "the unrecorded clone {} in another database may share this table's files",
                            clone.name
                        )));
                    }
                    members.push(ShareMember {
                        table: format!("{}.{}", clone.name.schema, clone.name.name),
                        table_uuid: clone.table_uuid,
                        recorded: false,
                    });
                }
            }
        }
        Ok(members)
    }
}

#[async_trait::async_trait]
impl SharedFiles for CloneShares {
    async fn members(
        &self,
        data_home: &str,
        table_uuid: &str,
    ) -> iceberg::Result<Vec<ShareMember>> {
        self.members_of(data_home, table_uuid)
            .await
            .map_err(|e| Error::new(ErrorKind::DataInvalid, e.message))
    }
}
