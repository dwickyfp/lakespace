//! `CREATE TABLE | SCHEMA ... CLONE` (grammar/ddl.md §2 and §3,
//! NSQL-DDL-029, NSQL-DDL-030).
//!
//! A clone shares its source's data files instead of copying them: the
//! table DDL hook writes only metadata ([`super::ddl::TableDdl::clone_table`]).
//! After it, the clone and its source change independently.
//!
//! Who may clone: `SELECT` on each table (and view) cloned, and `CREATE` on
//! the target schema (a table) or database (a schema). The clone belongs to
//! the creating role; grants on the source are not copied. A table with a
//! row access or masking policy is refused: the policies follow the table's
//! name, so its clone would be ungoverned.
//!
//! `CLONE ... AT | BEFORE (...)` starts the clone from that point of the
//! source's history. A schema clone takes every table at the same instant,
//! so it takes `TIMESTAMP` or `OFFSET`, not `SNAPSHOT`.
//!
//! A schema clone copies the schema's tables and views. A view reads the
//! clones of the tables and views it read in the source schema, and keeps
//! reading what it read elsewhere. Streams, tasks, dynamic tables, stages,
//! pipes and functions are not cloned; the notice names them. When any step
//! fails, the new schema is dropped again.

use std::collections::{BTreeMap, HashMap};

use datafusion::common::TableReference;

use crate::ast::{CloneSource, Create, CreateBody, Point};
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::ddl::{NewClone, NewSchema, RecordKind, TableDdl};
use super::params::Parameters;
use super::travel::TravelPoint;
use super::views::NewView;
use super::{LakeSpaceSession, policy};

fn unsupported(what: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::FeatureUnsupported,
        format!("{what} is not served"),
    )
}

/// The clone a `CREATE` names, if any.
pub(crate) fn clone_of(body: &CreateBody) -> Option<&CloneSource> {
    match body {
        CreateBody::Table(t) => t.clone.as_ref(),
        CreateBody::Schema { clone, .. } | CreateBody::Database { clone, .. } => clone.as_ref(),
        _ => None,
    }
}

impl LakeSpaceSession {
    /// `CREATE [OR REPLACE] TABLE | SCHEMA [IF NOT EXISTS] n CLONE s [AT |
    /// BEFORE (...)]`.
    pub(crate) async fn create_clone(&self, c: &Create, params: &Parameters) -> Result<()> {
        let Some(clone) = clone_of(&c.body) else {
            return Err(LakeSpaceError::new(ErrorCode::Internal, "not a clone"));
        };
        let properties = match &c.body {
            CreateBody::Table(t) => &t.properties,
            CreateBody::Schema { properties, .. } | CreateBody::Database { properties, .. } => {
                properties
            }
            _ => return Err(LakeSpaceError::new(ErrorCode::Internal, "not a clone")),
        };
        if !properties.is_empty() {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "a clone takes its source's properties",
            )
            .with_hint("change them with ALTER after the clone is made"));
        }
        let hook = self.table_ddl.clone().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "this database does not take DDL",
            )
        })?;
        match &c.body {
            CreateBody::Table(_) => self.clone_table(c, clone, params, hook.as_ref()).await,
            CreateBody::Schema { .. } => self.clone_schema(c, clone, params, hook.as_ref()).await,
            _ => Err(unsupported("CREATE DATABASE ... CLONE").with_hint(
                "clone its schemas with CREATE SCHEMA ... CLONE, or its tables with CREATE TABLE ... CLONE",
            )),
        }
    }

    /// The point a clone starts from. A schema's tables share one instant.
    async fn clone_point(
        &self,
        clone: &CloneSource,
        params: &Parameters,
        one_table: bool,
    ) -> Result<Option<(TravelPoint, bool)>> {
        let Some((before, point)) = &clone.at else {
            return Ok(None);
        };
        if !one_table && matches!(point, Point::Snapshot(_) | Point::Branch(_) | Point::Tag(_)) {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "a snapshot ID, branch or tag names one table's history",
            )
            .with_hint("clone a schema AT (TIMESTAMP => ...) or AT (OFFSET => ...)"));
        }
        Ok(Some((self.travel_point(point, params).await?, *before)))
    }

    /// Whether the active role may read `table`, decided as a scan of it is
    /// ([`policy::read_policy`]): a grant, ownership, or `SELECT` in the
    /// policy store. A clone copies what the role could read, so it needs
    /// no more and no less.
    pub(super) async fn readable(&self, table: &TableReference) -> Result<()> {
        let Some(provider) = &self.policy else {
            return Ok(());
        };
        let role = self.role.as_deref().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the session has no active role",
            )
            .with_hint("USE ROLE <role> first")
        })?;
        policy::read_policy(provider.as_ref(), table, role)
            .await
            .map(|_| ())
    }

    /// Refuses a table that a row access or masking policy governs.
    fn refuse_governed(&self, table: &TableReference) -> Result<()> {
        if let Some(provider) = &self.policy
            && !provider.bound_columns(table)?.is_empty()
        {
            return Err(LakeSpaceError::new(
                ErrorCode::DependentObjects,
                format!(
                    "table {table} has a row access or masking policy, which would not govern its clone"
                ),
            )
            .with_hint(
                "use CREATE TABLE ... AS SELECT, which reads it through the policies",
            ));
        }
        Ok(())
    }

    async fn clone_table(
        &self,
        c: &Create,
        clone: &CloneSource,
        params: &Parameters,
        hook: &dyn TableDdl,
    ) -> Result<()> {
        let source = self.full_name(&clone.source)?;
        let target = self.full_name(&c.name)?;
        if hook.view(&source).await?.is_some() {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                format!("{source} is a view; a view is cloned with its schema"),
            ));
        }
        self.readable(&source).await?;
        self.authorize(
            policy::Privilege::Create,
            &policy::Securable::Schema {
                database: target.catalog().unwrap_or_default().to_owned(),
                schema: target.schema().unwrap_or_default().to_owned(),
            },
        )
        .await?;
        if c.or_replace && self.ctx.table_exist(target.clone()).unwrap_or(false) {
            self.authorize(
                policy::Privilege::Ownership,
                &policy::Securable::Table(target.clone()),
            )
            .await?;
        }
        self.refuse_governed(&source)?;
        let new = NewClone {
            point: self.clone_point(clone, params, true).await?,
            owner_role: self.role.clone(),
            replace: c.or_replace,
        };
        match hook.clone_table(&source, &target, &new).await {
            Err(e) if e.code == ErrorCode::ObjectExists && c.if_not_exists => {
                self.leave_notice(format!(
                    "table {target} already exists; nothing was created"
                ));
                Ok(())
            }
            other => other.map(|created| self.leave_created(created)),
        }
    }

    async fn clone_schema(
        &self,
        c: &Create,
        clone: &CloneSource,
        params: &Parameters,
        hook: &dyn TableDdl,
    ) -> Result<()> {
        let (from_db, from) = self.schema_name(&clone.source)?;
        let (database, schema) = self.schema_name(&c.name)?;
        if from_db != database {
            return Err(
                unsupported("CREATE SCHEMA ... CLONE of another database's schema")
                    .with_hint("clone the schema within its database"),
            );
        }
        if c.or_replace {
            return Err(unsupported("CREATE OR REPLACE SCHEMA")
                .with_hint("drop the schema first, or use IF NOT EXISTS"));
        }
        self.authorize(
            policy::Privilege::Create,
            &policy::Securable::Database(database.clone()),
        )
        .await?;
        let provider = self
            .ctx
            .catalog(&from_db)
            .and_then(|catalog| catalog.schema(&from))
            .ok_or_else(|| {
                LakeSpaceError::new(
                    ErrorCode::ObjectNotFound,
                    format!("schema {from_db}.{from} does not exist"),
                )
            })?;
        let point = self.clone_point(clone, params, false).await?;
        let records: Vec<_> = hook
            .objects(&from_db)
            .await?
            .into_iter()
            .filter(|o| o.schema == from)
            .collect();
        let kind_of: HashMap<&str, RecordKind> =
            records.iter().map(|o| (o.name.as_str(), o.kind)).collect();
        // The catalog's tables, recorded or not; a dynamic table is
        // refreshed from its query and is not cloned.
        let mut tables: Vec<String> = provider
            .table_names()
            .into_iter()
            .filter(|t| matches!(kind_of.get(t.as_str()), None | Some(RecordKind::Table)))
            .collect();
        tables.sort();
        let views: Vec<_> = records
            .iter()
            .filter(|o| o.kind == RecordKind::View)
            .collect();
        let skipped: Vec<String> = records
            .iter()
            .filter(|o| {
                matches!(
                    o.kind,
                    RecordKind::Stream | RecordKind::Task | RecordKind::DynamicTable
                )
            })
            .map(|o| o.name.clone())
            .collect();
        let full = |schema: &str, name: &str| {
            TableReference::full(database.clone(), schema.to_owned(), name.to_owned())
        };
        for t in &tables {
            let source = full(&from, t);
            self.readable(&source).await?;
            self.refuse_governed(&source)?;
        }
        for v in &views {
            self.readable(&full(&from, &v.name)).await?;
        }
        let schema_record = records.iter().find(|o| o.kind == RecordKind::Schema);
        let new = NewSchema {
            owner_role: self.role.clone(),
            comment: schema_record.and_then(|o| o.comment.clone()),
            retention_days: None,
        };
        match hook.create_schema(&database, &schema, &new).await {
            Err(e) if e.code == ErrorCode::ObjectExists && c.if_not_exists => {
                self.leave_notice(format!(
                    "schema {database}.{schema} already exists; nothing was created"
                ));
                return Ok(());
            }
            other => other?,
        };
        let filled = async {
            let mut ids = BTreeMap::new();
            for t in &tables {
                let (source, target) = (full(&from, t), full(&schema, t));
                hook.clone_table(
                    &source,
                    &target,
                    &NewClone {
                        point: point.clone(),
                        owner_role: self.role.clone(),
                        replace: false,
                    },
                )
                .await?;
                let old = hook.object_ids(std::slice::from_ref(&source)).await?;
                let new = hook.object_ids(std::slice::from_ref(&target)).await?;
                ids.extend(old.into_iter().zip(new));
            }
            let views: Vec<(String, Option<String>)> = views
                .iter()
                .map(|v| (v.name.clone(), v.comment.clone()))
                .collect();
            self.clone_views(hook, &database, &from, &schema, &views, &mut ids)
                .await
        };
        if let Err(e) = filled.await {
            if hook.drop_schema(&database, &schema, true).await.is_err() {
                self.leave_notice(format!(
                    "the clone failed and schema {database}.{schema} could not be dropped again"
                ));
            }
            return Err(e);
        }
        if !skipped.is_empty() {
            self.leave_notice(format!(
                "schema {database}.{schema} was cloned with its tables and views; not cloned: {}",
                skipped.join(", ")
            ));
        }
        Ok(())
    }

    /// Recreates the views of `from` in `to`, each reading the clones of
    /// the sources `ids` maps (source object ID to clone object ID), in an
    /// order where a view's in-schema views exist first.
    async fn clone_views(
        &self,
        hook: &dyn TableDdl,
        database: &str,
        from: &str,
        to: &str,
        views: &[(String, Option<String>)],
        ids: &mut BTreeMap<String, String>,
    ) -> Result<()> {
        let mut pending: Vec<(TableReference, super::views::ViewDefinition, Option<String>)> =
            vec![];
        for (name, comment) in views {
            let source = TableReference::full(database.to_owned(), from.to_owned(), name.clone());
            let Some(definition) = hook.view(&source).await? else {
                continue;
            };
            pending.push((source, definition, comment.clone()));
        }
        let in_schema: Vec<String> = pending.iter().map(|(_, d, _)| d.id.clone()).collect();
        while !pending.is_empty() {
            let before = pending.len();
            let mut left = vec![];
            for (source, definition, comment) in pending {
                let waits = definition
                    .sources
                    .keys()
                    .any(|id| in_schema.contains(id) && !ids.contains_key(id));
                if waits {
                    left.push((source, definition, comment));
                    continue;
                }
                // Sources are stored as quoted object IDs (views::source_name).
                let mut text = definition.definition.clone();
                let mut sources: Vec<String> = vec![];
                for id in definition.sources.keys() {
                    match ids.get(id) {
                        Some(new) => {
                            text = text.replace(&format!("\"{id}\""), &format!("\"{new}\""));
                            sources.push(new.clone());
                        }
                        None => sources.push(id.clone()),
                    }
                }
                sources.sort();
                sources.dedup();
                let target = TableReference::full(
                    database.to_owned(),
                    to.to_owned(),
                    source.table().to_owned(),
                );
                hook.create_view(
                    &target,
                    &NewView {
                        definition: text,
                        columns: definition.columns.clone(),
                        sources,
                        owner_role: self.role.clone(),
                        comment,
                    },
                )
                .await?;
                let new = hook.object_ids(std::slice::from_ref(&target)).await?;
                if let Some(new) = new.into_iter().next() {
                    ids.insert(definition.id.clone(), new);
                }
            }
            if left.len() == before {
                return Err(LakeSpaceError::new(
                    ErrorCode::Internal,
                    "the schema's views read each other in a cycle",
                ));
            }
            pending = left;
        }
        Ok(())
    }
}
