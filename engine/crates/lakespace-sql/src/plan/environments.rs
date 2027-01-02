//! Development environments (grammar/ddl.md §3 (environments),
//! NSQL-DDL-035): an environment is branch `name` on every table of a
//! schema. `CREATE ENVIRONMENT` makes the branches, `USE ENVIRONMENT` reads
//! and inserts through them, `PROMOTE ENVIRONMENT` publishes each to `main`
//! and `DROP ENVIRONMENT` drops them. The branches are the record: there is
//! no other store.
use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::TableReference;
use datafusion::logical_expr::TableType;
use sqlparser::ast::{Ident, ObjectName, Query, TableFactor, TableVersion, VisitMut, VisitorMut};

use super::{LakeSpaceSession, ddl, materialized::PublishedTable, policy, views};
use crate::ast::{
    Alter, AlterAction, Environment, EnvironmentAction, ObjectKind, RefKind, Scope, Show,
    TableAction,
};
use crate::error::{ErrorCode, LakeSpaceError, Result};

/// `AT (BRANCH => 'name')`, as the parser writes it.
fn branch_version(name: &str) -> Option<TableVersion> {
    let sql = format!(
        "SELECT * FROM t AT (BRANCH => '{}')",
        name.replace('\'', "''")
    );
    let parsed = crate::LakeSpaceParser::new().parse_one(&sql).ok()?;
    let crate::ast::Statement::Query(query) = parsed.statement else {
        return None;
    };
    let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    match &select.from.first()?.relation {
        TableFactor::Table { version, .. } => version.clone(),
        _ => None,
    }
}

impl LakeSpaceSession {
    /// The session's environment branch of `table`, when it has one.
    pub(super) async fn environment_branch(&self, table: &TableReference) -> Option<String> {
        let (environment, hook) = (self.environment.as_ref()?, self.table_ddl.as_ref()?);
        let refs = hook.table_refs(table).await.ok()?;
        refs.iter()
            .any(|r| r.kind == RefKind::Branch && &r.name == environment)
            .then(|| environment.clone())
    }

    /// Reads each table of `query` that has the session environment's
    /// branch at that branch, unless the query names a point itself.
    pub(super) async fn enter_environment(&self, query: &mut Query) -> Result<()> {
        let Some(environment) = self.environment.clone() else {
            return Ok(());
        };
        let mut branched = HashSet::new();
        for name in views::table_names(&*query) {
            let Ok(full) = self.full_name(&name) else {
                continue;
            };
            if self.environment_branch(&full).await.is_some() {
                branched.insert(name.to_string());
            }
        }
        if branched.is_empty() {
            return Ok(());
        }
        let version = branch_version(&environment).ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::SyntaxError,
                "this environment name cannot be read",
            )
        })?;
        struct Enter<'a> {
            ctes: HashSet<String>,
            branched: &'a HashSet<String>,
            version: &'a TableVersion,
        }
        impl VisitorMut for Enter<'_> {
            type Break = ();
            fn pre_visit_table_factor(&mut self, t: &mut TableFactor) -> ControlFlow<()> {
                if let TableFactor::Table {
                    name,
                    version: version @ None,
                    args: None,
                    ..
                } = t
                    && !views::is_cte(name, &self.ctes)
                    && self.branched.contains(&name.to_string())
                {
                    *version = Some(self.version.clone());
                }
                ControlFlow::Continue(())
            }
        }
        let mut enter = Enter {
            ctes: views::cte_names(&*query),
            branched: &branched,
            version: &version,
        };
        let _ = query.visit(&mut enter);
        Ok(())
    }

    /// The schema an environment statement names, in full.
    fn environment_schema(&self, schema: Option<&ObjectName>) -> Result<(String, String)> {
        let (database, current) = self.current();
        let Some(name) = schema else {
            return Ok((database, current));
        };
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(|p| p.as_ident().map(ddl::column_name))
            .collect();
        match parts.as_slice() {
            [s] => Ok((database, s.clone())),
            [d, s] => Ok((d.clone(), s.clone())),
            _ => Err(LakeSpaceError::new(
                ErrorCode::SyntaxError,
                "an environment's schema is a schema or database.schema name",
            )),
        }
    }

    /// The tables of a schema an environment branches: its Iceberg tables,
    /// not its views, dynamic tables or stream pipeline targets.
    async fn environment_tables(
        &self,
        database: &str,
        schema: &str,
    ) -> Result<Vec<TableReference>> {
        let not_found = || {
            LakeSpaceError::new(
                ErrorCode::ObjectNotFound,
                format!("schema {database}.{schema} does not exist"),
            )
        };
        let provider = self
            .ctx
            .catalog(database)
            .and_then(|c| c.schema(schema))
            .ok_or_else(not_found)?;
        let mut names = provider.table_names();
        names.sort();
        let mut tables = vec![];
        for name in names {
            let Ok(Some(table)) = provider.table(&name).await else {
                continue;
            };
            if table.table_type() != TableType::Base
                || table.downcast_ref::<PublishedTable>().is_some()
            {
                continue;
            }
            tables.push(TableReference::full(database, schema, name.as_str()));
        }
        Ok(tables)
    }

    pub(super) async fn run_environment(&self, e: &Environment) -> Result<()> {
        let name = ddl::column_name(&e.name);
        if name == "main" {
            return Err(LakeSpaceError::new(
                ErrorCode::SyntaxError,
                "main is the tables themselves, not an environment",
            ));
        }
        let hook = self
            .table_ddl
            .as_ref()
            .ok_or_else(|| ddl::unsupported("environments"))?;
        let (database, schema) = self.environment_schema(e.schema.as_ref())?;
        let tables = self.environment_tables(&database, &schema).await?;
        // Every table first, so a refusal changes nothing.
        let mut has = HashMap::new();
        for table in &tables {
            let securable = policy::Securable::Table(table.clone());
            self.authorize(policy::Privilege::Alter, &securable).await?;
            if e.action == EnvironmentAction::Promote {
                self.authorize(policy::Privilege::Insert, &securable)
                    .await?;
            }
            let refs = hook.table_refs(table).await?;
            has.insert(
                table.clone(),
                refs.iter()
                    .find(|r| r.name == name)
                    .map(|r| r.kind == RefKind::Branch),
            );
        }
        let with: Vec<&TableReference> = tables
            .iter()
            .filter(|t| has.get(*t) == Some(&Some(true)))
            .collect();
        if let Some(tag) = tables.iter().find(|t| has.get(*t) == Some(&Some(false))) {
            return Err(LakeSpaceError::new(
                ErrorCode::ObjectExists,
                format!("table {tag} has a tag named {name}"),
            ));
        }
        match e.action {
            EnvironmentAction::Create { if_not_exists } => {
                if !with.is_empty() && !if_not_exists {
                    return Err(LakeSpaceError::new(
                        ErrorCode::ObjectExists,
                        format!("environment {name} exists in schema {database}.{schema}"),
                    )
                    .with_hint(
                        "use CREATE ENVIRONMENT IF NOT EXISTS to branch the tables that lack it",
                    ));
                }
                for table in tables.iter().filter(|t| !with.contains(t)) {
                    self.alter_table(&alter(
                        table,
                        TableAction::CreateRef {
                            kind: RefKind::Branch,
                            or_replace: false,
                            if_not_exists: true,
                            name: e.name.clone(),
                            at: None,
                            retain: None,
                        },
                    ))
                    .await?;
                }
            }
            EnvironmentAction::Drop { if_exists } => {
                if with.is_empty() && !if_exists {
                    return Err(missing(&name, &database, &schema));
                }
                for table in with {
                    self.alter_table(&alter(
                        table,
                        TableAction::DropRef {
                            kind: RefKind::Branch,
                            if_exists: true,
                            name: e.name.clone(),
                        },
                    ))
                    .await?;
                }
            }
            EnvironmentAction::Promote => {
                if with.is_empty() {
                    return Err(missing(&name, &database, &schema));
                }
                for table in &with {
                    hook.publishable(table, &name).await?;
                }
                for table in with {
                    self.alter_table(&alter(
                        table,
                        TableAction::PublishBranch {
                            name: e.name.clone(),
                        },
                    ))
                    .await
                    .map_err(|err| {
                        err.with_hint(
                            "the tables before it were published; PROMOTE ENVIRONMENT again \
                             publishes the rest",
                        )
                    })?;
                }
            }
        }
        Ok(())
    }

    /// `SHOW ENVIRONMENTS [LIKE ...] [IN SCHEMA s]`: each branch name of the
    /// schema's tables, with how many tables have it.
    pub(super) async fn show_environments(&self, show: &Show) -> Result<RecordBatch> {
        let schema = match &show.scope {
            None => None,
            Some(Scope::Schema(s)) => Some(s),
            Some(_) => {
                return Err(LakeSpaceError::new(
                    ErrorCode::SyntaxError,
                    "SHOW ENVIRONMENTS lists a schema's environments",
                )
                .with_hint("write SHOW ENVIRONMENTS IN SCHEMA <schema>"));
            }
        };
        let hook = self
            .table_ddl
            .as_ref()
            .ok_or_else(|| ddl::unsupported("environments"))?;
        let (database, schema) = self.environment_schema(schema)?;
        let mut counts: std::collections::BTreeMap<String, i64> = Default::default();
        for table in self.environment_tables(&database, &schema).await? {
            if self.readable(&table).await.is_err() {
                continue;
            }
            for r in hook.table_refs(&table).await.unwrap_or_default() {
                if r.kind == RefKind::Branch {
                    *counts.entry(r.name).or_default() += 1;
                }
            }
        }
        if let Some(pattern) = &show.like {
            counts.retain(|name, _| super::lower::ilike(pattern, name));
        }
        let schema_name = format!("{database}.{schema}");
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("name", DataType::Utf8, false),
                Field::new("schema_name", DataType::Utf8, false),
                Field::new("tables", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(
                    counts.keys().cloned().collect::<Vec<_>>(),
                )) as ArrayRef,
                Arc::new(StringArray::from(vec![schema_name; counts.len()])),
                Arc::new(Int64Array::from(
                    counts.values().copied().collect::<Vec<_>>(),
                )),
            ],
        )
        .map_err(|e| super::engine_error(e.into()))?;
        super::discovery::limited(batch, show.limit, self.show_limit)
    }
}

fn missing(name: &str, database: &str, schema: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ObjectNotFound,
        format!("environment {name} does not exist in schema {database}.{schema}"),
    )
}

fn alter(table: &TableReference, action: TableAction) -> Alter {
    let parts = [table.catalog(), table.schema(), Some(table.table())];
    Alter {
        kind: ObjectKind::Table,
        if_exists: false,
        name: ObjectName::from(
            parts
                .into_iter()
                .flatten()
                .map(|p| Ident::with_quote('"', p))
                .collect::<Vec<_>>(),
        ),
        action: AlterAction::Table(action),
    }
}
