//! Expand a caller-visible semantic model into ordinary scans and aggregates.
//! The generated query follows the same policy and execution path as a SELECT.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::TableReference;
use serde::Deserialize;
use sqlparser::ast::{
    BinaryOperator, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectNamePart,
    Query, SetExpr, TableAlias, TableFactor, UnaryOperator, Value, Visit, VisitMut, Visitor,
    VisitorMut, visit_expressions_mut,
};
use sqlparser::parser::Parser;

use super::LakeSpaceSession;
use crate::ast::folded;
use crate::dialect::LakeSpaceDialect;
use crate::error::{ErrorCode, LakeSpaceError, Result};
use crate::parser::LakeSpaceParser;
use crate::semantic_compile;

/// Returns the current visible version and verifies each source's catalog identity.
#[async_trait]
pub trait SemanticResolver: Send + Sync {
    async fn resolve(
        &self,
        user: &str,
        role: &str,
        database: &str,
        schema: &str,
        name: &str,
    ) -> Result<SemanticModel>;
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticModel {
    pub view_id: String,
    pub version: u64,
    pub fingerprint: String,
    pub datasets: Vec<SemanticDataset>,
    pub metrics: Vec<SemanticMetric>,
    pub relationships: Vec<SemanticRelationship>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticDataset {
    pub name: String,
    pub source: String,
    pub object_id: String,
    pub dimensions: Vec<SemanticDimension>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticDimension {
    pub name: String,
    pub expression: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticMetric {
    pub name: String,
    pub expression: String,
    pub base_dataset: String,
    pub allowed_dimensions: Vec<String>,
    pub non_additive_dimensions: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SemanticRelationship {
    pub from_dataset: String,
    pub to_dataset: String,
    pub from_columns: Vec<String>,
    pub to_columns: Vec<String>,
    pub cardinality: String,
}

fn unsupported(message: &'static str) -> LakeSpaceError {
    LakeSpaceError::new(ErrorCode::FeatureUnsupported, message).with_feature("query.semantic_view")
}

fn invalid() -> LakeSpaceError {
    unsupported("the semantic view definition is invalid or unsupported")
}

fn ambiguous() -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::AmbiguousName,
        "a semantic view member or relationship path is ambiguous",
    )
}

struct Names<'a> {
    session: &'a LakeSpaceSession,
    references: Vec<TableReference>,
}

impl Visitor for Names<'_> {
    type Break = LakeSpaceError;
    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::SemanticView { name, .. } = factor {
            match self.session.full_name(name) {
                Ok(reference) => self.references.push(reference),
                Err(e) => return ControlFlow::Break(e),
            }
        }
        ControlFlow::Continue(())
    }
}

struct Expand<'a> {
    session: &'a LakeSpaceSession,
    models: HashMap<TableReference, SemanticModel>,
}

impl VisitorMut for Expand<'_> {
    type Break = LakeSpaceError;
    fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::SemanticView {
            name,
            dimensions,
            metrics,
            facts,
            where_clause,
            alias,
        } = factor
        {
            if !facts.is_empty() || dimensions.is_empty() && metrics.is_empty() {
                return ControlFlow::Break(unsupported(
                    "SEMANTIC_VIEW requires dimensions or metrics and does not support FACTS",
                ));
            }
            let reference = match self.session.full_name(name) {
                Ok(r) => r,
                Err(e) => return ControlFlow::Break(e),
            };
            let Some(model) = self.models.get(&reference) else {
                return ControlFlow::Break(invalid());
            };
            let subquery = match model.query(dimensions, metrics, where_clause.take()) {
                Ok(q) => q,
                Err(e) => return ControlFlow::Break(e),
            };
            *factor = TableFactor::Derived {
                lateral: false,
                subquery,
                alias: Some(
                    alias
                        .take()
                        .unwrap_or_else(|| table_alias(reference.table())),
                ),
                sample: None,
            };
        }
        ControlFlow::Continue(())
    }
}

impl LakeSpaceSession {
    pub fn set_semantic_resolver(&mut self, resolver: Arc<dyn SemanticResolver>) {
        self.semantic_resolver = Some(resolver);
    }

    pub(super) async fn expand_semantic_views(&self, query: &mut Query) -> Result<()> {
        let mut names = Names {
            session: self,
            references: vec![],
        };
        if let ControlFlow::Break(e) = Visit::visit(query, &mut names) {
            return Err(e);
        }
        if names.references.is_empty() {
            return Ok(());
        }
        let (Some(user), Some(role)) = (&self.user, &self.role) else {
            return Err(LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "a semantic view requires a user and active role",
            ));
        };
        let resolver = self.semantic_resolver.as_ref().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::StorageUnavailable,
                "the semantic view catalog is unavailable",
            )
        })?;
        let mut expand = Expand {
            session: self,
            models: HashMap::new(),
        };
        for reference in names.references {
            if let std::collections::hash_map::Entry::Vacant(entry) = expand.models.entry(reference)
            {
                let key = entry.key();
                if self
                    .sandbox_database
                    .as_deref()
                    .is_some_and(|db| key.catalog() != Some(db))
                {
                    return Err(LakeSpaceError::new(
                        ErrorCode::PermissionDenied,
                        "the semantic view is outside the session database",
                    ));
                }
                if !self
                    .uses_parent(&super::policy::Securable::Table(key.clone()))
                    .await?
                {
                    return Err(LakeSpaceError::new(
                        ErrorCode::PermissionDenied,
                        "semantic view schema access denied",
                    ));
                }
                let model = resolver
                    .resolve(
                        user,
                        role,
                        key.catalog().ok_or_else(invalid)?,
                        key.schema().ok_or_else(invalid)?,
                        key.table(),
                    )
                    .await?;
                if model.version == 0
                    || model.view_id.trim().is_empty()
                    || model.fingerprint.len() != 64
                    || !model.fingerprint.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    return Err(invalid());
                }
                let sources = model
                    .datasets
                    .iter()
                    .map(SemanticDataset::reference)
                    .collect::<Result<Vec<_>>>()?;
                let ids = self.bind_semantic_sources(&sources).await?;
                if ids
                    .iter()
                    .ne(model.datasets.iter().map(|dataset| &dataset.object_id))
                {
                    return Err(LakeSpaceError::new(
                        ErrorCode::ObjectNotFound,
                        "a semantic view source has changed identity",
                    ));
                }
                entry.insert(model);
            }
        }
        match VisitMut::visit(query, &mut expand) {
            ControlFlow::Break(e) => Err(e),
            ControlFlow::Continue(()) => Ok(()),
        }
    }
}

impl LakeSpaceSession {
    /// Check every source before looking up IDs. The catalog can register
    /// previously untracked objects as a side effect of resolving IDs.
    pub async fn bind_semantic_sources(&self, sources: &[TableReference]) -> Result<Vec<String>> {
        let denied = || {
            LakeSpaceError::new(
                ErrorCode::PermissionDenied,
                "the session cannot bind semantic view sources",
            )
        };
        let (Some(_), Some(role), Some(policy)) = (&self.user, &self.role, &self.policy) else {
            return Err(denied());
        };
        if sources.is_empty() {
            return Err(invalid());
        }
        for source in sources {
            if source.schema().is_none()
                || source.catalog().is_none()
                || self
                    .sandbox_database
                    .as_deref()
                    .is_some_and(|db| Some(db) != source.catalog())
            {
                return Err(denied());
            }
            super::policy::read_policy(policy.as_ref(), source, role).await?;
        }
        let ddl = self.table_ddl.as_ref().ok_or_else(|| {
            LakeSpaceError::new(
                ErrorCode::StorageUnavailable,
                "the source catalog is unavailable",
            )
        })?;
        let ids = ddl.object_ids(sources).await?;
        if ids.len() != sources.len() || ids.iter().any(String::is_empty) {
            return Err(invalid());
        }
        Ok(ids)
    }
}

fn table_alias(name: &str) -> TableAlias {
    TableAlias {
        explicit: true,
        name: Ident::with_quote('"', name),
        columns: vec![],
        at: None,
    }
}

fn stored_expression(text: &str) -> Result<Expr> {
    if text.len() > 4096 {
        return Err(invalid());
    }
    let parsed = LakeSpaceParser::new()
        .parse_expression(text)
        .map_err(|_| invalid())?;
    if parsed.comment || !parsed.type_refs.is_empty() {
        return Err(invalid());
    }
    Ok(parsed.expr)
}

impl SemanticDataset {
    fn reference(&self) -> Result<TableReference> {
        let Expr::CompoundIdentifier(parts) = stored_expression(&self.source)? else {
            return Err(invalid());
        };
        let [db, schema, table] = parts.as_slice() else {
            return Err(invalid());
        };
        Ok(TableReference::full(
            folded(db),
            folded(schema),
            folded(table),
        ))
    }
}

fn member(expr: &Expr) -> Result<(Option<String>, String)> {
    match expr {
        Expr::Identifier(id) => Ok((None, folded(id))),
        Expr::CompoundIdentifier(parts) => match parts.as_slice() {
            [dataset, name] => Ok((Some(folded(dataset)), folded(name))),
            _ => Err(invalid()),
        },
        _ => Err(unsupported("SEMANTIC_VIEW members must be names")),
    }
}

fn column(dataset: &str, column: &str) -> Expr {
    Expr::CompoundIdentifier(vec![
        Ident::with_quote('"', dataset.to_lowercase()),
        Ident::with_quote('"', column),
    ])
}

/// A row expression can only read columns of its dataset. Above an
/// aggregate, arithmetic may combine aggregates and numeric constants.
fn qualify(expr: &mut Expr, dataset: &str, row: bool, depth: usize) -> Result<bool> {
    if depth > 32 {
        return Err(invalid());
    }
    match expr {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) if row => {
            let (owner, name) = member(expr)?;
            if owner.is_some_and(|o| o != dataset.to_lowercase()) {
                return Err(invalid());
            }
            *expr = column(dataset, &name);
            Ok(true)
        }
        Expr::Nested(e)
        | Expr::UnaryOp {
            op: UnaryOperator::Plus | UnaryOperator::Minus,
            expr: e,
        } => qualify(e, dataset, row, depth + 1),
        Expr::Value(v) if matches!(v.value, Value::Number(..)) => Ok(false),
        Expr::BinaryOp {
            left,
            op:
                BinaryOperator::Plus
                | BinaryOperator::Minus
                | BinaryOperator::Multiply
                | BinaryOperator::Divide,
            right,
        } => {
            let l = qualify(left, dataset, row, depth + 1)?;
            let r = qualify(right, dataset, row, depth + 1)?;
            Ok(l || r)
        }
        Expr::Function(f) if !row => {
            let [ObjectNamePart::Identifier(id)] = f.name.0.as_slice() else {
                return Err(invalid());
            };
            let name = folded(id);
            if !matches!(name.as_str(), "sum" | "avg" | "min" | "max" | "count")
                || id.quote_style.is_some()
                || f.uses_odbc_syntax
                || !matches!(f.parameters, FunctionArguments::None)
                || !f.within_group.is_empty()
                || f.filter.is_some()
                || f.null_treatment.is_some()
                || f.over.is_some()
            {
                return Err(invalid());
            }
            let FunctionArguments::List(args) = &mut f.args else {
                return Err(invalid());
            };
            if !args.clauses.is_empty() {
                return Err(invalid());
            }
            match args.args.as_mut_slice() {
                [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
                    if name == "count" && args.duplicate_treatment.is_none() => {}
                [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] => {
                    qualify(arg, dataset, true, depth + 1)?;
                }
                _ => return Err(invalid()),
            }
            Ok(true)
        }
        _ => Err(invalid()),
    }
}

fn expression(dataset: &str, text: &str, row: bool) -> Result<Expr> {
    let mut expr = stored_expression(text)?;
    if !qualify(&mut expr, dataset, row, 0)? {
        return Err(invalid());
    }
    Ok(expr)
}

fn unique<T>(mut matches: impl Iterator<Item = T>) -> Result<T> {
    let first = matches.next().ok_or_else(|| {
        LakeSpaceError::new(
            ErrorCode::ColumnNotFound,
            "the semantic view does not declare this member",
        )
    })?;
    if matches.next().is_some() {
        return Err(ambiguous());
    }
    Ok(first)
}

impl SemanticModel {
    fn dimension(&self, expr: &Expr) -> Result<(&str, &SemanticDimension)> {
        let (owner, name) = member(expr)?;
        unique(
            self.datasets
                .iter()
                .filter(|d| owner.as_ref().is_none_or(|o| *o == d.name.to_lowercase()))
                .flat_map(|d| d.dimensions.iter().map(move |dim| (d.name.as_str(), dim)))
                .filter(|(_, dim)| dim.name.to_lowercase() == name),
        )
    }

    fn metric(&self, expr: &Expr) -> Result<&SemanticMetric> {
        let (owner, name) = member(expr)?;
        unique(self.metrics.iter().filter(|m| {
            owner
                .as_ref()
                .is_none_or(|o| *o == m.base_dataset.to_lowercase())
                && m.name.to_lowercase() == name
        }))
    }

    /// Build the semantic plan, compile it with the engine's semantic
    /// compiler and put the caller's WHERE on its row-level SELECT. The
    /// compiler owns join paths, fanout and multi-fact rules; this adapter
    /// keeps the catalog model's own checks: stored expressions, the metric's
    /// allowed and non-additive dimensions, and parameterized filters.
    fn query(
        &self,
        dimensions: &[Expr],
        metrics: &[Expr],
        mut selection: Option<Expr>,
    ) -> Result<Box<Query>> {
        let metrics = metrics
            .iter()
            .map(|m| self.metric(m))
            .collect::<Result<Vec<_>>>()?;
        let mut fields: BTreeMap<String, Vec<semantic_compile::ir::Field>> = BTreeMap::new();
        let mut joins: BTreeSet<String> = BTreeSet::new();
        let mut filter_fields = 0;
        let mut bind = |expr: &Expr, output: Option<&str>| -> Result<Expr> {
            let (dataset, dim) = self.dimension(expr)?;
            let qualified = format!("{dataset}.{}", dim.name);
            let matches = |s: &String| {
                s.eq_ignore_ascii_case(&dim.name) || s.eq_ignore_ascii_case(&qualified)
            };
            for metric in &metrics {
                if metric.non_additive_dimensions.iter().any(matches)
                    || !metric.allowed_dimensions.is_empty()
                        && !metric.allowed_dimensions.iter().any(matches)
                {
                    return Err(unsupported("the metric does not support this dimension"));
                }
            }
            let value = expression(dataset, &dim.expression, true)?;
            let name = match output {
                Some(name) => name.to_owned(),
                None => {
                    joins.insert(dataset.to_lowercase());
                    filter_fields += 1;
                    format!("__lakespace_w{filter_fields}")
                }
            };
            fields
                .entry(dataset.to_lowercase())
                .or_default()
                .push(dimension_field(dataset, &name, &value));
            Ok(value)
        };
        let mut names = BTreeSet::new();
        let mut requested = vec![];
        for dimension in dimensions {
            let (_, name) = member(dimension)?;
            if !names.insert(name.clone()) {
                return Err(ambiguous());
            }
            bind(dimension, Some(&name))?;
            requested.push(name);
        }
        if let Some(filter) = &mut selection {
            crate::validate::semantic_filter(filter)?;
            if let ControlFlow::Break(e) = visit_expressions_mut(filter, |expr| {
                if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    match bind(expr, None) {
                        Ok(value) => *expr = value,
                        Err(e) => return ControlFlow::Break(e),
                    }
                }
                ControlFlow::Continue(())
            }) {
                return Err(e);
            }
        }
        let mut compiled_metrics = vec![];
        for metric in &metrics {
            let name = metric.name.to_lowercase();
            if !names.insert(name.clone()) {
                return Err(ambiguous());
            }
            compiled_metrics.push(semantic_compile::ir::Metric {
                name,
                expression: backticked(&expression(
                    &metric.base_dataset,
                    &metric.expression,
                    false,
                )?),
                base_dataset: metric.base_dataset.to_lowercase(),
                datatype: None,
                additivity: semantic_compile::ir::Additivity::Additive,
                default_time_dimension: None,
                allowed_dimensions: vec![],
                non_additive_dimensions: vec![],
                dependencies: vec![],
                filters: vec![],
                preferred_relationship_path: vec![],
            });
        }
        let bases: BTreeSet<&str> = compiled_metrics
            .iter()
            .map(|m| m.base_dataset.as_str())
            .collect();
        if bases.len() > 1 && selection.is_some() {
            return Err(unsupported(
                "SEMANTIC_VIEW filters metrics of one base dataset; query each fact on its own \
                 to filter them",
            ));
        }
        let model = self.compiler_model(fields, compiled_metrics)?;
        let plan = semantic_compile::plan::Plan {
            distinct: serde_json::Value::Bool(metrics.is_empty()),
            metrics: model.metrics.iter().map(|m| m.name.clone()).collect(),
            dimensions: requested,
            join_datasets: joins.into_iter().collect(),
            ..Default::default()
        };
        let sql = semantic_compile::compile_model(&model, &plan)
            .map_err(compile_error)?
            .sql;
        let dialect = LakeSpaceDialect::new();
        let mut query = Parser::new(&dialect)
            .try_with_sql(&sql)
            .and_then(|mut p| p.parse_query())
            .map_err(|_| invalid())?;
        if let Some(filter) = selection {
            // Only the compiled skeleton is SQL text. The caller's predicate,
            // its parameter placeholders included, stays an AST node.
            let SetExpr::Select(select) = query.body.as_mut() else {
                return Err(invalid());
            };
            select.selection = Some(match select.selection.take() {
                Some(existing) => Expr::BinaryOp {
                    left: Box::new(Expr::Nested(Box::new(existing))),
                    op: BinaryOperator::And,
                    right: Box::new(Expr::Nested(Box::new(filter))),
                },
                None => filter,
            });
        }
        Ok(query)
    }

    /// The catalog model as the semantic compiler reads it: every dataset,
    /// the requested dimensions and filter fields, a key field per
    /// relationship column, and the requested metrics.
    fn compiler_model(
        &self,
        mut fields: BTreeMap<String, Vec<semantic_compile::ir::Field>>,
        metrics: Vec<semantic_compile::ir::Metric>,
    ) -> Result<semantic_compile::ir::Model> {
        let mut names = BTreeSet::new();
        for dataset in &self.datasets {
            if !names.insert(dataset.name.to_lowercase()) {
                return Err(ambiguous());
            }
        }
        let mut relationships = vec![];
        for (index, edge) in self.relationships.iter().enumerate() {
            if edge.from_columns.len() != edge.to_columns.len()
                || edge.from_columns.is_empty()
                || edge.from_columns.len() > 32
            {
                return Err(invalid());
            }
            let mut keys =
                |dataset: &'_ str, columns: &[String], side: &str| -> Result<Vec<String>> {
                    if !self.datasets.iter().any(|d| d.name == dataset) {
                        return Err(invalid());
                    }
                    let mut out = vec![];
                    for (position, column) in columns.iter().enumerate() {
                        let name = format!("__lakespace_{side}{index}_{position}");
                        let value = expression(dataset, column, true)?;
                        fields
                            .entry(dataset.to_lowercase())
                            .or_default()
                            .push(dimension_field(dataset, &name, &value));
                        out.push(name);
                    }
                    Ok(out)
                };
            let from_columns = keys(&edge.from_dataset, &edge.from_columns, "f")?;
            let to_columns = keys(&edge.to_dataset, &edge.to_columns, "t")?;
            relationships.push(semantic_compile::ir::Relationship {
                name: format!("{}_{}_{index}", edge.from_dataset, edge.to_dataset).to_lowercase(),
                from_dataset: edge.from_dataset.to_lowercase(),
                to_dataset: edge.to_dataset.to_lowercase(),
                from_columns,
                to_columns,
                cardinality: edge.cardinality.clone(),
                preferred: false,
            });
        }
        let datasets = self
            .datasets
            .iter()
            .map(|dataset| {
                let reference = dataset.reference()?;
                Ok(semantic_compile::ir::Dataset {
                    name: dataset.name.to_lowercase(),
                    source: format!(
                        "{}.{}.{}",
                        reference.catalog().ok_or_else(invalid)?,
                        reference.schema().ok_or_else(invalid)?,
                        reference.table()
                    ),
                    fields: fields
                        .remove(&dataset.name.to_lowercase())
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(semantic_compile::ir::Model {
            fingerprint: self.fingerprint.clone(),
            datasets,
            metrics,
            relationships,
            named_filters: vec![],
            conformed_dimensions: vec![],
        })
    }
}

fn dimension_field(dataset: &str, name: &str, value: &Expr) -> semantic_compile::ir::Field {
    semantic_compile::ir::Field {
        name: name.to_owned(),
        dataset: dataset.to_lowercase(),
        expression: backticked(value),
        kind: semantic_compile::ir::FieldKind::Dimension,
        is_time: false,
    }
}

/// An expression as SQL text with every name in backquotes, as the semantic
/// compiler reads stored expressions.
fn backticked(expr: &Expr) -> String {
    let mut expr = expr.clone();
    let _ = visit_expressions_mut(&mut expr, |e| {
        match e {
            Expr::Identifier(id) => id.quote_style = Some('`'),
            Expr::CompoundIdentifier(parts) => {
                for part in parts {
                    part.quote_style = Some('`');
                }
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    expr.to_string()
}

/// The compiler's refusal as a semantic view error.
fn compile_error(error: semantic_compile::CompileError) -> LakeSpaceError {
    use crate::semantic_compile::ErrorKind;
    if error.message.starts_with("More than one relationship path") {
        return LakeSpaceError::new(ErrorCode::AmbiguousName, error.message);
    }
    match error.kind {
        ErrorKind::Fanout | ErrorKind::Additivity | ErrorKind::MultiFact => {
            LakeSpaceError::new(ErrorCode::FeatureUnsupported, error.message)
                .with_feature("query.semantic_view")
        }
        _ if error.message.starts_with("No relationship path") => {
            LakeSpaceError::new(ErrorCode::FeatureUnsupported, error.message)
                .with_feature("query.semantic_view")
        }
        _ => invalid(),
    }
}
