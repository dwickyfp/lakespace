//! Expand a caller-visible semantic model into ordinary scans and aggregates.
//! The generated query follows the same policy and execution path as a SELECT.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::ControlFlow;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::common::TableReference;
use serde::Deserialize;
use sqlparser::ast::{
    BinaryOperator, Distinct, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr,
    Ident, Join, JoinConstraint, JoinOperator, ObjectNamePart, Query, SelectItem, SetExpr,
    TableAlias, TableFactor, TableWithJoins, UnaryOperator, Value, Visit, VisitMut, Visitor,
    VisitorMut, visit_expressions_mut,
};
use sqlparser::parser::Parser;

use super::LakeSpaceSession;
use crate::ast::folded;
use crate::dialect::LakeSpaceDialect;
use crate::error::{ErrorCode, LakeSpaceError, Result};
use crate::parser::LakeSpaceParser;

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

    fn relation(&self) -> Result<TableFactor> {
        Ok(TableFactor::Table {
            name: super::views::object_name(&self.reference()?),
            alias: Some(table_alias(&self.name.to_lowercase())),
            args: None,
            with_hints: vec![],
            version: None,
            with_ordinality: false,
            partitions: vec![],
            json_path: None,
            sample: None,
            index_hints: vec![],
        })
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
        let base = metrics.first().map(|m| m.base_dataset.as_str());
        if metrics
            .iter()
            .any(|m| Some(m.base_dataset.as_str()) != base)
        {
            return Err(unsupported(
                "SEMANTIC_VIEW metrics must share one base dataset",
            ));
        }
        let mut needed = BTreeSet::new();
        let mut bind = |expr: &Expr| {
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
            needed.insert(dataset);
            expression(dataset, &dim.expression, true)
        };
        let mut names = BTreeSet::new();
        let mut projection = vec![];
        let mut groups = vec![];
        for dimension in dimensions {
            let (_, name) = member(dimension)?;
            if !names.insert(name.clone()) {
                return Err(ambiguous());
            }
            let expr = bind(dimension)?;
            groups.push(expr.clone());
            projection.push(SelectItem::ExprWithAlias {
                expr,
                alias: Ident::with_quote('"', name),
            });
        }
        if let Some(filter) = &mut selection {
            crate::validate::semantic_filter(filter)?;
            if let ControlFlow::Break(e) = visit_expressions_mut(filter, |expr| {
                if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                    match bind(expr) {
                        Ok(value) => *expr = value,
                        Err(e) => return ControlFlow::Break(e),
                    }
                }
                ControlFlow::Continue(())
            }) {
                return Err(e);
            }
        }
        for metric in metrics {
            let name = metric.name.to_lowercase();
            if !names.insert(name.clone()) {
                return Err(ambiguous());
            }
            projection.push(SelectItem::ExprWithAlias {
                expr: expression(&metric.base_dataset, &metric.expression, false)?,
                alias: Ident::with_quote('"', name),
            });
        }
        // Only the fixed skeleton is SQL. Members, sources and predicates
        // are AST nodes, including parameter placeholders in the filter.
        let dialect = LakeSpaceDialect::new();
        let mut query = Parser::new(&dialect)
            .try_with_sql("SELECT 1 FROM t")
            .and_then(|mut p| p.parse_query())
            .map_err(|_| invalid())?;
        let SetExpr::Select(select) = query.body.as_mut() else {
            return Err(invalid());
        };
        select.projection = projection;
        select.selection = selection;
        if base.is_none() {
            select.distinct = Some(Distinct::Distinct);
        } else {
            select.group_by = GroupByExpr::Expressions(groups, vec![]);
        }
        select.from[0] = self.join_tree(base, needed)?;
        Ok(query)
    }
}

impl SemanticModel {
    /// Traverse declared edges in their safe direction. An extra incoming
    /// edge at any step of a required path makes that path ambiguous, even
    /// when the alternatives have different lengths.
    fn join_tree<'a>(
        &'a self,
        base: Option<&'a str>,
        needed: BTreeSet<&'a str>,
    ) -> Result<TableWithJoins> {
        let mut datasets = BTreeMap::new();
        for dataset in &self.datasets {
            if datasets.insert(dataset.name.as_str(), dataset).is_some() {
                return Err(ambiguous());
            }
        }
        let mut edges = BTreeMap::<_, Vec<_>>::new();
        for edge in &self.relationships {
            if matches!(edge.cardinality.as_str(), "many_to_one" | "one_to_one") {
                edges
                    .entry(edge.from_dataset.as_str())
                    .or_default()
                    .push(edge);
            }
        }
        // For dimensions alone, use the requested dataset from which all
        // others can be reached. Never invent a fact to connect two tables.
        let mut roots = base
            .into_iter()
            .chain(needed.iter().copied().filter(|_| base.is_none()));
        let mut tree = None;
        for root in &mut roots {
            let mut reached = BTreeSet::from([root]);
            let mut queue = vec![root];
            let mut parents = BTreeMap::<_, Vec<_>>::new();
            while let Some(from) = queue.pop() {
                for &edge in edges.get(from).into_iter().flatten() {
                    let to = edge.to_dataset.as_str();
                    parents.entry(to).or_default().push(edge);
                    if reached.insert(to) {
                        queue.push(to);
                    }
                }
            }
            if !needed.is_subset(&reached) {
                continue;
            }
            if tree.is_some() {
                return Err(ambiguous());
            }
            let relation = |name: &str| datasets.get(name).ok_or_else(invalid)?.relation();
            let mut from = TableWithJoins {
                relation: relation(root)?,
                joins: vec![],
            };
            let mut joined = BTreeSet::from([root]);
            for &target in &needed {
                let mut path = vec![];
                let mut current = target;
                while !joined.contains(current) {
                    let [edge] = parents.get(current).ok_or_else(invalid)?.as_slice() else {
                        return Err(ambiguous());
                    };
                    path.push(*edge);
                    current = &edge.from_dataset;
                }
                for edge in path.into_iter().rev() {
                    joined.insert(edge.to_dataset.as_str());
                    from.joins.push(Join {
                        relation: relation(&edge.to_dataset)?,
                        global: false,
                        join_operator: JoinOperator::Left(JoinConstraint::On(edge.predicate()?)),
                    });
                }
            }
            tree = Some(from);
        }
        tree.ok_or_else(|| {
            unsupported("the semantic view has no safe relationship path for these members")
        })
    }
}

impl SemanticRelationship {
    fn predicate(&self) -> Result<Expr> {
        if self.from_columns.len() != self.to_columns.len() || self.from_columns.len() > 32 {
            return Err(invalid());
        }
        let mut terms = vec![];
        for (from, to) in self.from_columns.iter().zip(&self.to_columns) {
            terms.push(Expr::BinaryOp {
                left: Box::new(expression(&self.from_dataset, from, true)?),
                op: BinaryOperator::Eq,
                right: Box::new(expression(&self.to_dataset, to, true)?),
            });
        }
        terms
            .into_iter()
            .reduce(|left, right| Expr::BinaryOp {
                left: Box::new(left),
                op: BinaryOperator::And,
                right: Box::new(right),
            })
            .ok_or_else(invalid)
    }
}
