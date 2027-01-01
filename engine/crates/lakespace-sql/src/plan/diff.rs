//! `DIFF (a, b) KEY (k, ...)` (grammar/query.md §2.7, NSQL-QRY-020): the
//! rows that differ between two inputs with the same key, as a table.
//!
//! The parser writes the form as the derived table `(SELECT k, ... FROM a AS
//! lakespace$diff$from, b AS lakespace$diff$to)` ([`crate::parser`]). Once
//! both inputs are planned, [`apply`] replaces it with a full outer join of
//! the two inputs on the key, so each input is read as any other table: time
//! travel, views, grants and the role's policies apply to it unchanged.
//!
//! Output, one row per key whose rows differ:
//!
//! - `DIFF$ACTION`: `INSERT` (only in `b`), `DELETE` (only in `a`) or
//!   `UPDATE` (in both, with a column that differs).
//! - The key columns, then every other column: `b`'s value, or `a`'s for a
//!   deleted row. A column only one input has is `NULL` on the other side.
//! - `DIFF$CHANGED`: for an `UPDATE`, the names of the columns that differ;
//!   `NULL` otherwise.
//!
//! Values compare with `IS DISTINCT FROM`, so two `NULL`s are equal and a
//! `NULL` key matches a `NULL` key. A key column both inputs must have; a
//! key that is not unique in an input gives one row per matching pair.

use std::collections::HashSet;
use std::ops::ControlFlow;

use datafusion::common::DFSchema;
use sqlparser::ast::{
    Expr, Ident, ObjectNamePart, Query, SelectItem, SetExpr, TableFactor, Visit, VisitMut, Visitor,
    VisitorMut,
};
use sqlparser::parser::Parser;

use crate::dialect::LakeSpaceDialect;
use crate::error::{ErrorCode, LakeSpaceError, Result};
use crate::parser::{DIFF_FROM, DIFF_TO};

/// The column that marks a row as present in its input.
const PRESENT: &str = "lakespace$diff$row";
/// The action column of the output.
const ACTION: &str = "diff$action";
/// The changed-columns column of the output.
const CHANGED: &str = "diff$changed";
/// Placeholder tables of the expansion before the inputs go in.
const FROM_INPUT: &str = "lakespace$diff$a";
const TO_INPUT: &str = "lakespace$diff$b";

/// The next `DIFF` to expand, innermost first.
pub(crate) struct DiffJob {
    keys: Vec<Ident>,
    from: TableFactor,
    to: TableFactor,
}

impl DiffJob {
    /// `SELECT * FROM a`, whose output is the first input's columns.
    pub(crate) fn old_probe(&self) -> Result<Query> {
        probe(&self.from)
    }

    /// `SELECT * FROM b`.
    pub(crate) fn new_probe(&self) -> Result<Query> {
        probe(&self.to)
    }
}

fn is_input(f: &TableFactor, alias: &str) -> bool {
    let a = match f {
        TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } => alias,
        _ => return false,
    };
    a.as_ref()
        .is_some_and(|a| a.name.value.eq_ignore_ascii_case(alias))
}

/// The keys and inputs of a `DIFF` marker subquery.
fn marker(f: &TableFactor) -> Option<(Vec<Ident>, TableFactor, TableFactor)> {
    let TableFactor::Derived { subquery, .. } = f else {
        return None;
    };
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return None;
    };
    let [a, b] = select.from.as_slice() else {
        return None;
    };
    if !a.joins.is_empty()
        || !b.joins.is_empty()
        || !is_input(&a.relation, DIFF_FROM)
        || !is_input(&b.relation, DIFF_TO)
    {
        return None;
    }
    let keys = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(Expr::Identifier(id)) => Some(id.clone()),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let unaliased = |f: &TableFactor| {
        let mut f = f.clone();
        if let TableFactor::Table { alias, .. } | TableFactor::Derived { alias, .. } = &mut f {
            *alias = None;
        }
        f
    };
    Some((keys, unaliased(&a.relation), unaliased(&b.relation)))
}

/// Whether `query` holds a `DIFF`, expandable or not.
pub(crate) fn contains(query: &Query) -> bool {
    check_expanded(query).is_err()
}

/// The innermost `DIFF` of `query`, if it has one.
pub(crate) fn find(query: &Query) -> Option<DiffJob> {
    struct Find;
    impl Visitor for Find {
        type Break = DiffJob;
        fn post_visit_table_factor(&mut self, f: &TableFactor) -> ControlFlow<DiffJob> {
            match marker(f) {
                Some((keys, from, to)) => ControlFlow::Break(DiffJob { keys, from, to }),
                None => ControlFlow::Continue(()),
            }
        }
    }
    match query.visit(&mut Find) {
        ControlFlow::Break(job) => Some(job),
        ControlFlow::Continue(()) => None,
    }
}

fn parse_query(sql: &str) -> Result<Query> {
    let dialect = LakeSpaceDialect::new();
    Parser::new(&dialect)
        .try_with_sql(sql)
        .and_then(|mut p| p.parse_query())
        .map(|q| *q)
        .map_err(|e| LakeSpaceError::new(ErrorCode::Internal, format!("DIFF expansion: {e}")))
}

/// Puts `input` in place of the placeholder table `name` in `query`.
fn put(query: &mut Query, name: &str, input: &TableFactor) {
    struct Put<'a> {
        name: &'a str,
        input: &'a TableFactor,
    }
    impl VisitorMut for Put<'_> {
        type Break = ();
        fn pre_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<()> {
            if let TableFactor::Table { name, .. } = f
                && let [ObjectNamePart::Identifier(id)] = name.0.as_slice()
                && id.value.eq_ignore_ascii_case(self.name)
            {
                *f = self.input.clone();
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let _ = query.visit(&mut Put { name, input });
}

fn probe(input: &TableFactor) -> Result<Query> {
    let mut q = parse_query(&format!("SELECT * FROM {FROM_INPUT}"))?;
    put(&mut q, FROM_INPUT, input);
    Ok(q)
}

fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn literal(name: &str) -> String {
    format!("'{}'", name.replace('\'', "''"))
}

fn no_key(key: &Ident) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::ColumnNotFound,
        format!("DIFF key {} is not a column of both inputs", key.value),
    )
}

/// The input's column names, refusing one named twice.
fn columns(schema: &DFSchema) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut out = vec![];
    for f in schema.fields() {
        if !seen.insert(f.name().clone()) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("a DIFF input has two columns named {}", f.name()),
            ));
        }
        out.push(f.name().clone());
    }
    Ok(out)
}

/// The column of `names` a key names: quoted, exactly; unquoted, the one
/// column that matches ignoring case.
fn key_column<'a>(names: &'a [String], key: &Ident) -> Option<&'a String> {
    if let Some(n) = names.iter().find(|n| **n == key.value) {
        return Some(n);
    }
    if key.quote_style.is_some() {
        return None;
    }
    let mut found = names.iter().filter(|n| n.eq_ignore_ascii_case(&key.value));
    match (found.next(), found.next()) {
        (Some(n), None) => Some(n),
        _ => None,
    }
}

/// The expansion of `job`, given both inputs' output columns.
fn expansion(job: &DiffJob, from: &DFSchema, to: &DFSchema) -> Result<Query> {
    let from_cols = columns(from)?;
    let to_cols = columns(to)?;
    if job.keys.is_empty() {
        return Err(LakeSpaceError::new(
            ErrorCode::SyntaxError,
            "DIFF needs at least one KEY column",
        ));
    }
    let mut keys: Vec<String> = vec![];
    for key in &job.keys {
        let (Some(f), Some(t)) = (key_column(&from_cols, key), key_column(&to_cols, key)) else {
            return Err(no_key(key));
        };
        if f != t {
            return Err(no_key(key));
        }
        if keys.contains(t) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("DIFF key {} is named twice", key.value),
            ));
        }
        keys.push(t.clone());
    }
    for reserved in [ACTION, CHANGED] {
        if from_cols
            .iter()
            .chain(&to_cols)
            .any(|c| c.eq_ignore_ascii_case(reserved))
        {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("a DIFF input has a column named {reserved}"),
            ));
        }
    }
    let p = quoted(PRESENT);
    let (fa, ta) = ("lakespace$diff$f", "lakespace$diff$t");
    let f = |c: &str| format!("{fa}.{}", quoted(c));
    let t = |c: &str| format!("{ta}.{}", quoted(c));
    let mut select = vec![format!(
        "CASE WHEN {fa}.{p} IS NULL THEN 'INSERT' WHEN {ta}.{p} IS NULL THEN 'DELETE' \
         ELSE 'UPDATE' END AS {}",
        quoted(ACTION)
    )];
    for k in &keys {
        select.push(format!("COALESCE({}, {}) AS {}", t(k), f(k), quoted(k)));
    }
    let mut changed = vec![];
    let others = to_cols
        .iter()
        .chain(from_cols.iter().filter(|c| !to_cols.contains(c)))
        .filter(|c| !keys.contains(c));
    for c in others {
        let (in_from, in_to) = (from_cols.contains(c), to_cols.contains(c));
        let (value, differs) = match (in_from, in_to) {
            (true, true) => (
                format!("CASE WHEN {ta}.{p} IS NULL THEN {} ELSE {} END", f(c), t(c)),
                format!("{} IS DISTINCT FROM {}", f(c), t(c)),
            ),
            (false, _) => (t(c), format!("{} IS NOT NULL", t(c))),
            (_, false) => (f(c), format!("{} IS NOT NULL", f(c))),
        };
        select.push(format!("{value} AS {}", quoted(c)));
        changed.push((c, differs));
    }
    let names = std::iter::once("CAST(NULL AS VARCHAR)".to_owned())
        .chain(
            changed
                .iter()
                .map(|(c, d)| format!("CASE WHEN {d} THEN {} END", literal(c))),
        )
        .collect::<Vec<_>>()
        .join(", ");
    select.push(format!(
        "CASE WHEN {fa}.{p} IS NOT NULL AND {ta}.{p} IS NOT NULL \
         THEN ARRAY_CONSTRUCT_COMPACT({names}) END AS {}",
        quoted(CHANGED)
    ));
    let on = keys
        .iter()
        .map(|k| format!("{} IS NOT DISTINCT FROM {}", f(k), t(k)))
        .collect::<Vec<_>>()
        .join(" AND ");
    let mut filter = vec![format!("{fa}.{p} IS NULL"), format!("{ta}.{p} IS NULL")];
    filter.extend(changed.iter().map(|(_, d)| format!("({d})")));
    let sql = format!(
        "SELECT {} FROM (SELECT *, TRUE AS {p} FROM {FROM_INPUT}) AS {fa} \
         FULL OUTER JOIN (SELECT *, TRUE AS {p} FROM {TO_INPUT}) AS {ta} ON {on} WHERE {}",
        select.join(", "),
        filter.join(" OR ")
    );
    let mut q = parse_query(&sql)?;
    put(&mut q, FROM_INPUT, &job.from);
    put(&mut q, TO_INPUT, &job.to);
    Ok(q)
}

/// Replaces the `DIFF` [`find`] found with its expansion.
pub(crate) fn apply(
    query: &mut Query,
    job: &DiffJob,
    from: &DFSchema,
    to: &DFSchema,
) -> Result<()> {
    let expanded = expansion(job, from, to)?;
    struct Apply {
        expanded: Option<Query>,
    }
    impl VisitorMut for Apply {
        type Break = ();
        fn post_visit_table_factor(&mut self, f: &mut TableFactor) -> ControlFlow<()> {
            if marker(f).is_none() {
                return ControlFlow::Continue(());
            }
            let TableFactor::Derived { subquery, .. } = f else {
                return ControlFlow::Continue(());
            };
            if let Some(q) = self.expanded.take() {
                **subquery = q;
            }
            ControlFlow::Break(())
        }
    }
    let _ = query.visit(&mut Apply {
        expanded: Some(expanded),
    });
    Ok(())
}

/// Refuses a query that still holds a `DIFF` input that [`find`] did not
/// expand: it would otherwise plan as a cross join of the two inputs.
pub(crate) fn check_expanded(query: &Query) -> Result<()> {
    struct Left;
    impl Visitor for Left {
        type Break = ();
        fn pre_visit_table_factor(&mut self, f: &TableFactor) -> ControlFlow<()> {
            if is_input(f, DIFF_FROM) || is_input(f, DIFF_TO) {
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    match query.visit(&mut Left) {
        ControlFlow::Break(()) => Err(LakeSpaceError::new(
            ErrorCode::FeatureUnsupported,
            "this DIFF form is not supported",
        )
        .with_hint("write DIFF (a, b) KEY (column, ...) after FROM or JOIN")),
        ControlFlow::Continue(()) => Ok(()),
    }
}
