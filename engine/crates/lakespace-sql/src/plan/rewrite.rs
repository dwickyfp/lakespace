//! Answering a query from a dynamic table (grammar/query.md §2.8,
//! NSQL-QRY-021).
//!
//! A query whose text, with every table it reads named in full, is the
//! definition of a dynamic table or stream pipeline of the current database
//! reads that table's published snapshot instead, when all of these hold:
//!
//! - the query is deterministic (no current time, random value or user
//!   function) and joins, groups, windows or removes duplicates, so the
//!   stored rows are worth reading;
//! - the snapshot was computed from exactly the table snapshots the query is
//!   bound to (a compaction that keeps the rows counts as the same data);
//! - the reader may read the dynamic table, no row filter or mask of its
//!   own applies to the reader, and the reader's effective row filters and
//!   masks on every source are the ones the refresh ran under
//!   ([`super::materialized::PublishedTable`] checks these);
//! - the stored columns have the query's types.
//!
//! Otherwise the query runs as written. The answer is the same either way:
//! only where it is read from changes.
use arrow::datatypes::DataType;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use datafusion::common::TableReference;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::datasource::source_as_provider;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use sqlparser::ast::{ObjectName, Query};

use super::materialized::{PublishedTable, SourceRead};
use super::{LakeSpaceSession, result_cache, views};
use crate::ast::{ParsedStatement, Statement};
use crate::error::Result;

/// The snapshot a table scan of the query is bound to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundRead {
    pub table_uuid: String,
    /// `0`: the table has no snapshot.
    pub snapshot_id: i64,
    /// The last snapshot at or before `snapshot_id` that changed the rows;
    /// `0` when unknown.
    pub data_snapshot_id: i64,
    pub schema_id: i32,
}

impl BoundRead {
    /// Whether this scan reads the rows `read` was computed from.
    fn reads(&self, read: &SourceRead) -> bool {
        self.table_uuid == read.table_uuid
            && self.schema_id == read.schema_id
            && match read.snapshot_id {
                None => self.snapshot_id == 0,
                Some(id) => {
                    self.snapshot_id == id
                        || (self.data_snapshot_id != 0 && self.data_snapshot_id == id)
                }
            }
    }
}

/// `query` with every table it reads renamed by `names` (written name to
/// full name), as text: two queries with the same text read the same tables
/// the same way.
pub fn canonical(mut query: Query, names: &HashMap<String, ObjectName>) -> String {
    views::rename(&mut query, names);
    normalized(&query.to_string())
}

/// `sql` with unquoted words in lower case and no whitespace between
/// tokens: unquoted names fold, so the case they are written in and the
/// spacing mean nothing.
fn normalized(sql: &str) -> String {
    use sqlparser::tokenizer::{Token, Tokenizer};
    let dialect = crate::dialect::LakeSpaceDialect::new();
    let Ok(tokens) = Tokenizer::new(&dialect, sql).tokenize() else {
        return sql.to_owned();
    };
    let mut out = String::with_capacity(sql.len());
    for token in tokens {
        match token {
            Token::Whitespace(_) => {}
            Token::Word(w) if w.quote_style.is_none() => {
                out.push_str(&w.value.to_lowercase());
                out.push(' ');
            }
            other => {
                out.push_str(&other.to_string());
                out.push(' ');
            }
        }
    }
    out
}

/// The canonical text of a dynamic table's definition `sql`, whose tables
/// `sources` names in full by the name as written. `None` when the
/// definition cannot be matched textually (it is not a plain query, or it
/// has complex casts or stage reads, whose text stands for state outside it).
pub fn canonical_definition(
    sql: &str,
    sources: &BTreeMap<String, TableReference>,
) -> Option<String> {
    let parsed = crate::LakeSpaceParser::new().parse_one(sql).ok()?;
    if !parsed.type_refs.is_empty() || !parsed.stage_reads.is_empty() {
        return None;
    }
    let Statement::Query(query) = parsed.statement else {
        return None;
    };
    let names = sources
        .iter()
        .map(|(written, full)| (written.clone(), views::object_name(full)))
        .collect();
    Some(canonical(*query, &names))
}

/// Whether reading stored rows can pay for itself, and the plan always
/// answers the same from the same snapshots.
fn worth_answering(plan: &LogicalPlan) -> bool {
    let mut derived = false;
    let mut eligible = true;
    let _ = plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::Aggregate(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Window(_)
            | LogicalPlan::Distinct(_) => derived = true,
            LogicalPlan::Projection(_)
            | LogicalPlan::Filter(_)
            | LogicalPlan::Sort(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Values(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::EmptyRelation(_)
            | LogicalPlan::TableScan(_) => {}
            _ => eligible = false,
        }
        for expr in node.expressions() {
            if expr
                .exists(|e| Ok(!result_cache::eligible(e)))
                .unwrap_or(true)
            {
                eligible = false;
            }
        }
        Ok(if eligible {
            TreeNodeRecursion::Continue
        } else {
            TreeNodeRecursion::Stop
        })
    });
    derived && eligible
}

/// Whether a stored column of type `stored` holds the values of a query
/// column of type `wanted`: the same type, text in another layout, or a
/// whole number a dynamic table stores as `DECIMAL(p, 0)` (a `SUM` of
/// integers). The read casts it back; a value that no longer fits fails the
/// query rather than answering it with another value.
fn same_values(stored: &DataType, wanted: &DataType) -> bool {
    use DataType as D;
    let text = |t: &DataType| matches!(t, D::Utf8 | D::LargeUtf8 | D::Utf8View);
    stored == wanted
        || (text(stored) && text(wanted))
        || (wanted.is_integer() && matches!(stored, D::Decimal128(_, 0) | D::Decimal256(_, 0)))
}

/// Each table scan of `plan`, with the provider behind it.
fn scans(plan: &LogicalPlan) -> Vec<Arc<dyn datafusion::catalog::TableProvider>> {
    let mut out = vec![];
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Ok(provider) = source_as_provider(&scan.source)
        {
            out.push(provider);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    out
}

impl LakeSpaceSession {
    /// The plan that reads the dynamic table `stmt`'s query is the
    /// definition of, when it answers `plan` now; `None` otherwise.
    pub(super) async fn answer_from_dynamic_table(
        &self,
        stmt: &ParsedStatement,
        plan: &LogicalPlan,
    ) -> Result<Option<LogicalPlan>> {
        let (Statement::Query(query), Some(hook)) = (&stmt.statement, &self.table_ddl) else {
            return Ok(None);
        };
        // Stored rows keep no order, and a limit picks among them.
        if self.in_transaction()
            || query.order_by.is_some()
            || query.limit_clause.is_some()
            || query.fetch.is_some()
            || !stmt.type_refs.is_empty()
            || !stmt.stage_reads.is_empty()
            || !worth_answering(plan)
        {
            return Ok(None);
        }
        // A dynamic table reads tables of its own database, so the query's
        // tables name the one database whose definitions can match.
        let mut names = HashMap::new();
        let mut database = None;
        for name in views::table_names(query.as_ref()) {
            let Ok(full) = self.full_name(&name) else {
                return Ok(None);
            };
            let catalog = full.catalog().unwrap_or_default().to_owned();
            if database.get_or_insert_with(|| catalog.clone()) != &catalog {
                return Ok(None);
            }
            names.insert(name.to_string(), views::object_name(&full));
        }
        let Some(database) = database else {
            return Ok(None);
        };
        let Ok(index) = hook.materializations(&database).await else {
            return Ok(None);
        };
        if index.is_empty() {
            return Ok(None);
        }
        let Some(target) = index.get(&canonical((**query).clone(), &names)) else {
            return Ok(None);
        };
        // Every scan of the query is a bound table read.
        let mut bound = vec![];
        for provider in scans(plan) {
            match hook.bound_read(provider.as_ref()) {
                Some(read) => bound.push(read),
                None => return Ok(None),
            }
        }
        let Some(read) = self.read_dynamic_table(target).await else {
            return Ok(None);
        };
        let published: Vec<_> = scans(&read)
            .into_iter()
            .filter_map(|p| {
                p.downcast_ref::<PublishedTable>().map(|t| {
                    t.sources()
                        .iter()
                        .filter_map(|s| s.read.clone())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let [direct] = published.as_slice() else {
            return Ok(None);
        };
        let fresh = !direct.is_empty()
            && direct.iter().all(|r| bound.iter().any(|b| b.reads(r)))
            && bound.iter().all(|b| direct.iter().any(|r| b.reads(r)));
        if !fresh {
            return Ok(None);
        }
        let (wanted, stored) = (plan.schema(), read.schema());
        if wanted.fields().len() != stored.fields().len()
            || wanted
                .fields()
                .iter()
                .zip(stored.fields())
                .any(|(w, s)| !same_values(s.data_type(), w.data_type()))
        {
            return Ok(None);
        }
        // The reader may read the table, under the policies it was computed
        // with, and no row filter or mask of the table's own changes its rows.
        match self.govern(read.clone()).await {
            Ok((_, governed)) if governed.is_empty() => {}
            _ => return Ok(None),
        }
        let columns: Vec<Expr> = (0..wanted.fields().len())
            .map(|i| {
                let (qualifier, field) = wanted.qualified_field(i);
                let (from, stored) = stored.qualified_field(i);
                let column = Expr::Column(datafusion::common::Column::new(
                    from.cloned(),
                    stored.name(),
                ));
                let column = if stored.data_type() == field.data_type() {
                    column
                } else {
                    Expr::Cast(datafusion::logical_expr::Cast::new(
                        Box::new(column),
                        field.data_type().clone(),
                    ))
                };
                column.alias_qualified(qualifier.cloned(), field.name())
            })
            .collect();
        let answered = LogicalPlanBuilder::from(read)
            .project(columns)
            .and_then(|b| b.build())
            .map_err(super::engine_error)?;
        Ok(Some(answered))
    }

    /// `SELECT * FROM target`, planned; `None` when it cannot be read.
    async fn read_dynamic_table(&self, target: &TableReference) -> Option<LogicalPlan> {
        let sql = format!("SELECT * FROM {}", views::object_name(target));
        let parsed = crate::LakeSpaceParser::new().parse_one(&sql).ok()?;
        let Statement::Query(query) = parsed.statement else {
            return None;
        };
        self.plan_query(*query).await.ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sources(written: &str) -> BTreeMap<String, TableReference> {
        BTreeMap::from([(
            written.to_owned(),
            TableReference::full("db", "s", "orders"),
        )])
    }

    #[test]
    fn the_text_ignores_case_spacing_and_how_a_table_is_named() {
        let a = canonical_definition(
            "SELECT region, SUM(amount) AS total FROM orders GROUP BY region",
            &sources("orders"),
        );
        let b = canonical_definition(
            "select  region ,sum( amount ) as TOTAL\nfrom s.orders group by REGION",
            &sources("s.orders"),
        );
        assert!(a.is_some());
        assert_eq!(a, b);
        // A quoted name keeps its case; a literal keeps its text.
        let quoted = canonical_definition(
            "SELECT \"Region\", SUM(amount) FROM orders GROUP BY \"Region\"",
            &sources("orders"),
        );
        assert_ne!(quoted, a);
        let literal = |v: &str| {
            canonical_definition(
                &format!("SELECT COUNT(*) FROM orders WHERE region = '{v}'"),
                &sources("orders"),
            )
        };
        assert_ne!(literal("North"), literal("north"));
    }

    #[test]
    fn only_a_plain_query_has_a_text() {
        assert!(
            canonical_definition("INSERT INTO orders VALUES (1)", &sources("orders")).is_none()
        );
        assert!(canonical_definition("not sql", &sources("orders")).is_none());
    }
}
