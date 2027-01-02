//! Which source columns give each output column of a plan its value
//! (grammar/ddl.md §7 (column lineage), NSQL-SHOW-011).
//!
//! A column is a source of an output column when the output's value is
//! computed from it: through projections, aggregates, windows, joins,
//! unions and scalar subqueries. Columns that only filter, join, group or
//! order rows are not sources. A node the tracing does not know gives its
//! outputs every column of its inputs, so no source is ever left out.
use std::collections::BTreeSet;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, TableReference};
use datafusion::logical_expr::{Expr, LogicalPlan};

/// One column of a table the plan scans.
pub type SourceColumn = (TableReference, String);

/// Each column a write fills, with its source columns, in table order.
pub type WriteColumns = Vec<(String, BTreeSet<SourceColumn>)>;

/// One column lineage edge `SHOW COLUMN LINEAGE` or `SHOW IMPACT` lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnEdge {
    /// The column of the table shown.
    pub column: String,
    /// The table written from it (`SHOW IMPACT`) or read into it.
    pub table: TableReference,
    pub other_column: String,
    pub statement_kind: String,
    /// When a write last recorded the edge, RFC 3339 in UTC.
    pub last_seen_at: String,
}

/// The tables `plan` scans, each once, with their providers.
pub fn scans(
    plan: &LogicalPlan,
) -> Vec<(
    TableReference,
    std::sync::Arc<dyn datafusion::catalog::TableProvider>,
)> {
    let mut out: Vec<(
        TableReference,
        std::sync::Arc<dyn datafusion::catalog::TableProvider>,
    )> = vec![];
    let _ = plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && !out.iter().any(|(name, _)| name == &scan.table_name)
            && let Ok(provider) = datafusion::datasource::source_as_provider(&scan.source)
        {
            out.push((scan.table_name.clone(), provider));
        }
        Ok(TreeNodeRecursion::Continue)
    });
    out
}

/// The source columns of each output column of `plan`, in output order.
pub fn column_sources(plan: &LogicalPlan) -> Vec<BTreeSet<SourceColumn>> {
    let width = plan.schema().fields().len();
    let mut out = match plan {
        LogicalPlan::TableScan(scan) => scan
            .projected_schema
            .fields()
            .iter()
            .map(|f| BTreeSet::from([(scan.table_name.clone(), f.name().clone())]))
            .collect(),
        LogicalPlan::Projection(p) => {
            let input = column_sources(&p.input);
            p.expr
                .iter()
                .map(|e| expr_sources(e, &p.input, &input))
                .collect()
        }
        LogicalPlan::Aggregate(a) => {
            let input = column_sources(&a.input);
            a.group_expr
                .iter()
                .chain(&a.aggr_expr)
                .map(|e| expr_sources(e, &a.input, &input))
                .collect()
        }
        LogicalPlan::Window(w) => {
            let mut sources = column_sources(&w.input);
            let input = sources.clone();
            sources.extend(
                w.window_expr
                    .iter()
                    .map(|e| expr_sources(e, &w.input, &input)),
            );
            sources
        }
        LogicalPlan::Join(j) => {
            let mut left = column_sources(&j.left);
            let right = column_sources(&j.right);
            use datafusion::logical_expr::JoinType::*;
            match j.join_type {
                LeftSemi | LeftAnti | LeftMark => left,
                RightSemi | RightAnti | RightMark => right,
                _ => {
                    left.extend(right);
                    left
                }
            }
        }
        LogicalPlan::Union(u) => {
            let mut sources = vec![BTreeSet::new(); width];
            for input in &u.inputs {
                for (i, set) in column_sources(input).into_iter().enumerate() {
                    if let Some(slot) = sources.get_mut(i) {
                        slot.extend(set);
                    }
                }
            }
            sources
        }
        LogicalPlan::Values(_) | LogicalPlan::EmptyRelation(_) => vec![BTreeSet::new(); width],
        // The rows pass through with the input's columns.
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Distinct(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Subquery(_) => match plan.inputs().as_slice() {
            [input] => column_sources(input),
            _ => everything(plan, width),
        },
        _ => everything(plan, width),
    };
    // A node whose output width the tracing got wrong falls back to all.
    if out.len() != width {
        out = everything(plan, width);
    }
    out
}

/// Every column every input of `plan` reads, for each of its outputs.
fn everything(plan: &LogicalPlan, width: usize) -> Vec<BTreeSet<SourceColumn>> {
    let all: BTreeSet<SourceColumn> = plan
        .inputs()
        .into_iter()
        .flat_map(column_sources)
        .flatten()
        .collect();
    vec![all; width]
}

/// The sources of `expr`, evaluated over `input` whose columns have
/// `sources`: the columns it reads, and the first column of each scalar
/// subquery in it.
fn expr_sources(
    expr: &Expr,
    input: &LogicalPlan,
    sources: &[BTreeSet<SourceColumn>],
) -> BTreeSet<SourceColumn> {
    let mut out = BTreeSet::new();
    let _ = expr.apply(|e| {
        match e {
            Expr::Column(c) => out.extend(column(c, input, sources)),
            Expr::ScalarSubquery(s) => {
                if let Some(first) = column_sources(&s.subquery).into_iter().next() {
                    out.extend(first);
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Expr::OuterReferenceColumn(..) => {}
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    });
    out
}

fn column(
    c: &Column,
    input: &LogicalPlan,
    sources: &[BTreeSet<SourceColumn>],
) -> BTreeSet<SourceColumn> {
    input
        .schema()
        .index_of_column(c)
        .ok()
        .and_then(|i| sources.get(i).cloned())
        .unwrap_or_default()
}

impl super::LakeSpaceSession {
    /// `SHOW COLUMN LINEAGE IN TABLE t` (`downstream` false) and `SHOW
    /// IMPACT IN TABLE t` (`downstream` true): the recorded column edges
    /// into or out of `t`, among the tables the role may read.
    pub(super) async fn show_column_lineage(
        &self,
        show: &crate::ast::Show,
        downstream: bool,
    ) -> crate::error::Result<arrow::array::RecordBatch> {
        use crate::error::{ErrorCode, LakeSpaceError};
        use arrow::array::StringArray;
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;
        let what = if downstream {
            "SHOW IMPACT"
        } else {
            "SHOW COLUMN LINEAGE"
        };
        let Some(crate::ast::Scope::Table(name)) = &show.scope else {
            return Err(LakeSpaceError::new(
                ErrorCode::SyntaxError,
                format!("{what} names its table"),
            )
            .with_hint(format!("write {what} IN TABLE <table>")));
        };
        let reference = self.full_name(name)?;
        self.readable(&reference).await?;
        let Some(history) = &self.query_history else {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "this database records no lineage",
            ));
        };
        let mut edges = history.column_lineage(self, &reference, downstream).await?;
        if let Some(pattern) = &show.like {
            edges.retain(|e| super::lower::ilike(pattern, &e.column));
        }
        let (mine, other, theirs) = if downstream {
            ("column", "target_table", "target_column")
        } else {
            ("column", "source_table", "source_column")
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new(mine, DataType::Utf8, false),
            Field::new(other, DataType::Utf8, false),
            Field::new(theirs, DataType::Utf8, false),
            Field::new("statement_kind", DataType::Utf8, false),
            Field::new("last_seen_at", DataType::Utf8, false),
        ]));
        let column = |f: fn(&ColumnEdge) -> String| {
            Arc::new(StringArray::from(edges.iter().map(f).collect::<Vec<_>>()))
                as arrow::array::ArrayRef
        };
        let batch = arrow::array::RecordBatch::try_new(
            schema,
            vec![
                column(|e| e.column.clone()),
                column(|e| e.table.to_string()),
                column(|e| e.other_column.clone()),
                column(|e| e.statement_kind.clone()),
                column(|e| e.last_seen_at.clone()),
            ],
        )
        .map_err(|e| super::engine_error(e.into()))?;
        super::discovery::limited(batch, show.limit, self.show_limit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion::logical_expr::logical_plan::table_scan;
    use datafusion::logical_expr::{LogicalPlanBuilder, col, lit};

    fn scan(name: &str, columns: &[&str]) -> LogicalPlanBuilder {
        let schema = Schema::new(
            columns
                .iter()
                .map(|c| Field::new(*c, DataType::Int64, true))
                .collect::<Vec<_>>(),
        );
        table_scan(Some(name), &schema, None).unwrap()
    }

    fn names(sets: &[BTreeSet<SourceColumn>]) -> Vec<Vec<String>> {
        sets.iter()
            .map(|s| s.iter().map(|(t, c)| format!("{t}.{c}")).collect())
            .collect()
    }

    #[test]
    fn values_come_through_expressions_joins_and_aggregates() {
        let orders = scan("orders", &["id", "customer", "amount", "tax"]);
        let customers = scan("customers", &["id", "city"]).build().unwrap();
        let plan = orders
            .join(
                customers,
                datafusion::logical_expr::JoinType::Inner,
                (vec!["orders.customer"], vec!["customers.id"]),
                None,
            )
            .unwrap()
            .filter(col("orders.id").gt(lit(0i64)))
            .unwrap()
            .aggregate(
                vec![col("customers.city")],
                vec![datafusion::functions_aggregate::sum::sum(
                    col("orders.amount") + col("orders.tax"),
                )],
            )
            .unwrap()
            .project(vec![
                col("customers.city"),
                lit(1i64).alias("one"),
                col("sum(orders.amount + orders.tax)"),
            ])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            names(&column_sources(&plan)),
            [
                vec!["customers.city".to_owned()],
                vec![],
                vec!["orders.amount".to_owned(), "orders.tax".to_owned()],
            ]
        );
    }

    #[test]
    fn a_union_takes_each_side_by_position() {
        let a = scan("a", &["x"]).build().unwrap();
        let plan = scan("b", &["y"]).union(a).unwrap().build().unwrap();
        assert_eq!(
            names(&column_sources(&plan)),
            [vec!["a.x".to_owned(), "b.y".to_owned()]]
        );
    }
}
