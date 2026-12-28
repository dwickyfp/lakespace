//! `CHECK` constraints (`CREATE TABLE ... CHECK (...)`, `ALTER TABLE ...
//! ADD | DROP CONSTRAINT`): the form a condition may take, and the text it is
//! stored as.
//!
//! A condition is checked on every row the table's writer stores, outside
//! the SQL session, so it is limited to what evaluates the same everywhere:
//! the table's own columns, literals, comparison, arithmetic, `AND`, `OR`,
//! `NOT`, `IS [NOT] NULL`, `[NOT] IN (...)`, `[NOT] BETWEEN`, `[NOT] LIKE`
//! and the functions in [`FUNCTIONS`]. No subquery, no other table, nothing
//! volatile. Column names are stored quoted as the table spells them, so the
//! stored text means one thing whoever reads it.

use std::ops::ControlFlow;

use sqlparser::ast::{
    BinaryOperator, DataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    UnaryOperator, Visit, VisitMut, Visitor, VisitorMut,
};

use crate::ast::TableCheck;
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::ddl::column_name;

/// The functions a condition may call: deterministic, and the same in the
/// table's writer as in a statement.
pub const FUNCTIONS: [&str; 5] = ["LENGTH", "LOWER", "UPPER", "ABS", "COALESCE"];

/// A `CHECK` constraint as the table keeps it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewCheck {
    pub name: String,
    /// The condition, column names double-quoted.
    pub sql: String,
    /// The columns the condition reads, as the table spells them.
    pub columns: Vec<String>,
}

fn refused(what: &str) -> LakeSpaceError {
    LakeSpaceError::new(
        ErrorCode::FeatureUnsupported,
        format!("{what} in a CHECK constraint is not served yet"),
    )
    .with_hint(
        "a CHECK condition uses the table's columns, literals, comparisons, arithmetic, \
         AND, OR, NOT, IS NULL, IN, BETWEEN, LIKE and LENGTH, LOWER, UPPER, ABS, COALESCE",
    )
}

/// The first form of `expr` a condition may not use, if any.
struct Allowed(Option<LakeSpaceError>);

impl Visitor for Allowed {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        use BinaryOperator as B;
        let ok = match e {
            Expr::Identifier(_) | Expr::Value(_) | Expr::Nested(_) => true,
            Expr::IsNull(_) | Expr::IsNotNull(_) => true,
            Expr::InList { .. } | Expr::Between { .. } => true,
            Expr::Like {
                any, escape_char, ..
            } => !any && escape_char.is_none(),
            Expr::BinaryOp { op, .. } => matches!(
                op,
                B::Eq
                    | B::NotEq
                    | B::Lt
                    | B::LtEq
                    | B::Gt
                    | B::GtEq
                    | B::And
                    | B::Or
                    | B::Plus
                    | B::Minus
                    | B::Multiply
                    | B::Divide
                    | B::Modulo
            ),
            Expr::UnaryOp { op, .. } => {
                matches!(
                    op,
                    UnaryOperator::Not | UnaryOperator::Minus | UnaryOperator::Plus
                )
            }
            Expr::TypedString(t) => matches!(t.data_type, DataType::Date),
            Expr::Function(f) => {
                let name = f.name.to_string().to_uppercase();
                let plain_args = match &f.args {
                    FunctionArguments::List(list) => {
                        list.duplicate_treatment.is_none()
                            && list.clauses.is_empty()
                            && list.args.iter().all(|a| {
                                matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_)))
                            })
                    }
                    _ => false,
                };
                FUNCTIONS.contains(&name.as_str())
                    && plain_args
                    && f.over.is_none()
                    && f.filter.is_none()
                    && f.null_treatment.is_none()
                    && f.within_group.is_empty()
                    && matches!(f.parameters, FunctionArguments::None)
            }
            _ => false,
        };
        if ok {
            return ControlFlow::Continue(());
        }
        let what = match e {
            Expr::Function(f) => format!("the function {}", f.name),
            Expr::Subquery(_) | Expr::Exists { .. } | Expr::InSubquery { .. } => {
                "a subquery".to_owned()
            }
            Expr::CompoundIdentifier(_) => "a qualified column name".to_owned(),
            _ => format!("the expression {e}"),
        };
        self.0 = Some(refused(&what));
        ControlFlow::Break(())
    }
}

/// Quotes every column name as the table spells it, and lists them.
struct Quote(Vec<String>);

impl VisitorMut for Quote {
    type Break = ();

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::Identifier(id) = e {
            let name = column_name(id);
            if !self.0.contains(&name) {
                self.0.push(name.clone());
            }
            *id = Ident::with_quote('"', name);
        }
        ControlFlow::Continue(())
    }
}

/// The stored text of `expr` and the columns it reads, once its form is
/// one a condition may take.
pub fn condition(expr: &Expr) -> Result<(String, Vec<String>)> {
    let mut allowed = Allowed(None);
    let _ = expr.visit(&mut allowed);
    if let Some(e) = allowed.0 {
        return Err(e);
    }
    let mut expr = expr.clone();
    let mut quote = Quote(vec![]);
    let _ = VisitMut::visit(&mut expr, &mut quote);
    if quote.0.is_empty() {
        return Err(LakeSpaceError::new(
            ErrorCode::SyntaxError,
            "a CHECK condition reads at least one column",
        ));
    }
    Ok((expr.to_string(), quote.0))
}

/// The name a constraint is known by: the one written, or `check_<n>` for
/// the n-th unnamed one.
fn name_of(check: &TableCheck, n: usize) -> String {
    match &check.name {
        Some(id) => column_name(id),
        None => format!("check_{n}"),
    }
}

/// The constraints of a `CREATE TABLE`, each reading only `columns`.
pub fn create_checks(checks: &[TableCheck], columns: &[String]) -> Result<Vec<NewCheck>> {
    let mut out: Vec<NewCheck> = Vec::with_capacity(checks.len());
    for (i, check) in checks.iter().enumerate() {
        let name = name_of(check, i + 1);
        if out.iter().any(|c| c.name == name) {
            return Err(LakeSpaceError::new(
                ErrorCode::AmbiguousName,
                format!("constraint {name} is defined twice"),
            ));
        }
        let (sql, read) = condition(&check.expr)?;
        if let Some(missing) = read.iter().find(|c| !columns.contains(c)) {
            return Err(LakeSpaceError::new(
                ErrorCode::ColumnNotFound,
                format!("constraint {name} reads column {missing}, which the table does not have"),
            ));
        }
        out.push(NewCheck {
            name,
            sql,
            columns: read,
        });
    }
    Ok(out)
}

/// The columns a stored condition reads, as the table spells them; `None`
/// when the text does not parse (it was not written by LakeSpace).
pub fn stored_columns(sql: &str) -> Option<Vec<String>> {
    let expr = crate::LakeSpaceParser::new().parse_expression(sql).ok()?;
    let mut quote = Quote(vec![]);
    let mut e = expr.expr;
    let _ = VisitMut::visit(&mut e, &mut quote);
    Some(quote.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expr(sql: &str) -> Expr {
        crate::LakeSpaceParser::new()
            .parse_expression(sql)
            .unwrap()
            .expr
    }

    #[test]
    fn a_condition_is_stored_with_quoted_columns() {
        let (sql, columns) = condition(&expr(
            "amount > 0 AND LENGTH(\"Code\") <= 3 AND status IN ('a', 'b')",
        ))
        .unwrap();
        assert_eq!(
            sql,
            r#""amount" > 0 AND LENGTH("Code") <= 3 AND "status" IN ('a', 'b')"#
        );
        assert_eq!(columns, ["amount", "Code", "status"]);
        assert_eq!(stored_columns(&sql).unwrap(), columns);
    }

    #[test]
    fn other_forms_are_refused() {
        for sql in [
            "amount > (SELECT 1)",
            "t.amount > 0",
            "RANDOM() > 0.5",
            "CURRENT_DATE() > d",
            "amount LIKE ANY ('a%')",
        ] {
            let e = condition(&expr(sql)).unwrap_err();
            assert_eq!(e.code, ErrorCode::FeatureUnsupported, "{sql}: {e}");
        }
        assert_eq!(
            condition(&expr("1 > 0")).unwrap_err().code,
            ErrorCode::SyntaxError
        );
    }
}
