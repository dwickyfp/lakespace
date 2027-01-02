//! Lower checked formulas to SQL.
//!
//! The lowerer turns an expanded syntax tree (calculated fields inlined) into
//! one LakeSpace SQL expression. Where a value lives depends on the query
//! layer, so the planner that hosts the formula answers for columns,
//! level-of-detail values, hoisted aggregates and table calculations.

use std::collections::HashMap;

use super::CalcError;
use super::analyzer::{COUNT_ROWS, Typed, constant_int};
use super::syntax::{Expr, Node};

/// The query layer a formula is lowered into.
pub trait Host {
    /// A source column in the current relation.
    fn column(&mut self, name: &str) -> Result<String, CalcError>;
    /// The joined column holding a level-of-detail value; `None` when the
    /// layer has none.
    fn lod(&mut self, _node: &Node) -> Option<Result<String, CalcError>> {
        None
    }
    /// In post-aggregation layers, the column holding an aggregate already
    /// computed; `None` lowers the aggregate inline.
    fn aggregate(&mut self, _node: &Node) -> Result<Option<String>, CalcError> {
        Ok(None)
    }
    /// The column holding a table calculation; `None` when the layer has none.
    fn table(&mut self, _node: &Node) -> Option<Result<String, CalcError>> {
        None
    }
}

const DATE_UNITS: &[(&str, &str)] = &[
    ("year", "YEAR"),
    ("quarter", "QUARTER"),
    ("month", "MONTH"),
    ("week", "WEEK"),
    ("day", "DAY"),
    ("hour", "HOUR"),
    ("minute", "MINUTE"),
    ("second", "SECOND"),
];

const PART_FUNCTIONS: &[(&str, &str)] = &[
    ("YEAR", "year"),
    ("QUARTER", "quarter"),
    ("MONTH", "month"),
    ("WEEK", "week"),
    ("DAY", "day"),
];

const SIMPLE_ROW: &[(&str, &str)] = &[
    ("ABS", "ABS"),
    ("CEILING", "CEIL"),
    ("FLOOR", "FLOOR"),
    ("POWER", "POWER"),
    ("SQRT", "SQRT"),
    ("EXP", "EXP"),
    ("LN", "LN"),
    ("SIGN", "SIGN"),
    ("LEN", "LENGTH"),
    ("LEFT", "LEFT"),
    ("RIGHT", "RIGHT"),
    ("MID", "SUBSTRING"),
    ("UPPER", "UPPER"),
    ("LOWER", "LOWER"),
    ("TRIM", "TRIM"),
    ("LTRIM", "LTRIM"),
    ("RTRIM", "RTRIM"),
    ("STARTSWITH", "STARTS_WITH"),
    ("ENDSWITH", "ENDS_WITH"),
    ("REPLACE", "REPLACE"),
    ("REGEXP_MATCH", "REGEXP_LIKE"),
    ("CONTAINS", "CONTAINS"),
    ("IFNULL", "COALESCE"),
];

const SIMPLE_AGGREGATE: &[(&str, &str)] = &[
    ("SUM", "SUM"),
    ("AVG", "AVG"),
    ("MIN", "MIN"),
    ("MAX", "MAX"),
    ("COUNT", "COUNT"),
    ("STDEV", "STDDEV_SAMP"),
    ("STDEVP", "STDDEV_POP"),
    ("VAR", "VAR_SAMP"),
    ("VARP", "VAR_POP"),
];

const RUNNING: &[(&str, &str)] = &[
    ("RUNNING_SUM", "SUM"),
    ("RUNNING_AVG", "AVG"),
    ("RUNNING_MIN", "MIN"),
    ("RUNNING_MAX", "MAX"),
    ("RUNNING_COUNT", "COUNT"),
];

const WINDOW: &[(&str, &str)] = &[
    ("WINDOW_SUM", "SUM"),
    ("WINDOW_AVG", "AVG"),
    ("WINDOW_MIN", "MIN"),
    ("WINDOW_MAX", "MAX"),
    ("WINDOW_COUNT", "COUNT"),
];

const RANKS: &[(&str, &str, &str)] = &[
    ("RANK", "RANK", "desc"),
    ("RANK_DENSE", "DENSE_RANK", "desc"),
    ("RANK_UNIQUE", "ROW_NUMBER", "desc"),
    ("RANK_PERCENTILE", "PERCENT_RANK", "asc"),
];

fn lookup(table: &[(&str, &'static str)], key: &str) -> Option<&'static str> {
    table.iter().find(|(k, _)| *k == key).map(|(_, v)| *v)
}

/// Table-calculation functions: lowered as window expressions by a view.
pub fn is_table_function(name: &str) -> bool {
    lookup(RUNNING, name).is_some()
        || lookup(WINDOW, name).is_some()
        || RANKS.iter().any(|(k, _, _)| *k == name)
        || matches!(
            name,
            "LOOKUP" | "TOTAL" | "INDEX" | "FIRST" | "LAST" | "SIZE"
        )
}

pub fn quote_literal(value: &str) -> Result<String, CalcError> {
    if value.contains('\0') {
        return Err(CalcError::new("Text cannot contain null bytes."));
    }
    // A doubled quote is the only escape in a LakeSpace string literal.
    Ok(format!("'{}'", value.replace('\'', "''")))
}

/// One date part of `value` as a number (`DATEPART`).
pub fn date_part_sql(part: &str, value: &str) -> Result<String, CalcError> {
    if let Some(unit) = lookup(DATE_UNITS, part) {
        return Ok(format!("DATE_PART({unit}, {value})"));
    }
    match part {
        // 1 = Sunday … 7 = Saturday, as DATEPART counts weekdays.
        "weekday" => Ok(format!("(CAST(TO_VARCHAR({value}, '%w') AS BIGINT) + 1)")),
        "dayofyear" => Ok(format!("CAST(TO_VARCHAR({value}, '%j') AS BIGINT)")),
        _ => Err(CalcError::new(format!(
            "The date part {part} cannot be translated to SQL."
        ))),
    }
}

/// Whether `value` is a number literal the engine reads as written.
fn is_number(value: &str) -> bool {
    let chars: Vec<char> = value.chars().collect();
    let digits = |from: usize| {
        (from..chars.len())
            .take_while(|&i| chars[i].is_ascii_digit())
            .count()
    };
    let lead = digits(0);
    let mut i = lead;
    if chars.get(i) == Some(&'.') {
        let frac = digits(i + 1);
        if lead == 0 && frac == 0 {
            return false;
        }
        i += 1 + frac;
    } else if lead == 0 {
        return false;
    }
    if matches!(chars.get(i), Some('e' | 'E')) {
        let mut j = i + 1;
        if matches!(chars.get(j), Some('+' | '-')) {
            j += 1;
        }
        let exp = digits(j);
        if exp == 0 {
            return false;
        }
        i = j + exp;
    }
    i == chars.len()
}

pub struct Lowerer<'a, H: Host> {
    pub types: &'a HashMap<Node, Typed>,
    pub host: &'a mut H,
}

type Sql = Result<String, CalcError>;

impl<H: Host> Lowerer<'_, H> {
    fn type_of(&self, node: &Node) -> &str {
        self.types
            .get(node)
            .map_or("unknown", |t| t.data_type.as_str())
    }

    pub fn sql(&mut self, node: &Node) -> Sql {
        match node.expr.as_ref() {
            Expr::Literal { kind, value } => literal(node, kind, value),
            Expr::Field(name) => self.host.column(name),
            Expr::Lod { .. } => self.host.lod(node).unwrap_or_else(|| {
                Err(CalcError::new(
                    "A level of detail expression is not available here.",
                ))
            }),
            Expr::Unary { op, operand } => {
                let operand = self.sql(operand)?;
                Ok(if op == "NOT" {
                    format!("(NOT {operand})")
                } else {
                    format!("(-{operand})")
                })
            }
            Expr::Binary { op, left, right } => self.binary(op, left, right),
            Expr::InList { subject, options } => {
                let options = options
                    .iter()
                    .map(|o| self.sql(o))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(format!(
                    "({} IN ({}))",
                    self.sql(subject)?,
                    options.join(", ")
                ))
            }
            Expr::If {
                branches,
                otherwise,
            } => {
                let mut parts = vec![];
                for (c, v) in branches {
                    parts.push(format!("WHEN {} THEN {}", self.sql(c)?, self.sql(v)?));
                }
                if let Some(o) = otherwise {
                    parts.push(format!("ELSE {}", self.sql(o)?));
                }
                Ok(format!("(CASE {} END)", parts.join(" ")))
            }
            Expr::Case {
                subject,
                whens,
                otherwise,
            } => {
                let mut parts = vec![];
                for (m, v) in whens {
                    parts.push(format!("WHEN {} THEN {}", self.sql(m)?, self.sql(v)?));
                }
                if let Some(o) = otherwise {
                    parts.push(format!("ELSE {}", self.sql(o)?));
                }
                Ok(format!(
                    "(CASE {} {} END)",
                    self.sql(subject)?,
                    parts.join(" ")
                ))
            }
            Expr::Call { name, args } => self.call(node, name, args),
        }
    }

    fn binary(&mut self, op: &str, l: &Node, r: &Node) -> Sql {
        let left = self.sql(l)?;
        let right = self.sql(r)?;
        let (lt, rt) = (self.type_of(l).to_owned(), self.type_of(r).to_owned());
        let temporal = |t: &str| t == "date" || t == "datetime";
        if matches!(op, "AND" | "OR" | "=" | "<>" | "<" | "<=" | ">" | ">=") {
            return Ok(format!("({left} {op} {right})"));
        }
        if op == "+" {
            if lt == "string" || rt == "string" {
                return Ok(format!("CONCAT({left}, {right})"));
            }
            if temporal(&lt) {
                return Ok(format!("DATE_ADD(DAY, {right}, {left})"));
            }
            if temporal(&rt) {
                return Ok(format!("DATE_ADD(DAY, {left}, {right})"));
            }
        }
        if op == "-" {
            if temporal(&lt) && temporal(&rt) {
                // Days from the right operand to the left one.
                return Ok(format!("DATE_DIFF(DAY, {right}, {left})"));
            }
            if temporal(&lt) {
                return Ok(format!("DATE_ADD(DAY, -({right}), {left})"));
            }
        }
        if op == "^" {
            return Ok(format!("POWER({left}, {right})"));
        }
        Ok(format!("({left} {op} {right})"))
    }

    fn call(&mut self, node: &Node, name: &str, args: &[Node]) -> Sql {
        if name == COUNT_ROWS {
            return self.aggregate_or_inline(node);
        }
        if is_table_function(name) {
            return self.host.table(node).unwrap_or_else(|| {
                Err(CalcError::at(
                    format!("{name} is a table calculation and is only available on a view."),
                    node.start,
                    node.end,
                ))
            });
        }
        if (name == "MIN" || name == "MAX") && args.len() == 2 {
            let f = if name == "MIN" { "LEAST" } else { "GREATEST" };
            return Ok(format!(
                "{f}({}, {})",
                self.sql(&args[0])?,
                self.sql(&args[1])?
            ));
        }
        if lookup(SIMPLE_AGGREGATE, name).is_some()
            || matches!(name, "COUNTD" | "MEDIAN" | "PERCENTILE" | "ATTR")
        {
            return self.aggregate_or_inline(node);
        }
        self.row_call(node, name, args)
    }

    fn aggregate_or_inline(&mut self, node: &Node) -> Sql {
        if let Some(reference) = self.host.aggregate(node)? {
            return Ok(reference);
        }
        self.aggregate_sql(node)
    }

    /// The aggregate itself (never a hoisted reference).
    pub fn aggregate_sql(&mut self, node: &Node) -> Sql {
        let Expr::Call { name, args: nodes } = node.expr.as_ref() else {
            return Err(CalcError::at(
                "This is not an aggregate.",
                node.start,
                node.end,
            ));
        };
        if name == COUNT_ROWS {
            return Ok("COUNT(*)".into());
        }
        let args = nodes
            .iter()
            .map(|a| self.sql(a))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(f) = lookup(SIMPLE_AGGREGATE, name) {
            return Ok(format!("{f}({})", args[0]));
        }
        match name.as_str() {
            "COUNTD" => Ok(format!("COUNT(DISTINCT {})", args[0])),
            "MEDIAN" => Ok(format!("PERCENTILE_CONT(CAST({} AS DOUBLE), 0.5)", args[0])),
            "PERCENTILE" => {
                let fraction = &nodes[1];
                let Expr::Literal { kind, value } = fraction.expr.as_ref() else {
                    return Err(CalcError::at(
                        "The percentile must be a number between 0 and 1.",
                        fraction.start,
                        fraction.end,
                    ));
                };
                if kind != "number" {
                    return Err(CalcError::at(
                        "The percentile must be a number between 0 and 1.",
                        fraction.start,
                        fraction.end,
                    ));
                }
                let v: f64 = value.parse().unwrap_or(f64::NAN);
                if !(0.0..=1.0).contains(&v) {
                    return Err(CalcError::at(
                        "The percentile must be between 0 and 1.",
                        fraction.start,
                        fraction.end,
                    ));
                }
                Ok(format!(
                    "PERCENTILE_CONT(CAST({} AS DOUBLE), {value})",
                    args[0]
                ))
            }
            "ATTR" => Ok(format!(
                "(CASE WHEN MIN({a}) = MAX({a}) THEN MIN({a}) END)",
                a = args[0]
            )),
            _ => Err(CalcError::at(
                format!("{name} is not an aggregate."),
                node.start,
                node.end,
            )),
        }
    }

    fn row_call(&mut self, node: &Node, name: &str, nodes: &[Node]) -> Sql {
        let args = nodes
            .iter()
            .map(|a| self.sql(a))
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(f) = lookup(SIMPLE_ROW, name) {
            return Ok(format!("{f}({})", args.join(", ")));
        }
        if let Some(part) = lookup(PART_FUNCTIONS, name) {
            return date_part_sql(part, &args[0]);
        }
        let a = |i: usize| args[i].as_str();
        Ok(match name {
            // Every match is replaced, as the calculation language defines it.
            "REGEXP_REPLACE" => format!("REGEXP_REPLACE({}, {}, {}, 'g')", a(0), a(1), a(2)),
            "IIF" => {
                let otherwise = if args.len() > 3 { a(3) } else { "NULL" };
                format!(
                    "(CASE WHEN {c} THEN {} WHEN NOT ({c}) THEN {} ELSE {otherwise} END)",
                    a(1),
                    a(2),
                    c = a(0)
                )
            }
            "ZN" => format!("COALESCE({}, 0)", a(0)),
            "ISNULL" => format!("({} IS NULL)", a(0)),
            "ROUND" => format!(
                "ROUND({}, {})",
                a(0),
                if args.len() > 1 { a(1) } else { "0" }
            ),
            "SQUARE" => format!("POWER({}, 2)", a(0)),
            "LOG" if args.len() == 1 => format!("LOG(10, {})", a(0)),
            "LOG" => format!("(LN({}) / LN({}))", a(0), a(1)),
            // Integer division truncates toward zero; a zero divisor gives NULL.
            "DIV" => format!("CAST(TRUNC({} / NULLIF({}, 0)) AS BIGINT)", a(0), a(1)),
            "PI" => "CAST(3.141592653589793 AS DOUBLE)".into(),
            "FIND" if args.len() == 2 => format!("POSITION({} IN {})", a(1), a(0)),
            "FIND" => {
                // From a start position: search the rest, then count from the start.
                let found = format!("POSITION({} IN SUBSTRING({}, {}))", a(1), a(0), a(2));
                format!(
                    "(CASE WHEN {found} = 0 THEN 0 ELSE {found} + {} - 1 END)",
                    a(2)
                )
            }
            "SPLIT" => {
                let index = constant_int(&nodes[2]).filter(|i| *i >= 1).ok_or_else(|| {
                    CalcError::at("SPLIT counts pieces from 1.", nodes[2].start, nodes[2].end)
                })?;
                format!("SPLIT_PART({}, {}, {index})", a(0), a(1))
            }
            "REGEXP_EXTRACT" => {
                // The first capturing group of the leftmost match, or NULL when
                // the pattern does not match.
                let around = format!("CONCAT('(?s)^.*?(?:', {}, ').*$')", a(1));
                format!(
                    "(CASE WHEN REGEXP_LIKE({t}, {}) THEN REGEXP_REPLACE({t}, {around}, '${{1}}') END)",
                    a(1),
                    t = a(0)
                )
            }
            "DATEPART" | "DATENAME" | "DATETRUNC" | "DATEADD" | "DATEDIFF" => {
                return date_call(node, name, nodes, &args);
            }
            "TODAY" => "CURRENT_DATE".into(),
            "NOW" => "CURRENT_TIMESTAMP".into(),
            "MAKEDATE" => {
                let pieces: Vec<String> = args
                    .iter()
                    .map(|x| format!("CAST({x} AS BIGINT)"))
                    .collect();
                format!("DATE_FROM_PARTS({})", pieces.join(", "))
            }
            "INT" if self.type_of(&nodes[0]) == "string" => {
                format!("CAST(CAST({} AS DOUBLE) AS BIGINT)", a(0))
            }
            "INT" => format!("CAST({} AS BIGINT)", a(0)),
            "FLOAT" => format!("CAST({} AS DOUBLE)", a(0)),
            "STR" => format!("CAST({} AS VARCHAR)", a(0)),
            "DATE" => format!("CAST({} AS DATE)", a(0)),
            "DATETIME" => format!("CAST({} AS TIMESTAMP)", a(0)),
            _ => {
                return Err(CalcError::at(
                    format!("{name} cannot be translated to SQL."),
                    node.start,
                    node.end,
                ));
            }
        })
    }
}

fn literal(node: &Node, kind: &str, value: &str) -> Sql {
    match kind {
        "number" if !is_number(value) => {
            Err(CalcError::at("Invalid number.", node.start, node.end))
        }
        "number" => Ok(value.to_owned()),
        "string" => quote_literal(value),
        "date" => Ok(format!("CAST({} AS DATE)", quote_literal(value)?)),
        "datetime" => Ok(format!("CAST({} AS TIMESTAMP)", quote_literal(value)?)),
        "boolean" => Ok(if value == "TRUE" { "TRUE" } else { "FALSE" }.into()),
        _ => Ok("NULL".into()),
    }
}

fn part_of(nodes: &[Node]) -> String {
    match nodes.first().map(|n| n.expr.as_ref()) {
        Some(Expr::Literal { value, .. }) => value.to_lowercase(),
        _ => String::new(),
    }
}

fn date_call(node: &Node, name: &str, nodes: &[Node], args: &[String]) -> Sql {
    let part = part_of(nodes);
    if name == "DATEPART" {
        return date_part_sql(&part, &args[1]);
    }
    if name == "DATENAME" {
        return Ok(match part.as_str() {
            "month" => format!("TO_VARCHAR({}, '%B')", args[1]),
            "weekday" => format!("TO_VARCHAR({}, '%A')", args[1]),
            _ => format!("CAST({} AS VARCHAR)", date_part_sql(&part, &args[1])?),
        });
    }
    let Some(unit) = lookup(DATE_UNITS, &part) else {
        return Err(CalcError::at(
            format!("{name} cannot use the date part {part}."),
            node.start,
            node.end,
        ));
    };
    Ok(match name {
        "DATETRUNC" => format!("DATE_TRUNC({unit}, {})", args[1]),
        "DATEADD" => format!("DATE_ADD({unit}, {}, {})", args[1], args[2]),
        // DATEDIFF counts boundaries crossed: compare the truncated dates.
        _ => format!(
            "DATE_DIFF({unit}, DATE_TRUNC({unit}, {}), DATE_TRUNC({unit}, {}))",
            args[1], args[2]
        ),
    })
}

fn offset(value: i64) -> String {
    match value {
        0 => "CURRENT ROW".into(),
        v if v < 0 => format!("{} PRECEDING", -v),
        v => format!("{v} FOLLOWING"),
    }
}

/// One table-calculation function as a window expression. `partition`
/// restarts the calculation; `order` is the addressing direction. `TOTAL` is
/// lowered by the view, which re-aggregates its argument's terms.
pub fn window_sql(node: &Node, args: &[String], partition: &[String], order: &[String]) -> Sql {
    let Expr::Call { name, args: nodes } = node.expr.as_ref() else {
        return Err(CalcError::at(
            "This is not a table calculation.",
            node.start,
            node.end,
        ));
    };
    let partition_by = if partition.is_empty() {
        String::new()
    } else {
        format!("PARTITION BY {}", partition.join(", "))
    };
    let order_by = if order.is_empty() {
        String::new()
    } else {
        format!("ORDER BY {}", order.join(", "))
    };
    let over = |parts: &[&str]| {
        let kept: Vec<&str> = parts.iter().copied().filter(|p| !p.is_empty()).collect();
        format!("OVER ({})", kept.join(" "))
    };
    if let Some(f) = lookup(RUNNING, name) {
        if order.is_empty() {
            return Ok(format!("{f}({}) {}", args[0], over(&[&partition_by])));
        }
        let frame = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
        return Ok(format!(
            "{f}({}) {}",
            args[0],
            over(&[&partition_by, &order_by, frame])
        ));
    }
    if let Some(f) = lookup(WINDOW, name) {
        if nodes.len() == 1 {
            return Ok(format!("{f}({}) {}", args[0], over(&[&partition_by])));
        }
        let first = constant_int(&nodes[1]).unwrap_or(0);
        let last = if nodes.len() > 2 {
            constant_int(&nodes[2]).unwrap_or(0)
        } else {
            0
        };
        if first > last {
            return Err(CalcError::at(
                format!("{name} needs first <= last."),
                node.start,
                node.end,
            ));
        }
        if order.is_empty() {
            return Ok(format!("{f}({}) {}", args[0], over(&[&partition_by])));
        }
        let frame = format!("ROWS BETWEEN {} AND {}", offset(first), offset(last));
        return Ok(format!(
            "{f}({}) {}",
            args[0],
            over(&[&partition_by, &order_by, &frame])
        ));
    }
    match name.as_str() {
        "LOOKUP" => {
            let shift = constant_int(&nodes[1]).unwrap_or(0);
            if shift == 0 {
                return Ok(args[0].clone());
            }
            if order.is_empty() {
                return Ok("NULL".into());
            }
            let f = if shift < 0 { "LAG" } else { "LEAD" };
            Ok(format!(
                "{f}({}, {}) {}",
                args[0],
                shift.abs(),
                over(&[&partition_by, &order_by])
            ))
        }
        "INDEX" => Ok(format!(
            "ROW_NUMBER() {}",
            over(&[&partition_by, &order_by])
        )),
        "FIRST" => Ok(format!(
            "(1 - ROW_NUMBER() {})",
            over(&[&partition_by, &order_by])
        )),
        "LAST" => Ok(format!(
            "(COUNT(*) {} - ROW_NUMBER() {})",
            over(&[&partition_by]),
            over(&[&partition_by, &order_by])
        )),
        "SIZE" => Ok(format!("COUNT(*) {}", over(&[&partition_by]))),
        _ => {
            if let Some((_, f, default)) = RANKS.iter().find(|(k, _, _)| *k == name) {
                let direction = match nodes.get(1).map(|n| n.expr.as_ref()) {
                    Some(Expr::Literal { value, .. }) => value.to_lowercase(),
                    _ => (*default).to_owned(),
                };
                let ordered = format!("ORDER BY {} {}", args[0], direction.to_uppercase());
                return Ok(format!("{f}() {}", over(&[&partition_by, &ordered])));
            }
            Err(CalcError::at(
                format!("{name} cannot be translated to SQL."),
                node.start,
                node.end,
            ))
        }
    }
}
