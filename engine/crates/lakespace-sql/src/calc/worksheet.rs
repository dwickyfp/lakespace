//! Compile a legacy worksheet specification into one SELECT.
//!
//! The semantic query built from the shelves, marks card, filters and
//! calculated fields becomes one statement. A view runs in this order, each
//! step a layer of the query: the source as a subquery; context filters;
//! FIXED level-of-detail values joined back to each row; dimension filters;
//! INCLUDE/EXCLUDE level-of-detail values; aggregation to the view's
//! dimensions; measure filters on aggregated values; table calculations as
//! window functions over the aggregated marks. A plain view compiles to a
//! single `SELECT ... GROUP BY`.
//!
//! Every identifier is backtick-quoted and validated, and literal values are
//! validated or escaped, because field names, formulas and filter members are
//! user data.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::CalcError;
use super::analyzer::{COUNT_ROWS, CalcInfo, Checker, RESERVED_PREFIX, Resolver, Typed};
use super::functions::function;
use super::lower::{Host, Lowerer, is_table_function, window_sql};
use super::syntax::{Expr, Node, parse};
use crate::semantic_compile::compile::python_float;
use crate::semantic_compile::plan::repr;

pub const SOURCE_CTE: &str = "lakespace_source";

/// Why the worksheet cannot be compiled safely.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompileError(pub String);

impl From<CalcError> for CompileError {
    fn from(e: CalcError) -> Self {
        CompileError(e.message)
    }
}

type Compiled<T> = Result<T, CompileError>;

fn fail<T>(message: impl Into<String>) -> Compiled<T> {
    Err(CompileError(message.into()))
}

fn aggregation_function(name: &str) -> Option<&'static str> {
    Some(match name {
        "sum" => "SUM",
        "avg" => "AVG",
        "median" => "MEDIAN",
        "min" => "MIN",
        "max" => "MAX",
        "count" => "COUNT",
        "distinct_count" => "COUNTD",
        "stdev" => "STDEV",
        "stdevp" => "STDEVP",
        "var" => "VAR",
        "varp" => "VARP",
        "attr" => "ATTR",
        _ => return None,
    })
}

fn nominal() -> String {
    "nominal".into()
}
fn yes() -> bool {
    true
}
fn bar() -> String {
    "bar".into()
}
fn asc() -> String {
    "asc".into()
}
fn one() -> i64 {
    1
}

/// A field pill: a source column plus how it participates in the view.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Pill {
    pub field: String,
    #[serde(default = "nominal")]
    pub field_type: String,
    #[serde(default)]
    pub aggregation: Option<String>,
    #[serde(default = "yes")]
    pub discrete: bool,
    #[serde(default)]
    pub date_part: Option<String>,
}

impl Pill {
    pub fn is_measure(&self) -> bool {
        self.aggregation.is_some()
    }

    /// The result column this pill produces (unique per pill meaning).
    pub fn label(&self) -> String {
        match (&self.aggregation, &self.date_part) {
            (Some(a), _) if a == "agg" => self.field.clone(),
            (Some(a), _) => format!("{a}({})", self.field),
            (None, Some(part)) => {
                let suffix = if self.discrete { "" } else { "_trunc" };
                format!("{part}{suffix}({})", self.field)
            }
            (None, None) => self.field.clone(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct Marks {
    #[serde(rename = "type", default = "bar")]
    pub kind: String,
    #[serde(default)]
    pub color: Option<Pill>,
    #[serde(default)]
    pub size: Option<Pill>,
    #[serde(default)]
    pub text: Option<Pill>,
    #[serde(default)]
    pub detail: Option<Pill>,
    #[serde(default)]
    pub angle: Option<Pill>,
}

impl Default for Marks {
    fn default() -> Self {
        Marks {
            kind: bar(),
            color: None,
            size: None,
            text: None,
            detail: None,
            angle: None,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Source {
    Sql { sql: String },
    Table { database: String, table: String },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Filter {
    Quantitative {
        field: String,
        #[serde(default)]
        min: Option<Value>,
        #[serde(default)]
        max: Option<Value>,
        #[serde(default)]
        aggregation: Option<String>,
        #[serde(default)]
        context: bool,
    },
    Categorical {
        field: String,
        #[serde(default)]
        values: Vec<String>,
        #[serde(default)]
        exclude: bool,
        #[serde(default)]
        null_included: Option<bool>,
        #[serde(default)]
        context: bool,
    },
    RelativeDate {
        field: String,
        range: String,
        #[serde(default = "one")]
        n: i64,
        #[serde(default)]
        context: bool,
    },
}

impl Filter {
    fn field(&self) -> &str {
        match self {
            Filter::Quantitative { field, .. }
            | Filter::Categorical { field, .. }
            | Filter::RelativeDate { field, .. } => field,
        }
    }

    fn context(&self) -> bool {
        match self {
            Filter::Quantitative { context, .. }
            | Filter::Categorical { context, .. }
            | Filter::RelativeDate { context, .. } => *context,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Filter::Quantitative { .. } => "quantitative",
            Filter::Categorical { .. } => "categorical",
            Filter::RelativeDate { .. } => "relative_date",
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct TableCalc {
    pub kind: String,
    pub field: String,
}

#[derive(Debug, Deserialize)]
pub struct Calculation {
    pub name: String,
    pub formula: String,
    #[serde(default)]
    pub addressing: Option<Vec<String>>,
}

#[derive(Debug, Deserialize)]
pub struct Sort {
    pub field: String,
    #[serde(default = "asc")]
    pub direction: String,
}

#[derive(Debug, Deserialize)]
pub struct Spec {
    pub source: Source,
    #[serde(default)]
    pub columns: Vec<Pill>,
    #[serde(default)]
    pub rows: Vec<Pill>,
    #[serde(default)]
    pub marks: Marks,
    #[serde(default)]
    pub filters: Vec<Filter>,
    #[serde(default)]
    pub sort: Vec<Sort>,
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub table_calcs: Vec<TableCalc>,
    #[serde(default)]
    pub calculations: Vec<Calculation>,
}

impl Spec {
    /// Every field pill the view reads, in shelf and encoding order.
    fn all_fields(&self) -> Vec<&Pill> {
        let m = &self.marks;
        self.columns
            .iter()
            .chain(&self.rows)
            .chain(
                [&m.color, &m.size, &m.text, &m.detail, &m.angle]
                    .into_iter()
                    .flatten(),
            )
            .collect()
    }

    fn calculation(&self, name: &str) -> Option<&Calculation> {
        self.calculations.iter().find(|c| c.name == name)
    }
}

/// One `worksheet` request: the specification, the source's columns and
/// their sampled data types, and how many statements the source holds.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub spec: Spec,
    #[serde(default)]
    pub known_columns: Option<Vec<String>>,
    #[serde(default)]
    pub column_types: BTreeMap<String, String>,
    #[serde(default = "single")]
    pub source_statements: usize,
}

fn single() -> usize {
    1
}

/// Backtick-quote an identifier, rejecting anything unquotable.
pub fn quote_ident(name: &str) -> Result<String, CalcError> {
    if name.is_empty() || name.contains('\0') {
        return Err(CalcError::new(format!(
            "Field name cannot be used in SQL: {}",
            repr(name)
        )));
    }
    Ok(format!("`{}`", name.replace('`', "``")))
}

pub fn quote_literal(value: &str) -> Compiled<String> {
    if value.contains('\0') {
        return fail("Filter values cannot contain null bytes.");
    }
    Ok(format!("'{}'", value.replace('\'', "''")))
}

fn number_like(text: &str) -> bool {
    let body = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = match body.split_once('.') {
        Some((w, f)) => (w, Some(f)),
        None => (body, None),
    };
    !whole.is_empty()
        && whole.chars().all(|c| c.is_ascii_digit())
        && fraction.is_none_or(|f| !f.is_empty() && f.chars().all(|c| c.is_ascii_digit()))
}

fn date_like(text: &str) -> bool {
    let c: Vec<char> = text.chars().collect();
    let digits = |r: std::ops::Range<usize>| {
        r.clone()
            .all(|i| c.get(i).is_some_and(char::is_ascii_digit))
    };
    if c.len() == 8 && digits(0..8) {
        return true;
    }
    if c.len() < 10
        || !digits(0..4)
        || c[4] != '-'
        || !digits(5..7)
        || c[7] != '-'
        || !digits(8..10)
    {
        return false;
    }
    if c.len() == 10 {
        return true;
    }
    if !matches!(c[10], ' ' | 'T') || !digits(11..13) || c.get(13) != Some(&':') || !digits(14..16)
    {
        return false;
    }
    let mut i = 16;
    if c.get(i) == Some(&':') {
        if !digits(17..19) {
            return false;
        }
        i = 19;
    }
    if c.get(i) == Some(&'.') {
        let frac = (i + 1..c.len())
            .take_while(|&j| c[j].is_ascii_digit())
            .count();
        if frac == 0 {
            return false;
        }
        i += 1 + frac;
    }
    i == c.len()
}

fn python_repr(value: &Value) -> String {
    match value {
        Value::String(s) => repr(s),
        Value::Number(n) if !n.is_f64() => n.to_string(),
        Value::Number(n) => python_float(n.as_f64().unwrap_or(0.0)),
        Value::Bool(b) => if *b { "True" } else { "False" }.into(),
        other => other.to_string(),
    }
}

fn bound_literal(value: &Value) -> Compiled<String> {
    match value {
        Value::Bool(_) => fail("A boolean is not a quantitative filter bound."),
        Value::Number(n) if !n.is_f64() => Ok(n.to_string()),
        Value::Number(n) => Ok(python_float(n.as_f64().unwrap_or(0.0))),
        Value::String(s) => {
            let text = s.trim();
            if number_like(text) {
                return Ok(text.to_owned());
            }
            if date_like(text) {
                return quote_literal(text);
            }
            fail(format!(
                "Filter bound must be a number or date: {}",
                python_repr(value)
            ))
        }
        other => fail(format!(
            "Filter bound must be a number or date: {}",
            python_repr(other)
        )),
    }
}

fn relative_date_clause(range: &str, n: i64, column: &str) -> String {
    match range {
        "last_n_days" => format!("{column} >= DATE_ADD(DAY, -{n}, CURRENT_DATE)"),
        "last_n_months" => format!("{column} >= DATE_ADD(MONTH, -{n}, CURRENT_DATE)"),
        "last_n_years" => format!("{column} >= DATE_ADD(YEAR, -{n}, CURRENT_DATE)"),
        "month_to_date" => format!("{column} >= DATE_TRUNC(MONTH, CURRENT_DATE)"),
        _ => format!("{column} >= DATE_TRUNC(YEAR, CURRENT_DATE)"),
    }
}

fn field_type_for(data_type: &str) -> &'static str {
    match data_type {
        "number" => "quantitative",
        "date" | "datetime" => "temporal",
        _ => "nominal",
    }
}

fn call(name: &str, args: Vec<Node>) -> Node {
    Node::new(
        Expr::Call {
            name: name.to_owned(),
            args,
        },
        0,
        0,
    )
}

fn literal(kind: &str, value: &str) -> Node {
    Node::new(
        Expr::Literal {
            kind: kind.to_owned(),
            value: value.to_owned(),
        },
        0,
        0,
    )
}

fn binary(op: &str, left: Node, right: Node) -> Node {
    Node::new(
        Expr::Binary {
            op: op.to_owned(),
            left,
            right,
        },
        0,
        0,
    )
}

fn field_node(name: &str) -> Node {
    Node::new(Expr::Field(name.to_owned()), 0, 0)
}

fn call_parts(node: &Node) -> Option<(&str, &[Node])> {
    match node.expr.as_ref() {
        Expr::Call { name, args } => Some((name.as_str(), args.as_slice())),
        _ => None,
    }
}

fn is_aggregate_call(node: &Node) -> bool {
    let Some((name, args)) = call_parts(node) else {
        return false;
    };
    if name == COUNT_ROWS {
        return true;
    }
    match function(name) {
        Some(spec) if spec.kind == "aggregate" => {
            !((name == "MIN" || name == "MAX") && args.len() == 2)
        }
        _ => false,
    }
}

/// Pre-order traversal that does not enter LOD bodies or dimensions.
fn walk_outside_lod(node: &Node) -> Vec<&Node> {
    let mut out = vec![node];
    if !matches!(node.expr.as_ref(), Expr::Lod { .. }) {
        for child in node.children() {
            out.extend(walk_outside_lod(child));
        }
    }
    out
}

fn post_order(node: &Node) -> Vec<&Node> {
    let mut out = vec![];
    for child in node.children() {
        out.extend(post_order(child));
    }
    out.push(node);
    out
}

fn is_lod(node: &Node) -> bool {
    matches!(node.expr.as_ref(), Expr::Lod { .. })
}

fn lod_kind(node: &Node) -> &str {
    match node.expr.as_ref() {
        Expr::Lod { kind, .. } => kind,
        _ => "",
    }
}

fn view_dependent(node: &Node) -> bool {
    node.walk()
        .iter()
        .any(|n| matches!(lod_kind(n), "include" | "exclude"))
}

struct Dim {
    pill: Pill,
    node: Node,
    alias: String,
}

struct Measure {
    pill: Pill,
    node: Node,
    level: String,
    addressing: Option<Vec<String>>,
}

struct LodPlan {
    node: Node,
    index: usize,
    stage: &'static str,
    keys: Vec<Node>,
}

struct TablePlan {
    node: Node,
    addressing: Option<Vec<String>>,
    index: usize,
    depth: usize,
}

/// The row layers: source columns and the level-of-detail values joined so far.
struct RowHost<'a> {
    lods: &'a HashMap<Node, String>,
}

impl Host for RowHost<'_> {
    fn column(&mut self, name: &str) -> Result<String, CalcError> {
        quote_ident(name)
    }

    fn lod(&mut self, node: &Node) -> Option<Result<String, CalcError>> {
        Some(match self.lods.get(node) {
            Some(column) => quote_ident(column),
            None => Err(CalcError::new(
                "A level of detail value is not available at this step.",
            )),
        })
    }
}

/// A layer over one aggregated mark per row: hoisted aggregates and table
/// calculations are columns; a bare field is an error.
struct PostHost<'a> {
    terms: &'a HashMap<Node, usize>,
    tables: &'a HashMap<(Node, Option<Vec<String>>), String>,
    addressing: Option<Vec<String>>,
}

impl Host for PostHost<'_> {
    fn column(&mut self, name: &str) -> Result<String, CalcError> {
        Err(CalcError::new(format!(
            "[{name}] is not aggregated here; aggregate it, for example SUM([{name}])."
        )))
    }

    fn aggregate(&mut self, node: &Node) -> Result<Option<String>, CalcError> {
        Ok(self.terms.get(node).map(|i| format!("`__lakespace_a{i}`")))
    }

    fn table(&mut self, node: &Node) -> Option<Result<String, CalcError>> {
        Some(
            match self.tables.get(&(node.clone(), self.addressing.clone())) {
                Some(column) => quote_ident(column),
                None => Err(CalcError::new(
                    "A table calculation is not available at this step.",
                )),
            },
        )
    }
}

/// `TOTAL(...)`: each aggregate inside re-aggregated over the partition.
struct TotalHost<'a> {
    terms: &'a HashMap<Node, usize>,
    over: String,
}

impl Host for TotalHost<'_> {
    fn column(&mut self, name: &str) -> Result<String, CalcError> {
        Err(CalcError::new(format!(
            "[{name}] is not aggregated inside TOTAL."
        )))
    }

    fn aggregate(&mut self, node: &Node) -> Result<Option<String>, CalcError> {
        let (name, args) = call_parts(node).unwrap_or(("", &[]));
        let index = |term: &Node| {
            self.terms.get(term).copied().ok_or_else(|| {
                CalcError::new("TOTAL supports SUM, AVG, COUNT, MIN and MAX inside it.")
            })
        };
        let over = &self.over;
        if name == "AVG" {
            let total = index(&call("SUM", args.to_vec()))?;
            let count = index(&call("COUNT", args.to_vec()))?;
            return Ok(Some(format!(
                "(SUM(`__lakespace_a{total}`) {over} / NULLIF(SUM(`__lakespace_a{count}`) {over}, 0))"
            )));
        }
        let column = format!("`__lakespace_a{}`", index(node)?);
        let function = match name {
            "MIN" => "MIN",
            "MAX" => "MAX",
            _ => "SUM",
        };
        Ok(Some(format!("{function}({column}) {over}")))
    }
}

struct Planner<'a> {
    spec: &'a Spec,
    columns: Vec<(String, String)>,
    resolver: Resolver,
    calcs: BTreeMap<String, CalcInfo>,
    order: Vec<String>,
    types: HashMap<Node, Typed>,
    source_statements: usize,
}

impl<'a> Planner<'a> {
    fn new(request: &'a Request) -> Compiled<Self> {
        let spec = &request.spec;
        let mut formulas: Vec<(String, String)> = vec![];
        for calc in &spec.calculations {
            match formulas.iter_mut().find(|(n, _)| *n == calc.name) {
                Some(existing) => existing.1 = calc.formula.clone(),
                None => formulas.push((calc.name.clone(), calc.formula.clone())),
            }
        }
        let columns: Vec<(String, String)> = match &request.known_columns {
            Some(known) => {
                let mut seen = BTreeSet::new();
                known
                    .iter()
                    .filter(|n| seen.insert((*n).clone()))
                    .map(|n| {
                        (
                            n.clone(),
                            request
                                .column_types
                                .get(n)
                                .cloned()
                                .unwrap_or("unknown".into()),
                        )
                    })
                    .collect()
            }
            None => referenced_names(spec, &formulas)
                .into_iter()
                .map(|n| (n, "unknown".to_owned()))
                .collect(),
        };
        for (name, _) in &columns {
            if name.starts_with(RESERVED_PREFIX) {
                return fail(format!("Column names cannot start with {RESERVED_PREFIX}."));
            }
        }
        for (name, _) in &formulas {
            if columns.iter().any(|(c, _)| c == name) {
                return fail(format!(
                    "The calculated field [{name}] has the same name as a column."
                ));
            }
            if name.starts_with(RESERVED_PREFIX) {
                return fail(format!("Field names cannot start with {RESERVED_PREFIX}."));
            }
        }
        let mut resolver = Resolver::new(columns.clone(), formulas.clone(), vec![]);
        let mut calcs = BTreeMap::new();
        let mut order = vec![];
        for (name, _) in &formulas {
            let info = resolver
                .calc(name)
                .map_err(|e| CompileError(format!("[{name}]: {}", e.message)))?;
            calcs.insert(name.clone(), info);
            order.push(name.clone());
        }
        Ok(Planner {
            spec,
            columns,
            resolver,
            calcs,
            order,
            types: HashMap::new(),
            source_statements: request.source_statements,
        })
    }

    fn field(&mut self, name: &str, what: &str) -> Compiled<(Node, Option<CalcInfo>)> {
        let Some(canonical) = self.resolver.canonical(name) else {
            return fail(format!(
                "{what} {} is not a column of this data source.",
                repr(name)
            ));
        };
        let node = self.resolver.expand(&field_node(&canonical))?;
        Ok((node, self.calcs.get(&canonical).cloned()))
    }

    fn typed(&mut self, node: &Node) -> Compiled<Typed> {
        if !self.types.contains_key(node) {
            let mut resolver = Resolver::new(self.columns.clone(), vec![], vec![]);
            let mut checker = Checker::new(&mut resolver);
            checker.check(node)?;
            self.types.extend(checker.types);
        }
        Ok(self.types[node].clone())
    }

    fn resolve_dimension(&mut self, pill: &Pill) -> Compiled<(Pill, Node)> {
        let (mut node, info) = self.field(&pill.field, "Field")?;
        if info
            .as_ref()
            .is_some_and(|i| i.level == "aggregate" || i.level == "table")
        {
            return fail(format!(
                "[{}] is an aggregate calculation, so it can only be used as a measure.",
                pill.field
            ));
        }
        if view_dependent(&node) {
            return fail(format!(
                "[{}] depends on the view's dimensions (INCLUDE/EXCLUDE), so it can only be used \
                 as a measure.",
                pill.field
            ));
        }
        let data_type = self.typed(&node)?.data_type;
        let field_type: String;
        if let Some(part) = &pill.date_part {
            if !matches!(
                data_type.as_str(),
                "date" | "datetime" | "string" | "unknown"
            ) {
                return fail(format!(
                    "[{}] is not a date, so it has no date levels.",
                    pill.field
                ));
            }
            let function = if pill.discrete {
                "DATEPART"
            } else {
                "DATETRUNC"
            };
            node = call(function, vec![literal("string", part), node]);
            self.typed(&node)?;
            field_type = if pill.discrete { "ordinal" } else { "temporal" }.into();
        } else {
            let mut t = field_type_for(&data_type);
            if pill.field_type == "ordinal" && t != "temporal" {
                t = "ordinal";
            }
            field_type = t.into();
        }
        Ok((
            Pill {
                field_type,
                ..pill.clone()
            },
            node,
        ))
    }

    fn resolve_measure(
        &mut self,
        pill: &Pill,
    ) -> Compiled<(Pill, Node, String, Option<Vec<String>>)> {
        if pill.field == "*" {
            if pill.aggregation.as_deref() != Some("count") {
                return fail("Only COUNT can be applied to all records.");
            }
            return Ok((
                pill.clone(),
                call(COUNT_ROWS, vec![]),
                "aggregate".into(),
                None,
            ));
        }
        let (node, info) = self.field(&pill.field, "Field")?;
        if let Some(info) = info.filter(|i| i.level == "aggregate" || i.level == "table") {
            let resolved = Pill {
                aggregation: Some("agg".into()),
                field_type: "quantitative".into(),
                discrete: false,
                ..pill.clone()
            };
            let addressing = self
                .spec
                .calculation(&info.name)
                .and_then(|c| c.addressing.clone());
            return Ok((resolved, node, info.level, addressing));
        }
        if pill.aggregation.as_deref() == Some("agg") {
            return fail(format!(
                "[{}] is not an aggregate; choose an aggregation for it.",
                pill.field
            ));
        }
        let name = pill.aggregation.as_deref().unwrap_or("sum");
        let function = aggregation_function(name)
            .ok_or_else(|| CompileError(format!("Unknown aggregation {name}.")))?;
        let data_type = self.typed(&node)?.data_type;
        if matches!(
            function,
            "SUM" | "AVG" | "MEDIAN" | "STDEV" | "STDEVP" | "VAR" | "VARP"
        ) && !matches!(data_type.as_str(), "number" | "unknown")
        {
            return fail(format!(
                "{function} needs a number, but [{}] is {data_type}; use COUNT, COUNTD, MIN, MAX \
                 or ATTR.",
                pill.field
            ));
        }
        let aggregate = call(function, vec![node]);
        let result_type = self.typed(&aggregate)?.data_type;
        let field_type = if matches!(result_type.as_str(), "number" | "unknown") {
            "quantitative"
        } else {
            field_type_for(&result_type)
        };
        let resolved = Pill {
            field_type: field_type.into(),
            discrete: false,
            ..pill.clone()
        };
        Ok((resolved, aggregate, "aggregate".into(), None))
    }

    fn quick_table_calc(&mut self, calc: &TableCalc, measures: &[Measure]) -> Compiled<Measure> {
        let Some(source) = measures
            .iter()
            .find(|m| m.pill.field == calc.field || m.pill.label() == calc.field)
        else {
            return fail(format!(
                "Table calculation field {} is not a measure of this view.",
                repr(&calc.field)
            ));
        };
        if source.level == "table" {
            return fail("A quick table calculation needs an aggregate measure.");
        }
        let m = source.node.clone();
        let previous = call("LOOKUP", vec![m.clone(), literal("number", "-1")]);
        let node = match calc.kind.as_str() {
            "running_total" => call("RUNNING_SUM", vec![m]),
            "percent_of_total" => binary(
                "/",
                binary("*", literal("number", "100.0"), m.clone()),
                call("WINDOW_SUM", vec![m]),
            ),
            "difference" => call("IFNULL", vec![binary("-", m.clone(), previous), m]),
            "percent_difference" => binary(
                "*",
                call(
                    "ZN",
                    vec![binary("/", binary("-", m, previous.clone()), previous)],
                ),
                literal("number", "100.0"),
            ),
            _ => call("RANK", vec![m]),
        };
        self.typed(&node)?;
        let pill = Pill {
            field: format!("{}({})", calc.kind, source.pill.label()),
            field_type: "quantitative".into(),
            aggregation: Some("agg".into()),
            discrete: false,
            date_part: None,
        };
        Ok(Measure {
            pill,
            node,
            level: "table".into(),
            addressing: None,
        })
    }

    #[allow(clippy::type_complexity)]
    fn resolve_filters(
        &mut self,
    ) -> Compiled<(
        Vec<(&'a Filter, Node)>,
        Vec<(&'a Filter, Node)>,
        Vec<(&'a Filter, Node)>,
    )> {
        let (mut context, mut rows, mut measures) = (vec![], vec![], vec![]);
        for item in &self.spec.filters {
            let field = item.field();
            let (mut node, info) = self.field(field, "Filter field")?;
            let level = info.as_ref().map_or("row".to_owned(), |i| i.level.clone());
            if level == "table" {
                return fail(format!(
                    "Filtering on the table calculation [{field}] is not supported."
                ));
            }
            let aggregation = match item {
                Filter::Quantitative { aggregation, .. } => aggregation.clone(),
                _ => None,
            };
            if level == "aggregate" || aggregation.is_some() {
                if item.kind() != "quantitative" {
                    return fail(format!(
                        "[{field}] is aggregated, so it needs a range filter."
                    ));
                }
                if level != "aggregate" {
                    let aggregation = aggregation.unwrap_or_default();
                    if aggregation == "agg" {
                        return fail(format!(
                            "[{field}] is not an aggregate; choose an aggregation."
                        ));
                    }
                    let function = aggregation_function(&aggregation).ok_or_else(|| {
                        CompileError(format!("Unknown aggregation {aggregation}."))
                    })?;
                    node = call(function, vec![node]);
                }
                if item.context() {
                    return fail("A measure filter cannot be a context filter.");
                }
                self.typed(&node)?;
                measures.push((item, node));
                continue;
            }
            let has_lod = node.contains_lod();
            if item.context() && has_lod {
                return fail(format!(
                    "[{field}] uses a level of detail expression, so it cannot be a context filter."
                ));
            }
            if view_dependent(&node) {
                return fail(format!(
                    "[{field}] depends on the view (INCLUDE/EXCLUDE); filter it as a measure."
                ));
            }
            self.typed(&node)?;
            if item.context() {
                context.push((item, node));
            } else {
                rows.push((item, node));
            }
        }
        Ok((context, rows, measures))
    }

    fn source_expression(&self) -> Compiled<String> {
        match &self.spec.source {
            Source::Table { database, table } => Ok(format!(
                "SELECT * FROM {}.{}",
                quote_ident(database)?,
                quote_ident(table)?
            )),
            Source::Sql { sql } => {
                if self.source_statements != 1 {
                    return fail("A viz source must be exactly one SQL statement.");
                }
                Ok(format!("({})", sql.trim()))
            }
        }
    }

    fn filter_sql(&self, item: &Filter, expression: &str) -> Compiled<Vec<String>> {
        match item {
            Filter::Quantitative { min, max, .. } => {
                let min = min.as_ref().filter(|v| !v.is_null());
                let max = max.as_ref().filter(|v| !v.is_null());
                let mut clauses = vec![];
                if let Some(min) = min {
                    clauses.push(format!("{expression} >= {}", bound_literal(min)?));
                }
                if let Some(max) = max {
                    clauses.push(format!("{expression} <= {}", bound_literal(max)?));
                }
                if min.is_none() && max.is_none() {
                    return fail("A quantitative filter needs a min or a max.");
                }
                Ok(clauses)
            }
            Filter::Categorical {
                values,
                exclude,
                null_included,
                ..
            } => {
                if values.is_empty() {
                    return Ok(vec![if *exclude {
                        "1 = 1".into()
                    } else {
                        format!("{expression} IS NULL")
                    }]);
                }
                let members = values
                    .iter()
                    .map(|v| quote_literal(v))
                    .collect::<Compiled<Vec<_>>>()?
                    .join(", ");
                let null_part = if null_included.unwrap_or(false) {
                    format!(" OR {expression} IS NULL")
                } else {
                    String::new()
                };
                if *exclude {
                    return Ok(vec![format!(
                        "NOT ({expression} IN ({members}){null_part})"
                    )]);
                }
                Ok(vec![format!("({expression} IN ({members}){null_part})")])
            }
            Filter::RelativeDate { range, n, .. } => {
                Ok(vec![relative_date_clause(range, *n, expression)])
            }
        }
    }

    fn lower_with<H: Host>(&self, host: &mut H, node: &Node) -> Compiled<String> {
        Ok(Lowerer {
            types: &self.types,
            host,
        }
        .sql(node)?)
    }

    fn where_sql<H: Host>(&self, filters: &[(&Filter, Node)], host: &mut H) -> Compiled<String> {
        let mut clauses = vec![];
        for (item, node) in filters {
            let expression = self.lower_with(host, node)?;
            clauses.extend(self.filter_sql(item, &expression)?);
        }
        Ok(clauses.join(" AND "))
    }

    fn order_limit(&self, dims: &[Dim], measures: &[Measure], layered: bool) -> Compiled<String> {
        let mut parts = vec![];
        let labels: BTreeSet<String> = measures.iter().map(|m| m.pill.label()).collect();
        for sort in &self.spec.sort {
            let target = if let Some(dim) = dims
                .iter()
                .find(|d| sort.field == d.pill.label() || sort.field == d.pill.field)
            {
                quote_ident(&dim.pill.label())?
            } else if labels.contains(&sort.field) {
                quote_ident(&sort.field)?
            } else {
                let Some(measure) = measures.iter().find(|m| m.pill.field == sort.field) else {
                    return fail(format!(
                        "Sort field {} is not a column or measure of this view.",
                        repr(&sort.field)
                    ));
                };
                quote_ident(&measure.pill.label())?
            };
            let direction = if sort.direction == "asc" {
                "ASC"
            } else {
                "DESC"
            };
            parts.push(format!("{target} {direction}"));
        }
        let mut sql = String::new();
        if !parts.is_empty() {
            sql += &format!(" ORDER BY {}", parts.join(", "));
        } else if layered && !dims.is_empty() && measures.iter().any(|m| m.level == "table") {
            let keys = dims
                .iter()
                .map(|d| quote_ident(&d.pill.label()))
                .collect::<Result<Vec<_>, _>>()?;
            sql += &format!(" ORDER BY {}", keys.join(", "));
        }
        if let Some(limit) = self.spec.limit {
            sql += &format!(" LIMIT {limit}");
        }
        Ok(sql)
    }

    fn compile_simple(
        &self,
        dims: &[Dim],
        measures: &[Measure],
        filters: &[(&Filter, Node)],
    ) -> Compiled<String> {
        let lods = HashMap::new();
        let mut host = RowHost { lods: &lods };
        let mut select = vec![];
        for dim in dims {
            let expression = self.lower_with(&mut host, &dim.node)?;
            let bare =
                matches!(dim.node.expr.as_ref(), Expr::Field(name) if *name == dim.pill.label());
            if bare {
                select.push(expression);
            } else {
                select.push(format!(
                    "{expression} AS {}",
                    quote_ident(&dim.pill.label())?
                ));
            }
        }
        for measure in measures {
            let expression = self.lower_with(&mut host, &measure.node)?;
            select.push(format!(
                "{expression} AS {}",
                quote_ident(&measure.pill.label())?
            ));
        }
        let mut sql = format!(
            "SELECT {} FROM {} AS {SOURCE_CTE}",
            select.join(", "),
            self.source_expression()?
        );
        let where_sql = self.where_sql(filters, &mut host)?;
        if !where_sql.is_empty() {
            sql += &format!(" WHERE {where_sql}");
        }
        if !dims.is_empty() {
            let keys = dims
                .iter()
                .map(|d| self.lower_with(&mut host, &d.node))
                .collect::<Compiled<Vec<_>>>()?;
            sql += &format!(" GROUP BY {}", keys.join(", "));
        }
        Ok(sql + &self.order_limit(dims, measures, false)?)
    }

    fn compile_row_level(
        &self,
        dims: &[Dim],
        measures: &[Measure],
        filters: &[(&Filter, Node)],
    ) -> Compiled<String> {
        // An unaggregated scatter: one mark per source row.
        let lods = HashMap::new();
        let mut host = RowHost { lods: &lods };
        let mut select = vec![];
        for measure in measures {
            let argument = call_parts(&measure.node)
                .and_then(|(_, a)| a.first())
                .cloned();
            let argument = argument
                .ok_or_else(|| CompileError("A row-level measure needs a field.".into()))?;
            let expression = self.lower_with(&mut host, &argument)?;
            select.push(format!(
                "{expression} AS {}",
                quote_ident(&measure.pill.label())?
            ));
        }
        let mut sql = format!(
            "SELECT {} FROM {} AS {SOURCE_CTE}",
            select.join(", "),
            self.source_expression()?
        );
        let where_sql = self.where_sql(filters, &mut host)?;
        if !where_sql.is_empty() {
            sql += &format!(" WHERE {where_sql}");
        }
        Ok(sql + &self.order_limit(dims, measures, false)?)
    }

    fn row_level_measure(measure: &Measure) -> bool {
        matches!(call_parts(&measure.node), Some((name, _)) if matches!(name, "SUM" | "AVG" | "MIN" | "MAX" | "MEDIAN" | "ATTR"))
            && !measure.node.contains_lod()
    }

    fn excluded(key: &Node, excluded: &[Node]) -> bool {
        if excluded.contains(key) {
            return true;
        }
        // EXCLUDE [Order Date] also drops YEAR([Order Date]) and friends.
        matches!(call_parts(key), Some((name, args)) if matches!(name, "DATEPART" | "DATETRUNC") && args.len() == 2 && excluded.contains(&args[1]))
    }

    fn plan_lods(
        &self,
        dims: &[Dim],
        measures: &[Measure],
        rows: &[(&Filter, Node)],
        measure_filters: &[(&Filter, Node)],
    ) -> Vec<LodPlan> {
        let roots: Vec<&Node> = dims
            .iter()
            .map(|d| &d.node)
            .chain(measures.iter().map(|m| &m.node))
            .chain(rows.iter().map(|(_, n)| n))
            .chain(measure_filters.iter().map(|(_, n)| n))
            .collect();
        let view_keys: Vec<Node> = dims.iter().map(|d| d.node.clone()).collect();
        let mut plans: Vec<LodPlan> = vec![];
        for root in roots {
            for node in post_order(root) {
                let Expr::Lod {
                    kind,
                    dims: lod_dims,
                    ..
                } = node.expr.as_ref()
                else {
                    continue;
                };
                if plans.iter().any(|p| p.node == *node) {
                    continue;
                }
                let (stage, keys) = match kind.as_str() {
                    "fixed" | "table" => ("fixed", lod_dims.clone()),
                    "include" => {
                        let mut keys = view_keys.clone();
                        keys.extend(lod_dims.iter().filter(|d| !view_keys.contains(d)).cloned());
                        ("view", keys)
                    }
                    _ => (
                        "view",
                        view_keys
                            .iter()
                            .filter(|k| !Self::excluded(k, lod_dims))
                            .cloned()
                            .collect(),
                    ),
                };
                let index = plans.len();
                plans.push(LodPlan {
                    node: node.clone(),
                    index,
                    stage,
                    keys,
                });
            }
        }
        // FIXED values are computed before any view-dependent value.
        let (mut fixed, view): (Vec<LodPlan>, Vec<LodPlan>) =
            plans.into_iter().partition(|p| p.stage == "fixed");
        fixed.extend(view);
        fixed
    }

    fn plan_tables(measures: &[Measure]) -> Vec<TablePlan> {
        let mut plans: Vec<TablePlan> = vec![];
        for measure in measures {
            if measure.level != "table" {
                continue;
            }
            let addressing = measure.addressing.clone();
            for node in post_order(&measure.node) {
                let Some((name, _)) = call_parts(node) else {
                    continue;
                };
                if !is_table_function(name) {
                    continue;
                }
                if plans
                    .iter()
                    .any(|p| p.node == *node && p.addressing == addressing)
                {
                    continue;
                }
                let depth = 1 + walk_outside_lod(node)
                    .into_iter()
                    .filter(|inner| !std::ptr::eq(*inner, node))
                    .filter(|inner| call_parts(inner).is_some_and(|(n, _)| is_table_function(n)))
                    .filter_map(|inner| {
                        plans
                            .iter()
                            .find(|p| p.node == *inner && p.addressing == addressing)
                    })
                    .map(|p| p.depth)
                    .max()
                    .unwrap_or(0);
                let index = plans.len();
                plans.push(TablePlan {
                    node: node.clone(),
                    addressing: addressing.clone(),
                    index,
                    depth,
                });
            }
        }
        plans
    }

    /// True when the aggregate's argument is built only from LOD values.
    fn lod_pure(term: &Node) -> bool {
        let Some((name, args)) = call_parts(term) else {
            return false;
        };
        if name == COUNT_ROWS || args.is_empty() {
            return false;
        }
        let mut has_lod = false;
        for node in walk_outside_lod(&args[0]) {
            if matches!(node.expr.as_ref(), Expr::Field(_)) {
                return false;
            }
            if is_lod(node) {
                has_lod = true;
            }
        }
        has_lod
    }

    fn addressing(
        dims: &[Dim],
        addressing: &Option<Vec<String>>,
    ) -> Compiled<(Vec<String>, Vec<String>)> {
        let Some(addressing) = addressing else {
            let order = dims
                .iter()
                .map(|d| quote_ident(&d.alias))
                .collect::<Result<Vec<_>, _>>()?;
            return Ok((vec![], order));
        };
        let mut along: Vec<usize> = vec![];
        for name in addressing {
            for (i, dim) in dims.iter().enumerate() {
                if (*name == dim.pill.field || *name == dim.pill.label()) && !along.contains(&i) {
                    along.push(i);
                }
            }
        }
        let partition = dims
            .iter()
            .enumerate()
            .filter(|(i, _)| !along.contains(i))
            .map(|(_, d)| quote_ident(&d.alias))
            .collect::<Result<Vec<_>, _>>()?;
        let order = along
            .iter()
            .map(|i| quote_ident(&dims[*i].alias))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((partition, order))
    }

    fn total_terms(&mut self, node: &Node) -> Compiled<Vec<Node>> {
        let mut terms = vec![];
        let argument = call_parts(node).and_then(|(_, a)| a.first()).cloned();
        let Some(argument) = argument else {
            return Ok(terms);
        };
        for item in walk_outside_lod(&argument) {
            if !is_aggregate_call(item) {
                continue;
            }
            let (name, args) = call_parts(item).unwrap_or(("", &[]));
            match name {
                "SUM" | "COUNT" | "MIN" | "MAX" => terms.push(item.clone()),
                _ if name == COUNT_ROWS => terms.push(item.clone()),
                "AVG" => {
                    terms.push(call("SUM", args.to_vec()));
                    terms.push(call("COUNT", args.to_vec()));
                }
                _ => return fail("TOTAL supports SUM, AVG, COUNT, MIN and MAX inside it."),
            }
        }
        for term in &terms {
            self.typed(term)?;
        }
        Ok(terms)
    }

    #[allow(clippy::too_many_arguments)]
    fn compile_layered(
        &mut self,
        dims: &[Dim],
        measures: &[Measure],
        lods: &[LodPlan],
        tables: &[TablePlan],
        context_filters: &[(&Filter, Node)],
        row_filters: &[(&Filter, Node)],
        measure_filters: &[(&Filter, Node)],
    ) -> Compiled<String> {
        let mut ctes: Vec<(String, String)> = vec![(
            "lakespace_source".into(),
            format!(
                "SELECT * FROM {} AS lakespace_src",
                self.source_expression()?
            ),
        )];
        let mut relation = "lakespace_source".to_owned();
        let mut lod_columns: HashMap<Node, String> = HashMap::new();

        if !context_filters.is_empty() {
            let where_sql = self.where_sql(
                context_filters,
                &mut RowHost {
                    lods: &HashMap::new(),
                },
            )?;
            ctes.push((
                "lakespace_context".into(),
                format!("SELECT * FROM {relation} WHERE {where_sql}"),
            ));
            relation = "lakespace_context".into();
        }

        let materialize = |planner: &Self,
                           plan: &LodPlan,
                           relation: &mut String,
                           ctes: &mut Vec<(String, String)>,
                           lod_columns: &mut HashMap<Node, String>|
         -> Compiled<()> {
            let mut host = RowHost { lods: lod_columns };
            let keys = plan
                .keys
                .iter()
                .map(|k| planner.lower_with(&mut host, k))
                .collect::<Compiled<Vec<_>>>()?;
            let Expr::Lod { body, .. } = plan.node.expr.as_ref() else {
                return fail("A level of detail value is not available at this step.");
            };
            let body = planner.lower_with(&mut host, body)?;
            let table = format!("lakespace_lod_{}", plan.index);
            let mut select: Vec<String> = keys
                .iter()
                .enumerate()
                .map(|(i, k)| format!("{k} AS `__lakespace_k{i}`"))
                .collect();
            select.push(format!("{body} AS `__lakespace_v`"));
            let mut query = format!("SELECT {} FROM {relation}", select.join(", "));
            if !keys.is_empty() {
                query += &format!(" GROUP BY {}", keys.join(", "));
            }
            ctes.push((table.clone(), query));
            let column = format!("__lakespace_lod_{}", plan.index);
            let joined = format!("lakespace_rows_{}", plan.index);
            let join = if keys.is_empty() {
                format!("CROSS JOIN {table}")
            } else {
                let condition: Vec<String> = keys
                    .iter()
                    .enumerate()
                    .map(|(i, k)| format!("{k} IS NOT DISTINCT FROM {table}.`__lakespace_k{i}`"))
                    .collect();
                format!("LEFT JOIN {table} ON {}", condition.join(" AND "))
            };
            ctes.push((
                joined.clone(),
                format!(
                    "SELECT {relation}.*, {table}.`__lakespace_v` AS {} FROM {relation} {join}",
                    quote_ident(&column)?
                ),
            ));
            *relation = joined;
            lod_columns.insert(plan.node.clone(), column);
            Ok(())
        };

        for plan in lods.iter().filter(|p| p.stage == "fixed") {
            materialize(self, plan, &mut relation, &mut ctes, &mut lod_columns)?;
        }
        if !row_filters.is_empty() {
            let where_sql = self.where_sql(row_filters, &mut RowHost { lods: &lod_columns })?;
            ctes.push((
                "lakespace_filtered".into(),
                format!("SELECT * FROM {relation} WHERE {where_sql}"),
            ));
            relation = "lakespace_filtered".into();
        }
        for plan in lods.iter().filter(|p| p.stage == "view") {
            materialize(self, plan, &mut relation, &mut ctes, &mut lod_columns)?;
        }

        // Aggregate terms, hoisted so later layers can reference them.
        let mut terms: Vec<Node> = vec![];
        let mut pure: Vec<Node> = vec![];
        let collect = |node: &Node, terms: &mut Vec<Node>, pure: &mut Vec<Node>| {
            for item in walk_outside_lod(node) {
                if is_aggregate_call(item) && !terms.contains(item) {
                    terms.push(item.clone());
                    if Self::lod_pure(item) {
                        pure.push(item.clone());
                    }
                }
            }
        };
        for measure in measures {
            collect(&measure.node, &mut terms, &mut pure);
        }
        for (_, node) in measure_filters {
            collect(node, &mut terms, &mut pure);
        }
        for plan in tables {
            if call_parts(&plan.node).is_some_and(|(n, _)| n == "TOTAL") {
                for term in self.total_terms(&plan.node)? {
                    if !terms.contains(&term) {
                        terms.push(term);
                    }
                }
            }
        }
        let index_of: HashMap<Node, usize> = terms
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, t)| (t, i))
            .collect();

        let mut row_host = RowHost { lods: &lod_columns };
        let dim_sql = dims
            .iter()
            .map(|d| self.lower_with(&mut row_host, &d.node))
            .collect::<Compiled<Vec<_>>>()?;
        let mut view_select = vec![];
        for (sql, d) in dim_sql.iter().zip(dims) {
            view_select.push(format!("{sql} AS {}", quote_ident(&d.alias)?));
        }
        for (index, term) in terms.iter().enumerate() {
            if !pure.contains(term) {
                let aggregate = Lowerer {
                    types: &self.types,
                    host: &mut row_host,
                }
                .aggregate_sql(term)?;
                view_select.push(format!("{aggregate} AS `__lakespace_a{index}`"));
            }
        }
        if view_select.is_empty() {
            view_select.push("COUNT(*) AS `__lakespace_rows`".into());
        }
        let mut view = format!("SELECT {} FROM {relation}", view_select.join(", "));
        if !dims.is_empty() {
            view += &format!(" GROUP BY {}", dim_sql.join(", "));
        }
        ctes.push(("lakespace_view".into(), view));
        let mut current = "lakespace_view".to_owned();

        if !pure.is_empty() {
            let (mut joins, mut extra) = (vec![], vec![]);
            for term in &pure {
                let index = index_of[term];
                let mut keys = dim_sql.clone();
                let (name, args) = call_parts(term).unwrap_or(("", &[]));
                // Only the outermost LODs set the grain; nested ones are
                // already folded into their parent's value.
                for item in walk_outside_lod(&args[0]) {
                    if is_lod(item)
                        && let Some(plan) = lods.iter().find(|p| p.node == *item)
                    {
                        for key in &plan.keys {
                            let key_sql = self.lower_with(&mut row_host, key)?;
                            if !keys.contains(&key_sql) {
                                keys.push(key_sql);
                            }
                        }
                    }
                }
                let mut distinct: Vec<String> = keys
                    .iter()
                    .enumerate()
                    .map(|(i, k)| format!("{k} AS `__lakespace_g{i}`"))
                    .collect();
                distinct.push(format!(
                    "{} AS `__lakespace_v`",
                    self.lower_with(&mut row_host, &args[0])?
                ));
                let mut rolled_args = vec![field_node("__lakespace_v")];
                rolled_args.extend(args[1..].iter().cloned());
                let rolled = call(name, rolled_args);
                let empty = HashMap::new();
                let aggregate = Lowerer {
                    types: &self.types,
                    host: &mut RowHost { lods: &empty },
                }
                .aggregate_sql(&rolled)?;
                let group: Vec<String> = (0..dims.len())
                    .map(|i| format!("`__lakespace_g{i}`"))
                    .collect();
                let mut select = vec![];
                for (i, d) in dims.iter().enumerate() {
                    select.push(format!("`__lakespace_g{i}` AS {}", quote_ident(&d.alias)?));
                }
                select.push(format!("{aggregate} AS `__lakespace_v`"));
                let mut query = format!(
                    "SELECT {} FROM (SELECT DISTINCT {} FROM {relation}) AS lakespace_groups",
                    select.join(", "),
                    distinct.join(", ")
                );
                if !group.is_empty() {
                    query += &format!(" GROUP BY {}", group.join(", "));
                }
                let table = format!("lakespace_pure_{index}");
                ctes.push((table.clone(), query));
                if dims.is_empty() {
                    joins.push(format!("CROSS JOIN {table}"));
                } else {
                    let mut condition = vec![];
                    for d in dims {
                        let alias = quote_ident(&d.alias)?;
                        condition.push(format!(
                            "{current}.{alias} IS NOT DISTINCT FROM {table}.{alias}"
                        ));
                    }
                    joins.push(format!("LEFT JOIN {table} ON {}", condition.join(" AND ")));
                }
                extra.push(format!("{table}.`__lakespace_v` AS `__lakespace_a{index}`"));
            }
            ctes.push((
                "lakespace_aggregated".into(),
                format!(
                    "SELECT {current}.*, {} FROM {current} {}",
                    extra.join(", "),
                    joins.join(" ")
                ),
            ));
            current = "lakespace_aggregated".into();
        }

        let mut table_columns: HashMap<(Node, Option<Vec<String>>), String> = HashMap::new();
        if !measure_filters.is_empty() {
            let mut host = PostHost {
                terms: &index_of,
                tables: &table_columns,
                addressing: None,
            };
            let where_sql = self.where_sql(measure_filters, &mut host)?;
            ctes.push((
                "lakespace_measures".into(),
                format!("SELECT * FROM {current} WHERE {where_sql}"),
            ));
            current = "lakespace_measures".into();
        }
        let depths: BTreeSet<usize> = tables.iter().map(|t| t.depth).collect();
        for depth in depths {
            let mut select = vec![format!("{current}.*")];
            let mut added = vec![];
            for plan in tables.iter().filter(|t| t.depth == depth) {
                let (partition, order) = Self::addressing(dims, &plan.addressing)?;
                let (name, args) = call_parts(&plan.node).unwrap_or(("", &[]));
                let expression = if name == "TOTAL" {
                    let over = if partition.is_empty() {
                        "OVER ()".to_owned()
                    } else {
                        format!("OVER (PARTITION BY {})", partition.join(", "))
                    };
                    let mut host = TotalHost {
                        terms: &index_of,
                        over,
                    };
                    self.lower_with(&mut host, &args[0])?
                } else {
                    let mut host = PostHost {
                        terms: &index_of,
                        tables: &table_columns,
                        addressing: plan.addressing.clone(),
                    };
                    let lowered = args
                        .iter()
                        .map(|a| self.lower_with(&mut host, a))
                        .collect::<Compiled<Vec<_>>>()?;
                    window_sql(&plan.node, &lowered, &partition, &order)?
                };
                let column = format!("__lakespace_t{}", plan.index);
                select.push(format!("{expression} AS {}", quote_ident(&column)?));
                added.push(((plan.node.clone(), plan.addressing.clone()), column));
            }
            table_columns.extend(added);
            let layer = format!("lakespace_table_{depth}");
            ctes.push((
                layer.clone(),
                format!("SELECT {} FROM {current}", select.join(", ")),
            ));
            current = layer;
        }

        let mut final_select = vec![];
        for d in dims {
            final_select.push(format!(
                "{} AS {}",
                quote_ident(&d.alias)?,
                quote_ident(&d.pill.label())?
            ));
        }
        for measure in measures {
            let mut host = PostHost {
                terms: &index_of,
                tables: &table_columns,
                addressing: measure.addressing.clone(),
            };
            let expression = self.lower_with(&mut host, &measure.node)?;
            final_select.push(format!(
                "{expression} AS {}",
                quote_ident(&measure.pill.label())?
            ));
        }
        if final_select.is_empty() {
            final_select.push("`__lakespace_rows`".into());
        }
        let with_clause: Vec<String> = ctes.iter().map(|(n, q)| format!("{n} AS ({q})")).collect();
        let sql = format!(
            "WITH {} SELECT {} FROM {current}",
            with_clause.join(", "),
            final_select.join(", ")
        );
        Ok(sql + &self.order_limit(dims, measures, true)?)
    }

    fn compile(mut self) -> Compiled<Value> {
        let spec = self.spec;
        let all = spec.all_fields();
        let mut resolved: Vec<Option<Pill>> = vec![None; all.len()];
        let mut dims: Vec<Dim> = vec![];
        let mut seen_dims = BTreeSet::new();
        for (position, pill) in all.iter().enumerate() {
            if pill.is_measure() {
                continue;
            }
            let (new_pill, node) = self.resolve_dimension(pill)?;
            resolved[position] = Some(new_pill.clone());
            if !seen_dims.insert(new_pill.label()) {
                continue;
            }
            let alias = format!("__lakespace_d{}", dims.len());
            dims.push(Dim {
                pill: new_pill,
                node,
                alias,
            });
        }
        let mut measures: Vec<Measure> = vec![];
        let mut seen_measures = BTreeSet::new();
        for (position, pill) in all.iter().enumerate() {
            if !pill.is_measure() {
                continue;
            }
            let (new_pill, node, level, addressing) = self.resolve_measure(pill)?;
            resolved[position] = Some(new_pill.clone());
            if !seen_measures.insert(new_pill.label()) {
                continue;
            }
            measures.push(Measure {
                pill: new_pill,
                node,
                level,
                addressing,
            });
        }
        let row_level = dims.is_empty() && matches!(spec.marks.kind.as_str(), "circle" | "square");
        if measures.is_empty() && !matches!(spec.marks.kind.as_str(), "bar" | "text") {
            // A count of rows is still renderable for bar/text views.
            let count = Pill {
                field: "*".into(),
                field_type: "quantitative".into(),
                aggregation: Some("count".into()),
                discrete: false,
                date_part: None,
            };
            measures.push(Measure {
                pill: count,
                node: call(COUNT_ROWS, vec![]),
                level: "aggregate".into(),
                addressing: None,
            });
        }
        for calc in &spec.table_calcs {
            let measure = self.quick_table_calc(calc, &measures)?;
            measures.push(measure);
        }
        let (context, rows, measure_filters) = self.resolve_filters()?;
        let lods = self.plan_lods(&dims, &measures, &rows, &measure_filters);
        let tables = Self::plan_tables(&measures);
        let output_fields: Vec<&Pill> = dims
            .iter()
            .map(|d| &d.pill)
            .chain(measures.iter().map(|m| &m.pill))
            .collect();
        let output_fields = serde_json::to_value(output_fields).unwrap_or(Value::Null);
        let simple = lods.is_empty() && tables.is_empty() && measure_filters.is_empty();
        let mut filters: Vec<(&Filter, Node)> = context.clone();
        filters.extend(rows.iter().cloned());
        let sql = if row_level && simple && measures.iter().all(Self::row_level_measure) {
            self.compile_row_level(&dims, &measures, &filters)?
        } else if simple {
            self.compile_simple(&dims, &measures, &filters)?
        } else {
            self.compile_layered(
                &dims,
                &measures,
                &lods,
                &tables,
                &context,
                &rows,
                &measure_filters,
            )?
        };
        let calculations: Vec<Value> = self
            .order
            .iter()
            .map(|name| {
                let info = &self.calcs[name];
                json!({"name": info.name, "data_type": info.data_type, "level": info.level,
                       "references": info.references, "role": info.role()})
            })
            .collect();
        let resolved: Vec<Value> = resolved
            .into_iter()
            .zip(all)
            .map(|(r, original)| {
                serde_json::to_value(r.unwrap_or_else(|| original.clone())).unwrap_or(Value::Null)
            })
            .collect();
        let (columns, rest) = resolved.split_at(spec.columns.len());
        let (rows_out, marks) = rest.split_at(spec.rows.len());
        let mut marks = marks.iter();
        let mut encoding = |present: bool| {
            if present {
                marks.next().cloned().unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        };
        let m = &spec.marks;
        let marks_out = json!({
            "color": encoding(m.color.is_some()), "size": encoding(m.size.is_some()),
            "text": encoding(m.text.is_some()), "detail": encoding(m.detail.is_some()),
            "angle": encoding(m.angle.is_some()),
        });
        Ok(json!({
            "sql": sql, "output_fields": output_fields, "ordered": !tables.is_empty(),
            "calculations": calculations,
            "resolved": {"columns": columns, "rows": rows_out, "marks": marks_out},
        }))
    }
}

fn referenced_names(spec: &Spec, formulas: &[(String, String)]) -> Vec<String> {
    let mut names: Vec<String> = vec![];
    let mut add = |name: &str| {
        if !names.iter().any(|n| n == name) {
            names.push(name.to_owned());
        }
    };
    for pill in spec.all_fields() {
        if pill.field != "*" {
            add(&pill.field);
        }
    }
    for item in &spec.filters {
        add(item.field());
    }
    for (_, formula) in formulas {
        let Ok(tree) = parse(formula) else { continue };
        for node in tree.walk() {
            if let Expr::Field(name) = node.expr.as_ref() {
                add(name);
            }
        }
    }
    names.retain(|n| !formulas.iter().any(|(f, _)| f == n));
    names
}

/// Compile the worksheet: its SQL, output fields, resolved pills, whether
/// the SQL order is meaningful and each calculated field as checked.
pub fn compile(request: &Request) -> Compiled<Value> {
    Planner::new(request)?.compile()
}
