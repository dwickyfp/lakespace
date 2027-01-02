//! The calculation language of charts and dashboards.
//!
//! Formulas are parsed ([`syntax`]), type- and level-checked ([`analyzer`])
//! against a dataset's fields and other calculated fields, and lowered to
//! LakeSpace SQL ([`lower`]). [`Calculations`] answers for one query of one
//! dataset: checking a formula as it is written, and the SELECT expression of
//! a calculated measure. The app asks through the `AnalyzeCalculations`
//! gateway action and keeps no copy of these rules.

pub mod aggregate;
pub mod analyzer;
pub mod functions;
pub mod lower;
pub mod syntax;
pub mod worksheet;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use analyzer::{CalcInfo, Checker, Resolver};
use lower::{Host, Lowerer};
use syntax::Node;

/// A formula is invalid; `start`/`end` locate the offending text in characters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CalcError {
    pub message: String,
    pub start: usize,
    pub end: usize,
}

impl CalcError {
    pub fn new(message: impl Into<String>) -> Self {
        CalcError {
            message: message.into(),
            start: 0,
            end: 0,
        }
    }

    pub fn at(message: impl Into<String>, start: usize, end: usize) -> Self {
        CalcError {
            message: message.into(),
            start,
            end: end.max(start),
        }
    }
}

impl std::fmt::Display for CalcError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// Why a calculated measure cannot be queried (the query is refused, not the formula).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryError(pub String);

/// One dataset field, as formulas see it.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub name: String,
    pub logical_type: String,
    pub source_column: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Formula {
    pub name: String,
    pub formula: String,
}

/// A what-if value as formulas see it: `value` is its decimal text.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Constant {
    pub name: String,
    pub value: String,
}

fn calc_type(logical: &str) -> &'static str {
    match logical {
        "string" => "string",
        "boolean" => "boolean",
        "integer" | "decimal" | "float" => "number",
        "date" => "date",
        "timestamp" => "datetime",
        _ => "unknown",
    }
}

fn logical(data_type: &str) -> Option<&'static str> {
    Some(match data_type {
        "number" => "decimal",
        "string" => "string",
        "boolean" => "boolean",
        "date" => "date",
        "datetime" => "timestamp",
        _ => return None,
    })
}

/// Backtick-quote one identifier; refuse one that cannot be quoted.
pub fn identifier(value: &str) -> Result<String, QueryError> {
    if value.is_empty() || value.contains('\0') {
        return Err(QueryError("Invalid catalog identifier".into()));
    }
    Ok(format!("`{}`", value.replace('`', "``")))
}

fn decimal_literal(value: &str) -> String {
    let negative = value.starts_with('-') && value.chars().any(|c| c.is_ascii_digit() && c != '0');
    if negative {
        format!("({value})")
    } else {
        value.to_owned()
    }
}

/// Aggregations a row-level calculated field may take.
pub const ROW_AGGREGATIONS: &[&str] = &["sum", "avg", "min", "max", "count", "count_distinct"];

const DRAFT: &str = "__lakespace_draft";

/// The calculated fields and what-if values one query of one dataset may use.
pub struct Calculations {
    fields: Vec<Field>,
    columns: Vec<(String, String)>,
    formulas: Vec<(String, String)>,
    constants: Vec<Constant>,
}

enum Lowered {
    Calc(CalcError),
    Query(QueryError),
}

struct Columns<'a> {
    calculations: &'a Calculations,
    failure: Option<QueryError>,
}

impl Host for Columns<'_> {
    fn column(&mut self, name: &str) -> Result<String, CalcError> {
        if let Some(constant) = self.calculations.constants.iter().find(|c| c.name == name) {
            return Ok(decimal_literal(&constant.value));
        }
        let Some(field) = self.calculations.fields.iter().find(|f| f.name == name) else {
            return Err(CalcError::new(format!(
                "The field [{name}] does not exist."
            )));
        };
        identifier(&field.source_column).map_err(|e| {
            self.failure = Some(e);
            CalcError::new("")
        })
    }
}

impl Calculations {
    pub fn new(
        fields: Vec<Field>,
        formulas: Vec<Formula>,
        constants: Vec<Constant>,
    ) -> Result<Self, CalcError> {
        let columns: Vec<(String, String)> = fields
            .iter()
            .map(|f| (f.name.clone(), calc_type(&f.logical_type).to_owned()))
            .collect();
        let mut formula_pairs: Vec<(String, String)> = vec![];
        for item in formulas {
            match formula_pairs.iter_mut().find(|(n, _)| *n == item.name) {
                Some(existing) => existing.1 = item.formula,
                None => formula_pairs.push((item.name, item.formula)),
            }
        }
        let mut clash: Vec<&String> = formula_pairs
            .iter()
            .map(|(n, _)| n)
            .chain(constants.iter().map(|c| &c.name))
            .filter(|n| columns.iter().any(|(c, _)| c == *n))
            .collect();
        clash.sort();
        if let Some(name) = clash.first() {
            return Err(CalcError::new(format!(
                "[{name}] is already a field of this dataset."
            )));
        }
        Ok(Calculations {
            fields,
            columns,
            formulas: formula_pairs,
            constants,
        })
    }

    fn resolver(&self, formulas: Vec<(String, String)>) -> Resolver {
        Resolver::new(
            self.columns.clone(),
            formulas,
            self.constants
                .iter()
                .map(|c| (c.name.clone(), "number".to_owned()))
                .collect(),
        )
    }

    /// Check one formula as it is written; `name` replaces that saved field.
    pub fn check(&self, formula: &str, name: Option<&str>) -> Result<CalcInfo, CalcError> {
        let probe = name.unwrap_or(DRAFT);
        let mut formulas: Vec<(String, String)> = self
            .formulas
            .iter()
            .filter(|(n, _)| Some(n.as_str()) != name)
            .cloned()
            .collect();
        formulas.retain(|(n, _)| n != probe);
        formulas.push((probe.to_owned(), formula.to_owned()));
        let info = self.resolver(formulas).calc(probe)?;
        if info.level == "table" {
            return Err(CalcError::new(
                "Table calculations are set on the visual, not in a calculated field.",
            ));
        }
        Ok(info)
    }

    pub fn check_all(&self) -> Result<Vec<CalcInfo>, CalcError> {
        let mut resolver = self.resolver(self.formulas.clone());
        let mut out = vec![];
        for (name, _) in &self.formulas {
            let info = resolver
                .calc(name)
                .map_err(|e| CalcError::new(format!("[{name}]: {}", e.message)))?;
            if info.level == "table" {
                return Err(CalcError::new(format!(
                    "[{name}] uses a table calculation; set it on the visual instead."
                )));
            }
            out.push(info);
        }
        Ok(out)
    }

    fn lowered(&self, node: &Node) -> Result<String, Lowered> {
        let mut resolver = self.resolver(vec![]);
        let mut checker = Checker::new(&mut resolver);
        checker.check(node).map_err(Lowered::Calc)?;
        let types = checker.types;
        let mut host = Columns {
            calculations: self,
            failure: None,
        };
        let sql = Lowerer {
            types: &types,
            host: &mut host,
        }
        .sql(node);
        if let Some(failure) = host.failure {
            return Err(Lowered::Query(failure));
        }
        sql.map_err(Lowered::Calc)
    }

    /// The SELECT expression for a calculated measure and its logical type.
    pub fn measure(
        &self,
        name: &str,
        aggregation: &str,
    ) -> Result<(String, &'static str), QueryError> {
        if !self.formulas.iter().any(|(n, _)| n == name) {
            return Err(QueryError(
                "Query references an unknown calculated field".into(),
            ));
        }
        let invalid = |e: CalcError| {
            QueryError(format!(
                "Calculated field [{name}] is invalid: {}",
                e.message
            ))
        };
        let info = self
            .resolver(self.formulas.clone())
            .calc(name)
            .map_err(invalid)?;
        let expression = match self.lowered(&info.expanded) {
            Ok(sql) => sql,
            Err(Lowered::Calc(e)) => return Err(invalid(e)),
            Err(Lowered::Query(e)) => return Err(e),
        };
        let Some(logical) = logical(&info.data_type) else {
            return Err(QueryError(format!(
                "Calculated field [{name}] has no usable type"
            )));
        };
        if info.level == "aggregate" {
            if aggregation != "agg" {
                return Err(QueryError(format!(
                    "[{name}] already aggregates; use it as it is"
                )));
            }
            if logical == "decimal" {
                return Ok((format!("CAST({expression} AS DECIMAL(38,9))"), logical));
            }
            return Ok((expression, logical));
        }
        if info.level == "table" {
            return Err(QueryError(format!("[{name}] uses a table calculation")));
        }
        if !ROW_AGGREGATIONS.contains(&aggregation) {
            return Err(QueryError(format!(
                "[{name}] is a row value; choose how to aggregate it"
            )));
        }
        match aggregation {
            "count" => Ok((format!("COUNT({expression})"), "integer")),
            "count_distinct" => Ok((format!("COUNT(DISTINCT {expression})"), "integer")),
            "min" | "max" => Ok((
                format!("{}({expression})", aggregation.to_uppercase()),
                logical,
            )),
            _ if logical != "decimal" => Err(QueryError("Sum and average require a number".into())),
            _ => Ok((
                format!(
                    "CAST({}(CAST({expression} AS DECIMAL(38,9))) AS DECIMAL(38,9))",
                    aggregation.to_uppercase()
                ),
                "decimal",
            )),
        }
    }
}

pub const REQUEST_FORMAT: &str = "lakespace-calculation-request/1";
pub const ANSWER_FORMAT: &str = "lakespace-calculations/1";

/// One `AnalyzeCalculations` request: a dataset's fields, the calculated
/// fields and what-if values in scope, and what to answer.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub format: String,
    /// `check`, `check_all`, `measure`, `aggregate`, `relative_bounds`, `worksheet`
    /// or `catalog`.
    pub mode: String,
    #[serde(default)]
    pub fields: Vec<Field>,
    #[serde(default)]
    pub calculations: Vec<Formula>,
    #[serde(default)]
    pub constants: Vec<Constant>,
    #[serde(default)]
    pub formula: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub aggregation: Option<String>,
    /// For `aggregate`: the chart query to plan over the dataset.
    #[serde(default)]
    pub plan: Option<aggregate::Request>,
    /// For `relative_bounds`: a relative date window and the clock.
    #[serde(default)]
    pub window: Option<aggregate::RelativeWindow>,
    #[serde(default)]
    pub now: Option<String>,
    /// For `worksheet`: a legacy worksheet specification to compile.
    #[serde(default)]
    pub worksheet: Option<worksheet::Request>,
}

fn info_json(info: &CalcInfo) -> Value {
    json!({
        "name": info.name, "data_type": info.data_type, "level": info.level,
        "references": info.references, "role": info.role(),
    })
}

fn calc_error(e: CalcError) -> Value {
    json!({"error": {"kind": "calculation", "message": e.message, "start": e.start, "end": e.end}})
}

fn query_error(e: QueryError) -> Value {
    json!({"error": {"kind": "query", "message": e.0}})
}

/// The function reference the formula editor shows, in catalog order.
pub fn catalog() -> Value {
    let mut items: Vec<Value> = functions::CATALOG
        .iter()
        .map(|s| {
            json!({"name": s.name, "kind": s.kind, "category": s.category, "syntax": s.syntax,
                   "description": s.description, "returns": s.returns})
        })
        .collect();
    items.extend(
        functions::LOD_DOCS
            .iter()
            .map(|(name, syntax, description)| {
                json!({"name": name, "kind": "lod", "category": "Level of detail", "syntax": syntax,
               "description": description})
            }),
    );
    Value::Array(items)
}

/// Answer one request; a refusal of the request itself is `Err`.
pub fn answer(request: Request) -> Result<Value, String> {
    if request.format != REQUEST_FORMAT {
        return Err(format!("the request format is not {REQUEST_FORMAT}"));
    }
    if request.mode == "catalog" {
        return Ok(json!({"catalog": catalog()}));
    }
    if request.mode == "relative_bounds" {
        let window = request.window.ok_or("relative_bounds needs a window")?;
        let now = request.now.ok_or("relative_bounds needs the clock")?;
        let now = chrono::DateTime::parse_from_rfc3339(&now).map_err(|e| e.to_string())?;
        return Ok(match aggregate::relative_bounds(&window, now) {
            Ok((start, end)) => json!({"bounds": [start.to_string(), end.to_string()]}),
            Err(e) => query_error(e),
        });
    }
    if request.mode == "aggregate" {
        let plan = request.plan.ok_or("aggregate needs a plan")?;
        return Ok(match aggregate::plan(&plan) {
            Ok(planned) => json!({"aggregate": planned}),
            Err(e) => query_error(e),
        });
    }
    if request.mode == "worksheet" {
        let sheet = request.worksheet.ok_or("worksheet needs a worksheet")?;
        return Ok(match worksheet::compile(&sheet) {
            Ok(compiled) => json!({"worksheet": compiled}),
            Err(e) => query_error(QueryError(e.0)),
        });
    }
    let calculations =
        match Calculations::new(request.fields, request.calculations, request.constants) {
            Ok(c) => c,
            Err(e) => return Ok(calc_error(e)),
        };
    Ok(match request.mode.as_str() {
        "check" => {
            let formula = request.formula.ok_or("check needs a formula")?;
            match calculations.check(&formula, request.name.as_deref()) {
                Ok(info) => json!({"checked": info_json(&info)}),
                Err(e) => calc_error(e),
            }
        }
        "check_all" => match calculations.check_all() {
            Ok(infos) => json!({"checked": infos.iter().map(info_json).collect::<Vec<_>>()}),
            Err(e) => calc_error(e),
        },
        "measure" => {
            let name = request.name.ok_or("measure needs a name")?;
            let aggregation = request.aggregation.ok_or("measure needs an aggregation")?;
            match calculations.measure(&name, &aggregation) {
                Ok((sql, logical)) => json!({"measure": {"sql": sql, "logical_type": logical}}),
                Err(e) => query_error(e),
            }
        }
        other => return Err(format!("unknown mode {other}")),
    })
}
