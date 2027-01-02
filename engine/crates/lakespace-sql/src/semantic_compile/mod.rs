//! Semantic compilation (ADR-002): a semantic plan over a semantic model,
//! compiled into one LakeSpace SQL query. This is the only compiler of
//! semantic plans: the app's agents, charts and newsroom ask the gateway's
//! `CompileSemanticPlan` action. `SEMANTIC_VIEW` still expands catalog
//! semantic views with its own rules (`plan::semantic`) until it moves onto
//! this compiler. Nothing here reads a catalog or data: the answer depends
//! only on the request, so any role gets the same SQL, and the query it returns is
//! then authorized and planned like any other statement.

mod calc;
pub(crate) mod compile;
mod expr;
mod graph;
pub mod ir;
pub mod plan;
pub mod time;

use serde::{Deserialize, Serialize};

pub use compile::{quote, quote_output, quote_source};

/// Why a plan does not compile: the kind names the app's exception class.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CompileError {
    pub kind: ErrorKind,
    pub message: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// The plan does not fit the model or the grammar.
    Plan,
    /// A relationship would repeat a metric's rows.
    Fanout,
    /// A metric cannot be summed over the requested grouping.
    Additivity,
    /// Metrics of several facts cannot be joined as requested.
    MultiFact,
    /// A typed calculation is malformed.
    Value,
}

impl CompileError {
    fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
    pub fn plan(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Plan, message)
    }
    fn fanout(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Fanout, message)
    }
    fn additivity(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Additivity, message)
    }
    fn multi_fact(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::MultiFact, message)
    }
    fn value(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::Value, message)
    }
}

impl std::fmt::Display for CompileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CompileError {}

/// An execution clock pinned by the caller: the plan's range and comparison
/// as concrete SQL bounds `(start, end)`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeContext {
    pub range: String,
    #[serde(default)]
    pub comparison: Option<String>,
    pub fiscal_start_month: i64,
    pub week_start: i64,
    pub current: (String, String),
    #[serde(default)]
    pub baseline: Option<(String, String)>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Compiled {
    pub sql: String,
    pub model_fingerprint: String,
    pub warnings: Vec<String>,
    pub relationship_path: Vec<String>,
}

/// The `CompileSemanticPlan` request body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub model: ir::Model,
    pub plan: plan::Plan,
    #[serde(default)]
    pub time_context: Option<TimeContext>,
}

/// Compiles a plan. Empty time, grain, range, comparison and output names
/// are absent, as the app's plans treat them.
pub fn compile(request: &Request) -> Result<Compiled, CompileError> {
    let mut plan = request.plan.clone();
    if let Some(time) = &mut plan.time {
        for value in [&mut time.grain, &mut time.range, &mut time.compare] {
            if value.as_deref().is_some_and(str::is_empty) {
                *value = None;
            }
        }
    }
    if plan.time_output.as_deref().is_some_and(str::is_empty) {
        plan.time_output = None;
    }
    compile::compile(&request.model, &plan, request.time_context.as_ref())
}

/// Compiles a plan the engine built itself (`SEMANTIC_VIEW`), with no
/// execution clock.
pub(crate) fn compile_model(
    model: &ir::Model,
    plan: &plan::Plan,
) -> Result<Compiled, CompileError> {
    compile::compile(model, plan, None)
}

/// Validates a plan against a model without compiling it: every reason, in
/// the app's words. Planners check candidate plans with this.
pub fn validate(model: &ir::Model, plan: &plan::Plan) -> Vec<String> {
    plan::validate(model, plan)
}

/// A metric's own SQL: its expression qualified, or a derived metric's
/// arithmetic over the metrics it names. Model validation reads this.
pub fn metric_sql(model: &ir::Model, name: &str) -> Result<String, CompileError> {
    let metric = model
        .metric(name)
        .ok_or_else(|| CompileError::plan(format!("Unknown metric {}.", plan::repr(name))))?;
    expr::metric_expression(model, metric, &[])
}

/// A semantic expression with every column qualified by its dataset; with
/// `resolve_fields`, a computed field is replaced by its own expression.
pub fn qualify(
    model: &ir::Model,
    expression: &str,
    dataset: &str,
    resolve_fields: bool,
) -> Result<String, CompileError> {
    expr::qualify(expression, dataset, resolve_fields.then_some(model))
}
