//! `EXPLAIN` of a query (NSQL-SESS-006): the optimized logical plan,
//! without the role's policy expressions.
//!
//! The query is first planned with the active role's policies, so a table
//! the role cannot read fails the `EXPLAIN` as it would fail the query.
//! The plan shown is the query's own: row filters and masks are left out,
//! and one `lakespace_policy` row names each table a policy applies to. A
//! policy's expression never reaches the output, which also holds after
//! the optimizer pushes a filter into a scan. Physical and distributed
//! plans (they name storage locations) are not served.
//!
//! `EXPLAIN ANALYZE` runs the query as the role would, discarding its rows,
//! and returns the operators it ran with their metrics: rows out, compute
//! time and spills. Each operator is shown by its name only, never its
//! expressions, files or locations. Where a policy applies, the rows read
//! before the policy's filter could count rows the role cannot see, so the
//! row counts of each scan and of the operators that only pass its rows on
//! are not shown.

use std::sync::Arc;
use std::time::Instant;

use arrow::array::{RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::physical_plan::ExecutionPlan;
use futures::StreamExt;

use crate::ast::{Explain, ExplainMode, ParsedStatement, Statement};
use crate::error::{ErrorCode, LakeSpaceError, Result};

use super::{LakeSpaceSession, Parameters, engine_error, params};

impl LakeSpaceSession {
    pub(super) async fn explain(
        &self,
        stmt: &ParsedStatement,
        explain: &Explain,
        parameters: &Parameters,
    ) -> Result<RecordBatch> {
        if matches!(
            explain.mode,
            Some(ExplainMode::Physical | ExplainMode::Distributed)
        ) {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                "explain shows logical plans only",
            )
            .with_hint("use EXPLAIN or EXPLAIN LOGICAL"));
        }
        if !matches!(explain.statement, Statement::Query(_)) {
            return Err(LakeSpaceError::new(
                ErrorCode::FeatureUnsupported,
                format!(
                    "explain of {} statements is not served yet",
                    explain.statement.kind_name()
                ),
            ));
        }
        let inner = ParsedStatement {
            statement: explain.statement.clone(),
            ..stmt.clone()
        };
        if explain.analyze {
            return self.explain_analyze(&inner, parameters).await;
        }
        let plan = self.plan_ungoverned(&inner, parameters).await?;
        // Authorizes the query as running it would; the governed plan is
        // not shown.
        let (_, governed) = self.govern(plan.clone()).await?;
        let plan = self.in_session_zone(plan)?;
        let plan = params::bind_values(plan, parameters)?;
        let plan = self.ctx.state().optimize(&plan).map_err(engine_error)?;

        let mut kinds = vec!["logical_plan".to_owned()];
        let mut texts = vec![plan.display_indent().to_string()];
        for table in governed {
            kinds.push("lakespace_policy".into());
            texts.push(format!(
                "the active role's access policy applies to {table}"
            ));
        }
        plan_rows(kinds, texts)
    }

    /// `EXPLAIN ANALYZE <query>`: runs the governed query on this process,
    /// discarding its rows, and reports each operator with its metrics.
    async fn explain_analyze(
        &self,
        inner: &ParsedStatement,
        parameters: &Parameters,
    ) -> Result<RecordBatch> {
        let ungoverned = self.plan_ungoverned(inner, parameters).await?;
        let (_, governed) = self.govern(ungoverned).await?;
        let (plan, access) = self.prepare_read(inner, parameters).await?;
        let plan = params::bind_values(plan, parameters)?;
        let plan = self.pin_read_inputs(plan)?;
        let started = Instant::now();
        let frame = self
            .ctx
            .execute_logical_plan(plan)
            .await
            .map_err(engine_error)?;
        let physical = frame.create_physical_plan().await.map_err(engine_error)?;
        let mut stream =
            datafusion::physical_plan::execute_stream(physical.clone(), self.ctx.task_ctx())
                .map_err(engine_error)?;
        let mut rows = 0usize;
        while let Some(batch) = stream.next().await {
            rows += batch.map_err(engine_error)?.num_rows();
        }
        if let Some(access) = &access {
            access.check()?;
        }
        let elapsed = started.elapsed();
        let mut lines = vec![];
        operators(physical.as_ref(), 0, !governed.is_empty(), true, &mut lines);
        let mut kinds = vec!["analyzed_plan".to_owned(), "summary".to_owned()];
        let mut texts = vec![
            lines.join("\n"),
            format!("rows returned: {rows}, total time: {}", duration(elapsed)),
        ];
        for table in governed {
            kinds.push("lakespace_policy".into());
            texts.push(format!(
                "the active role's access policy applies to {table}; scan row counts are not shown"
            ));
        }
        plan_rows(kinds, texts)
    }
}

/// Operators that hand their input's rows on without choosing among them.
const PASS_THROUGH: [&str; 6] = [
    "ProjectionExec",
    "RepartitionExec",
    "CoalesceBatchesExec",
    "CoalescePartitionsExec",
    "CooperativeExec",
    "SortPreservingMergeExec",
];

/// Whether `plan` is a scan, or only passes a scan's rows on: its row count
/// is the scan's.
fn reads_scan_rows(plan: &dyn ExecutionPlan) -> bool {
    let children = plan.children();
    match children.as_slice() {
        [] => true,
        [child] => PASS_THROUGH.contains(&plan.name()) && reads_scan_rows(child.as_ref()),
        _ => false,
    }
}

/// One line per operator, children indented under their parent.
fn operators(
    plan: &dyn ExecutionPlan,
    depth: usize,
    governed: bool,
    root: bool,
    out: &mut Vec<String>,
) {
    let metrics = plan.metrics().map(|m| m.aggregate_by_name());
    let hide = governed && !root && reads_scan_rows(plan);
    let mut parts = vec![];
    if hide {
        parts.push("rows=not shown".to_owned());
    }
    if let Some(m) = &metrics {
        if let (Some(n), false) = (m.output_rows(), hide) {
            parts.push(format!("rows={n}"));
        }
        if let Some(ns) = m.elapsed_compute() {
            parts.push(format!(
                "time={}",
                duration(std::time::Duration::from_nanos(ns as u64))
            ));
        }
        if let Some(n) = m.spill_count().filter(|n| *n > 0) {
            parts.push(format!("spills={n}"));
        }
        if let Some(n) = m.spilled_bytes().filter(|n| *n > 0) {
            parts.push(format!("spilled_bytes={n}"));
        }
    }
    let line = if parts.is_empty() {
        format!("{}{}", "  ".repeat(depth), plan.name())
    } else {
        format!(
            "{}{}: {}",
            "  ".repeat(depth),
            plan.name(),
            parts.join(", ")
        )
    };
    out.push(line);
    for child in plan.children() {
        operators(child.as_ref(), depth + 1, governed, false, out);
    }
}

/// A duration as milliseconds with three decimals.
fn duration(d: std::time::Duration) -> String {
    format!("{:.3} ms", d.as_secs_f64() * 1000.0)
}

fn plan_rows(kinds: Vec<String>, texts: Vec<String>) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("plan_type", DataType::Utf8, false),
        Field::new("plan", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(kinds)),
            Arc::new(StringArray::from(texts)),
        ],
    )
    .map_err(|e| engine_error(e.into()))
}
