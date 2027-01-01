"""Semantic plans compiled into SQL by the LakeSpace engine.

The engine (``lakespace_sql::semantic_compile``, served as the gateway's
``CompileSemanticPlan``) is the only semantic compiler: join paths, fan-out and
additivity rules, drill-across between facts, time grains and ranges,
comparisons, derived metrics and typed calculations live there. This module
sends the model the app built and the plan, and turns the engine's answer back
into the app's result and exceptions.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

from app.modules.agents.semantic.ir import SemanticMetricIR, SemanticModelIR
from app.modules.agents.semantic.planning import SemanticPlan, SemanticPlanError
from app.modules.agents.semantic.time_ranges import ExecutionTimeContext


class UnsafeFanoutError(SemanticPlanError):
    pass


class AdditivityError(SemanticPlanError):
    pass


class MultiFactCompilationError(SemanticPlanError):
    pass


@dataclass(frozen=True)
class CompiledSemanticQuery:
    sql: str
    model_fingerprint: str
    warnings: tuple[str, ...] = ()
    relationship_path: tuple[str, ...] = ()


_ERRORS: dict[str, type[ValueError]] = {
    "plan": SemanticPlanError,
    "fanout": UnsafeFanoutError,
    "additivity": AdditivityError,
    "multi_fact": MultiFactCompilationError,
    "value": ValueError,
}


def _metric(metric: SemanticMetricIR) -> dict[str, Any]:
    return {
        "name": metric.name, "expression": metric.expression,
        "base_dataset": metric.base_dataset, "datatype": metric.datatype,
        "additivity": metric.additivity.value,
        "default_time_dimension": metric.default_time_dimension,
        "allowed_dimensions": list(metric.allowed_dimensions),
        "non_additive_dimensions": list(metric.non_additive_dimensions),
        "dependencies": list(metric.dependencies), "filters": list(metric.filters),
        "preferred_relationship_path": list(metric.preferred_relationship_path),
    }


def engine_model(model: SemanticModelIR, names: tuple[str, ...] = ()) -> dict[str, Any]:
    """The model as the engine reads it.

    The app owns the model: a metric a plan may name that the model derives
    (``median_of_revenue``) is sent resolved, with the metrics it depends on.
    """
    metrics = {metric.name: metric for metric in model.metrics}
    pending = list(names)
    while pending:
        name = pending.pop()
        if name in metrics:
            continue
        metric = model.metric(name)
        if metric is not None:
            metrics[name] = metric
            pending.extend(metric.dependencies)
    return {
        "fingerprint": model.fingerprint,
        "datasets": [
            {
                "name": dataset.name, "source": dataset.source,
                "fields": [
                    {"name": field.name, "dataset": field.dataset,
                     "expression": field.expression, "kind": field.kind.value,
                     "is_time": field.is_time}
                    for field in dataset.fields
                ],
            }
            for dataset in model.datasets
        ],
        "metrics": [_metric(metric) for metric in metrics.values()],
        "relationships": [
            {"name": item.name, "from_dataset": item.from_dataset, "to_dataset": item.to_dataset,
             "from_columns": list(item.from_columns), "to_columns": list(item.to_columns),
             "cardinality": item.cardinality, "preferred": item.preferred}
            for item in model.relationships
        ],
        "named_filters": [
            {"name": item.name, "expression": item.expression, "dataset": item.dataset}
            for item in model.named_filters
        ],
        "conformed_dimensions": [list(group) for group in model.conformed_dimensions],
    }


def engine_plan(plan: SemanticPlan) -> dict[str, Any]:
    return asdict(plan)


def _time_context(context: ExecutionTimeContext) -> dict[str, Any]:
    return {
        "range": context.range, "comparison": context.comparison,
        "fiscal_start_month": context.fiscal_start_month, "week_start": context.week_start,
        "current": list(context.current.sql_bounds()),
        "baseline": list(context.baseline.sql_bounds()) if context.baseline else None,
        "warnings": list(context.warnings),
    }


def _names(plan: SemanticPlan) -> tuple[str, ...]:
    return (*plan.metrics, *(name for reading in plan.readings for name in reading.alternatives))


def _ask(mode: str, model: dict[str, Any], **fields: Any) -> dict[str, Any]:
    from app.sql_frontend.engine.semantic import request_body, require_plan

    return require_plan(request_body(mode, model, **fields))


def _raise(error: Any) -> None:
    kind = error.get("kind") if isinstance(error, dict) else None
    message = error.get("message") if isinstance(error, dict) else None
    raise _ERRORS.get(str(kind), SemanticPlanError)(str(message or "Invalid semantic plan."))


#: A model with no datasets, for qualifying an expression on its own.
_NO_MODEL: dict[str, Any] = {"fingerprint": "", "datasets": []}


def engine_validate(model: SemanticModelIR, plan: SemanticPlan) -> list[str]:
    """Every reason the plan does not fit the model, from the engine."""
    answer = _ask("validate", engine_model(model, _names(plan)), plan=engine_plan(plan))
    errors = answer.get("errors")
    if not isinstance(errors, list):
        raise SemanticPlanError("The engine did not validate the semantic plan.")
    return [str(error) for error in errors]


def engine_metric_sql(model: SemanticModelIR, names: tuple[str, ...]) -> list[str | ValueError]:
    """Each metric's own SQL as the engine compiles it, or why it does not compile."""
    answer = _ask("metrics", engine_model(model, names), names=list(names))
    results = answer.get("metrics")
    if not isinstance(results, list) or len(results) != len(names):
        raise SemanticPlanError("The engine did not compile the metrics.")
    out: list[str | ValueError] = []
    for result in results:
        try:
            if isinstance(result, dict) and "error" in result:
                _raise(result["error"])
            out.append(str(result["sql"]))
        except ValueError as exc:
            out.append(exc)
    return out


def engine_qualify(expression: str, dataset: str, model: SemanticModelIR | None = None) -> str:
    """The expression with every column qualified by its dataset, by the engine.

    With a model, a computed field is replaced by its own qualified expression
    and a dataset the model lacks is refused.
    """
    answer = _ask(
        "qualify", engine_model(model) if model is not None else _NO_MODEL,
        items=[{"expression": expression, "dataset": dataset,
                "resolve_fields": model is not None}],
    )
    results = answer.get("qualified")
    if not isinstance(results, list) or len(results) != 1 or not isinstance(results[0], dict):
        raise SemanticPlanError("The engine did not qualify the expression.")
    if "error" in results[0]:
        _raise(results[0]["error"])
    return str(results[0]["sql"])


class SemanticCompiler:
    def compile(
        self, model: SemanticModelIR, plan: SemanticPlan, *,
        time_context: ExecutionTimeContext | None = None,
    ) -> CompiledSemanticQuery:
        answer = _ask(
            "compile", engine_model(model, _names(plan)), plan=engine_plan(plan),
            time_context=_time_context(time_context) if time_context else None,
        )
        if (error := answer.get("error")) is not None:
            _raise(error)
        compiled = answer.get("compiled")
        if not isinstance(compiled, dict) or not isinstance(compiled.get("sql"), str):
            raise SemanticPlanError("The engine did not compile the semantic plan.")
        return CompiledSemanticQuery(
            sql=compiled["sql"],
            model_fingerprint=str(compiled.get("model_fingerprint") or model.fingerprint),
            warnings=tuple(str(item) for item in compiled.get("warnings") or ()),
            relationship_path=tuple(str(item) for item in compiled.get("relationship_path") or ()),
        )

