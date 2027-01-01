"""The time-range grammar of semantic plans, read by the LakeSpace engine.

A ``SemanticTime.range`` is a string so plans stay portable (stored verified
queries, provider JSON). The engine's ``lakespace_sql::semantic_compile::time``
is the only place that gives that string a meaning; this module asks it (the
``time`` mode of ``CompileSemanticPlan``) for a range's bounds and calendar
shape, a comparison's bounds and a range pinned to a clock and local calendar.
The model reads the user's words in any language and writes a token of this
grammar; nothing here parses a question.

Supported ranges (case-insensitive, spaces or hyphens accepted in word forms):

* relative calendar periods: ``current_{day,week,month,quarter,year}`` and
  ``previous_{day,week,month,quarter,year}`` (aliases: today, yesterday,
  this_month, last_month, ...)
* the last N complete periods: ``last_N_{days,weeks,months,quarters,years}``
* period to date: ``ytd``, ``qtd``, ``mtd``
* absolute: ``YYYY``, ``YYYY-Qn``, ``YYYY-MM``, ``YYYY-MM-DD..YYYY-MM-DD``
  (inclusive end date), ``since_YYYY`` and ``YYYY-MM-DD+`` (open to today)

Every window is half-open: ``start <= value < end``.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from app.modules.agents.semantic.planning import SemanticPlanError

RANGE_GRAMMAR_HELP = (
    "time.range grammar: current_day|current_week|current_month|current_quarter|"
    "current_year, previous_day|previous_week|previous_month|previous_quarter|"
    "previous_year, last_N_days|last_N_weeks|last_N_months|last_N_quarters|"
    "last_N_years (N complete periods before the current one), ytd, qtd, mtd, "
    "YYYY, YYYY-Qn, YYYY-MM, YYYY-MM-DD..YYYY-MM-DD (inclusive end), since_YYYY, "
    "YYYY-MM-DD+ (through today). 'Last quarter' is previous_quarter, not a grain."
)


@dataclass(frozen=True)
class Interval:
    amount: int
    unit: str  # SQL unit: DAY, WEEK, MONTH, YEAR

    def sql(self) -> str:
        return f"{self.amount} {self.unit}"


@dataclass(frozen=True)
class TimeWindow:
    """Half-open SQL bounds plus what a previous-period comparison needs."""

    start: str
    end: str
    #: The window's own length, used for ``previous_period``. ``None`` when the
    #: window is open-ended and has no natural previous period.
    period: Interval | None
    #: The calendar unit the window covers, used to validate MoM/QoQ/WoW.
    granularity: str | None
    #: Literal bounds for absolute windows, so shifted bounds stay literals.
    start_date: date | None = None
    end_date: date | None = None
    #: A period still in progress (``current_month``): a comparison stops at
    #: today in both periods, so a partial month is not compared with a full one.
    in_progress: bool = False


def _ask(items: list[dict[str, Any]]) -> list[Any]:
    """The engine's answers to time-range questions, in order; raises on an error."""
    from app.sql_frontend.engine.semantic import request_body, require_plan

    answer = require_plan(request_body("time", None, time=items))
    results = answer.get("time")
    if not isinstance(results, list) or len(results) != len(items):
        raise SemanticPlanError("The engine did not read the time range.")
    values = []
    for result in results:
        if isinstance(result, dict) and "error" in result:
            error = result["error"]
            raise SemanticPlanError(str(error.get("message") if isinstance(error, dict) else error))
        values.append(result.get("value") if isinstance(result, dict) else None)
    return values


def resolve_time_range(value: str) -> TimeWindow:
    """Resolve a plan range string to SQL bounds, or raise ``SemanticPlanError``."""
    window = _ask([{"op": "resolve", "range": str(value or "")}])[0]
    period = window.get("period")
    return TimeWindow(
        start=window["start"], end=window["end"],
        period=Interval(period["amount"], period["unit"]) if period else None,
        granularity=window.get("granularity"),
        start_date=date.fromisoformat(window["start_date"]) if window.get("start_date") else None,
        end_date=date.fromisoformat(window["end_date"]) if window.get("end_date") else None,
        in_progress=bool(window.get("in_progress")),
    )


def is_relative_range(value: str) -> bool:
    """A range counted from the clock ("last_7_days", "current_month", "ytd")."""
    return bool(_ask([{"op": "relative", "range": str(value or "")}])[0])


def is_supported_time_range(value: str) -> bool:
    try:
        resolve_time_range(value)
    except SemanticPlanError:
        return False
    return True


def comparison_bounds(value: str | None, comparison: str | None) -> tuple[str, str, str, str]:
    """``(current_start, current_end, prior_start, prior_end)`` SQL for a comparison."""
    bounds = _ask([{"op": "compare", "range": value, "compare": comparison}])[0]
    return tuple(bounds)  # type: ignore[return-value]


def harmonize(time: Any) -> Any:
    """A period comparison in the shape the compiler can answer, from the engine."""
    from app.modules.agents.semantic.planning import SemanticTime

    value = _ask([{"op": "harmonize", "time": {
        "dimension": time.dimension, "grain": time.grain, "range": time.range,
        "compare": time.compare,
    }}])[0]
    return SemanticTime(value["dimension"], grain=value.get("grain"), range=value.get("range"),
                        compare=value.get("compare"))


@dataclass(frozen=True)
class ConcreteWindow:
    start: datetime
    end: datetime

    def sql_bounds(self) -> tuple[str, str]:
        return (
            "'" + self.start.strftime("%Y-%m-%d %H:%M:%S.%f") + "'",
            "'" + self.end.strftime("%Y-%m-%d %H:%M:%S.%f") + "'",
        )

    def as_dict(self) -> dict[str, str]:
        return {name: value.astimezone(UTC).isoformat()
                for name, value in (("start", self.start), ("end", self.end))}


@dataclass(frozen=True)
class ExecutionTimeContext:
    now: datetime
    timezone: str
    range: str
    comparison: str | None
    current: ConcreteWindow
    baseline: ConcreteWindow | None = None
    warnings: tuple[str, ...] = ()
    fiscal_start_month: int = 1
    week_start: int = 0

    def as_dict(self) -> dict:
        return {
            "now": self.now.astimezone(UTC).isoformat(), "timezone": self.timezone,
            "range": self.range, "comparison": self.comparison,
            "current": self.current.as_dict(),
            "baseline": self.baseline.as_dict() if self.baseline else None,
            "current_duration_seconds": (self.current.end.astimezone(UTC)
                                         - self.current.start.astimezone(UTC)).total_seconds(),
            "baseline_duration_seconds": (self.baseline.end.astimezone(UTC)
                                          - self.baseline.start.astimezone(UTC)).total_seconds()
            if self.baseline else None,
            "warnings": list(self.warnings),
            "fiscal_start_month": self.fiscal_start_month, "week_start": self.week_start,
        }


def resolve_execution_time(
    value: str, comparison: str | None = None, *, now: datetime, timezone: str,
    fiscal_start_month: int = 1, week_start: int = 0,
) -> ExecutionTimeContext:
    """Pin the range grammar to a caller-owned clock and local calendar, in the engine."""
    if now.tzinfo is None:
        raise SemanticPlanError("The execution clock must include a timezone.")
    if type(fiscal_start_month) is not int or not 1 <= fiscal_start_month <= 12:
        raise SemanticPlanError("Fiscal start month must be between 1 and 12.")
    if type(week_start) is not int or not 0 <= week_start <= 6:
        raise SemanticPlanError("Week start must be between Monday (0) and Sunday (6).")
    pinned = _ask([{
        "op": "pin", "range": value, "compare": comparison, "now": now.isoformat(),
        "timezone": timezone, "fiscal_start_month": fiscal_start_month,
        "week_start": week_start,
    }])[0]
    try:
        zone = ZoneInfo(timezone)
    except (KeyError, ValueError) as exc:
        raise SemanticPlanError("Use a named IANA timezone.") from exc

    def window(item: dict[str, str]) -> ConcreteWindow:
        return ConcreteWindow(datetime.fromisoformat(item["start"]).astimezone(zone),
                              datetime.fromisoformat(item["end"]).astimezone(zone))

    return ExecutionTimeContext(
        datetime.fromisoformat(pinned["now"]).astimezone(zone), timezone, value, comparison,
        window(pinned["current"]), window(pinned["baseline"]) if pinned.get("baseline") else None,
        tuple(pinned.get("warnings") or ()), fiscal_start_month, week_start,
    )
