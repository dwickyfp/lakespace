"""Reconciliation for worker restarts and lost node progress (NOVA-37).

Redis is ephemeral transport; PostgreSQL metadata is the source of truth
(design §2). Two failure modes need a re-derivation path that does **not**
depend on the stream:

* **Redis flushed / job never delivered.** A graph run exists in ``pending``
  but no worker ever saw it.
* **Worker died mid-node.** A node row is left ``running`` with a heartbeat
  that has stopped advancing. It is **abandoned**, not trusted, and its
  outcome is never inferred from the engine.

Every node runs as statements on the owner's gateway session (W5 R7), so the
engine keeps no task trace of its own: the durable signal is the worker
heartbeat (NOVA-46).

State mutation is explicit:

* :meth:`Reconciler.scan` performs **pure reads** and returns a report; the
  existing worker service uses it to re-enqueue lost deliveries.
* :meth:`Reconciler.abandon_stale_nodes` abandons a ``running`` row whose
  heartbeat lapsed, settled from durable state and audited ``NODE_ABANDONED``.
* :meth:`Reconciler.settle_abandoned_runs` ends what an abandoned node holds.
  The run is held until no effect of the attempt can still be in flight
  (:func:`effect_deadline`), then the graph run is settled ``failed`` with the
  node left ``abandoned`` and an explanation. Nothing is re-run: an unknown
  outcome is reported, never replayed.

All are idempotent: a repeated pass on unchanged state performs no write,
because each transition is conditional on the row's current state.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from app.common.audit import write_audit_log
from app.core.config import settings
from app.modules.task_orchestration.dag import NodeState
from app.modules.task_orchestration.repository import TaskOrchestrationRepository

logger = logging.getLogger(__name__)


#: Written on a node when its worker's heartbeat lapses, before the outcome is known.
STOPPED_REPORTING_MESSAGE = (
    "This step stopped reporting progress; LakeSpace is confirming its outcome "
    "and will not repeat it"
)
#: The same message as written before the rename; stored runs may still carry it.
_LEGACY_STOPPED_REPORTING_MESSAGE = (
    "This step stopped reporting progress; "
    "Nova is confirming its outcome "  # rebrand-r3f: keep, rebrand-r8b: keep, rebrand-r8: keep
    "and will not repeat it"
)

#: Written on a node when its run is ended without a confirmed outcome.
UNKNOWN_OUTCOME_MESSAGE = (
    "This step stopped reporting progress (its worker or the metadata database was "
    "interrupted), so its outcome is unknown. LakeSpace ended the run without repeating the "
    "step. Check whether its changes were applied before running the task again."
)

#: Seconds a Python task's sandbox and data token outlive the run's timeout
#: (``python_task._run_in_sandbox``): after that the attempt can write nothing.
_PYTHON_EFFECT_MARGIN_SECONDS = 600


def _aware(value: Any) -> datetime | None:
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def effect_deadline(row: dict[str, Any], task: dict[str, Any] | None) -> datetime | None:
    """When no effect of an abandoned attempt can still be in flight.

    Counted from the node's last heartbeat (its start when it never stamped
    one), plus the heartbeat window, plus the longest the attempt's work may
    outlive its worker:

    * ``python`` — the sandbox lifetime and data-token TTL, the run timeout plus
      a margin; the sandbox is removed and its token stops working by then;
    * every other handler — the worker's statement poll window, which
      bounds how long LakeSpace ever waits on the engine for one node.

    A node whose task is gone (``DROP TASK`` refuses while a step could still be
    in flight) needs only the heartbeat window. ``None`` when the row carries no
    timestamp, which keeps the run held.
    """
    base = _aware(row.get("heartbeat_at")) or _aware(row.get("started_at"))
    if base is None:
        return None
    window = float(settings.WORKER_HEARTBEAT_TIMEOUT_SECONDS)
    if task is not None:
        if str(task.get("handler") or "sql") == "python":
            window += settings.TASK_PYTHON_TIMEOUT_SECONDS + _PYTHON_EFFECT_MARGIN_SECONDS
        else:
            window += settings.WORKER_TASK_POLL_TIMEOUT_SECONDS
    return base + timedelta(seconds=window)


@dataclass(frozen=True)
class RunHold:
    """Whether an active graph run can still change anything."""

    live: bool
    #: When a run held only by abandoned steps is settled; ``None`` otherwise.
    settles_at: datetime | None = None


async def active_run_hold(
    repository: TaskOrchestrationRepository,
    run: dict[str, Any],
    *,
    now: datetime | None = None,
) -> RunHold:
    """Classify an active run for callers that must wait for it (``DROP TASK``).

    A run is not live only when it is held by abandoned steps alone and every
    one of them is past its :func:`effect_deadline`: nothing of it can run or
    write any more, and the reconciler settles it ``failed``. Anything else —
    a pending run, a running step, a run with no abandoned step, or an
    abandoned step still inside its window — is live.
    """
    if str(run.get("state")) != "running":
        return RunHold(live=True)
    rows = await repository.list_node_runs(str(run["id"]))
    abandoned = [row for row in rows if row.get("state") == NodeState.ABANDONED.value]
    if not abandoned or any(row.get("state") == NodeState.RUNNING.value for row in rows):
        return RunHold(live=True)
    tasks = {str(t["id"]): t for t in await repository.list_tasks(str(run["graph_id"]))}
    deadlines = [effect_deadline(row, tasks.get(str(row.get("task_id")))) for row in abandoned]
    known = [deadline for deadline in deadlines if deadline is not None]
    if len(known) != len(deadlines):
        return RunHold(live=True)
    settles_at = max(known)
    if (now or datetime.now(UTC)) >= settles_at:
        return RunHold(live=False, settles_at=settles_at)
    return RunHold(live=True, settles_at=settles_at)


@dataclass
class AbandonedSettleReport:
    """What one pass over abandoned nodes ended or kept held."""

    #: Graph runs ended ``failed`` with an unknown step outcome.
    settled: list[str] = field(default_factory=list)
    #: Graph runs still held because an attempt may still be in flight.
    held: list[str] = field(default_factory=list)


@dataclass
class ReconcileReport:
    """What one reconciliation pass found and re-enqueued."""

    pending_graph_runs: list[str] = field(default_factory=list)
    abandoned_task_runs: list[str] = field(default_factory=list)
    abandoned_graph_runs: list[str] = field(default_factory=list)


class Reconciler:
    """Re-derives unfinished work from durable state alone."""

    def __init__(
        self,
        repository: TaskOrchestrationRepository,
        *,
        heartbeat_timeout_seconds: int | None = None,
    ) -> None:
        self._repository = repository
        self._heartbeat_timeout = (
            heartbeat_timeout_seconds
            if heartbeat_timeout_seconds is not None
            else settings.WORKER_HEARTBEAT_TIMEOUT_SECONDS
        )

    async def scan(self) -> ReconcileReport:
        """Find work the stream may have lost. Pure reads, no writes.

        Only genuinely **pending** runs are re-enqueued: a ``running`` run is
        being executed by a live worker (or is covered by the heartbeat path
        below), so re-enqueueing it would just create delivery churn. Splitting
        the two also removes a starvation window — the previous shared
        ``["pending", "running"]`` query was ordered oldest-first and capped, so
        a long-lived ``running`` run could occupy the cap and hide newer
        ``pending`` runs from recovery.
        """
        report = ReconcileReport()

        pending = await self._repository.list_graph_runs_by_state(["pending"])
        for run in pending:
            report.pending_graph_runs.append(str(run["id"]))

        stale_nodes = await self._repository.list_stale_task_runs(self._heartbeat_timeout)
        for node in stale_nodes:
            graph_run_id = node.get("graph_run_id")
            if graph_run_id:
                report.abandoned_task_runs.append(str(node["id"]))
                if str(graph_run_id) not in report.abandoned_graph_runs:
                    report.abandoned_graph_runs.append(str(graph_run_id))

        stale_graphs = await self._repository.list_stale_graph_runs(self._heartbeat_timeout)
        for run in stale_graphs:
            if str(run["id"]) not in report.abandoned_graph_runs:
                report.abandoned_graph_runs.append(str(run["id"]))

        return report

    async def abandoned_node_ids(self, graph_run_id: str) -> list[str]:
        """Node ids in a graph run that are ``running`` with a stale heartbeat.

        The worker moves these to ``abandoned`` before re-evaluating, so a
        redelivery cannot mistake a dead worker's row for live progress.
        """
        stale = await self._repository.list_stale_task_runs(self._heartbeat_timeout)
        return [str(node["id"]) for node in stale if str(node.get("graph_run_id")) == graph_run_id]

    async def abandon_stale_nodes(self) -> list[dict[str, Any]]:
        """Settle ``RUNNING`` rows whose worker heartbeat lapsed — the lost trace.

        This is the durable lost-trace signal (design §3): a worker that dies
        mid-node stops stamping ``heartbeat_at``, so the row is abandoned and the
        graph is re-evaluated with the node runnable again. It replaces any
        inference from the engine's archive, which is engine-wide and cannot
        identify a per-task lost trace (NOVA-46).

        ``scan`` remains a pure read that only reports candidates; this method
        performs the conditional write (``running`` -> ``abandoned``) so a
        redelivery or a concurrent pass cannot double-settle. Only the caller
        that moved the row writes ``NODE_ABANDONED``. Returns the abandoned rows.
        """
        stale = await self._repository.list_stale_task_runs(self._heartbeat_timeout)
        abandoned: list[dict[str, Any]] = []
        tasks: dict[str, dict[str, Any]] | None = None
        for node in stale:
            # Fenced on the generation read: a node retaken since is not ours to end.
            moved = await self._repository.abandon_task_run(
                str(node["id"]),
                generation=int(node.get("lease_generation") or 0),
                error_message=STOPPED_REPORTING_MESSAGE,
            )
            if not moved:
                continue
            abandoned.append(node)
            if tasks is None:
                tasks = {str(t["id"]): t for t in await self._repository.list_tasks()}
            task = tasks.get(str(node.get("task_id")))
            if task is None:
                continue
            await self._audit(
                str(task["name"]),
                task,
                action="NODE_ABANDONED",
                status="ABANDONED",
                error="worker heartbeat lapsed; the node is abandoned and re-evaluated",
                graph_run_id=str(node.get("graph_run_id") or ""),
            )
        return abandoned

    async def settle_abandoned_runs(self, *, now: datetime | None = None) -> AbandonedSettleReport:
        """End runs held only by abandoned nodes once their deadline passed.

        An abandoned node holds its graph run ``running`` (the worker will not
        repeat it, start a finalizer, or admit an overlapping run). Left alone
        that hold is permanent, and the task can never be dropped. Each node
        waits for its :func:`effect_deadline`. Once every abandoned node of a
        run is past it and no node is running, the run is claimed under a new
        lease and settled ``failed``. Nodes stay ``abandoned`` with
        :data:`UNKNOWN_OUTCOME_MESSAGE`; dependents and finalizers do not start,
        and nothing is re-submitted.

        Every write is conditional (node state and lease generation, graph lease),
        so concurrent passes or deliveries cannot double-settle.
        """
        report = AbandonedSettleReport()
        rows = await self._repository.list_unsettled_abandoned_task_runs()
        if not rows:
            return report
        current = now or datetime.now(UTC)
        tasks = {str(t["id"]): t for t in await self._repository.list_tasks()}

        held: set[str] = set()
        expired: dict[str, list[tuple[dict[str, Any], dict[str, Any] | None]]] = {}
        for row in rows:
            graph_run_id = str(row.get("graph_run_id") or "")
            task = tasks.get(str(row.get("task_id")))
            deadline = effect_deadline(row, task)
            if deadline is None or current < deadline:
                held.add(graph_run_id)
                continue
            expired.setdefault(graph_run_id, []).append((row, task))

        for graph_run_id, nodes in expired.items():
            if graph_run_id in held:
                continue
            if await self._settle_unknown_run(graph_run_id, nodes):
                report.settled.append(graph_run_id)
        report.held = sorted(held)
        return report

    async def _settle_unknown_run(
        self,
        graph_run_id: str,
        nodes: list[tuple[dict[str, Any], dict[str, Any] | None]],
    ) -> bool:
        """End one run held only by expired abandoned nodes as ``failed``."""
        run = await self._repository.get_graph_run(graph_run_id)
        if run is None or str(run.get("state")) not in {"pending", "running"}:
            return False
        latest = await self._repository.list_node_runs(graph_run_id)
        if any(row.get("state") == NodeState.RUNNING.value for row in latest):
            return False
        generation = await self._repository.claim_graph_run(
            graph_run_id, [str(run["state"])], "running"
        )
        if generation is None:
            return False
        for row, _task in nodes:
            existing = row.get("error_message")
            if not existing or existing in (
                STOPPED_REPORTING_MESSAGE,
                _LEGACY_STOPPED_REPORTING_MESSAGE,
            ):
                await self._repository.settle_abandoned_task_run(
                    str(row["id"]),
                    NodeState.ABANDONED.value,
                    generation=int(row.get("lease_generation") or 0),
                    error_message=UNKNOWN_OUTCOME_MESSAGE,
                )
        moved = await self._repository.transition_graph_run(
            graph_run_id, ["running"], "failed", generation=generation
        )
        if not moved:
            return False
        names = sorted(str(task["name"]) for _row, task in nodes if task is not None)
        reason = (
            f"Step {', '.join(names) or 'of a dropped task'} stopped without a confirmed "
            "result; the run was ended without repeating it"
        )
        logger.info("graph run %s settled as failed: abandoned step outcome unknown", graph_run_id)
        await write_audit_log(
            event_type="task_graph_run",
            user_name="lakespace-reconciler",
            action="GRAPH_RUN_FAILED",
            object_type="TASK_GRAPH_RUN",
            object_name=graph_run_id,
            status="FAILED",
            error_message=reason,
            database_name=str(run.get("graph_id") or "") or None,
        )
        return True

    async def _audit(
        self,
        task_name: str,
        task: dict[str, Any],
        *,
        action: str,
        status: str,
        error: str | None,
        graph_run_id: str,
    ) -> None:
        await write_audit_log(
            event_type="task_reconcile",
            user_name=str(task.get("created_by") or "lakespace-reconciler"),
            action=action,
            object_type="TASK",
            object_name=task_name,
            status=status,
            error_message=error,
            database_name=graph_run_id or None,
        )

