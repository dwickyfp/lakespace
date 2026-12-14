"""Read engine postconditions and compensate only objects created by this action."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from app.common.identifiers import check_identifier
from app.modules.query_autopilot.models import ActionKind, Candidate, Scope, digest


def quote_path(path: str) -> str:
    """Backtick-quote a ``[catalog.]database.table`` path of checked identifiers."""
    parts = path.split(".")
    if len(parts) not in {1, 2, 3}:
        raise ValueError("Expected a qualified table identifier")
    names = []
    for part in parts:
        part = part.strip()
        if len(part) >= 2 and part[0] == part[-1] and part[0] in {'"', "`"}:
            part = part[1:-1]
        names.append(check_identifier(part, field="table"))
    return ".".join(f"`{name}`" for name in names)


def object_name(candidate: Candidate) -> str:
    name = check_identifier(
        candidate.parameters.get("name") or f"lakespace_ap_{candidate.id.replace('-', '')[:24]}",
        field="autopilot object",
    )
    if not name.startswith("lakespace_ap_"):
        raise ValueError("autopilot_owned_object_required")
    return name


@dataclass(frozen=True)
class ObjectState:
    exists: bool
    identity: str | None = None
    definition_digest: str | None = None
    ready: bool = False

    @property
    def binding(self) -> str:
        return digest([self.exists, self.identity, self.definition_digest])


async def inspect_object(sql, candidate: Candidate, scope: Scope, connection) -> ObjectState:
    """The engine state of the object this candidate owns.

    On LakeSpace only a materialized-view candidate owns an object: a dynamic
    table. Every other kind is refused before any statement is sent.
    """
    if candidate.kind == ActionKind.MATERIALIZED_VIEW:
        from app.modules.query_autopilot import dynamic_tables

        object_name(candidate)  # refuses a name Autopilot does not own
        result = await sql.execute(
            dynamic_tables.inventory(candidate, scope.database), scope,
            connection=connection, category="diagnostic",
        )
        return dynamic_tables.state(result, candidate)
    raise ValueError("object_reconciliation_unsupported")


async def wait_ready(
    sql, candidate: Candidate, scope: Scope, connection, *, timeout: float = 120
) -> ObjectState:
    try:
        async with asyncio.timeout(timeout):
            while True:
                state = await inspect_object(sql, candidate, scope, connection)
                if state.exists and state.ready:
                    return state
                await asyncio.sleep(0.5)
    except TimeoutError:
        raise ValueError("engine_object_not_ready_outcome_uncertain") from None


def compensation_sql(candidate: Candidate, *, database: str | None = None) -> str:
    """The statement that removes the object; ``database`` is the one it was created in."""
    if candidate.kind == ActionKind.MATERIALIZED_VIEW:
        from app.modules.query_autopilot import dynamic_tables

        object_name(candidate)  # refuses a name Autopilot does not own
        return dynamic_tables.drop(candidate, database or candidate.scope.database)
    raise ValueError("no_proven_reversible_operation")


async def registered_snapshot_state(sql, enrollment, scope: Scope, connection) -> str | None:
    states = []
    for table in sorted(set(enrollment.table_mapping.values())):
        value = await sql.execute(
            f"SHOW PARTITIONS FROM {quote_path(table)}", scope,
            connection=connection, category="diagnostic",
        )
        if value.truncated or not value.rows:
            return None
        try:
            indexes = [value.columns.index(name) for name in ("PartitionId", "VisibleVersion")]
            pairs = []
            for row in value.rows:
                pair = [row[index] for index in indexes]
                if any(type(number) is bool or not str(number).isdecimal()
                       or int(number) < 1 for number in pair):
                    return None
                pairs.append([int(number) for number in pair])
        except (ValueError, IndexError, TypeError):
            return None
        if len({pair[0] for pair in pairs}) != len(pairs):
            return None
        states.append([table, sorted(pairs)])
    return digest([enrollment.snapshot_id, states]) if states else None
