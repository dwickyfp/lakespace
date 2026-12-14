"""Run statements on the gateway as a given caller, for stack tests.

The pipes module's gateway runner takes a session-shaped caller; these helpers
build one from a security context, so a test sets up objects as an
administrator and reads them back as the users it checks.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from app.modules.access_control.security_context import SecurityContext
from app.modules.pipes.gateway import _run as run_on_gateway

Run = Callable[[str], Awaitable[list[dict[str, Any]]]]


def admin_actor(name: str) -> SecurityContext:
    """``name`` under ACCOUNTADMIN, on a session of its own."""
    return SecurityContext(name, "ACCOUNTADMIN", session_id=f"stack-{uuid.uuid4().hex[:16]}")


def gateway_as(actor: SecurityContext) -> Run:
    """A runner of SQL statements on the gateway as ``actor``."""
    caller = {
        "username": actor.principal,
        "role": actor.active_role,
        "session_id": actor.session_id,
        "security_context_version": 1,
    }

    async def run(statement: str) -> list[dict[str, Any]]:
        return await run_on_gateway(statement, caller)

    return run
