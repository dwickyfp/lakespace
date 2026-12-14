"""Single-role activation: its refusal and its result.

The gateway session activates a role (``EngineSession.activate_role``) against
the user store.
"""

from __future__ import annotations

from dataclasses import dataclass


class RoleActivationError(PermissionError):
    """The requested role cannot become the session's sole active role."""


@dataclass(frozen=True, slots=True)
class RoleAssignments:
    assigned_roles: tuple[str, ...]
    default_role: str | None

