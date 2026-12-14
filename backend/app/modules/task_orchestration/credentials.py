"""Owner-credential contract for the task executor.

Scheduled runs and automations use the task worker's service principal acting
as the owner on the gateway; manual runs resolve their exact persisted
session. ``OwnerCredentialProvider`` remains the type of the executor's
optional owner-password source for callers that already hold an owner's
password. No credential is stored in metadata.

The rule an implementation enforces: a credential is resolved **at execution
time, in memory, and discarded when the connection closes**. It is never
written to task configuration, the Redis stream, a log line, or an error
message.
"""

from __future__ import annotations

from typing import Protocol


class CredentialUnavailable(RuntimeError):
    """Raised when no credential can be obtained for the task owner.

    The worker must not fall back to a privileged connection: the whole point of
    delegate-first is that an unauthenticated owner's task cannot run.
    """


class OwnerCredentialProvider(Protocol):
    """Resolves the owning user's password at execution time."""

    async def password_for(self, username: str) -> str:
        """Return the plaintext password for ``username``, or raise."""
        ...
