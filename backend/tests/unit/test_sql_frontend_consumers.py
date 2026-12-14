from unittest.mock import AsyncMock

import pytest

from app.core.exceptions import ForbiddenSQLError
from app.modules.query.service import QueryService


async def test_hard_guard_runs_before_parser_and_policy_action(monkeypatch):
    service = QueryService()
    service._frontend = lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("parser ran"))
    monkeypatch.setattr("app.modules.query.service.write_audit_log", AsyncMock())
    with pytest.raises(ForbiddenSQLError, match="ACCOUNTADMIN"):
        await service.execute(
            "DROP ROLE ACCOUNTADMIN", "alice", "enc", role="ACCOUNTADMIN", confirm_destructive=True
        )
