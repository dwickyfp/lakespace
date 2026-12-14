"""Regression tests for the ``batch_predict`` / ``prediction_sql`` path.

``MLEngineService.batch_predict`` executed the caller's ``prediction_sql`` raw
on a connection carrying real storage credentials — same root cause as the
``training_sql`` defect, and now routed through the same guarded preparation
(NOVA-28). On LakeSpace the gateway checks the query as the caller
(``test_ml_gateway_read.py``); these L1 tests pin the guard that runs first.
"""

import pytest

from app.core.exceptions import ForbiddenSQLError
from app.modules.ml_engine.service import MLEngineService


@pytest.fixture
def service():
    return MLEngineService()


class TestPredictionSqlIsGuarded:
    """The guard must run on prediction_sql exactly as on the worksheet."""

    async def test_blocked_statement_never_reaches_the_engine(self, service, monkeypatch):
        from unittest.mock import AsyncMock

        from app.modules.query.service import query_service

        execute = AsyncMock(side_effect=AssertionError("forbidden SQL reached the engine"))
        monkeypatch.setattr(query_service, "execute", execute)

        with pytest.raises(ForbiddenSQLError):
            await service.batch_predict(
                model_alias="m", prediction_sql="DROP ROLE ACCOUNTADMIN", database_name=None
            )

        # The guard fired during preparation, before any statement ran.
        execute.assert_not_awaited()

    @pytest.mark.parametrize(
        "sql",
        [
            "REVOKE ALL ON *.* FROM ROLE ACCOUNTADMIN",
            "ALTER ROLE ACCOUNTADMIN",
            "DROP /* ; */ ROLE ACCOUNTADMIN",
            "SELECT 1; DROP ROLE ACCOUNTADMIN",
        ],
    )
    async def test_every_accountadmin_form_is_blocked(self, service, sql):
        with pytest.raises(ForbiddenSQLError):
            await service.batch_predict(model_alias="m", prediction_sql=sql, database_name=None)
