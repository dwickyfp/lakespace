from unittest.mock import AsyncMock

import pytest

from app.modules.query_autopilot.engine_state import compensation_sql, inspect_object
from app.modules.query_autopilot.models import ActionKind
from tests.unit.query_autopilot.test_policy_experiments import fixtures


@pytest.mark.parametrize(
    "kind",
    [ActionKind.PLAN_BASELINE, ActionKind.ADD_INDEX, ActionKind.REFRESH_POLICY],
)
async def test_kinds_without_a_gateway_object_are_refused_before_any_statement(kind):
    """Only a dynamic table is an object Autopilot owns on LakeSpace."""
    candidate, _, _ = fixtures()
    candidate = candidate.model_copy(
        update={"kind": kind, "owned_object": "baseline:12",
                "parameters": {"name": "lakespace_ap_orders_idx"}}
    )
    sql = AsyncMock()
    with pytest.raises(ValueError, match="object_reconciliation_unsupported"):
        await inspect_object(sql, candidate, candidate.scope, object())
    sql.execute.assert_not_awaited()
    with pytest.raises(ValueError, match="no_proven_reversible_operation"):
        compensation_sql(candidate)
