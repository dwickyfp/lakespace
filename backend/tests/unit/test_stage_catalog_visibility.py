
import pytest

from app.modules.stages.access import StageAccessDenied
from tests.unit.stage_metadata_fakes import install_stages

pytestmark = pytest.mark.usefixtures("fake_metadata_db")


@pytest.mark.requires_gateway
@pytest.mark.asyncio
async def test_stage_list_checks_each_schema_once(monkeypatch):
    import app.modules.stages.router as module

    rows = [
        {
            "id": str(index),
            "name": f"stage_{index}",
            "database_name": "db",
            "schema_name": schema,
            "storage_connection": "storage",
            "base_prefix": "",
        }
        for index, schema in enumerate(("bronze", "bronze", "silver"))
    ]
    install_stages(monkeypatch, rows)
    checked = []

    async def authorize(stage, **kwargs):
        checked.append(stage["schema_name"])
        if stage["schema_name"] == "silver":
            raise StageAccessDenied("Stage access denied")

    monkeypatch.setattr("app.modules.stages.metadata_service.check_stage_access", authorize,
        raising=False,
    )
    result = await module.list_stages(
        user={"username": "analyst", "active_role": "analyst", "assigned_roles": ["analyst"]}
    )

    assert [stage.name for stage in result.stages] == ["stage_0", "stage_1"]
    assert checked == ["bronze", "silver"]
