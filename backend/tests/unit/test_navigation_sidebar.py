"""The sidebar: sections by role (S4) and the caller's own layout (S5)."""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from app.core.metadata_db import MetadataPermissionDenied
from app.modules.navigation import service
from app.modules.navigation.schemas import SidebarLayout

ANALYST = {"username": "dwicky", "active_role": "ANALYST"}
ADMIN = {"username": "dwicky", "active_role": "ACCOUNTADMIN"}


def test_admin_is_offered_only_to_administration_roles():
    assert service.available("ANALYST") == ["develop", "ai", "monitor"]
    for role in ("ACCOUNTADMIN", "SECURITYADMIN", "OPS_ADMIN", "user_admin", "security_admin"):
        assert service.available(role) == ["develop", "ai", "monitor", "admin"]
    # A session folds its role to lower case; the role is the same one.
    assert "admin" in service.available("accountadmin")
    assert "admin" not in service.available("analyst")
    assert "admin" not in service.available(None)


def test_a_layout_names_every_section_once_and_only_known_pages():
    with pytest.raises(ValidationError):
        SidebarLayout(order=["develop"])
    with pytest.raises(ValidationError):
        SidebarLayout(hidden_pages=["/somewhere-else"])
    # Cluster Monitor and Production Health are required pages (S5).
    with pytest.raises(ValidationError):
        SidebarLayout(hidden_pages=["/monitoring/health"])
    layout = SidebarLayout(hidden=["ai", "ai"], hidden_pages=["/connections", "/connections"])
    assert layout.hidden == ["ai"] and layout.hidden_pages == ["/connections"]


@pytest.fixture
def store(monkeypatch):
    state: dict[str, str | None] = {"value": None}

    class Actor:
        principal = "dwicky"

        def __init__(self, role):
            self.active_role = role

    async def read_value(actor, owner, key):
        assert (owner, key) == ("dwicky", service.LAYOUT_KEY)
        return state["value"]

    async def write_values(actor, owner, values):
        if state.get("refuse"):
            raise MetadataPermissionDenied()
        state["value"] = values[service.LAYOUT_KEY]
        return {}

    monkeypatch.setattr(service, "actor_for", lambda user: Actor(user["active_role"]))
    monkeypatch.setattr(service, "read_value", read_value)
    monkeypatch.setattr(service, "write_values", write_values)
    return state


async def test_the_layout_round_trips_and_a_bad_stored_value_falls_back(store):
    first = await service.get(ANALYST)
    assert first.layout == SidebarLayout() and first.role == "ANALYST"
    saved = await service.put(ANALYST, SidebarLayout(hidden=["ai"], hidden_pages=["/connections"]))
    assert json.loads(store["value"])["hidden"] == ["ai"]
    assert (await service.get(ANALYST)).layout == saved.layout
    # A hidden section the role cannot use stays stored; availability is the role's.
    assert "admin" in (await service.get(ADMIN)).available
    store["value"] = "{not json"
    assert (await service.get(ANALYST)).layout == SidebarLayout()


async def test_a_layout_saved_with_the_seven_sections_keeps_the_persons_choices(store):
    store["value"] = json.dumps({
        "order": ["monitor", "ml", "develop", "ai", "governance", "semantics", "admin"],
        "hidden": ["ml", "governance", "admin", "monitor"],
        "hidden_pages": ["/connections", "/ml-models"],
    })
    layout = (await service.get(ADMIN)).layout
    assert layout.order == ["monitor", "ai", "develop", "admin"]
    # Both parts of Admin were hidden, only one part of AI & ML was.
    assert layout.hidden == ["admin", "monitor"]
    assert layout.hidden_pages == ["/connections", "/ml-models", "/entities", "/feature-store"]


async def test_a_refused_save_says_the_update_is_missing(store):
    store["refuse"] = "yes"
    with pytest.raises(service.SidebarPreferencesUnavailable):
        await service.put(ANALYST, SidebarLayout())
