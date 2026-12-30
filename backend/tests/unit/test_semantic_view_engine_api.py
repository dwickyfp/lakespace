"""Gateway metadata resolution is caller-bound and does not re-enter the engine."""

from contextlib import asynccontextmanager
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

from app.core.config import settings
from app.core.metadata_actor import current_actor
from app.modules.agents.semantic.ir import SemanticModelIR
from app.modules.intelligence import engine_api, semantic_views
from app.modules.intelligence.semantic_sql import publication_bindings
from app.modules.llm_functions.engine_api import TOKEN_HEADER

PATH = "/api/v1/internal/semantic-views/resolve"
CALL = {"user": "ann", "role": "reader", "database": "retail", "schema": "public", "name": "sales"}
HEADERS = {TOKEN_HEADER: "internal-token-for-tests"}
BINDINGS = {"retail.public.orders": "orders-id", "retail.public.stores": "stores-id"}


@pytest.fixture
def view():
    definition = {
        "name": "sales",
        "entities": ["store"],
        "datasets": [
            {"name": "orders", "source": "Public.Orders", "fields": [
                {"name": "amount"}, {"name": "store_id", "expression": "shop_id"},
            ]},
            {"name": "stores", "source": "retail.public.stores", "primary_key": ["store_id"],
             "fields": [{"name": "store_id"}, {"name": "region", "dimension": {}}]},
        ],
        "relationships": [
            {"from": "orders", "to": "stores", "from_columns": ["store_id"],
             "to_columns": ["store_id"], "cardinality": "many_to_one"},
        ],
        "metrics": [
            {"name": "total_amount", "expression": "SUM(orders.amount)"},
            {"name": "internal", "visibility": "private", "expression": "SUM(orders.margin)"},
            {"name": "filtered", "filters": ["paid"], "expression": "SUM(orders.amount)"},
            {"name": "derived", "dependencies": ["total_amount"], "expression": "orders.x"},
            {"name": "balance", "additivity": "semi_additive", "expression": "SUM(orders.x)"},
        ],
    }
    fingerprint = SemanticModelIR.from_ossie(definition).fingerprint
    return {
        "id": "v", "active_version": 2, "name": "sales", "database_name": "retail",
        "visibility": "PUBLIC", "owner_name": "owner", "definition": definition,
        "fingerprint": fingerprint, "source_bindings": BINDINGS,
        "validation": {"valid": True, "fingerprint": fingerprint},
    }


@pytest.fixture
def repo(monkeypatch, view):
    store = AsyncMock()
    store.resolve_active_view.return_value = view
    store.get_entity.return_value = {
        "relation_name": "retail.public.stores", "key_columns": ["store_id"],
    }

    @asynccontextmanager
    async def metadata(actor, *, read_only):
        assert actor == current_actor()
        assert actor.principal == "ann" and actor.active_role == "reader" and read_only
        yield store

    monkeypatch.setattr(semantic_views, "intelligence_metadata", metadata)
    return store


@pytest.fixture
def client(monkeypatch, repo):
    monkeypatch.setattr(settings, "LAKESPACE_INTERNAL_TOKEN", HEADERS[TOKEN_HEADER])
    monkeypatch.setattr(settings, "LAKESPACE_INTERNAL_TRUSTED_PROXY", "testclient")
    monkeypatch.setattr(engine_api, "write_audit_log", AsyncMock())
    app = FastAPI()
    app.include_router(engine_api.router, prefix="/api/v1/internal/semantic-views")
    with TestClient(app) as client:
        yield client


def test_exact_projection(client, view, repo):
    response = client.post(PATH, headers=HEADERS, json=CALL)
    assert response.status_code == 200
    assert response.json() == {
        "view_id": "v", "version": 2, "fingerprint": view["fingerprint"],
        "datasets": [
            {"name": "orders", "source": "retail.public.orders", "object_id": "orders-id",
             "dimensions": []},
            {"name": "stores", "source": "retail.public.stores", "object_id": "stores-id",
             "dimensions": [{"name": "region", "expression": "region"}]},
        ],
        "metrics": [{"name": "total_amount", "expression": "SUM(orders.amount)",
                     "base_dataset": "orders", "allowed_dimensions": [],
                     "non_additive_dimensions": []}],
        "relationships": [{"from_dataset": "orders", "to_dataset": "stores",
                           "from_columns": ["shop_id"], "to_columns": ["store_id"],
                           "cardinality": "many_to_one"}],
    }
    repo.resolve_active_view.assert_awaited_once_with("retail", "public", "sales")
    repo.get_entity.assert_awaited_once_with("store")


def test_caller_gates_precede_lookup(client, repo, monkeypatch):
    assert client.post(PATH, json=CALL).status_code == 401
    invalid_role = {**CALL, "role": "reader,writer"}
    assert client.post(PATH, headers=HEADERS, json=invalid_role).status_code == 403
    monkeypatch.setattr(settings, "LAKESPACE_INTERNAL_TRUSTED_PROXY", "")
    assert client.post(PATH, headers=HEADERS, json=CALL).status_code == 403
    repo.resolve_active_view.assert_not_awaited()


@pytest.mark.parametrize("change", [
    {"visibility": "PRIVATE"}, {"source_bindings": None}, {"source_bindings": {}},
    {"source_bindings": {"retail.public.orders": "orders-id"}},
    {"source_bindings": {**BINDINGS, "retail.public.stores": ""}},
    {"fingerprint": "stale"}, {"validation": {"valid": True, "fingerprint": "stale"}},
])
def test_unauthorized_or_unverified_models_are_hidden(client, view, change):
    view.update(change)
    response = client.post(PATH, headers=HEADERS, json=CALL)
    assert response.status_code == 404 and "orders" not in response.text
    assert engine_api.write_audit_log.await_args.kwargs["status"] == "ERROR"


def test_private_owner_still_needs_matching_entities(client, view, repo):
    view.update(visibility="PRIVATE", owner_name="ann")
    assert client.post(PATH, headers=HEADERS, json=CALL).status_code == 200
    repo.get_entity.return_value["key_columns"] = ["region"]
    assert client.post(PATH, headers=HEADERS, json=CALL).status_code == 404
    repo.get_entity.return_value = None
    assert client.post(PATH, headers=HEADERS, json=CALL).status_code == 404


def test_missing_or_unreadable_metadata(client, repo):
    repo.resolve_active_view.return_value = None
    assert client.post(PATH, headers=HEADERS, json=CALL).status_code == 404
    repo.resolve_active_view.side_effect = RuntimeError("raw store error")
    response = client.post(PATH, headers=HEADERS, json=CALL)
    assert response.status_code == 503 and "raw store error" not in response.text


async def test_publication_requires_every_canonical_identity(monkeypatch, view):
    bind = AsyncMock(return_value=BINDINGS)
    monkeypatch.setattr("app.sql_frontend.engine.semantic_bindings.bind_sources", bind)
    ir = SemanticModelIR.from_ossie(view["definition"])
    user = {"username": "ann", "active_role": "reader"}
    assert await publication_bindings(ir, "retail", "models", user) == BINDINGS
    bind.assert_awaited_once_with(user, "retail", "models", list(BINDINGS))
    bind.return_value = {"retail.public.orders": "orders-id"}
    with pytest.raises(HTTPException, match="unavailable"):
        await publication_bindings(ir, "retail", "models", user)
