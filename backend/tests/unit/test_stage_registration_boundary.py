from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.core import config
from app.core.deps import get_current_user
from app.core.exceptions import EngineQueryError, register_exception_handlers
from app.core.metadata_scope import current_scope
from app.modules.access_control.security_context import SecurityContext
from app.modules.stages import metadata_service as metadata_module
from app.modules.stages import router, service
from app.modules.stages.access import StageAccessDenied
from app.modules.stages.schemas import StageCreate

DATA = {
    "name": "files",
    "database_name": "db",
    "schema_name": "bronze",
    "storage_connection": "production",
    "base_prefix": "",
}


@pytest.fixture
def registration(monkeypatch, fake_metadata_db):
    rows = []

    async def create(identity, values, *, namespace_kind):
        assert namespace_kind in {"MANAGED", "MAPPED"}
        row = {
            "id": identity,
            **values,
            "created_by": current_scope().actor.principal,
            "created_at": None,
        }
        rows.append(row)
        return row

    async def identities(*, identity=None, name=None, database=None, schema=None):
        return [
            row
            for row in rows
            if (identity is None or row["id"] == identity)
            and (name is None or row["name"] == name)
            and (database is None or row["database_name"] == database)
            and (schema is None or row["schema_name"] == schema)
        ]

    async def get(identity):
        return next((row for row in rows if row["id"] == identity), None)

    @asynccontextmanager
    async def authorized(self, stage, action):
        await (self._access_check or metadata_module.check_stage_access)(
            stage,
            action=action,
            username=self.actor.principal,
            active_role=self.actor.active_role,
        )
        yield

    monkeypatch.setattr(
        metadata_module,
        "StageRepository",
        lambda connection: SimpleNamespace(
            create=create,
            identities=identities,
            get=get,
        ),
    )
    monkeypatch.setattr(metadata_module.StageMetadataService, "_scope", authorized)
    monkeypatch.setattr(metadata_module.StageMetadataService, "_bound_actor", AsyncMock())
    monkeypatch.setattr(metadata_module, "check_stage_access", AsyncMock(), raising=False)
    monkeypatch.setattr(
        config,
        "load_lakespace_app_config",
        lambda: SimpleNamespace(
            storage_connections={"production": SimpleNamespace(name="production")},
        ),
    )
    return rows


async def test_new_stage_names_cannot_select_an_existing_namespace(registration):
    rows = [
        await service.stage_service.create_stage(
            {**DATA, "name": "../../other", "database_name": "workspaces"},
            SecurityContext("analyst", "loader"),
        )
        for _ in range(2)
    ]
    assert len(registration) == 2
    for row in rows:
        assert row["base_prefix"] == f"lakespace/stages/{row['id']}"
        assert UUID(row["id"]).version == 4
        assert row["created_by"] == "analyst"
    assert rows[0]["base_prefix"] != rows[1]["base_prefix"]


@pytest.mark.parametrize("prefix", ["other/private", "/", "../outside", "lakespace/stages/victim"])
async def test_non_admin_cannot_register_an_existing_prefix(registration, prefix):
    with pytest.raises(StageAccessDenied):
        await service.stage_service.create_stage(
            {**DATA, "base_prefix": prefix},
            SecurityContext("analyst", "loader"),
        )
    assert registration == []


@pytest.mark.parametrize("role", [None, ""])
async def test_roleless_registration_is_denied(registration, role):
    with pytest.raises(StageAccessDenied):
        await service.stage_service.create_stage(DATA, service.caller_actor("admin", role))
    assert registration == []


async def test_active_admin_can_register_an_explicit_existing_prefix(registration):
    row = await service.stage_service.create_stage(
        {**DATA, "base_prefix": "/existing/files/"},
        SecurityContext("admin", "ACCOUNTADMIN"),
    )
    assert row["base_prefix"] == "existing/files"


@pytest.mark.parametrize("prefix", ["/", "../outside", "safe/../../outside", "safe\\outside"])
async def test_admin_prefix_must_be_a_relative_folder(registration, prefix):
    with pytest.raises(service.StagePathError):
        await service.stage_service.create_stage(
            {**DATA, "base_prefix": prefix},
            SecurityContext("admin", "ACCOUNTADMIN"),
        )
    assert registration == []


async def test_unknown_connection_never_writes_metadata_or_resolves_secrets(
    registration, monkeypatch
):
    secrets = Mock(side_effect=AssertionError("secret resolution must not run"))
    monkeypatch.setattr(service, "resolve_storage_credentials", secrets)
    with pytest.raises(service.StageRegistrationError, match="not configured"):
        await service.stage_service.create_stage(
            {**DATA, "storage_connection": "missing"},
            SecurityContext("analyst", "loader"),
        )
    assert registration == []
    secrets.assert_not_called()


def test_legacy_stage_with_missing_connection_cannot_borrow_default(registration, monkeypatch):
    secrets = Mock(side_effect=AssertionError("secret resolution must not run"))
    client = Mock(side_effect=AssertionError("storage client must not be created"))
    monkeypatch.setattr(service, "resolve_storage_credentials", secrets)
    monkeypatch.setattr(service.boto3, "client", client)
    with pytest.raises(ValueError, match="not configured"):
        service.StageService._s3_client_for_stage({**DATA, "storage_connection": "missing"})
    secrets.assert_not_called()
    client.assert_not_called()


def test_existing_stage_locations_remain_unchanged():
    assert service.StageService._resolve_prefix({**DATA, "base_prefix": "old/files"}) == "old/files"
    assert service.StageService._resolve_prefix(DATA) == "db/bronze/files"


@pytest.mark.parametrize(
    "field", ["name", "database_name", "schema_name", "storage_connection", "base_prefix"]
)
def test_schema_accepts_exact_utf8_width_and_rejects_overflow(field):
    limit = 512 if field == "base_prefix" else 128
    accepted = "あ" * (limit // 3) + "a" * (limit % 3)
    assert StageCreate(**{**DATA, field: accepted}).model_dump()[field] == accepted
    for bad in ("x" * (limit + 1), accepted + "a", "\x00"):
        with pytest.raises(ValidationError):
            StageCreate(**{**DATA, field: bad})


@pytest.mark.parametrize("field", ["name", "database_name", "schema_name", "storage_connection"])
def test_blank_registration_fields_are_rejected(field):
    with pytest.raises(ValidationError):
        StageCreate(**{**DATA, field: "  "})


class _GatewayStages:
    """The caller's gateway session as the stage routes use it: each statement
    is recorded with the identity and role it ran as; a ``CREATE STAGE`` is
    refused with ``refusal`` when set, and ``PUT`` stores the file."""

    def __init__(self, refusal: EngineQueryError | None = None):
        self.refusal = refusal
        self.ran: list[tuple[str, str, str]] = []
        self.put: list[tuple[str, bytes, str]] = []

    def connect_as_caller(self, principal, password, *, identity=None, database=None):
        stages = self

        class Session:
            async def execute(self, sql, *, role=None, **_kwargs):
                from app.modules.query.repository import QueryResult

                stages.ran.append((sql, identity.principal, role))
                if sql.startswith("CREATE STAGE") and stages.refusal is not None:
                    raise stages.refusal
                if sql.startswith("SHOW STAGES"):
                    return QueryResult(
                        columns=["object_id", "name", "database_name", "schema_name",
                                 "connection", "path", "owner_role"],
                        rows=[["st-1", "files", "db", "bronze", "", "", role]], row_count=1,
                    )
                return QueryResult(columns=["status"], rows=[["ok"]], row_count=1)

            async def gateway_capabilities(self):
                return {"format": "lakespace-capabilities/1", "stage_put": True,
                        "stage_put_max_bytes": 1024}

            async def put_file(self, sql, content, *, role=None):
                stages.put.append((sql, content, role))

        @asynccontextmanager
        async def opened():
            yield Session()

        return opened()


def _gateway_stages(monkeypatch, refusal=None) -> _GatewayStages:
    stages = _GatewayStages(refusal)
    monkeypatch.setattr("app.sql_frontend.engine.current_engine", lambda: stages)
    monkeypatch.setattr(
        config,
        "load_lakespace_app_config",
        lambda: SimpleNamespace(
            storage_connections={"production": SimpleNamespace(name="production")},
        ),
    )
    return stages


_PRIVILEGE_REFUSAL = EngineQueryError(
    "role loader does not hold CREATE STAGE on schema db.bronze",
    engine_error={"code": "LAKESPACE_PERMISSION_DENIED", "sqlstate": "42501",
                  "message": "role loader does not hold CREATE STAGE on schema db.bronze"},
)
_NO_CONNECTION = EngineQueryError("connection missing does not exist")
_CREATE = 'CREATE STAGE "db"."bronze"."files"'
_SHOW = """SHOW STAGES LIKE 'files' IN SCHEMA "db"."bronze\""""


@pytest.mark.parametrize(
    "role,prefix,connection,refusal,expected,statements",
    [
        pytest.param(
            "loader", "private/files", "production", _PRIVILEGE_REFUSAL, 403,
            [f"{_CREATE} PATH = 'private/files'"],
            marks=pytest.mark.xfail(
                reason="App bug: app/modules/stages/gateway.py _run maps every gateway "
                "refusal to GatewayStageError(400), so a CREATE STAGE the active role may "
                "not run is 400, not 403 (put_file maps LAKESPACE_PERMISSION_DENIED to 403 "
                "through _PUT_STATUS)",
                strict=True,
            ),
            id="refused-by-the-gateway",
        ),
        pytest.param("loader", "", "production", None, 201, [_CREATE, _SHOW], id="created"),
        pytest.param(
            "ACCOUNTADMIN", "private/files", "production", None, 201,
            [f"{_CREATE} PATH = 'private/files'", _SHOW], id="created-with-a-path",
        ),
        pytest.param(
            "loader", "", "missing", _NO_CONNECTION, 400,
            [f'{_CREATE} CONNECTION = "missing"'], id="unknown-connection",
        ),
        pytest.param(
            "ACCOUNTADMIN", "../outside", "production", None, 400, [], id="escaping-path",
        ),
    ],
)
def test_http_registration_uses_active_role_and_audits_outcome(
    monkeypatch, role, prefix, connection, refusal, expected, statements,
):
    stages = _gateway_stages(monkeypatch, refusal)
    app = FastAPI()
    register_exception_handlers(app)
    app.include_router(router.router, prefix="/stages")
    app.dependency_overrides[get_current_user] = lambda: {
        "username": "switcher",
        "roles": ["ACCOUNTADMIN", "loader"],
        "assigned_roles": ["ACCOUNTADMIN", "loader"],
        "active_role": role,
        "security_context_version": 2,
    }
    audit = AsyncMock()
    monkeypatch.setattr(router, "write_audit_log", audit)
    with TestClient(app) as client:
        response = client.post(
            "/stages", json={**DATA, "base_prefix": prefix, "storage_connection": connection}
        )
    assert response.status_code == expected
    # The gateway decides as the caller's active role; an escaping path never reaches it.
    assert [sql for sql, _principal, _role in stages.ran] == statements
    assert {(principal, ran_as) for _sql, principal, ran_as in stages.ran} <= {
        ("switcher", role)
    }
    assert audit.await_count == 2
    assert audit.await_args_list[0].kwargs["status"] == "ATTEMPTED"
    assert audit.await_args.kwargs["status"] == ("SUCCESS" if expected == 201 else "ERROR")
    assert audit.await_args.kwargs["active_role"] == role
    assert prefix not in str(audit.await_args) if prefix else True


@pytest.mark.requires_gateway
async def test_scope_refusal_is_audited_before_any_registration(registration, monkeypatch):
    from fastapi import HTTPException

    audit = AsyncMock()
    monkeypatch.setattr(router, "write_audit_log", audit)
    monkeypatch.setattr(
        metadata_module,
        "check_stage_access",
        AsyncMock(side_effect=HTTPException(403, "Stage access denied")), raising=False)
    with pytest.raises(HTTPException):
        await router.create_stage(
            StageCreate(**DATA),
            {"username": "analyst", "active_role": "loader", "assigned_roles": ["loader"]},
        )
    assert registration == []
    assert audit.await_args.kwargs["status"] == "ERROR"
    assert audit.await_args.kwargs["error_message"] == "HTTPException"


@pytest.mark.parametrize(
    "folder,filename,statement,expected",
    [
        ("", "data.csv", """PUT 'file://data.csv' @"db"."bronze"."files" OVERWRITE = FALSE""",
         "data.csv"),
        ("incoming", "data.csv",
         """PUT 'file://data.csv' @"db"."bronze"."files"/incoming OVERWRITE = FALSE""",
         "incoming/data.csv"),
        # Only the file's own name is kept from the browser's file name.
        ("incoming/daily/", "nested/data.csv",
         """PUT 'file://data.csv' @"db"."bronze"."files"/incoming/daily OVERWRITE = FALSE""",
         "incoming/daily/data.csv"),
    ],
)
def test_multipart_upload_honors_the_selected_folder(
    monkeypatch, folder, filename, statement, expected
):
    stages = _gateway_stages(monkeypatch)
    app = FastAPI()
    app.include_router(router.router, prefix="/stages")
    app.dependency_overrides[get_current_user] = lambda: {
        "username": "analyst",
        "active_role": "loader",
        "assigned_roles": ["loader"],
    }
    authorized = AsyncMock(return_value=DATA)
    audit = AsyncMock()
    monkeypatch.setattr(router, "_authorized_stage", authorized)
    monkeypatch.setattr(router, "write_audit_log", audit)
    with TestClient(app) as client:
        response = client.post(
            "/stages/fixture/files",
            data={"path": folder},
            files={"file": (filename, b"id\n1\n", "text/csv")},
        )
    assert response.status_code == 200, response.text
    assert response.json() == {"success": True, "filename": expected, "size": 5}
    # PUT runs in the caller's gateway session as the active role.
    assert stages.put == [(statement, b"id\n1\n", "loader")]
    assert authorized.await_args.args[2] == "write"
    assert audit.await_args.kwargs["object_name"] == f"fixture/{expected}"


@pytest.mark.parametrize("folder", ["../outside", "/outside", "a\\outside", "a/../../b", "/"])
def test_multipart_upload_refuses_escaping_folders_before_storage(monkeypatch, folder):
    app = FastAPI()
    app.include_router(router.router, prefix="/stages")
    app.dependency_overrides[get_current_user] = lambda: {"username": "analyst"}
    authorized = AsyncMock()
    upload = AsyncMock()
    monkeypatch.setattr(router, "_authorized_stage", authorized)
    monkeypatch.setattr(service.stage_service, "upload_stream", upload)
    with TestClient(app) as client:
        response = client.post(
            "/stages/fixture/files",
            data={"path": folder},
            files={"file": ("data.csv", b"id\n1\n", "text/csv")},
        )
    assert response.status_code == 400
    authorized.assert_not_called()
    upload.assert_not_called()
