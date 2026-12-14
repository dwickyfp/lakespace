"""An editor group's own role (frames 02s-02v).

Each editor group may run as one of the roles the user holds. The request names
it as ``group_role``; the router switches the session to it through the real
``auth_service.switch_role`` (assignment check, gateway activation, session
version), runs the statements as it on the caller's gateway session, and
switches back. Session roles carry the user store's lowercase names. These tests drive that
real switch over a fake session store and engine, and cover the refusals:
a role the user never held, a role revoked in the engine, a role inside a
``USE ROLE`` request, and concurrent group runs in one session.
"""

import asyncio
from contextlib import asynccontextmanager

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.core.exceptions import register_exception_handlers
from app.modules.access_control.role_activation import RoleActivationError, RoleAssignments
from tests.unit.worksheet_engine_fake import WorksheetEngine, install

EXECUTE_ENDPOINT = "/api/v1/query/execute"
SESSION_ID = "sess-group-role"


class FakeSessions:
    """The Redis session store's role contract: assigned roles only, versions advance."""

    def __init__(self, roles, active_role):
        self.session = {
            "username": "analyst_user",
            "encrypted_password": "enc",
            "roles": list(roles),
            "assigned_roles": list(roles),
            "active_role": active_role,
            "security_context_version": 1,
        }
        self.history: list[str] = []

    async def get(self, session_id):
        return dict(self.session) if session_id == SESSION_ID else None

    async def set_active_role(self, session_id, role):
        if role not in self.session["assigned_roles"]:
            raise ValueError("Role is not assigned to this session")
        self.session["active_role"] = role
        self.session["security_context_version"] += 1
        self.history.append(role)
        return self.session["security_context_version"]


class FakeEngine:
    """Activates a role unless the engine (the policy store) no longer grants it."""

    def __init__(self, roles, revoked=()):
        self.roles = tuple(roles)
        self.revoked = set(revoked)

    @asynccontextmanager
    async def connect_as_caller(self, username, password, *, identity=None):
        engine = self

        class Session:
            async def activate_role(self, role):
                if role in engine.revoked:
                    raise RoleActivationError(f"Role {role} is not granted to this user")
                return role, RoleAssignments(engine.roles, None)

        yield Session()


class RecordingEngine(WorksheetEngine):
    """The caller's gateway session: the role each statement runs as, and the
    identity each session opened with."""

    def __init__(self, fail=False):
        super().__init__()
        self.fail = fail

    @property
    def roles(self) -> list[str]:  # type: ignore[override]
        return [ran.role for ran in self.executed]

    def _answer(self, sql):
        if self.fail:
            raise RuntimeError("engine connection lost")
        return super()._answer(sql)


@pytest.fixture
def setup(monkeypatch):
    def _setup(*, roles, active_role, revoked=(), fail=False):
        import app.modules.auth.service as auth_module
        import app.modules.query.router as router_module
        from app.core import deps as deps_module

        sessions = FakeSessions(roles, active_role)
        repo = RecordingEngine(fail=fail)
        audits: list[dict] = []

        async def audit(**kwargs):
            audits.append(kwargs)
            return "audit-id"

        monkeypatch.setattr(auth_module, "session_store", sessions)
        monkeypatch.setattr(auth_module, "current_engine", lambda: FakeEngine(roles, revoked))
        install(monkeypatch, repo)
        monkeypatch.setattr(router_module, "write_audit_log", audit)

        async def current_user():
            return {**sessions.session, "session_id": SESSION_ID}

        app = FastAPI()
        register_exception_handlers(app)
        app.include_router(router_module.router, prefix="/api/v1/query")
        app.dependency_overrides[deps_module.get_current_user] = current_user
        client = TestClient(app, raise_server_exceptions=False)
        return client, sessions, repo, audits

    return _setup


def test_a_group_runs_as_its_own_role_and_the_session_role_comes_back(setup):
    client, sessions, repo, audits = setup(roles=["analyst", "finance"], active_role="analyst")

    response = client.post(EXECUTE_ENDPOINT, json={"sql": "SELECT 1", "group_role": "finance"})

    assert response.status_code == 200
    assert repo.roles == ["finance"]
    # The statement is audited under the group's role, and executed under the
    # security version the switch produced, not the session's old one.
    statement_audits = [a for a in audits if a.get("sql_text")]
    assert statement_audits
    assert {a.get("active_role") for a in statement_audits} == {"finance"}
    [(principal, _database, identity)] = repo.opened
    assert (principal, identity.active_role, identity.security_context_version) == (
        "analyst_user", "finance", 2)
    assert sessions.history == ["finance", "analyst"]
    assert sessions.session["active_role"] == "analyst"


def test_the_session_role_as_group_role_switches_nothing(setup):
    client, sessions, repo, _audits = setup(roles=["analyst", "finance"], active_role="analyst")

    response = client.post(EXECUTE_ENDPOINT, json={"sql": "SELECT 1", "group_role": "analyst"})

    assert response.status_code == 200
    assert repo.roles == ["analyst"]
    assert sessions.history == []


def test_a_role_the_user_does_not_hold_is_refused_and_nothing_runs(setup):
    client, sessions, repo, audits = setup(roles=["analyst"], active_role="analyst")

    response = client.post(
        EXECUTE_ENDPOINT, json={"sql": "SELECT 1", "group_role": "ACCOUNTADMIN"}
    )

    assert response.status_code == 403
    assert response.json()["detail"] == "Role is not granted to this user"
    assert repo.roles == []
    assert sessions.history == []
    assert sessions.session["active_role"] == "analyst"
    assert audits and audits[-1]["status"] == "denied"
    assert audits[-1]["object_name"] == "ACCOUNTADMIN"
    assert audits[-1]["active_role"] == "analyst"


def test_a_role_revoked_in_the_engine_fails_closed(setup):
    """Still listed in the session, but the engine refuses to activate it."""
    client, sessions, repo, audits = setup(
        roles=["analyst", "finance"], active_role="analyst", revoked={"finance"}
    )

    response = client.post(EXECUTE_ENDPOINT, json={"sql": "SELECT 1", "group_role": "finance"})

    assert response.status_code == 403
    assert repo.roles == []
    assert sessions.history == []
    assert audits[-1]["decision"] == "deny"


@pytest.mark.xfail(
    reason="App bug: app/modules/query/router.py execute_query switches the session to "
    "group_role (_as_group_role) before run_worksheet finds the USE ROLE; _switch_role then "
    "refuses with 400, but the session was switched to the group role and back (two "
    "security-context version bumps) for a request that is refused",
    strict=True,
)
def test_a_group_role_cannot_ride_with_use_role(setup):
    client, sessions, repo, _audits = setup(roles=["analyst", "finance"], active_role="analyst")

    response = client.post(
        EXECUTE_ENDPOINT, json={"sql": "USE ROLE finance", "group_role": "finance"}
    )

    assert response.status_code == 400
    assert repo.roles == []
    assert sessions.history == []


def test_an_empty_group_role_is_invalid(setup):
    client, _sessions, repo, _audits = setup(roles=["analyst"], active_role="analyst")

    response = client.post(EXECUTE_ENDPOINT, json={"sql": "SELECT 1", "group_role": ""})

    assert response.status_code == 422
    assert repo.roles == []


def test_the_session_role_comes_back_when_the_run_fails(setup):
    client, sessions, repo, _audits = setup(
        roles=["analyst", "finance"], active_role="analyst", fail=True
    )

    client.post(EXECUTE_ENDPOINT, json={"sql": "SELECT 1", "group_role": "finance"})

    assert repo.roles == ["finance"]
    assert sessions.history == ["finance", "analyst"]
    assert sessions.session["active_role"] == "analyst"


def test_group_runs_in_one_session_never_interleave(monkeypatch):
    """Switch, run and restore of one group finish before the next group switches."""
    import app.modules.query.router as router_module

    events: list[str] = []
    state = {"role": "analyst", "version": 1}

    class Auth:
        async def switch_role(self, session_id, role):
            events.append(f"switch:{role}")
            await asyncio.sleep(0)
            state["role"] = role
            state["version"] += 1
            return {"active_role": role, "security_context_version": state["version"]}

    monkeypatch.setattr(router_module, "auth_service", Auth())
    user = {
        "username": "analyst_user",
        "session_id": SESSION_ID,
        "roles": ["analyst", "finance", "marketing"],
        "assigned_roles": ["analyst", "finance", "marketing"],
        "active_role": "analyst",
    }

    def run(label):
        async def _run(run_user):
            events.append(f"start:{label}:{run_user['active_role']}")
            await asyncio.sleep(0.01)
            events.append(f"end:{label}")
            return label

        return _run

    async def main():
        return await asyncio.gather(
            router_module._as_group_role(user, "finance", run("a")),
            router_module._as_group_role(user, "marketing", run("b")),
        )

    assert asyncio.run(main()) == ["a", "b"]
    assert events == [
        "switch:finance",
        "start:a:finance",
        "end:a",
        "switch:analyst",
        "switch:marketing",
        "start:b:marketing",
        "end:b",
        "switch:analyst",
    ]
