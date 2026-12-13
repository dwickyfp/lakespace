"""Query lifecycle, history, metrics and responses around the SQL frontend."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import logging
import re
import time
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import asdict
from functools import wraps
from inspect import signature
from typing import TYPE_CHECKING, Any, ParamSpec

from app.common.audit import write_audit_log
from app.common.metadata_audit import AuditReader, audit_filter
from app.common.sql_cpu import run_sql_cpu
from app.common.sql_guard import (
    CredentialsRedactionError,
    guard_sql,
    split_sql_statements,
)
from app.core.exceptions import ForbiddenSQLError
from app.core.metadata_scope import scoped_transaction
from app.core.security import session_password
from app.modules.access_control.security_context import (
    SecurityContextError,
    require_security_context,
)
from app.modules.access_control.service import AccessControlError
from app.modules.query.provenance import current_dataset_query
from app.modules.query.repository import QueryRepository, QueryResult
from app.modules.query.sql_pipeline import (
    guard_user_statement,
    redact_for_output,
)
from app.modules.stages.access import check_stage_access
from app.observability.metrics import SQL_QUERIES, SQL_QUERY_DURATION, SQL_SOURCE
from app.sql_frontend.analysis.effects import Analysis, confirmation_policy
from app.sql_frontend.errors import (
    ConfirmationRequiredError,
    SemanticError,
)
from app.sql_frontend.parameters import BoundParameters
from app.sql_frontend.vertical import split_vertical_script
from app.storage.secrets import (
    drain_secret_resolution_facts,
)

if TYPE_CHECKING:
    from app.sql_frontend.engine.port import EngineSession


logger = logging.getLogger(__name__)
_P = ParamSpec("_P")


def _observe_sql_execution(
    execute: Callable[_P, Awaitable[QueryResult]],
) -> Callable[_P, Awaitable[QueryResult]]:
    parameters = signature(execute)

    @wraps(execute)
    async def observed(*args: _P.args, **kwargs: _P.kwargs) -> QueryResult:
        from app.modules.query_autopilot.telemetry import EXECUTION, ExecutionIdentity, collector

        bound = dict(parameters.bind(*args, **kwargs).arguments)
        has_parameters = bound.pop("parameters", None) is not None
        provenance = current_dataset_query()
        started = time.perf_counter()
        status = "error"
        source = SQL_SOURCE.get()
        identity = ExecutionIdentity()
        parent = EXECUTION.get()
        token = EXECUTION.set(identity if parent is None else parent)
        result = None
        try:
            if parent is None:
                identity.policy_revision = collector.policy_revision
                if (provenance is None and not has_parameters
                        and collector.observes(str(bound.get("sql", "")))):
                    from hashlib import sha256

                    identity.workload_digest = sha256(
                        str(bound.get("sql", "")).encode()
                    ).hexdigest()
            try:
                result = await execute(*args, **kwargs)
                if provenance is not None:
                    result.original_sql = provenance.label
                    result.executed_sql = ""
                    if result.error:
                        result.error = "Dataset query failed or was refused"
                    if result.warnings:
                        result.warnings = ["Dataset query returned an execution notice"]
                    result.execution_failure = None
                status = "error" if result.error else "success"
                return result
            except asyncio.CancelledError:
                status = "cancelled"
                raise
            finally:
                elapsed = (time.perf_counter() - started) * 1000
                if parent is None:
                    if result is not None:
                        result.lakespace_execution_id = identity.id
                        result.engine_query_ids = list(identity.query_ids)
                        result.total_ms = elapsed
                        if identity.engine_roundtrip_ms:
                            result.engine_roundtrip_ms = identity.engine_roundtrip_ms
                            result.fetch_ms = identity.fetch_ms
                        result.lakespace_ms = max(0, elapsed - (result.engine_roundtrip_ms or 0))
                    observed_sql = str(bound.get("sql", ""))
                    shape = identity.gateway_shape
                    if (provenance is None and collector.observes(observed_sql)
                            and shape is not None):
                        collector.observe(
                            identity=identity,
                            sql=observed_sql,
                            source=source,
                            status=status,
                            elapsed_ms=elapsed,
                            kwargs=bound,
                            result=result,
                            shape=shape,
                        )
        finally:
            EXECUTION.reset(token)
            SQL_QUERIES.labels(source=source, status=status).inc()
            SQL_QUERY_DURATION.labels(source=source, status=status).observe(
                time.perf_counter() - started
            )

    return observed


def _redact_error_message(message: str) -> str:
    """The credential-free form of an engine error message, for the audit row.

    An engine failure message can echo the rejected statement, and a statement
    that carried resolved storage credentials would put the keys in
    ``LAKESPACE_SYSTEM.AUDIT_LOG``. ``redact_for_output`` fails closed on a
    credential value it cannot rewrite; this runs on the exception path, so a
    refusal must not replace the original error with a redaction error — the
    row gets a fixed placeholder instead, never the raw string.
    """
    try:
        return redact_for_output(message)
    except CredentialsRedactionError:
        return "[redacted: unredactable error message]"


#: Owner-bound connection for a scheduled automation run, which has no session.
#: Set by the automation runner for one run; used only for the matching username.
_DELEGATED: contextvars.ContextVar[tuple[str, Any] | None] = contextvars.ContextVar(
    "lakespace_delegated_connection", default=None
)


@contextlib.contextmanager
def delegated_connection(username: str, connection: Any) -> Iterator[None]:
    token = _DELEGATED.set((username, connection))
    try:
        yield
    finally:
        _DELEGATED.reset(token)


def delegated_connection_for(username: str) -> Any | None:
    current = _DELEGATED.get()
    if current is None or current[0] != username:
        return None
    return current[1]


def delegated_username() -> str | None:
    current = _DELEGATED.get()
    return current[0] if current else None


def _mark_vertical(results: list[QueryResult], vertical: list[bool]) -> list[QueryResult]:
    """Mark the results of statements that ended with ``\\G``."""
    for result, is_vertical in zip(results, vertical, strict=False):
        result.vertical = is_vertical
    return results


_SET_USER_VARIABLE = re.compile(r"^\s*SET\s+@", re.IGNORECASE)


def redact_user_variable_text(sql: str) -> str:
    """Audit text for a statement refused before the engine ran it.

    A user variable is session state that can hold data, so a ``SET @...``
    statement is recorded without its values.
    """
    return "SET @... = ?" if _SET_USER_VARIABLE.match(sql) else sql


def _refusal_status(exc: BaseException) -> str:
    """Audit status of a statement stopped before the engine.

    A statement waiting for the person to confirm it did not fail; history shows
    it as asked, not as an error.
    """
    return "CONFIRMATION_REQUIRED" if isinstance(exc, ConfirmationRequiredError) else "ERROR"



def _object_kind(table_type: object) -> str | None:
    """`SHOW FULL TABLES` names a view "VIEW" and a table "BASE TABLE"."""
    if not table_type:
        return None
    text = str(table_type).upper()
    if "MATERIALIZED" in text:
        return "materialized view"
    if "VIEW" in text:
        return "view"
    return "table"


class QueryService:
    """Orchestrates SQL execution with @stage dialect support."""

    def __init__(self) -> None:
        self._repo = QueryRepository()

    @_observe_sql_execution
    async def execute(
        self,
        sql: str,
        username: str,
        encrypted_password: str,
        database: str | None = None,
        schema: str | None = None,
        role: str | None = None,
        max_rows: int | None = None,
        session_id: str | None = None,
        confirm_destructive: bool = False,
        file_id: str | None = None,
        connection: Any = None,
        tenant: str = "default",
        security_context_version: int = 1,
        allow_stage_export: bool = False,
        row_sink: Any = None,
        client_transaction: bool = False,
        parameters: BoundParameters | None = None,
    ) -> QueryResult:
        """Execute SQL with full @stage dialect pipeline.

        Args:
            sql: The SQL statement to execute
            username: Authenticated username
            encrypted_password: Fernet-encrypted DB password from session
            database: Optional database context
            schema: Optional schema context

        Returns:
            QueryResult with columns, rows, metadata
        """
        worker_session = False
        if connection is None:
            delegated = delegated_connection_for(username)
            if delegated is not None:
                connection = delegated
                worker_session = True

        provenance = current_dataset_query()
        native_dataset = provenance is not None

        try:
            await run_sql_cpu(
                len(sql),
                guard_user_statement,
                sql,
                allow_stage_export=allow_stage_export,
            )
        except ForbiddenSQLError as exc:
            await self._audit_engine_result(
                status="ERROR",
                sql=sql,
                username=username,
                role=role,
                database=database,
                schema=schema,
                session_id=session_id,
                file_id=file_id,
                error_message=str(exc),
            )
            raise
        try:
            security = require_security_context(
                principal=username,
                active_role=role,
                database=database,
                session_id=session_id,
                security_context_version=security_context_version,
            )
        except SecurityContextError as exc:
            await self._audit_engine_result(
                status="ERROR",
                sql=sql,
                username=username,
                role=role,
                database=database,
                schema=schema,
                session_id=session_id,
                file_id=file_id,
                error_message=str(exc),
            )
            raise
        from app.core.metadata_scope import acting_as_sync

        with acting_as_sync(security):
            if native_dataset:
                assert provenance is not None
                status = "ERROR"
                try:
                    if (not worker_session or client_transaction or connection is None
                            or not role or type(max_rows) is not int
                            or not 1 <= max_rows <= 100_000):
                        raise SemanticError("Dataset execution requires a bounded caller session")
                    result = await self._repo.execute_as_user(
                        sql, username, "", database=database, role=role, max_rows=max_rows,
                        connected=connection, parameters=parameters, row_sink=row_sink,
                    )
                    if not result.error:
                        status = "SUCCESS"
                    return result
                finally:
                    await write_audit_log(
                        event_type="query", action="execute", status=status, object_type="dataset",
                        object_name=str(provenance.dataset_id), user_name=username,
                        active_role=role,
                        session_id=session_id, security_context_version=security_context_version,
                        database_name=database, schema_name=schema, sql_text=provenance.label,
                    )
            from app.modules.query import native

            if native.is_ml_statement(sql):
                return await native.refuse_ml_syntax(
                    sql, username=username, role=role, database=database,
                    session_id=session_id, file_id=file_id,
                )
            # W5 R11: the gateway parses; the app runs only what it owns.
            async with native.caller_session(
                username, security, database, connection,
            ) as session:
                return await native.run_statement(
                    sql, session=session, security=security,
                    database=database, schema=schema, role=role, max_rows=max_rows,
                    session_id=session_id, file_id=file_id,
                    confirm_destructive=confirm_destructive,
                    allow_stage_export=allow_stage_export, row_sink=row_sink,
                    parameters=parameters, transaction_active=client_transaction, tenant=tenant,
                )



    async def _audit_secret_resolutions(self, *, username: str) -> None:
        """Persist the auditable *facts* of any secret reference resolved above.

        ``resolve_secret_reference`` is synchronous and runs during SQL
        preparation, so it buffers one ``SecretResolutionRecord`` per attempt
        (provider + reference + success) instead of awaiting the audit writer.
        This drains that buffer and records each fact.

        A row is written for the **fact**, never the value: ``object_name`` is
        the reference and ``error_message`` (on failure) the exception type.
        Best-effort, like the pre-engine refusal audit: an audit outage must not
        turn a resolvable stage query into an error.

        No-op when no reference was configured, so the ``lakespace.yaml``-only path
        writes exactly the rows it wrote before.
        """
        facts = drain_secret_resolution_facts()
        for fact in facts:
            try:
                await write_audit_log(
                    event_type="secret_fetch",
                    user_name=username,
                    action="resolve",
                    object_type="secret_reference",
                    object_name=fact.reference,
                    status="SUCCESS" if fact.succeeded else "ERROR",
                    error_message=fact.error_type or None,
                )
            except Exception:
                logger.exception("failed to audit a secret reference resolution; continuing")

    async def _audit_engine_result(
        self,
        *,
        status: str,
        sql: str,
        username: str,
        role: str | None,
        database: str | None,
        schema: str | None,
        session_id: str | None,
        file_id: str | None,
        error_message: str,
    ) -> None:
        """Record a statement that never reached the engine.

        The two paths that use this — the guard refusing a statement and the
        ``@stage`` translation failing — both return or raise *before* the
        repository call, so the success/exception audit pair further down
        ``execute`` never runs for them. Without this, a refused
        ``DROP ROLE ACCOUNTADMIN`` left no row at all: audit showed engine
        failures as ``status=ERROR`` and pre-engine refusals as nothing, so the
        absence of an ERROR row did not mean the absence of a failed attempt.

        ``rewritten_sql`` is passed explicitly as ``None``: nothing was
        executed, so there is no rewritten form to report. Passing it rather
        than omitting it keeps the row's shape identical to every other query
        row, which is what a consumer selecting the column expects.

        The write is **best-effort**. It runs on the failure path, so a failure
        to *record* a refusal must not replace the refusal: without the guard a
        broken audit sink would turn a precise "ACCOUNTADMIN role cannot be
        dropped" into an unrelated pool error, and the client would lose the
        reason its statement was rejected. The caller re-raises the original
        exception regardless.
        """
        try:
            await write_audit_log(
                event_type="query",
                user_name=username,
                action="execute",
                object_type="sql",
                object_name=(database or "") if database else "workspace",
                status=status,
                sql_text=_redact_error_message(redact_user_variable_text(sql)),
                rewritten_sql=None,
                error_message=_redact_error_message(error_message),
                session_id=session_id,
                file_id=file_id,
                database_name=database,
                schema_name=schema,
                active_role=role,
            )
        except Exception:
            logger.exception(
                "Could not write the audit row for a pre-engine rejection (user=%r)", username
            )

    async def preflight_script(
        self,
        statements: list[str],
        *,
        username: str,
        database: str | None = None,
        schema: str | None = None,
        role: str | None = None,
        session_id: str | None = None,
        allow_stage_export: bool = False,
        gateway_session: EngineSession | None = None,
    ) -> QueryResult | None:
        """Refuse a script before any of its statements runs.

        Applies the guard and the engine's analysis on ``gateway_session`` to
        every statement and returns the first refusal (audited), or ``None``.
        Callers that run statements one at a time (the MySQL proxy, which
        applies session changes between them) use this so a later invalid
        statement still stops the script before effects.
        """
        stmt_sql = ""
        analysis = None
        try:
            if gateway_session is None:
                raise SemanticError("Engine preflight is unavailable")
            for stmt_sql in statements:
                analysis = None
                await run_sql_cpu(
                    len(stmt_sql), guard_sql, stmt_sql, allow_stage_export=allow_stage_export,
                )
                try:
                    checked = await gateway_session.analyze(stmt_sql)
                except Exception:
                    raise SemanticError("Engine preflight is unavailable") from None
                if checked.error or len(checked.statements) != 1:
                    raise SemanticError("The engine refused the SQL statement")
                item = checked.statements[0]
                analysis = Analysis(item.effects, confirmation_policy(item.effects), item.kind)
                if item.error:
                    raise SemanticError("The engine refused the SQL statement")
        except (ValueError, AccessControlError, ForbiddenSQLError) as exc:
            await self._audit_engine_result(
                status=_refusal_status(exc),
                sql=stmt_sql,
                username=username,
                role=role,
                database=database,
                schema=schema,
                session_id=session_id,
                file_id=None,
                error_message=_redact_error_message(str(exc)),
            )
            return self._error_result(stmt_sql, exc, analysis)
        return None

    async def execute_statements(
        self,
        sql: str,
        username: str,
        encrypted_password: str,
        database: str | None = None,
        schema: str | None = None,
        role: str | None = None,
        max_rows: int | None = None,
        session_id: str | None = None,
        confirm_destructive: bool = False,
        file_id: str | None = None,
        connection: Any = None,
        tenant: str = "default",
        security_context_version: int = 1,
        allow_stage_export: bool = False,
        source: str = "internal",
        row_sink: Any = None,
        client_transaction: bool = False,
    ) -> list[QueryResult]:
        """Split SQL into statements and execute each sequentially.

        Stops on first error — returns results collected so far plus an error result.
        """
        statements = await run_sql_cpu(len(sql), split_sql_statements, sql)
        # A ``\G`` (the MySQL client's vertical terminator) ends a statement;
        # the engine never sees it and the worksheet shows that result vertically.
        statements, vertical = split_vertical_script(statements)
        if not statements:
            return [
                QueryResult(
                    original_sql=sql,
                    warnings=["Empty SQL"],
                    error="Empty SQL",
                    error_code="syntax_error",
                )
            ]

        return _mark_vertical(await self._execute_script_natively(
            statements, username=username, encrypted_password=encrypted_password,
            database=database, schema=schema, role=role, max_rows=max_rows,
            session_id=session_id, confirm_destructive=confirm_destructive,
            file_id=file_id, connection=connection, tenant=tenant,
            security_context_version=security_context_version,
            allow_stage_export=allow_stage_export, source=source, row_sink=row_sink,
            client_transaction=client_transaction,
        ), vertical)

    async def _execute_script_natively(
        self,
        statements: list[str],
        *,
        username: str,
        encrypted_password: str,
        database: str | None,
        schema: str | None,
        role: str | None,
        max_rows: int | None,
        session_id: str | None,
        confirm_destructive: bool,
        file_id: str | None,
        connection: Any,
        tenant: str,
        security_context_version: int,
        allow_stage_export: bool,
        source: str,
        row_sink: Any,
        client_transaction: bool,
    ) -> list[QueryResult]:
        """A script on LakeSpace (W5 R11): one caller session holds it.

        Every statement passes the guard and the gateway's analysis before any
        runs, and a destructive one asks for confirmation for the whole script.
        The statements then run in order on the same session, so a ``USE``,
        ``ALTER SESSION`` or transaction reaches the statements after it. The
        first failure stops the script.
        """
        from app.modules.query import native

        security = require_security_context(
            principal=username, active_role=role, database=database,
            session_id=session_id, security_context_version=security_context_version,
        )
        stmt_sql = statements[0]
        async with native.caller_session(username, security, database, connection) as session:
            try:
                for stmt_sql in statements:
                    await run_sql_cpu(
                        len(stmt_sql), guard_sql, stmt_sql, allow_stage_export=allow_stage_export,
                    )
                effects, confirmation, refusal = await native.script_effects(statements, session)
                if refusal is not None:
                    stmt_sql, error = refusal
                    raise SemanticError(error if isinstance(error, str) else error.message)
                if confirmation is not None and not confirm_destructive:
                    stmt_sql, kind = confirmation
                    raise ConfirmationRequiredError(
                        effects, "script" if len(statements) > 1 else kind
                    )
            except (ValueError, AccessControlError, ForbiddenSQLError) as exc:
                await self._audit_engine_result(
                    status=_refusal_status(exc), sql=stmt_sql, username=username, role=role,
                    database=database, schema=schema, session_id=session_id, file_id=file_id,
                    error_message=_redact_error_message(str(exc)),
                )
                return [self._error_result(stmt_sql, exc)]
            metric_source = source if source in {"web", "mysql_proxy", "internal"} else "internal"
            results: list[QueryResult] = []
            for stmt_sql in statements:
                metric_token = SQL_SOURCE.set(metric_source)
                try:
                    result = await self.execute(
                        tenant=tenant, security_context_version=security_context_version,
                        sql=stmt_sql, username=username, encrypted_password=encrypted_password,
                        database=database, schema=schema, role=role, max_rows=max_rows,
                        session_id=session_id, confirm_destructive=confirm_destructive,
                        allow_stage_export=allow_stage_export, file_id=file_id,
                        connection=session,
                        **({"row_sink": row_sink} if row_sink is not None else {}),
                        client_transaction=client_transaction,
                    )
                    results.append(result)
                    if result.error:
                        break
                except Exception as exc:
                    results.append(self._error_result(stmt_sql, exc))
                    break
                finally:
                    SQL_SOURCE.reset(metric_token)
            return results

    @staticmethod
    def _error_result(sql: str, exc: Exception, analysis: Analysis | None = None) -> QueryResult:
        confirmation = isinstance(exc, ConfirmationRequiredError)
        return QueryResult(
            original_sql=sql,
            executed_sql="",
            error=_redact_error_message(str(exc)),
            warnings=[_redact_error_message(str(exc))],
            destructive=confirmation or bool(analysis and analysis.requires_confirmation),
            needs_confirmation=confirmation,
            error_code=getattr(
                exc,
                "code",
                "security_rejection" if isinstance(exc, ForbiddenSQLError) else "execution_error",
            ),
            statement_kind=getattr(exc, "statement_kind", None)
            or (analysis.statement_kind if analysis else None),
            effects=asdict(exc.effects)
            if isinstance(exc, ConfirmationRequiredError)
            else asdict(analysis.effects)
            if analysis
            else None,
            execution_failure=getattr(exc, "execution_failure", None),
            engine_error_code=getattr(exc, "engine_code", None),
        )

    async def get_history(
        self,
        *,
        username: str,
        file_id: str | None = None,
        status: str | None = None,
        limit: int = 50,
        offset: int = 0,
        search: str | None = None,
        database_name: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        min_duration_ms: int | None = None,
        files_only: bool = False,
    ) -> dict:
        """Retrieve query execution history from AUDIT_LOG."""
        selection = audit_filter(
            event_type="query", user_name=username, file_id=file_id or None,
            status=status.upper() if status else None, sql_contains=search or None,
            database_name=database_name or None, since=date_from or None,
            through=date_to or None, min_duration_ms=min_duration_ms,
            file_present=files_only,
        )
        columns = (
            "log_id", "query_id", "event_time", "user_name", "object_name", "action",
            "sql_text", "status", "duration_ms", "rows_affected", "error_message",
            "file_id", "database_name", "schema_name", "session_id", "active_role",
        )
        async with scoped_transaction(read_only=True) as scope:
            reader = AuditReader(scope.connection)
            total = await reader.count(selection)
            items = await reader.events(selection, columns, limit=limit, offset=offset)
        for item in items:
            for field in ("log_id", "event_time"):
                item[field] = str(item[field]) if item[field] is not None else ""
            for field in ("query_id", "user_name", "object_name", "action", "sql_text", "status"):
                item[field] = item[field] or ""
        return {"items": items, "total": total}

    async def get_history_stats(
        self,
        *,
        username: str,
        file_id: str | None = None,
        status: str | None = None,
        search: str | None = None,
        database_name: str | None = None,
        date_from: str | None = None,
        date_to: str | None = None,
        min_duration_ms: int | None = None,
    ) -> dict:
        """Return aggregate statistics for query execution history."""
        selection = audit_filter(
            event_type="query", user_name=username, file_id=file_id or None,
            status=status.upper() if status else None, sql_contains=search or None,
            database_name=database_name or None, since=date_from or None,
            through=date_to or None, min_duration_ms=min_duration_ms,
        )
        async with scoped_transaction(read_only=True) as scope:
            summary = await AuditReader(scope.connection).summary(selection)
        total = int(summary["total"])
        errors = int(summary["error_count"])
        return {
            "total": total,
            "avg_duration_ms": summary["avg_duration_ms"],
            "error_count": errors,
            "success_count": int(summary["success_count"]),
            "error_rate": errors / total if total else 0.0,
        }

    async def explain(
        self,
        sql: str,
        username: str,
        encrypted_password: str,
        database: str | None = None,
        role: str | None = None,
        schema: str | None = None,
    ) -> QueryResult:
        """Get EXPLAIN plan for a SQL statement.

        Translates @stage references first, then runs EXPLAIN.

        The signal path is the mirror of ``execute()``'s and leaks the same way:
        the translation injects real storage credentials. The statement handed
        to the engine therefore keeps them (EXPLAIN has to plan against a real
        path and real credentials), while ``QueryResult`` replaces the values
        with ``***`` before the result — the only object the router serialises
        into the HTTP body — can leave this method.
        """

        # The gateway's analysis of the EXPLAIN decides (W5 R11).
        guard_user_statement(sql)
        result = await self.execute(
            sql=sql if re.match(r"^\s*EXPLAIN\b", sql, re.IGNORECASE) else "EXPLAIN " + sql,
            username=username,
            encrypted_password=encrypted_password,
            database=database,
            schema=schema,
            role=role,
        )
        result.original_sql = redact_for_output(sql)
        if not result.error:
            result.warnings = []
        return result

    async def get_context(
        self,
        username: str,
        encrypted_password: str,
        active_role: str | None = None,
        *,
        roles: list[str] | None = None,
        session_id: str | None = None,
        security_context_version: int = 1,
    ) -> dict:
        from app.common.preference_store import read_values
        from app.modules.access_control.security_context import SecurityContext

        password = session_password(encrypted_password)
        if not active_role:
            raise ValueError("Query context requires an explicit active role")
        databases = await self._list_user_databases(username, password, active_role)
        actor = SecurityContext(
            principal=username,
            active_role=active_role,
            session_id=session_id,
            security_context_version=security_context_version,
        )
        pref_map = await read_values(
            actor,
            username,
            ["workspace.last_database", "workspace.last_schema", "workspace.last_role"],
        )
        # The roles the user store assigned at sign-in, as the session holds
        # them; the user store itself is read only by the web process.
        roles = sorted(roles or [])
        default_db = pref_map.get("workspace.last_database") or (
            databases[0] if databases else None
        )
        schemas = await self.list_schemas(
            database=default_db, username=username, password=password, role=active_role
        )
        # The session's active role wins over the persisted ``last_role`` pref:
        # the UI treats the bottom-left switcher as the one active role, and the
        # engine executes under exactly that role, so the context must not
        # advertise a different one. Missing role state fails at the request
        # boundary; role ordering never determines authorization.
        context_role = active_role
        return {
            "roles": roles,
            "databases": databases,
            "schemas": schemas,
            "defaults": {
                "database": default_db,
                "schema": pref_map.get("workspace.last_schema")
                or (schemas[0] if schemas else None),
                "role": context_role,
            },
        }

    async def get_completions(
        self,
        *,
        username: str,
        encrypted_password: str,
        kind: str,
        prefix: str = "",
        database: str | None = None,
        schema: str | None = None,
        role: str | None = None,
        roles: list[str] | None = None,
        table: str | None = None,
        stage: str | None = None,
        folder: str | None = None,
    ) -> dict:
        password = session_password(encrypted_password)
        if kind == "role":
            return {"items": self._filter_strings(sorted(roles or []), prefix, "role")}
        if kind == "database":
            items = await self._list_user_databases(username, password, role)
            return {"items": self._filter_strings(items, prefix, "database")}
        if kind == "schema":
            items = await self.list_schemas(
                database, username=username, password=password, role=role
            )
            return {"items": self._filter_strings(items, prefix, "schema")}
        if kind == "column" and table and database:
            columns = await self._list_columns(username, password, database, table, role)
            return {"items": self._filter_described(columns, prefix, "column")}
        if kind == "stage":
            if not database:
                return {"items": []}
            stages = await self._list_stages(
                database, schema=schema, username=username, password=password, role=role
            )
            return {"items": self._stage_completion_items(stages, prefix)}
        if kind == "stage_file" and stage:
            if not database:
                return {"items": []}
            rows = await self._list_stage_files(
                stage,
                database,
                folder=folder,
                schema=schema,
                username=username,
                password=password,
                role=role,
            )
            return {"items": self._stage_file_completion_items(rows, prefix)}

        objects = await self._list_objects(username, password, database, role)
        return {"items": self._filter_described(objects, prefix, "object")}

    async def list_schemas(
        self,
        database: str | None,
        *,
        username: str,
        password: str,
        role: str | None = None,
    ) -> list[str]:
        """The schemas of ``database`` the caller's role may use, from the
        gateway's ``SHOW SCHEMAS`` in their own session."""
        if not database:
            return []
        quoted = '"' + database.replace('"', '""') + '"'
        try:
            result = await self._repo.execute_as_user(
                sql=f"SHOW SCHEMAS IN DATABASE {quoted}",
                username=username,
                password=password,
                role=role,
            )
        except Exception:  # noqa: BLE001 - a database the role cannot use lists nothing
            logger.info("Schema listing refused for %s", database, exc_info=True)
            return []
        return sorted(
            str(row[0]) for row in result.rows if row and row[0] and row[0] != "information_schema"
        )

    async def _list_user_databases(
        self,
        username: str,
        password: str,
        role: str | None = None,
    ) -> list[str]:
        result = await self._repo.execute_as_user(
            sql="SHOW DATABASES",
            username=username,
            password=password,
            role=role,
        )
        return [row[0] for row in result.rows if row and row[0] != "information_schema"]

    async def _list_objects(
        self,
        username: str,
        password: str,
        database: str | None,
        role: str | None,
    ) -> list[tuple[str, str | None]]:
        """Each object the role can see, with "table" or "view" as its detail."""
        if not database:
            return []
        try:
            tables = await self._repo.execute_as_user(
                sql=f"SHOW FULL TABLES FROM `{database}`",
                username=username,
                password=password,
                role=role,
                database=database,
            )
        except Exception:
            # A catalog without the table type: names only, as before.
            tables = await self._repo.execute_as_user(
                sql=f"SHOW TABLES FROM `{database}`",
                username=username,
                password=password,
                role=role,
                database=database,
            )
        return [(row[0], _object_kind(row[1] if len(row) > 1 else None)) for row in tables.rows]

    async def _list_columns(
        self,
        username: str,
        password: str,
        database: str,
        table: str,
        role: str | None,
    ) -> list[tuple[str, str | None]]:
        """Each column with its SQL type (`DECIMAL(18,2)`) as its detail."""
        result = await self._repo.execute_as_user(
            sql=f"DESC `{database}`.`{table}`",
            username=username,
            password=password,
            role=role,
            database=database,
        )
        return [
            (row[0], str(row[1]).upper() if len(row) > 1 and row[1] else None)
            for row in result.rows
        ]

    async def _list_stages(
        self,
        database: str,
        *,
        schema: str | None,
        username: str,
        password: str,
        role: str | None,
    ) -> list[str]:
        rows = sorted(
            await _stage_identities(database, username, role),
            key=lambda row: (row["name"], row["id"]),
        )
        names = []
        for name, schema_name in ((row["name"], row["schema_name"]) for row in rows):
            if schema and schema_name != schema:
                continue
            try:
                await check_stage_access(
                    {"database_name": database, "schema_name": schema_name},
                    action="read",
                    username=username,
                    password=password,
                    active_role=role,
                )
            except ValueError:
                continue
            names.append(name)
        return list(dict.fromkeys(names))

    async def _list_stage_files(
        self,
        stage_name: str,
        database: str,
        folder: str | None = None,
        *,
        schema: str | None,
        username: str,
        password: str,
        role: str | None,
    ) -> list[dict]:
        from app.modules.stages.service import caller_actor, stage_service

        rows = await _stage_identities(database, username, role, name=stage_name, schema=schema)
        if len(rows) != 1:
            return []
        try:
            await check_stage_access(
                {"database_name": database, "schema_name": rows[0]["schema_name"]},
                action="read",
                username=username,
                password=password,
                active_role=role,
            )
            # The gateway allowed the schema; the registration's payload is read
            # under that scope before its storage connection is used.
            stage = await stage_service.get_stage(rows[0]["id"], caller_actor(username, role))
        except ValueError:
            return []
        if stage is None:
            return []
        storage_prefix = folder.replace(".", "/") if folder else ""
        return await stage_service.list_files(stage, prefix=storage_prefix)

    @staticmethod
    def _filter_strings(items: list[str], prefix: str, item_type: str) -> list[dict]:
        lowered = prefix.lower()
        filtered = [item for item in items if item.lower().startswith(lowered)]
        return [{"label": item, "type": item_type} for item in filtered[:50]]

    @staticmethod
    def _filter_described(
        items: list[tuple[str, str | None]], prefix: str, item_type: str
    ) -> list[dict]:
        lowered = prefix.lower()
        filtered = [item for item in items if item[0].lower().startswith(lowered)]
        return [
            {"label": label, "type": item_type, **({"detail": detail} if detail else {})}
            for label, detail in filtered[:50]
        ]

    @staticmethod
    def _stage_completion_items(items: list[str], prefix: str) -> list[dict]:
        lowered = prefix.lower()
        filtered = [item for item in items if item.lower().startswith(lowered)]
        return [
            {
                "label": item,
                "type": "stage",
                "insert_text": f"{item}.",
                "detail": "Stage",
            }
            for item in filtered[:50]
        ]

    @staticmethod
    def _stage_file_completion_items(items: list[dict], prefix: str) -> list[dict]:
        lowered = prefix.lower()
        filtered = sorted(
            [item for item in items if str(item.get("name", "")).lower().startswith(lowered)],
            key=lambda item: (
                not bool(item.get("is_dir")),
                str(item.get("name", "")).lower(),
            ),
        )
        completions = []
        for item in filtered[:50]:
            name = str(item.get("name", ""))
            is_dir = bool(item.get("is_dir"))
            completions.append(
                {
                    "label": name,
                    "type": "stage_folder" if is_dir else "stage_file",
                    "insert_text": f"{name}." if is_dir else name,
                    "detail": "Folder" if is_dir else "Stage file",
                    "size": item.get("size"),
                    "last_modified": item.get("last_modified"),
                }
            )
        return completions


query_service = QueryService()


def _context_after(
    statement: str, database: str | None, schema: str | None
) -> tuple[str | None, str | None]:
    """The database context a script statement leaves for the next one.

    ``USE db`` and ``USE catalog.db`` select that database; ``USE 'c'`` and
    ``SET CATALOG c`` select the catalog with no database (``c.``, the form a
    MySQL client sends), and ``default_catalog`` means no context at all.
    """
    from app.proxy.session import catalog_switch_target, connect_database, parse_use_statement

    target = parse_use_statement(statement)
    if target:
        return target, None
    catalog = catalog_switch_target(statement)
    if catalog:
        return connect_database(f"{catalog}."), None
    return database, schema


async def _stage_identities(
    database: str,
    username: str,
    role: str | None,
    *,
    name: str | None = None,
    schema: str | None = None,
) -> list[dict]:
    """Stage identities in ``database`` (no payload); none without an active role."""
    from app.modules.stages.access import StageAccessDenied
    from app.modules.stages.service import caller_actor, discover_stages

    try:
        actor = caller_actor(username, role)
    except StageAccessDenied:
        return []
    return await discover_stages(actor, database=database, schema=schema, name=name)

