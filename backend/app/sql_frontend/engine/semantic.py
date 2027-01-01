"""Semantic plans compiled by the LakeSpace engine (``CompileSemanticPlan``).

The engine is the only semantic compiler: the app sends the model it built,
the plan and any pinned execution time, and the gateway's
``lakespace_sql::semantic_compile`` answers with the SQL or why the plan does
not compile. The compilation reads no catalog and no data, so the app asks as
the syntax analysis service principal, like ``AnalyzeExpressions``; the SQL is
authorized under the caller's own session when it runs.

Answers are kept in a process-wide cache keyed by the engine's dialect and the
request's SHA-256, so repeated compilations of one plan (retries, previews,
cached charts) do not ask again.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from app.sql_frontend.engine.syntax import _AnswerCache

ACTION = "CompileSemanticPlan"
REQUEST_FORMAT = "lakespace-semantic-compile-request/1"
COMPILED_FORMAT = "lakespace-semantic-compiled/1"

#: Answers by request digest; the dialect clears them when the engine changes.
ANSWERS: _AnswerCache[str, dict[str, Any]] = _AnswerCache()


def request_body(mode: str, model: dict[str, Any] | None, **fields: Any) -> bytes:
    """A ``lakespace-semantic-compile-request/1`` body: ``compile`` and ``validate``
    take ``plan`` (and ``time_context``), ``metrics`` takes ``names``,
    ``qualify`` takes ``items`` and ``time`` (no model) takes ``time``."""
    return json.dumps({"format": REQUEST_FORMAT, "mode": mode, "model": model, **fields},
                      sort_keys=True, separators=(",", ":"), default=str).encode()


def require_plan(body: bytes) -> dict[str, Any]:
    """The engine's answer for one request body, asking the gateway when not cached.

    Asked on the process's held syntax analysis session, so a compilation
    costs one round trip and no sign-in. Raises ``ServicePrincipalRefused``
    when the syntax analysis service cannot sign in, and ``EngineQueryError``
    when the gateway cannot answer.
    """
    from app.sql_frontend.engine import current_engine
    from app.sql_frontend.engine.gateway import GatewaySession

    key = hashlib.sha256(body).hexdigest()
    cached = ANSWERS.get(key)
    if cached is not None:
        return cached
    engine = current_engine()
    call = getattr(engine, "syntax_call", None)
    if call is None:
        from app.core.exceptions import EngineQueryError

        raise EngineQueryError("This engine does not compile semantic plans")
    answer = call(lambda session: GatewaySession.compile_semantic_plan(session, body))
    ANSWERS.store([key], str(answer.get("dialect") or ""), [answer])
    return answer
