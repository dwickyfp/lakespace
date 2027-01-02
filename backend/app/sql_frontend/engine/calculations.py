"""Calculation formulas read by the LakeSpace engine (``AnalyzeCalculations``).

The engine's ``lakespace_sql::calc`` is the calculation language of charts and
dashboards: it parses and checks a formula against a dataset's fields, and
lowers a calculated measure to the SQL the aggregate query selects. The app
sends the fields, the calculated fields and what-if values in scope, and keeps
no copy of the language. Nothing is read or bound, so the app asks as the
syntax analysis service principal, like ``CompileSemanticPlan``; the SQL runs
under the caller's own session.

Answers are kept in a process-wide cache keyed by the request's SHA-256, so a
dashboard's repeated checks and queries do not ask again.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from app.sql_frontend.engine.syntax import _AnswerCache

ACTION = "AnalyzeCalculations"
REQUEST_FORMAT = "lakespace-calculation-request/1"
ANSWER_FORMAT = "lakespace-calculations/1"

ANSWERS: _AnswerCache[str, dict[str, Any]] = _AnswerCache()


def request_body(mode: str, **fields: Any) -> bytes:
    """A ``lakespace-calculation-request/1`` body: ``fields``, ``calculations``,
    ``constants`` and, by mode, ``formula``/``name`` (``check``) or
    ``name``/``aggregation`` (``measure``)."""
    return json.dumps({"format": REQUEST_FORMAT, "mode": mode, **fields},
                      sort_keys=True, separators=(",", ":"), default=str).encode()


def ask(body: bytes) -> dict[str, Any]:
    """The engine's answer for one request body, asking the gateway when not cached."""
    from app.core.exceptions import EngineQueryError
    from app.sql_frontend.engine import current_engine
    from app.sql_frontend.engine.gateway import GatewaySession

    key = hashlib.sha256(body).hexdigest()
    cached = ANSWERS.get(key)
    if cached is not None:
        return cached
    call = getattr(current_engine(), "syntax_call", None)
    if call is None:
        raise EngineQueryError("This engine does not read calculation formulas")
    answer = call(lambda session: GatewaySession.analyze_calculations(session, body))
    ANSWERS.store([key], "", [answer])
    return answer
