"""An unreachable engine is not a refusal.

Sign-in itself checks the user store (test_lakespace_sign_in covers a wrong
password against a store outage).
"""

from __future__ import annotations

import pytest

from app.core.exceptions import EngineQueryError


@pytest.mark.parametrize(("error", "unavailable"), [
    (EngineQueryError("Connection error: lost"), True),
    (EngineQueryError("SQL error: busy", overloaded=True), True),
    (EngineQueryError("SQL error: denied", engine_error={"code": "LAKESPACE_PERMISSION_DENIED"}),
     False),
    (EngineQueryError("SQL error: syntax", engine_error={"code": "LAKESPACE_SYNTAX_ERROR"}), False),
    (EngineQueryError("SQL error: something"), False),
])
def test_engine_unavailable_is_connection_or_overload_only(error, unavailable):
    assert error.engine_unavailable is unavailable
