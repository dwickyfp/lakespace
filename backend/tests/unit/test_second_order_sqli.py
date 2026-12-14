"""NOVA-101: a caller-supplied role is a bare identifier before any SQL is built.

The ``SUBMIT TASK`` and ``SET ROLE`` sinks this issue covered were removed with
the StarRocks engine. The role allow-list stays: a role name reaches statements
only through ``check_identifier``, so a ``;``-bearing payload is refused.
"""

from __future__ import annotations

import pytest

from app.common.identifiers import check_identifier
from app.core.exceptions import ForbiddenSQLError

#: Payload confirmed by QA. It closes the role and opens a second statement.
INJECTED_ROLE = "qa_probe_role; SET @role_probe3 = 4242; --"


def test_check_identifier_rejects_the_role_payload():
    with pytest.raises(ForbiddenSQLError):
        check_identifier(INJECTED_ROLE, field="role")


def test_check_identifier_accepts_a_plain_role():
    assert check_identifier("qa_probe_role", field="role") == "qa_probe_role"
