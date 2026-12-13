"""NOVA-89: the identifier and column-type allow-list.

The vulnerability: statements were built by f-string from caller input.
``guard_sql`` is not a parser, so a backtick in an identifier or a column type
such as ``INT) ENGINE=OLAP; CREATE USER `pwn` ...`` passed it. Every
interpolated name and type is now checked against an allow-list before any
SQL is built; these tests pin that allow-list. Unit-level: no engine, no
network.
"""

import pytest

from app.common.identifiers import (
    DDLError,
    InvalidIdentifierError,
    check_column_type,
    check_identifier,
)
from app.core.exceptions import ForbiddenSQLError

#: The payload confirmed by the reviewer. It closes the column definition and
#: starts a second statement that creates an attacker user.
CONFIRMED_ESCALATION_PAYLOAD = "INT) ENGINE=OLAP; CREATE USER `pwn`"


# ── AC1: identifier allow-list ──────────────────────────────────────────────


class TestIdentifierAllowList:
    @pytest.mark.parametrize(
        "value",
        [
            "orders",
            "_orders",
            "orders_2",
            "Orders$",
            "ORDERS",
        ],
    )
    def test_bare_identifiers_are_accepted(self, value):
        assert check_identifier(value) == value

    @pytest.mark.parametrize(
        "payload",
        [
            "x`",
            "`x",
            "x`y",
            "x'",
            "x; DROP TABLE t",
            "x y",
            "x)",  # closes the backtick-quoted identifier
            "x.",  # cannot cross a qualified segment
            "1x",  # must not start with a digit
            "",
            "x\n",
        ],
    )
    def test_quoting_and_separator_payloads_are_rejected(self, payload):
        with pytest.raises(InvalidIdentifierError):
            check_identifier(payload)

    def test_refusal_is_a_forbidden_sql_error(self):
        # The API's existing refusal contract is ``ForbiddenSQLError``; the new
        # error must slot into it so routers do not grow a second shape.
        assert issubclass(InvalidIdentifierError, ForbiddenSQLError)
        assert issubclass(DDLError, ForbiddenSQLError)


# ── AC2: the confirmed payload ──────────────────────────────────────────────


class TestConfirmedEscalationPayload:
    """AC2 — fails on the pre-change tree: the old tree had no validation."""

    def test_the_unchanged_guard_does_not_block_the_payload(self):
        """Why the allow-list is necessary: ``guard_sql`` is not a parser.

        The guard only blocks a handful of ACCOUNTADMIN/root/UDF statements. A
        column type that closes the definition and starts a new ``CREATE USER``
        is invisible to it, which is exactly how the payload reached the root
        pool. This documents the gap the fix closes — it passes on both trees.
        """
        from app.common.sql_guard import guard_sql

        # No exception: the guard accepts it.
        guard_sql(
            "CREATE TABLE `db1`.`t1` (\n"
            f"    `id` {CONFIRMED_ESCALATION_PAYLOAD} NULL\n"
            ")\nDISTRIBUTED BY HASH(id) BUCKETS 10\nPROPERTIES(\"replication_num\"=\"1\")"
        )

    def test_column_type_payload_is_rejected(self):
        with pytest.raises(DDLError):
            check_column_type(CONFIRMED_ESCALATION_PAYLOAD)


# ── AC3: column types are mapped, not passed through ─────────────────────


class TestClauseAllowList:
    @pytest.mark.parametrize(
        "value",
        ["INT", "BIGINT", "VARCHAR(255)", "DECIMAL(10, 2)", "ARRAY<INT>", "DATETIME"],
    )
    def test_allow_listed_types_are_accepted(self, value):
        assert check_column_type(value) == value

    @pytest.mark.parametrize(
        "value",
        [
            CONFIRMED_ESCALATION_PAYLOAD,
            "INT; DROP TABLE t",
            "INT`",
            "INT'",
            "",
            "INT) ",
        ],
    )
    def test_type_fragments_are_rejected(self, value):
        with pytest.raises(DDLError):
            check_column_type(value)
