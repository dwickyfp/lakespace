"""Allow-list validation for identifiers and column types (NOVA-89).

LakeSpace composes a few engine statements from caller input: object names in
the stage, stream, pipe, task, function and Autopilot statements, and the
argument and return types of a function. A name or type is accepted only when
it matches an explicit allow-list, so a quote, backtick, ``;`` or a closing
``)`` in the input is refused before any statement is built. The LakeSpace
engine's SQL frontend still parses and authorizes every statement; this layer
only guarantees that an interpolated value is a single known-safe token.

* **Allow-list, not deny-list.** A value is accepted because it *is* a bare
  identifier or type, never because it does not match a known-bad pattern.
* **Fail before the engine.** Validation happens before any SQL is assembled,
  so no partially built statement reaches a session.
"""

from __future__ import annotations

import re

from app.core.exceptions import ForbiddenSQLError


class InvalidIdentifierError(ForbiddenSQLError):
    """Raised when an identifier or column type is not allow-listed.

    Subclasses ``ForbiddenSQLError`` so the existing API error contract (a
    refusal, not a 500) applies without every router learning a new type.
    """


#: A bare identifier: the pattern the issue's AC1 names. Anchored with ``\Z``
#: (not ``$``, which Python also matches before a trailing newline) so a
#: backtick, quote, whitespace or ``;`` anywhere in the value rejects it.
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*\Z")

#: The stricter identifier pattern without ``$`` (``is_identifier(..., allow_dollar=False)``).
_CATALOG_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")

#: A column type name with one parameter or angle list, such as
#: ``VARCHAR(255)``, ``DECIMAL(10, 2)``, ``ARRAY<INT>``, ``MAP<STRING, INT>``.
#: Composed only of type-keyword characters and the punctuation a type uses
#: (``() <> , spaces``), so no quote, backtick or semicolon can survive.
_TYPE = re.compile(r"^[A-Za-z][A-Za-z0-9_ ]*(?:[\(<][0-9A-Za-z_,\s]*[\)>])?\Z")


class DDLError(InvalidIdentifierError):
    """A column type the allow-list refused."""


def is_identifier(value: str, *, allow_dollar: bool = True) -> bool:
    """True when ``value`` is a bare SQL identifier under the allow-list."""
    pattern = _IDENTIFIER if allow_dollar else _CATALOG_IDENTIFIER
    return bool(pattern.match(value or ""))


def check_identifier(value: str, *, field: str = "identifier") -> str:
    """Return ``value`` if it is a bare identifier, else raise.

    The returned value is the *original* string, not a normalized form: it is
    known-safe as-is, so quoting it in the statement is the only transformation
    a caller needs.
    """
    if not is_identifier(value):
        raise InvalidIdentifierError(
            f"Invalid {field}: only a bare identifier "
            r"([A-Za-z_][A-Za-z0-9_$]*) is accepted"
        )
    return value


def check_column_type(value: str) -> str:
    """Return ``value`` if it is an allow-listed column type, else raise.

    Accepts a type keyword with one optional parameter list or bracket list,
    e.g. ``INT``, ``VARCHAR(255)``, ``DECIMAL(10,2)``, ``ARRAY<INT>``. The
    value is composed only of type-keyword characters, so the confirmed bypass
    payload ``INT) ENGINE=OLAP; CREATE USER `pwn` ...`` is refused before
    any SQL is built (a ``)`` with no opening ``(``, and ``;``/backtick text).
    """
    candidate = (value or "").strip()
    if not candidate or not _TYPE.match(candidate):
        raise DDLError(f"Invalid column type: {value!r} is not an allow-listed type")
    return candidate
