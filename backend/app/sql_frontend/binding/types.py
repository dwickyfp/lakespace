from __future__ import annotations

import re
from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class SqlType:
    kind: str
    bits: int | None = None
    length: int | None = None
    precision: int | None = None
    scale: int | None = None
    element: SqlType | None = None
    key: SqlType | None = None
    value: SqlType | None = None
    fields: tuple[tuple[str, SqlType], ...] = ()
    raw: str = field(default="", compare=False)


@dataclass(frozen=True, slots=True)
class UnknownType(SqlType):
    kind: str = "UNKNOWN"


_INTEGER_BITS = {
    "TINYINT": 8,
    "SMALLINT": 16,
    "INT": 32,
    "INTEGER": 32,
    "BIGINT": 64,
    "LARGEINT": 128,
}


class _TypeParser:
    def __init__(self, source: str) -> None:
        self.source = source
        self.tokens = re.findall(r"`(?:``|[^`])*`|[A-Za-z_][A-Za-z_0-9]*|\d+|[<>,():]", source)
        self.index = 0
        compact = re.sub(r"\s+", "", source)
        if "".join(self.tokens) != compact:
            raise ValueError("Unsupported type metadata")

    def take(self, expected: str | None = None) -> str:
        if self.index >= len(self.tokens):
            raise ValueError("Incomplete SQL type")
        token = self.tokens[self.index]
        if expected and token != expected:
            raise ValueError("Invalid SQL type parameters")
        self.index += 1
        return token

    def peek(self) -> str:
        return self.tokens[self.index] if self.index < len(self.tokens) else ""

    def parse(self, depth: int = 0) -> SqlType:
        if depth > 32:
            raise ValueError("SQL type nesting exceeds limit")
        name = self.take().upper()
        parameters = []
        if self.peek() == "(":
            self.take("(")
            parameters.append(int(self.take()))
            if self.peek() == ",":
                self.take(",")
                parameters.append(int(self.take()))
            self.take(")")
        if name in _INTEGER_BITS:
            # Catalog COLUMN_TYPE uses MySQL display widths, e.g. bigint(20).
            # Width does not change the signed integer's storage or precision.
            if parameters and (len(parameters) != 1 or not 1 <= parameters[0] <= 255):
                raise ValueError("Invalid integer display width")
            return SqlType("INTEGER", bits=_INTEGER_BITS[name])
        if name in {"BOOL", "BOOLEAN"} and not parameters:
            return SqlType("BOOLEAN")
        if (
            name
            in {
                "FLOAT",
                "DOUBLE",
                "DATE",
                "DATETIME",
                "JSON",
                "BINARY",
                "VARBINARY",
                "BITMAP",
                "HLL",
                "PERCENTILE",
            }
            and not parameters
        ):
            return SqlType(name)
        if name in {"CHAR", "VARCHAR", "STRING"}:
            if len(parameters) > 1 or (parameters and parameters[0] <= 0):
                raise ValueError("Invalid string length")
            return SqlType(
                "VARCHAR" if name == "STRING" else name,
                length=parameters[0] if parameters else None,
            )
        if name in {
            "DECIMAL",
            "DECIMALV2",
            "DECIMALV3",
            "DECIMAL32",
            "DECIMAL64",
            "DECIMAL128",
            "DECIMAL256",
        }:
            if not parameters:
                return SqlType("DECIMAL")
            if (
                len(parameters) != 2
                or not 0 <= parameters[1] <= parameters[0] <= 76
                or parameters[0] < 1
            ):
                raise ValueError("Invalid decimal precision or scale")
            return SqlType("DECIMAL", precision=parameters[0], scale=parameters[1])
        if parameters:
            raise ValueError("Unknown parameterized type")
        if name == "ARRAY":
            self.take("<")
            element = self.parse(depth + 1)
            self.take(">")
            return SqlType(name, element=element)
        if name == "MAP":
            self.take("<")
            key = self.parse(depth + 1)
            self.take(",")
            value = self.parse(depth + 1)
            self.take(">")
            return SqlType(name, key=key, value=value)
        if name == "STRUCT":
            self.take("<")
            fields = []
            while True:
                field_name = self.take().strip("`").replace("``", "`")
                if self.peek() == ":":
                    self.take(":")
                fields.append((field_name, self.parse(depth + 1)))
                if self.peek() != ",":
                    break
                self.take(",")
            self.take(">")
            return SqlType(name, fields=tuple(fields))
        raise ValueError("Unknown SQL type")


def parse_sql_type(raw: str) -> SqlType:
    from dataclasses import replace

    try:
        parser = _TypeParser(raw)
        result = parser.parse()
        if parser.peek():
            raise ValueError("Unexpected SQL type suffix")
        return replace(result, raw=raw)
    except (ValueError, IndexError, RecursionError):
        return UnknownType(raw=raw)
