"""The dataset contract's type of an engine column, read from its Arrow type.

The gateway describes every column as an Arrow field, a table's through its
catalog schema and a query's through the schema stream of its dataset-query
answer, so the app never reads a SQL type name back.
"""

from __future__ import annotations

from typing import Literal

import pyarrow as pa

#: The dataset contract's field types. ``geometry`` is saved with some datasets
#: but no engine column reads as it yet.
LogicalType = Literal[
    "integer", "decimal", "float", "string", "boolean", "date", "timestamp", "geometry"
]


def logical_type(kind: pa.DataType) -> LogicalType | None:
    """The dataset type of an Arrow type, or ``None`` when datasets do not take it."""
    if pa.types.is_signed_integer(kind):
        return "integer"
    if pa.types.is_decimal128(kind):
        return "decimal"
    if pa.types.is_float32(kind) or pa.types.is_float64(kind):
        return "float"
    if pa.types.is_string(kind) or pa.types.is_large_string(kind) or pa.types.is_string_view(kind):
        return "string"
    if pa.types.is_boolean(kind):
        return "boolean"
    if pa.types.is_date32(kind):
        return "date"
    if pa.types.is_timestamp(kind):
        return "timestamp"
    return None
