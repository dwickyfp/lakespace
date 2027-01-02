from dataclasses import dataclass

from app.sql_frontend.binding.types import LogicalType


@dataclass(frozen=True, slots=True)
class TableName:
    table: str
    database: str | None = None
    schema: str = "default"
    catalog: str = "default_catalog"


@dataclass(frozen=True, slots=True)
class BoundColumn:
    name: str
    data_type: str
    ordinal: int
    nullable: bool | None
    default: str | None = None
    generated_expression: str | None = None
    #: The dataset contract's type, from the column's Arrow type; ``None`` when
    #: datasets do not take the type or the column was not read from Arrow.
    logical: LogicalType | None = None
    auto_increment: bool | None = None
    key_column: bool | None = None
    hidden: bool | None = None
    partition_column: bool | None = None
    #: The ``DEFAULT`` clause as SQL (``'abc'``, ``CURRENT_TIMESTAMP``, ``(uuid())``),
    #: from the table definition; ``None`` when the definition gives none.
    default_sql: str | None = None


@dataclass(frozen=True, slots=True)
class BoundTable:
    name: TableName
    table_type: str
    columns: tuple[BoundColumn, ...] = ()
    key_type: str | None = None
    primary_key_columns: tuple[str, ...] = ()
    partition_sql: str | None = None
    partition_columns: tuple[str, ...] | None = None
    schema_version: str | None = None
    physical_id: str | None = None
