
import pytest

from app.sql_frontend.binding.types import parse_sql_type


@pytest.mark.parametrize(
    "raw,kind",
    [
        ("decimal128(38,9)", "DECIMAL"),
        ("varchar(64)", "VARCHAR"),
        ("ARRAY<MAP<VARCHAR(8),STRUCT<a:INT,b:ARRAY<DECIMAL(12,3)>>>>", "ARRAY"),
        ("futurevector(8)", "UNKNOWN"),
        ("decimal(2,4)", "UNKNOWN"),
    ],
)
def test_nested_types_keep_raw_engine_type(raw, kind):
    typ = parse_sql_type(raw)
    assert typ.kind == kind and typ.raw == raw
