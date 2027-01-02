import pyarrow as pa
import pytest

from app.sql_frontend.binding.types import logical_type


@pytest.mark.parametrize("kind,logical", [
    (pa.int8(), "integer"), (pa.int16(), "integer"), (pa.int32(), "integer"),
    (pa.int64(), "integer"), (pa.decimal128(38, 9), "decimal"), (pa.float32(), "float"),
    (pa.float64(), "float"), (pa.string(), "string"), (pa.large_string(), "string"),
    (pa.string_view(), "string"), (pa.bool_(), "boolean"), (pa.date32(), "date"),
    (pa.timestamp("us"), "timestamp"), (pa.timestamp("ns", "UTC"), "timestamp"),
])
def test_engine_columns_read_as_dataset_types(kind, logical):
    assert logical_type(kind) == logical


@pytest.mark.parametrize("kind", [
    pa.uint64(), pa.decimal256(40, 2), pa.float16(), pa.binary(), pa.date64(),
    pa.time64("us"), pa.list_(pa.int32()), pa.struct([("a", pa.int32())]),
    pa.map_(pa.string(), pa.int32()),
])
def test_types_datasets_do_not_take_read_as_none(kind):
    assert logical_type(kind) is None
