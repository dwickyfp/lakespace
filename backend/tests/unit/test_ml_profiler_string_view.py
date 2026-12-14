"""The feature profiler treats every Arrow string type as categorical."""

import pyarrow as pa

from app.modules.ml_engine.preprocessing.profiler import profile_table


def test_string_view_columns_are_categorical() -> None:
    table = pa.table(
        {
            "plain": pa.array(["a", "b", "a"], pa.string()),
            "view": pa.array(["a", "b", "a"], pa.string_view()),
        }
    )
    profiles = {p.name: p for p in profile_table(table, ["plain", "view"])}
    assert profiles["plain"].kind == "categorical"
    assert profiles["view"].kind == "categorical"
    assert profiles["view"].unique_values == 2
