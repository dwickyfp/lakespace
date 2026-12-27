"""Resolve the pinned TPC-H SELECTs without rewriting their expressions or aliases."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator
from typing import Any

# DuckDB 19864453f7, q01.sql through q22.sql concatenated in order.
SOURCE = "88415ecb315ae9a9bacc467c7491a92c58cdc72cb7120ed32d34bfcb9ac3d2b1"
SHARED = ("region", "nation", "supplier", "customer", "part", "partsupp", "orders")
TABLES = (*SHARED, "lineitem")


def validate_source(queries: list[str]) -> None:
    if len(queries) != 22 or hashlib.sha256("".join(queries).encode()).hexdigest() != SOURCE:
        raise ValueError("unexpected DuckDB TPC-H templates")


def nodes(value: Any) -> Iterator[dict]:
    if isinstance(value, list):
        for item in value:
            yield from nodes(item)
    elif isinstance(value, dict):
        yield value
        for item in value.values():
            yield from nodes(item)


def qualify(con: Any, sql: str, shared: str, fact: str) -> tuple[str, list[str]]:
    """Only the pinned Q15 top-level revenue CTE is needed. Reject shadowing."""
    for schema in (shared, fact):
        parts = schema.split(".")
        if len(parts) != 2 or not all(p.isascii() and p.isidentifier() for p in parts):
            raise ValueError("invalid layout namespace")
    if shared.split(".")[0] != fact.split(".")[0]:
        raise ValueError("unexpected database")

    def parse(text: str) -> dict:
        raw = con.execute("SELECT json_serialize_sql(?::VARCHAR)", [text]).fetchone()[0]
        tree = json.loads(raw)
        if tree["error"] or len(tree["statements"]) != 1:
            raise ValueError("expected one SELECT")
        root = tree["statements"][0]["node"]
        if root["type"] != "SELECT_NODE":
            raise ValueError("unsupported layout statement")
        return root

    root = parse(sql)
    ctes = root["cte_map"]["map"]
    if ctes and [c["key"] for c in ctes] != ["revenue"]:
        raise ValueError("unsupported CTE or base table shadow")
    definition = {id(n) for n in nodes(ctes)}
    refs = {}
    allowed = {"SELECT_NODE", "JOIN", "SUBQUERY", "BASE_TABLE", "EMPTY"}
    for node in nodes(root):
        if node is not root and node.get("cte_map", {}).get("map"):
            raise ValueError("nested CTE")
        kind = node.get("type")
        if "sample" in node and kind not in allowed:
            raise ValueError("unsupported relation")
        if kind != "BASE_TABLE":
            continue
        name = node["table_name"]
        if node["schema_name"] or node["catalog_name"] or node["sample"] is not None:
            raise ValueError("unexpected qualified or sampled table")
        if name == "revenue" and ctes and id(node) not in definition:
            continue
        pos = node["query_location"]
        if name not in TABLES or pos in refs or not sql.startswith(name, pos):
            raise ValueError("ambiguous or unknown table")
        namespace = fact if name == "lineitem" else shared
        refs[pos] = (namespace, name)
        node["catalog_name"], node["schema_name"] = namespace.split(".")
    if not refs:
        raise ValueError("no benchmark relations")
    # Insert at parser byte offsets only. The pinned templates are ASCII.
    if not sql.isascii():
        raise ValueError("unexpected non-ASCII template")
    for pos in sorted(refs, reverse=True):
        sql = sql[:pos] + refs[pos][0] + "." + sql[pos:]
    actual = parse(sql)
    for tree in (root, actual):
        for node in nodes(tree):
            node.pop("query_location", None)
    if actual != root:
        raise ValueError("qualified query changed beyond table identity")
    return sql, [refs[pos][1] for pos in sorted(refs)]


def physical(side: str) -> tuple[str, ...]:
    return {"order": TABLES, "date": ("lineitem",)}[side]


def resolve(
    con: Any, queries: list[str], schemas: dict[str, str],
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    validate_source(queries)
    if set(schemas) != {"order", "date"} or schemas["order"].lower() == schemas["date"].lower():
        raise ValueError("expected distinct layout schemas")
    result: dict[str, list[str]] = {"order": [], "date": []}
    inventory: dict[str, list[str]] = {}
    for number, sql in enumerate(queries, 1):
        if number == 18:
            # Flight otherwise derives the column name from each physical schema.
            # Keep DuckDB's canonical label and leave the nested HAVING sum alone.
            projection = "sum(l_quantity)\nFROM"
            if sql.count(projection) != 1:
                raise ValueError("unexpected Q18 projection")
            sql = sql.replace(projection, 'sum(l_quantity) AS "sum(l_quantity)"\nFROM')
        for side, schema in schemas.items():
            mapped, names = qualify(con, sql, schemas["order"], schema)
            if names != inventory.setdefault(f"Q{number}", names):
                raise ValueError("layout relation inventory mismatch")
            result[side].append(mapped)
    return result, inventory
