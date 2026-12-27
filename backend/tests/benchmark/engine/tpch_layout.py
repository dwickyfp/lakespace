"""SF5 writer-local ordering experiment. No table rewrite or global sort."""

from __future__ import annotations

import hashlib
import json
import shutil
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from tests.benchmark.engine.oracle import canonical, canonical_value

KEYS = {"order": "l_orderkey", "date": "l_shipdate"}
WIDTH = 200_000  # SF5 has 7.5M orders and sparse order keys, about 50k orders/window.
ROWS = 29_999_795
COUNTERS = ("parquet_reads", "parquet_bytes", "footer_bytes", "rows_decoded",
            "row_groups_planned", "row_groups_pruned", "pages_pruned", "page_rows_pruned",
            "data_cache_hits", "data_cache_misses", "decoded_cache_hits", "decoded_cache_misses")


def dispatched(env: dict[str, str]) -> bool:
    """Only a manual Benchmarks dispatch on this explicit experiment branch."""
    return all(env.get(k) == v for k, v in {
        "GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_WORKFLOW": "Benchmarks",
        "GITHUB_REPOSITORY": "dwickyfp/lakespace", "GITHUB_JOB": "tpch-larger",
        "GITHUB_REF": "refs/heads/bench/sf5-date-layout",
    }.items())


def guard(out: Path, headroom: int = 2_000_000_000) -> dict[str, int]:
    """Admission check on the single Linux runner, including cgroup v2 if limited."""
    free = min(shutil.disk_usage(p).free for p in (out, Path("/"), Path("/tmp")))
    available = int(next(line.split()[1] for line in Path("/proc/meminfo").read_text()
                         .splitlines() if line.startswith("MemAvailable:"))) * 1024
    limit = Path("/sys/fs/cgroup/memory.max")
    if limit.exists() and (cap := limit.read_text().strip()) != "max":
        available = min(available, int(cap) - int(limit.with_name("memory.current").read_text()))
    if free < 9_600_000_000 + headroom or available < 4 * 2**30:
        raise RuntimeError(f"SF5 admission failed: disk={free}, extra={headroom}, RAM={available}")
    return {"disk_free": free, "memory_available": available}


def plan(oracle: Any) -> list[tuple[int, int, int]]:
    rows = oracle.execute(f"""
        SELECT (l_orderkey - 1) // {WIDTH} AS bucket, min(l_orderkey), max(l_orderkey),
               count(*), count(DISTINCT l_orderkey)
        FROM lineitem GROUP BY 1 ORDER BY 1
    """).fetchall()
    if len(rows) != 150 or sum(r[3] for r in rows) != ROWS or sum(r[4] for r in rows) != 7_500_000:
        raise ValueError("unexpected SF5 LINEITEM source")
    windows = []
    for index, (bucket, first, last, count, orders) in enumerate(rows):
        low = index * WIDTH + 1
        if (bucket != index or first != low or last != low + WIDTH - 1
                or orders != 50_000 or not 131_072 < count <= 262_144):
            raise ValueError(f"unexpected SF5 order window {index}")
        windows.append((low, low + WIDTH, count))
    return windows


def source_groups(oracle: Any, path: Path) -> dict[str, int]:
    """Estimate eligible source group visits per arm using order-key min/max."""
    groups = oracle.execute("""
        SELECT stats_min_value::BIGINT, stats_max_value::BIGINT, row_group_num_rows
        FROM parquet_metadata(?) WHERE path_in_schema = 'l_orderkey'
    """, [str(path)]).fetchall()
    visits = sum((hi - 1) // WIDTH - (lo - 1) // WIDTH + 1 for lo, hi, _ in groups)
    if sum(g[2] for g in groups) != ROWS or visits > 4 * len(groups):
        raise ValueError("source too scattered for bounded order-key reads")
    return {"row_groups": len(groups), "eligible_visits_per_arm": visits}


def insert(schema: str, files: str, low: int, high: int) -> str:
    return (f"INSERT INTO {schema}.lineitem SELECT * FROM {files}.lineitem "
            f"WHERE l_orderkey >= {low} AND l_orderkey < {high}")


def sides(number: int, attempt: int) -> tuple[str, str]:
    return ("order", "date") if (number + attempt) % 2 else ("date", "order")


def digest(rows: list[tuple]) -> str:
    # Keep duplicate rows and client scalar types. ORDER BY and LIMIT use the
    # harness's additional contract check, including unconstrained tie order.
    return canonical([], rows, ordered=False).sha256


def delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    result = {key: after[key] - before[key] for key in COUNTERS}
    if min(result.values()) < 0:
        raise ValueError("scan counter reset")
    return result


def identity(location: str, md: dict[str, Any]) -> dict[str, str | None]:
    """Allowlist catalog identity only. Never retain storage config or raw locations."""
    def hashed(value: Any) -> str:
        if value is None or value == "":
            raise ValueError("missing layout identity")
        payload = json.dumps(value, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(payload.encode()).hexdigest()

    if not location:
        raise ValueError("missing metadata location")
    tip = md["current-snapshot-id"]
    snapshot, = [s for s in md["snapshots"] if s["snapshot-id"] == tip]
    schema, = [s for s in md["schemas"] if s["schema-id"] == md["current-schema-id"]]
    stats = [s["statistics-path"] for s in md.get("statistics", []) if s["snapshot-id"] == tip]
    if len(stats) > 1:
        raise ValueError("ambiguous current statistics")
    return {
        "metadata_uri": hashlib.sha256(location.encode()).hexdigest(),
        "uuid": hashed(md["table-uuid"]), "schema": hashed(schema),
        "snapshot": hashed(tip), "sequence": hashed(md["last-sequence-number"]),
        "manifest_list": hashed(snapshot["manifest-list"]),
        "statistics": hashed(stats[0]) if stats else None,
    }


def check_pins(exp: dict[str, Any], phase: str, current: dict[str, Any]) -> None:
    before = exp["pins"]
    if current != before:
        exp["pin_failure"] = {
            "phase": phase,
            "after": current,
            "changed": {
                side: [name for name, pin in arm["identity"].items()
                       if current[side]["identity"][name] != pin
                       or (name == "lineitem" and current[side]["lineitem"] != arm["lineitem"])]
                for side, arm in before.items()
            },
        }
        raise ValueError(f"layout metadata changed during {phase}")


def wait_for_statistics(before: dict, read: Callable[[], dict], timeout: float) -> dict:
    """SetStatistics publishes a fresh Puffin path, even for an already analyzed snapshot."""
    deadline = time.monotonic() + timeout
    if not before:
        raise ValueError("no layout tables")
    published = {}
    while time.monotonic() < deadline:
        current = read()
        stable = len(published) == len(before)
        if current.keys() != before.keys():
            raise ValueError("layout table set changed")
        for table, pin in before.items():
            now = current[table]
            if any(now[k] != pin[k] for k in pin if k not in ("metadata_uri", "statistics")):
                raise ValueError(f"layout identity changed during refresh: {table}")
            if table in published and published[table] != now:
                raise ValueError(f"layout metadata changed after publication: {table}")
            if now["statistics"] and now["statistics"] != pin["statistics"]:
                published[table] = now
        if stable and time.monotonic() < deadline:
            return current
        time.sleep(min(5, max(0, deadline - time.monotonic())))
    raise TimeoutError("layout statistics publication timed out")


def geometry(md: dict[str, Any], side: str, windows: list[tuple[int, int, int]]) -> dict[str, Any]:
    """Require one committed file per INSERT with exactly the planned rows."""
    props = md["properties"]
    schema = next(s for s in md["schemas"] if s["schema-id"] == md["current-schema-id"])
    field = next(f for f in schema["fields"] if f["name"].lower() == KEYS[side])
    if (props["write.parquet.compression-codec"] != "zstd"
            or props["lakespace.cluster-by"] != str(field["id"])):
        raise ValueError(f"{side}: unexpected writer properties")
    snapshots = {s["snapshot-id"]: s for s in md["snapshots"]}
    tip = md["current-snapshot-id"]
    current = snapshots[tip]["summary"]
    sizes = []
    for _, _, count in reversed(windows):
        snapshot = snapshots[tip]
        summary = snapshot["summary"]
        if (summary["operation"] != "append" or int(summary["total-delete-files"]) != 0
                or int(summary["added-data-files"]) != 1 or int(summary["added-records"]) != count
                or int(summary["added-files-size"]) <= 0):
            raise ValueError(f"{side}: unexpected INSERT geometry at snapshot {tip}")
        sizes.append(int(summary["added-files-size"]))
        tip = snapshot.get("parent-snapshot-id")
    if (tip is not None or int(current["total-data-files"]) != len(windows)
            or int(current["total-records"]) != ROWS
            or int(current["total-files-size"]) != sum(sizes)):
        raise ValueError(f"{side}: unexpected LINEITEM history")
    return {"key": KEYS[side], "codec_property": "zstd", "file_bytes": sizes[::-1],
            "snapshot": md["current-snapshot-id"], "total_bytes": sum(sizes)}


def typed_result(rows: list[tuple], schema: list[list[Any]]) -> dict[str, Any]:
    return {"sha256": digest(rows), "rows": len(rows), "schema": schema,
            "raw_examples": [sorted((canonical_value(v) for v in col), key=repr)[:2]
                             for col in zip(*rows, strict=True)],
            "column_sha256": [digest([(v,) for v in col]) for col in zip(*rows, strict=True)],
            "scalar_types": [sorted({type(v).__name__ for v in col})
                             for col in zip(*rows, strict=True)]}


def cross_engine(reference: dict[str, Any], actual: dict[str, Any],
                 verdict: dict[str, str]) -> dict[str, Any]:
    """Explain each attempt after the independent SQL contract has run."""
    reasons = []
    exact = actual["sha256"] == reference["sha256"]
    if verdict["verdict"] != "match":
        reasons.append("contract_mismatch")
    if actual["scalar_types"] != reference["scalar_types"]:
        reasons.append("client_scalar_types")
    if verdict.get("values") == "within_tolerance":
        reasons.append("numeric_within_tolerance")
    if verdict.get("order") in ("ties_reordered", "limit_boundary_tie"):
        reasons.append(verdict["order"])
    if not exact and verdict.get("values") == "exact" and "limit_boundary_tie" not in reasons:
        reasons.append("representation_after_contract_conversion")
    changed = [i + 1 for i, value in enumerate(actual["column_sha256"])
               if i >= len(reference["column_sha256"]) or value != reference["column_sha256"][i]]
    return {"typed_equal_to_duckdb": exact, "contract": verdict, "differences": reasons,
            "changed_typed_columns_1_based": changed}


def accept(first: dict[str, Any] | None, actual: dict[str, Any],
           comparison: dict[str, Any], label: str) -> None:
    """Only cross-engine checks may tolerate a representation change."""
    if comparison["contract"]["verdict"] != "match":
        raise ValueError(f"{label}: DuckDB contract failed")
    if first is not None and first != actual:
        raise ValueError(f"{label}: same-engine typed multiset or schema drift")


def footer_record(meta: Any, file_size: int, side: str) -> dict[str, Any]:
    """Read geometry and order bounds from actual Parquet column chunks."""
    groups, bounds, order_keys = [], [], []
    for i in range(meta.num_row_groups):
        group = meta.row_group(i)
        columns = {group.column(j).path_in_schema.lower(): group.column(j)
                   for j in range(group.num_columns)}
        if len(columns) != 16 or any(c.compression != "ZSTD" for c in columns.values()):
            raise ValueError("LINEITEM footer schema or codec drift")
        groups.append(group.num_rows)
        for key, pairs in (("l_orderkey", order_keys), (KEYS[side], bounds)):
            stats = columns[key].statistics
            if not stats or not stats.has_min_max or stats.null_count != 0:
                raise ValueError("missing LINEITEM key statistics")
            pairs.append((stats.min, stats.max))
    if len(groups) != 2 or bounds[0][1] > bounds[1][0]:
        raise ValueError(f"{side}: wrong row groups or overlapping sort-key ranges")
    return {"groups": groups, "low": min(k[0] for k in order_keys),
            "high": max(k[1] for k in order_keys), "bytes": file_size,
            "bounds": [[str(lo), str(hi)] for lo, hi in bounds]}


def match_files(files: list[dict[str, Any]], windows: list[tuple[int, int, int]],
                sizes: list[int]) -> list[dict[str, Any]]:
    ordered = sorted(files, key=lambda f: f["low"])
    for f, (low, high, count), size in zip(ordered, windows, sizes, strict=True):
        if (f["low"] != low or f["high"] != high - 1 or f["bytes"] != size
                or f["groups"] != [131_072, count - 131_072]):
            raise ValueError(f"unmatched physical geometry at order key {low}")
    return ordered


def complete(out: Path, exp: dict[str, Any]) -> None:
    """Require every expected key exactly once in the durable receipts."""
    def read(name: str) -> list[dict[str, Any]]:
        with (out / name).open() as stream:
            return [json.loads(line) for line in stream]

    loads = read("layout_load.jsonl")
    results = read("layout_results.jsonl")
    if ([(r["side"], r["window"]) for r in loads]
            != [(s, i) for i in range(150) for s in sides(i, 0)]):
        raise ValueError("incomplete INSERT receipts")
    if ([(r["track"], r["query"], r["attempt"]) for r in results]
            != [(f"layout_{s}", f"Q{q}", i) for q in range(1, 23)
             for i in range(5) for s in sides(q, i)]):
        raise ValueError("incomplete paired receipts")
    for side in KEYS:
        if len(exp["footers"][side]) != 150:
            raise ValueError("incomplete footer coverage")
    for q in range(1, 23):
        name = f"Q{q}"
        if len(exp["native"][name]) != 5 or set(exp["warm_p50_ms"][name]) != set(KEYS):
            raise ValueError(f"{name}: incomplete timing or native receipts")
    guard(out)
