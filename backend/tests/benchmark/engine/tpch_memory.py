"""Join a mixed load to its local Flight audit. Export only bounded counters."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

OPERATORS = {"aggregate", "hash_join", "sort", "sort_merge", "repartition", "scan", "other"}
STAGES = {"aggregate_spill_sort", "merge_batch", "reservation", "unknown"}
COUNTERS = ("attempts", "requested_bytes", "refusals", "refused_bytes", "held_bytes", "peak_bytes")
SPILLS = ("spill_count", "spilled_bytes", "spilled_rows")
SAMPLES = (
    "additional_bytes",
    "reservation_bytes",
    "query_held_bytes",
    "pool_sample_bytes",
    "elapsed_us",
)


def counts(values: dict[str, Any], keys: tuple[str, ...]) -> dict[str, int]:
    if any(type(values.get(k)) is not int or values[k] < 0 for k in keys):
        raise ValueError("invalid memory counter")
    return {k: values[k] for k in keys}


def snapshot(data: dict[str, Any]) -> dict[str, Any]:
    """Do not copy arbitrary nested fields from the private audit into a receipt."""
    result: dict[str, Any] = counts(data, ("held_bytes", "peak_bytes"))
    operators = {}
    for name, op in data["operators"].items():
        if name not in OPERATORS:
            raise ValueError("unexpected memory consumer")
        metrics = counts(op, COUNTERS)
        metrics.update(counts(op, tuple(k for k in SPILLS if op[k] is not None)))
        operators[name] = metrics
    result["operators"] = operators
    failure = data["failure"]
    if failure is not None:
        if failure["stage"] not in STAGES:
            raise ValueError("unexpected memory stage")
        result["stage"] = failure["stage"]
        denied = failure["reservation"]
        if denied is not None:
            if denied["operator"] not in operators or type(denied["can_spill"]) is not bool:
                raise ValueError("invalid refused reservation")
            result["reservation"] = counts(denied, SAMPLES) | {
                "operator": denied["operator"],
                "can_spill": denied["can_spill"],
            }
    return result


def _expected(rows: list[dict[str, Any]]) -> dict[str, int]:
    expected = {}
    for i, row in enumerate(rows):
        if row["status"] == "client_at_capacity":
            continue
        key = row.get("query_id")
        if not key or key in expected:
            raise ValueError("missing or repeated statement ID")
        expected[key] = i
    return expected


def _audit(
    log: Path, offset: int, expected: dict[str, int]
) -> Iterator[tuple[int, dict[str, Any]]]:
    with log.open("rb") as source:
        source.seek(offset)
        prefix = b"lakespace-gateway audit: "
        for line in source:
            if not line.startswith(prefix):
                continue
            item = json.loads(line[len(prefix) :])
            key = item.get("query_id")
            if key not in expected:
                continue
            yield expected[key], item


REFUSALS = frozenset(("queue_timeout", "queue_full"))


def _admission(row: dict[str, Any], item: dict[str, Any], classified: bool) -> dict[str, Any]:
    refused = row.get("reason") in REFUSALS
    if refused != (item["event"] == "statement_admission"):
        raise ValueError("unexpected or duplicate admission event")
    if refused and row["reason"] != item.get("reason"):
        raise ValueError("inconsistent admission refusal")
    if refused and (item.get("outcome") != "error" or item.get("code") != row["status"]):
        raise ValueError("inconsistent admission outcome")
    label = item.get("admission_class")
    if label is None and not classified:
        label = "fifo"
    elif label not in ("interactive", "analytical", "heavy"):
        raise ValueError("missing or unknown admission class")
    timing = counts(item, ("admission_us",))
    if not refused:
        timing.update(counts(item, ("prepare_after_admission_us", "duration_ms")))
        for key in (
            "first_poll_us",
            "first_batch_us",
            "max_poll_us",
            "poll_count",
            "execution_partitions",
        ):
            if item.get(key) is not None:
                timing.update(counts(item, (key,)))
    receipt = {"admission_class": label, **timing}
    if refused:
        receipt["reason"] = row["reason"]
    return receipt


def _write(path: Path, records: dict[int, dict[str, Any]]) -> None:
    with path.open("x") as dst:
        for index in sorted(records):
            # Zero-based line index in requests.jsonl. Identities stay in the private log.
            dst.write(json.dumps({"request": index, **records[index]}) + "\n")


def diagnostics(
    log: Path,
    offset: int,
    rows: list[dict[str, Any]],
    *,
    admission_out: Path | None = None,
    memory_out: Path | None = None,
    classified: bool = False,
) -> tuple[dict[int, str], int]:
    """Read each event once and validate the requested outputs before publishing either."""
    expected = _expected(rows)
    decisions: dict[int, dict[str, Any]] = {}
    memory: dict[int, dict[str, Any]] = {}
    prepared: set[int] = set()
    for i, item in _audit(log, offset, expected):
        row = rows[i]
        event = item["event"]
        if event == "statement" and memory_out is not None:
            if i in prepared:
                raise ValueError("duplicate preparation event")
            prepared.add(i)
            if item["outcome"] == "error" and row.get("phase") == "submit":
                if item.get("code") != row["status"]:
                    raise ValueError("unexpected preparation failure")
                if row.get("reason") in REFUSALS:
                    memory[i] = {"admission_refusal": True}
                else:
                    memory[i] = snapshot(item["memory"])
            elif item["outcome"] != "ok":
                raise ValueError("unexpected preparation outcome")
        if event == "statement_stream":
            if memory_out is not None and (i not in prepared or i in memory):
                raise ValueError("unpaired stream outcome")
            if row["status"] == "match":
                if item.get("outcome") != "ok":
                    raise ValueError("unexpected stream failure")
            elif memory_out is not None and (
                item.get("code") != row["status"] or item.get("reason") != row.get("reason")
            ):
                raise ValueError("inconsistent stream failure")
            if memory_out is not None:
                memory[i] = snapshot(item["memory"])
        if admission_out is not None and event in ("statement_stream", "statement_admission"):
            if i in decisions:
                raise ValueError("duplicate admission event")
            decisions[i] = _admission(row, item, classified)
    if memory_out is not None and len(memory) != len(expected):
        raise ValueError("incomplete memory diagnostics")
    if admission_out is not None:
        for i in expected.values():
            # Preparation errors after admission can end before a stream exists.
            row = rows[i]
            if i not in decisions and (
                row["status"] == "match"
                or row.get("phase") != "submit"
                or row.get("reason") in REFUSALS
            ):
                raise ValueError("incomplete admission diagnostics")
        _write(admission_out, decisions)
    if memory_out is not None:
        _write(memory_out, memory)
    return {i: record["admission_class"] for i, record in decisions.items()}, len(memory)


def admissions(
    log: Path, offset: int, rows: list[dict[str, Any]], out: Path, classified: bool
) -> dict[int, str]:
    """Extract only admission decisions from a saved phase."""
    by_class, _ = diagnostics(log, offset, rows, admission_out=out, classified=classified)
    return by_class


def receipts(log: Path, offset: int, rows: list[dict[str, Any]], out: Path) -> int:
    """Extract only memory receipts from a saved phase."""
    _, count = diagnostics(log, offset, rows, memory_out=out)
    return count
