#!/usr/bin/env python3
"""Rename the StarRocks-era identifiers the LakeSpace app still carries.

StarRocks is no longer the engine; it remains only as the Add catalog
StarRocks connector (``backend/app/modules/catalog/sources/starrocks.py``),
which this script does not touch. Repeatable and idempotent: run it from the
repository root on any branch, before or after merging the commit that
introduced it, to apply the same renames to the branch's own changes:

    python3 scripts/rebrand/w5-starrocks-identifiers.py

What it renames, in the backend, its tests and scripts, and the frontend:

* ``StarRocksError`` -> ``EngineQueryError`` (the engine query exception;
  its API error type was already ``EngineError``, which stays).
* ``starrocks_query_id`` -> ``engine_query_id`` (the task run's engine query
  id: the PostgreSQL column, migration 0142, and the API field).
* ``StarRocksNativeConnector`` -> ``InternalCatalogConnector``.
* ``STARROCKS_PROPERTIES`` -> ``RETIRED_PIPE_PROPERTIES``.

What stays: applied migrations, the metadata import contract's source column
names (``name``; its ``target`` follows the column), and history (docs
reports, specs, research).
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

RENAMES = (
    (re.compile(r"\bStarRocksError\b"), "EngineQueryError"),
    (re.compile(r"\bstarrocks_query_id\b"), "engine_query_id"),
    (re.compile(r"\bStarRocksNativeConnector\b"), "InternalCatalogConnector"),
    (re.compile(r"\bSTARROCKS_PROPERTIES\b"), "RETIRED_PIPE_PROPERTIES"),
)
AREAS = ("backend/app", "backend/tests", "backend/scripts", "frontend/src")
SKIP = ("backend/app/modules/catalog/sources/starrocks.py",)
CONTRACT = Path("backend/metadata_import/contract.json")


def main() -> None:
    if not Path(".git").exists():
        raise SystemExit("run from the repository root")
    files = subprocess.run(
        ["git", "ls-files", "--", *AREAS], check=True, capture_output=True, text=True
    ).stdout.split()
    changed = 0
    for name in files:
        if name in SKIP or not name.endswith((".py", ".ts", ".tsx", ".md", ".json", ".sql")):
            continue
        path = Path(name)
        if not path.exists():
            continue
        text = path.read_text()
        new = text
        for pattern, replacement in RENAMES:
            new = pattern.sub(replacement, new)
        if new != text:
            path.write_text(new)
            changed += 1
    # The import contract reads the source column by its old name and writes
    # the renamed PostgreSQL column.
    text = CONTRACT.read_text()
    new = text.replace('"target": "starrocks_query_id"', '"target": "engine_query_id"')
    if new != text:
        CONTRACT.write_text(new)
        changed += 1
    print(f"{changed} files changed")


if __name__ == "__main__":
    main()
