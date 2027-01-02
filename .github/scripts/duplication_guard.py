#!/usr/bin/env python3
"""Duplication guard: one implementation per concept (docs/rules/one-source.md).

It finds two cheap signs of code duality and fails when either grows:

* **Copied functions.** A Python function in ``backend/app/`` whose body (at
  least ``MIN_STATEMENTS`` statements, docstring and name ignored) is identical
  to a function in another file. The copy belongs in one shared owner.
* **Repeated value lists.** The same set of at least ``MIN_VALUES`` string
  literals written as a list, tuple, set or ``Literal[...]`` in Python, or as
  an array in TypeScript, in more than one file of ``backend/app/`` and
  ``frontend/src/``. A shared enum or vocabulary is generated from one source.
  Generated files (a ``generated`` / ``DO NOT EDIT`` mark in their first lines)
  and tests are not counted.

Each duplicate group is keyed by a hash of its content. The groups that exist
today are in the baseline with the number of files they span; a new group, or
an existing group in more files, fails. The baseline may only go down. An
allowlist entry with a reason exempts one group.

Usage:
  duplication_guard.py [--base <rev>]
  duplication_guard.py --update    write today's groups as the baseline
  duplication_guard.py --list      print every group
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import re
import subprocess
import sys
import tomllib
from collections import defaultdict
from pathlib import Path

CONFIG = Path(".github/duplication-guard")
BASELINE = CONFIG / "baseline.json"
ALLOWLIST = CONFIG / "allowlist.toml"
MIN_STATEMENTS = 6
MIN_VALUES = 5
PY_AREAS = ("backend/app/",)
TS_AREAS = ("frontend/src/",)
GENERATED = re.compile(r"generated|do not edit", re.IGNORECASE)
TS_STRING = r"(?:'[^'\\\n]*'|\"[^\"\\\n]*\")"
TS_ARRAY = re.compile(rf"\[\s*((?:{TS_STRING}\s*,\s*){{{MIN_VALUES - 1},}}{TS_STRING}\s*,?)\s*\]")
TS_VALUE = re.compile(r"'([^'\\\n]*)'|\"([^\"\\\n]*)\"")


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def tracked() -> list[str]:
    return git("ls-files").splitlines()


def is_test(path: str) -> bool:
    name = Path(path).name
    return ("/tests/" in path or "/__tests__/" in path or name.startswith("test_")
            or re.search(r"\.(test|spec|perf\.test)\.tsx?$", name) is not None)


def is_generated(text: str) -> bool:
    return any(GENERATED.search(line) for line in text.splitlines()[:5])


def shape(node: object) -> str:
    """A serialization of an AST node that is the same on every Python 3.11+.

    ``ast.dump`` changed its output in 3.13, so it cannot key a baseline that
    developers and CI compute on different versions.
    """
    if isinstance(node, ast.AST):
        parts = []
        for name in node._fields:
            if name in ("ctx", "type_comment", "type_params"):
                continue
            parts.append(f"{name}={shape(getattr(node, name, None))}")
        return f"{type(node).__name__}({','.join(parts)})"
    if isinstance(node, list):
        return "[" + ",".join(shape(item) for item in node) + "]"
    return repr(node)


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def function_body(node: ast.FunctionDef | ast.AsyncFunctionDef) -> list[ast.stmt]:
    body = list(node.body)
    if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
            and isinstance(body[0].value.value, str):
        body = body[1:]
    return body


def statements(body: list[ast.stmt]) -> int:
    return sum(1 for stmt in body for sub in ast.walk(stmt) if isinstance(sub, ast.stmt))


def python_groups(path: str, text: str, functions: dict, values: dict) -> None:
    try:
        tree = ast.parse(text)
    except SyntaxError:
        return
    skip: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id == "__all__" for t in targets) and node.value:
                skip.add(id(node.value))
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            body = function_body(node)
            if statements(body) >= MIN_STATEMENTS:
                key = "fn:" + digest(shape(node.args) + shape(node.returns) + shape(body))
                functions[key].add(f"{path}::{node.name}")
        elif isinstance(node, (ast.List, ast.Tuple, ast.Set)) and id(node) not in skip:
            items = node.elts
            if len(items) >= MIN_VALUES and all(
                    isinstance(e, ast.Constant) and isinstance(e.value, str) for e in items):
                vocab = tuple(sorted({e.value for e in items}))
                if len(vocab) >= MIN_VALUES:
                    values["values:" + digest("\x00".join(vocab))].append((path, vocab))


def typescript_groups(path: str, text: str, values: dict) -> None:
    for match in TS_ARRAY.finditer(text):
        vocab = tuple(sorted({a or b for a, b in TS_VALUE.findall(match.group(1))}))
        if len(vocab) >= MIN_VALUES:
            values["values:" + digest("\x00".join(vocab))].append((path, vocab))


def scan(paths: list[str]) -> dict[str, dict]:
    functions: dict[str, set[str]] = defaultdict(set)
    values: dict[str, list] = defaultdict(list)
    for path in paths:
        py = path.startswith(PY_AREAS) and path.endswith(".py")
        ts = path.startswith(TS_AREAS) and path.endswith((".ts", ".tsx"))
        if not (py or ts) or is_test(path):
            continue
        try:
            text = Path(path).read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        if is_generated(text):
            continue
        if py:
            python_groups(path, text, functions, values)
        else:
            typescript_groups(path, text, values)
    groups: dict[str, dict] = {}
    for key, members in functions.items():
        files = sorted({m.split("::", 1)[0] for m in members})
        if len(files) > 1:
            groups[key] = {"files": len(files), "members": sorted(members)}
    for key, found in values.items():
        files = sorted({path for path, _ in found})
        if len(files) > 1:
            vocab = list(found[0][1])
            groups[key] = {"files": len(files), "members": files,
                           "values": vocab[:8] + (["..."] if len(vocab) > 8 else [])}
    return dict(sorted(groups.items()))


def ratchet(current: dict, baseline: dict, allowed: set[str]) -> list[str]:
    problems = []
    for key, group in current.items():
        if key in allowed:
            continue
        cap = baseline.get(key, {}).get("files", 0)
        if group["files"] > cap:
            what = ("a function copied into another file" if key.startswith("fn:")
                    else "a list of values written again in another file")
            problems.append(f"{key}: {what} ({group['files']} files > baseline {cap}): "
                            + ", ".join(group["members"]))
    return problems


def base_baseline(base: str | None) -> dict | None:
    if not base:
        return None
    try:
        return json.loads(git("show", f"{base}:{BASELINE}"))
    except (subprocess.CalledProcessError, ValueError):
        return None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base", help="base revision whose baseline caps this one")
    parser.add_argument("--update", action="store_true", help="write the baseline")
    parser.add_argument("--list", action="store_true", help="print every duplicate group")
    args = parser.parse_args(argv)
    current = scan(tracked())
    if args.list:
        for key, group in current.items():
            print(key, group["files"], group.get("values", ""), *group["members"], sep="\n  ")
    if args.update:
        CONFIG.mkdir(parents=True, exist_ok=True)
        BASELINE.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
        print(f"wrote {BASELINE}: {len(current)} groups")
        return 0
    baseline = json.loads(BASELINE.read_text()) if BASELINE.exists() else {}
    capped = base_baseline(args.base)
    if capped is not None:
        baseline = {key: {"files": min(group["files"], capped.get(key, {}).get("files", 0))}
                    for key, group in baseline.items()}
    allowed = {entry["key"] for entry in (
        tomllib.loads(ALLOWLIST.read_text()).get("group", []) if ALLOWLIST.exists() else [])}
    problems = ratchet(current, baseline, allowed)
    for problem in problems:
        print(f"::error::{problem}")
    if problems:
        print("One implementation per concept (docs/rules/one-source.md): move the shared "
              f"code or values to one owner. Allowlist: {ALLOWLIST}; baseline: {BASELINE}.")
        return 1
    print(f"One source: {len(current)} known duplicate groups, none new or larger.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
