#!/usr/bin/env python3
"""Single-engine guard: LakeSpace has one engine, the Rust engine in ``engine/``.

Query planning, SQL parsing, rewriting and generation, semantic compilation,
type coercion, governance (privileges, row filters, masks), plan and result
caching and catalog resolution live in the engine's crates. The app and the
frontend are clients: they build requests and show answers. See "One engine"
in docs/rules/architecture.md (ARC-001 to ARC-005).

The guard fails on the obvious ways a second engine starts:

* **Engine libraries in the app.** A SQL parser, planner or embedded engine in
  the app's or frontend's dependencies (``sqlglot``, ``duckdb``,
  ``node-sql-parser``, ...).
* **Java.** Java sources, builds and runtimes outside the listed test oracles
  and client probes; no image installs a JVM.
* **Skipped CI.** A commit whose message asks CI to skip it, in a pull request
  or among the commits a push to ``main`` brings.
* **New compilers and planners outside the engine.** A Python or TypeScript
  class or function whose name says it compiles, plans, parses, rewrites or
  transpiles SQL. Those that exist today are counted per file in the baseline,
  which may only go down; a new one fails unless the allowlist gives the
  reason it is not a second engine (a UI layout parser, say).
* **Switches.** Configuration keys named as a feature switch (``enable_*``,
  ``*_enabled``, ``experimental_*``, ``*_opt_in``) in the engine's, the app's
  and the deployment's configuration. Features are active by default; the
  count may only go down.

Usage:
  single_engine_guard.py [--base <rev>] [--commits <range>]
  single_engine_guard.py --update    write today's counts as the baseline
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import tomllib
from collections import Counter
from pathlib import Path

CONFIG = Path(".github/single-engine-guard")
BASELINE = CONFIG / "baseline.json"
ALLOWLIST = CONFIG / "allowlist.toml"

#: Packages that parse, plan or run SQL. The engine owns all of that.
PYTHON_ENGINES = {
    "sqlglot", "sqlparse", "mo-sql-parsing", "pglast", "duckdb", "datafusion", "polars",
    "pyiceberg", "pyspark", "ibis-framework", "sqlfluff", "chdb",
}
NODE_ENGINES = {
    "node-sql-parser", "pgsql-ast-parser", "sql-parser-cst", "@duckdb/duckdb-wasm",
    "alasql", "sql.js", "@electric-sql/pglite",
}
SKIP_CI = re.compile(r"\[(skip ci|ci skip|no ci|skip actions|actions skip)\]|\*\*\*NO_CI\*\*\*",
                     re.IGNORECASE)
JAVA_FILE = re.compile(r"(\.java|\.kt|\.scala|\.jar|/pom\.xml|/build\.gradle(\.kts)?)$")
JVM_IMAGE = re.compile(r"openjdk|temurin|corretto|default-jdk|default-jre|\bjre\b|\bjdk\b",
                       re.IGNORECASE)
SECOND_ENGINE = re.compile(
    r"^\s*(?:export\s+)?(?:class\s+\w*(?:Compiler|Planner|Parser|Rewriter|Optimizer|Transpiler)\b"
    r"|(?:async\s+)?(?:def|function)\s+\w*(?:compile|rewrite|transpile|plan|parse)_?sql\w*\s*\()",
    re.IGNORECASE,
)
SWITCH = re.compile(
    r"\b(?:enable_\w+|\w+_enabled|experimental_\w+|\w+_opt_in)\b\s*[:=]", re.IGNORECASE
)
SWITCH_FILES = ("engine/crates/", "backend/app/core/config.py", "deploy/", "docker/")
CODE_AREAS = ("backend/app/", "frontend/src/")


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def tracked() -> list[str]:
    return git("ls-files").splitlines()


def allowlist() -> dict:
    return tomllib.loads(ALLOWLIST.read_text()) if ALLOWLIST.exists() else {}


def dependency_problems() -> list[str]:
    problems = []
    project = tomllib.loads(Path("backend/pyproject.toml").read_text())
    deps = list(project.get("project", {}).get("dependencies", []))
    for group in project.get("project", {}).get("optional-dependencies", {}).values():
        deps.extend(group)
    for dep in deps:
        name = re.split(r"[\s\[<>=!~;]", dep, maxsplit=1)[0].lower()
        if name in PYTHON_ENGINES:
            problems.append(f"backend/pyproject.toml depends on {name}: the engine owns SQL")
    package = json.loads(Path("frontend/package.json").read_text())
    for section in ("dependencies", "devDependencies", "optionalDependencies"):
        for name in package.get(section, {}):
            if name in NODE_ENGINES:
                problems.append(f"frontend/package.json depends on {name}: the engine owns SQL")
    return problems


def java_problems(paths: list[str], allowed: list[str]) -> list[str]:
    problems = []
    for path in paths:
        if JAVA_FILE.search("/" + path) and not any(path.startswith(a) for a in allowed):
            problems.append(f"{path}: Java belongs only to the listed test oracles")
    for path in paths:
        name = Path(path).name
        if "Dockerfile" in name or name.endswith(".Dockerfile"):
            for number, line in enumerate(Path(path).read_text(errors="ignore").splitlines(), 1):
                if JVM_IMAGE.search(line) and not line.lstrip().startswith("#"):
                    problems.append(f"{path}:{number}: an image installs a JVM")
    return problems


def skip_problems(commits: str | None) -> list[str]:
    if not commits:
        return []
    problems = []
    for line in git("log", "--format=%H %s%n%b%x00", commits).split("\x00"):
        text = line.strip()
        if text and SKIP_CI.search(text):
            problems.append(f"commit {text[:12]} asks CI to skip it; every commit on main runs CI")
    return problems


def counts(paths: list[str], allowed: set[str]) -> dict[str, dict[str, int]]:
    engines: Counter[str] = Counter()
    switches: Counter[str] = Counter()
    for path in paths:
        code = path.startswith(CODE_AREAS) and path.endswith((".py", ".ts", ".tsx"))
        config = path.startswith(SWITCH_FILES) and path.endswith(
            (".rs", ".py", ".yaml", ".yml", ".toml", ".json", ".env", "Dockerfile"))
        if not (code or config) or "/tests/" in path or path.endswith((".test.ts", ".test.tsx")):
            continue
        try:
            lines = Path(path).read_text(errors="ignore").splitlines()
        except OSError:
            continue
        for line in lines:
            if code and SECOND_ENGINE.search(line):
                name = SECOND_ENGINE.search(line).group(0).strip()
                if f"{path}::{name}" not in allowed:
                    engines[path] += 1
            if config and SWITCH.search(line) and "single-engine: keep" not in line:
                switches[path] += 1
    return {"second_engine": dict(sorted(engines.items())),
            "switches": dict(sorted(switches.items()))}


def ratchet(current: dict, baseline: dict) -> list[str]:
    problems = []
    for kind, why in (
        ("second_engine", "a new SQL compiler, planner or parser outside the engine"),
        ("switches", "a new feature switch; features are active by default"),
    ):
        base = baseline.get(kind, {})
        for path, count in current.get(kind, {}).items():
            if count > base.get(path, 0):
                problems.append(f"{path}: {why} ({count} > baseline {base.get(path, 0)})")
    return problems


def base_baseline(base: str | None) -> dict:
    if not base:
        return {}
    try:
        return json.loads(git("show", f"{base}:{BASELINE}"))
    except (subprocess.CalledProcessError, ValueError):
        return {}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--base", help="base revision whose baseline caps this one")
    parser.add_argument("--commits", help="commit range whose messages are checked")
    parser.add_argument("--update", action="store_true", help="write the baseline")
    args = parser.parse_args()
    paths = tracked()
    allowed = allowlist()
    current = counts(paths, {entry["item"] for entry in allowed.get("second_engine", [])})
    if args.update:
        BASELINE.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n")
        print(f"wrote {BASELINE}")
        return 0
    baseline = json.loads(BASELINE.read_text())
    capped = base_baseline(args.base)
    for kind in ("second_engine", "switches"):
        if kind in capped:
            baseline[kind] = {path: min(count, capped[kind].get(path, 0))
                              for path, count in baseline.get(kind, {}).items()}
    problems = [
        *dependency_problems(),
        *java_problems(paths, [entry["path"] for entry in allowed.get("java", [])]),
        *skip_problems(args.commits),
        *ratchet(current, baseline),
    ]
    for problem in problems:
        print(f"::error::{problem}")
    if problems:
        print("See ARC-001 to ARC-005 in docs/rules/architecture.md; the allowlist is "
              f"{ALLOWLIST} and the baseline {BASELINE}.")
        return 1
    print("One engine: no second SQL engine, no Java runtime, no skipped CI, no new switches.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
