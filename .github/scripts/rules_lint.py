"""Lint for the LakeSpace rulebook (docs/rules/) and the agent guides.

The format it enforces is described in docs/rules/README.md. Exit status is 1
when any problem is found. `--summary` also prints the rule count per area and
level.
"""

from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path

RULES_DIR = Path("docs/rules")
LEVELS = ("MUST NOT", "MUST", "SHOULD NOT", "SHOULD")
REQUIRED = ("Level", "Scope", "Rule", "Why", "Check", "Exceptions")
OPTIONAL = ("Source", "Good", "Bad", "Status")
HEADING = re.compile(r"^### (?P<id>(?P<prefix>[A-Z]{2,4})-(?P<num>\d{3})) · (?P<title>\S.*)$")
ANY_RULE_HEADING = re.compile(r"^###\s")
FIELD = re.compile(r"^- \*\*(?P<name>[A-Za-z]+):\*\*\s*(?P<value>.*)$")
AREA_ROW = re.compile(r"^\| `(?P<prefix>[A-Z]{2,4})` \| \[(?P<file>[\w.-]+\.md)\]\([\w.-]+\.md\) \|")
CHECK_REF = re.compile(r"\b(?P<kind>CI|Test|Script) `(?P<target>[^`]+)`")
LINK = re.compile(r"(?<!!)\[[^\]]*\]\((?P<target>[^)\s]+)\)")
JOB = re.compile(r"^  (?P<job>[A-Za-z0-9_-]+):\s*(?:#.*)?$")
MAX_RULE_CHARS = 360
# Guides written by a generator elsewhere; edits there are overwritten.
GENERATED_MARK = "<!-- Copied by source/handoff.py"
# Third-party skill packs may carry their own AGENTS.md; they are not guides.
SKIP_GUIDE_DIRS = (".agents/", "node_modules/", ".git/", "target/")


@dataclass
class Rule:
    id: str
    prefix: str
    num: int
    title: str
    path: Path
    line: int
    fields: dict[str, str] = field(default_factory=dict)

    @property
    def retired(self) -> bool:
        return self.fields.get("Status", "").lower().startswith("retired")

    @property
    def level(self) -> str:
        return self.fields.get("Level", "").strip()


def slug(heading: str) -> str:
    """GitHub's anchor for a heading: lower case, punctuation dropped, spaces to hyphens."""
    text = heading.strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def areas(root: Path, problems: list[str]) -> dict[str, str]:
    readme = root / RULES_DIR / "README.md"
    if not readme.is_file():
        problems.append(f"{readme}: missing")
        return {}
    found: dict[str, str] = {}
    for line in readme.read_text(encoding="utf-8").splitlines():
        m = AREA_ROW.match(line)
        if m:
            if m["prefix"] in found:
                problems.append(f"{readme}: prefix {m['prefix']} listed twice")
            found[m["prefix"]] = m["file"]
    if not found:
        problems.append(f"{readme}: no area table rows found")
    return found


def parse_rules(path: Path, problems: list[str]) -> list[Rule]:
    rules: list[Rule] = []
    current: Rule | None = None
    last_field: str | None = None
    in_fence = False
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if line.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        m = HEADING.match(line)
        if m:
            current = Rule(m["id"], m["prefix"], int(m["num"]), m["title"].strip(), path, n)
            rules.append(current)
            last_field = None
            continue
        if ANY_RULE_HEADING.match(line):
            problems.append(f"{path}:{n}: heading is not `### <PREFIX>-<NNN> · <title>`: {line}")
            current = None
            continue
        if line.startswith("#"):
            current = None
            continue
        if current is None:
            continue
        f = FIELD.match(line)
        if f:
            name = f["name"]
            if name not in REQUIRED + OPTIONAL:
                problems.append(f"{path}:{n}: {current.id}: unknown field {name}")
            elif name in current.fields:
                problems.append(f"{path}:{n}: {current.id}: field {name} given twice")
            current.fields[name] = f["value"].strip()
            last_field = name
        elif last_field and line.startswith("  ") and line.strip():
            current.fields[last_field] += " " + line.strip()
        elif not line.strip():
            last_field = None
    return rules


def ci_jobs(root: Path) -> set[str]:
    jobs: set[str] = set()
    for wf in sorted((root / ".github/workflows").glob("*.y*ml")):
        in_jobs = False
        for line in wf.read_text(encoding="utf-8").splitlines():
            if re.match(r"^jobs:\s*$", line):
                in_jobs = True
                continue
            if in_jobs and re.match(r"^\S", line):
                in_jobs = False
            if in_jobs:
                m = JOB.match(line)
                if m:
                    jobs.add(m["job"])
    return jobs


def scope_exists(root: Path, item: str) -> bool:
    if any(ch in item for ch in "*?["):
        head = re.split(r"[*?\[]", item, maxsplit=1)[0]
        base = root / head if head else root
        if head and not head.endswith("/"):
            base = base.parent
        return base.exists() and any(root.glob(item))
    return (root / item.rstrip("/")).exists()


def check_rule(rule: Rule, root: Path, jobs: set[str], problems: list[str]) -> None:
    where = f"{rule.path}:{rule.line}: {rule.id}"
    for name in REQUIRED:
        if not rule.fields.get(name):
            problems.append(f"{where}: missing field {name}")
    level = rule.level
    if level and level not in LEVELS:
        problems.append(f"{where}: level {level!r} is not one of {', '.join(LEVELS)}")
    # A trailing HTML comment (a rebrand guard `keep` mark) is not part of the sentence.
    text = re.sub(r"\s*<!--.*?-->\s*$", "", rule.fields.get("Rule", ""))
    if text:
        if level in LEVELS and not re.search(rf"\b{level}\b", text):
            problems.append(f"{where}: rule sentence does not contain {level!r}")
        if not text.endswith("."):
            problems.append(f"{where}: rule sentence does not end with a full stop")
        if len(text) > MAX_RULE_CHARS:
            problems.append(f"{where}: rule sentence is {len(text)} characters (max {MAX_RULE_CHARS}); split the rule")
    scope = rule.fields.get("Scope", "")
    if scope and scope != "all":
        items = re.findall(r"`([^`]+)`", scope)
        if not items:
            problems.append(f"{where}: scope must be `all` or backticked paths")
        for item in items:
            if not scope_exists(root, item):
                problems.append(f"{where}: scope path {item} does not exist")
    check = rule.fields.get("Check", "")
    if check:
        refs = list(CHECK_REF.finditer(check))
        if not refs and "Review" not in check:
            problems.append(f"{where}: check names no CI job, Test, Script or Review")
        for ref in refs:
            target = ref["target"]
            if ref["kind"] == "CI":
                if target not in jobs:
                    problems.append(f"{where}: CI job {target} does not exist")
            else:
                path = target.split("::", 1)[0]
                if not scope_exists(root, path):
                    problems.append(f"{where}: {ref['kind'].lower()} {path} does not exist")


def guides(root: Path) -> list[Path]:
    found = []
    for name in ("AGENTS.md", "CLAUDE.md"):
        for path in root.rglob(name):
            rel = path.relative_to(root).as_posix()
            if any(rel.startswith(d) or f"/{d}" in rel for d in SKIP_GUIDE_DIRS):
                continue
            found.append(path)
    return sorted(found)


def check_links(path: Path, root: Path, anchors: dict[Path, set[str]], problems: list[str]) -> None:
    in_fence = False
    for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if line.startswith("```"):
            in_fence = not in_fence
            continue
        if in_fence:
            continue
        for m in LINK.finditer(line):
            target = m["target"]
            if re.match(r"^[a-z][a-z0-9+.-]*:", target) or target.startswith("#"):
                continue
            file_part, _, anchor = target.partition("#")
            dest = (path.parent / file_part).resolve()
            if not dest.exists():
                problems.append(f"{path.relative_to(root)}:{n}: link to missing {target}")
                continue
            known = anchors.get(dest)
            if anchor and known is not None and anchor not in known:
                problems.append(f"{path.relative_to(root)}:{n}: link to missing anchor #{anchor} in {file_part}")


def heading_anchors(path: Path) -> set[str]:
    out = set()
    in_fence = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("```"):
            in_fence = not in_fence
            continue
        if not in_fence and line.startswith("#"):
            out.add(slug(line.lstrip("#")))
    return out


def lint(root: Path) -> tuple[list[str], list[Rule]]:
    root = root.resolve()
    problems: list[str] = []
    area_files = areas(root, problems)
    jobs = ci_jobs(root)
    rules: list[Rule] = []
    rule_dir = root / RULES_DIR
    listed = set(area_files.values())
    for path in sorted(rule_dir.glob("*.md")) if rule_dir.is_dir() else []:
        if path.name != "README.md" and path.name not in listed:
            problems.append(f"{path.relative_to(root)}: not listed in the area table of README.md")
    for prefix, name in area_files.items():
        path = rule_dir / name
        if not path.is_file():
            problems.append(f"{RULES_DIR / name}: listed for {prefix} but missing")
            continue
        file_rules = parse_rules(path, problems)
        if not file_rules:
            problems.append(f"{RULES_DIR / name}: no rules")
        last = 0
        for rule in file_rules:
            rule.path = path.relative_to(root)
            if rule.prefix != prefix:
                problems.append(f"{rule.path}:{rule.line}: {rule.id}: prefix must be {prefix} in {name}")
            if rule.num <= last:
                problems.append(f"{rule.path}:{rule.line}: {rule.id}: IDs must ascend within a file")
            last = rule.num
            check_rule(rule, root, jobs, problems)
        rules.extend(file_rules)

    by_id: dict[str, Rule] = {}
    for rule in rules:
        if rule.id in by_id:
            problems.append(f"{rule.path}:{rule.line}: {rule.id} duplicates {by_id[rule.id].path}:{by_id[rule.id].line}")
        by_id.setdefault(rule.id, rule)

    prefixes = "|".join(sorted(area_files, key=len, reverse=True)) or "(?!x)x"
    ref = re.compile(rf"\b(?:{prefixes})-\d{{3}}\b")
    guide_paths = guides(root)
    scanned = guide_paths + sorted(rule_dir.glob("*.md"))
    for path in scanned:
        rel = path.relative_to(root)
        for n, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if line.startswith("### ") or line.startswith("- **Status:**"):
                continue
            for m in ref.finditer(line):
                target = by_id.get(m.group(0))
                if target is None:
                    problems.append(f"{rel}:{n}: names unknown rule {m.group(0)}")
                elif target.retired:
                    problems.append(f"{rel}:{n}: names retired rule {m.group(0)}")

    for path in guide_paths:
        rel = path.relative_to(root)
        text = path.read_text(encoding="utf-8")
        if path.name == "CLAUDE.md":
            if "@AGENTS.md" not in text:
                problems.append(f"{rel}: must import its AGENTS.md with `@AGENTS.md`")
            if not (path.parent / "AGENTS.md").is_file():
                problems.append(f"{rel}: has no AGENTS.md beside it")
            continue
        if not (path.parent / "CLAUDE.md").is_file():
            problems.append(f"{rel}: has no CLAUDE.md beside it that imports it")
        if GENERATED_MARK in text:
            continue
        if path.parent != root and not ref.search(text):
            problems.append(f"{rel}: names no rule ID; list the rules that apply to this scope")

    anchors = {p.resolve(): heading_anchors(p) for p in rule_dir.glob("*.md")} if rule_dir.is_dir() else {}
    for path in scanned:
        if path.name == "CLAUDE.md" or GENERATED_MARK in path.read_text(encoding="utf-8"):
            continue
        check_links(path, root, anchors, problems)
    return problems, rules


def summary(rules: list[Rule]) -> str:
    by_prefix: dict[str, Counter] = {}
    for rule in rules:
        if rule.retired:
            continue
        by_prefix.setdefault(rule.prefix, Counter())[rule.level] += 1
    lines = ["| Area | MUST | MUST NOT | SHOULD | SHOULD NOT | Total |", "| --- | --- | --- | --- | --- | --- |"]
    totals = Counter()
    for prefix in sorted(by_prefix):
        c = by_prefix[prefix]
        totals.update(c)
        lines.append(f"| {prefix} | " + " | ".join(str(c[lvl]) for lvl in ("MUST", "MUST NOT", "SHOULD", "SHOULD NOT"))
                     + f" | {sum(c.values())} |")
    lines.append("| All | " + " | ".join(str(totals[lvl]) for lvl in ("MUST", "MUST NOT", "SHOULD", "SHOULD NOT"))
                 + f" | {sum(totals.values())} |")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=".", type=Path)
    parser.add_argument("--summary", action="store_true", help="print rule counts per area and level")
    args = parser.parse_args(argv)
    problems, rules = lint(args.root)
    for problem in problems:
        print(problem)
    if args.summary:
        print(summary(rules))
    if problems:
        print(f"rules lint: {len(problems)} problem(s)", file=sys.stderr)
        return 1
    print(f"rules lint: {len([r for r in rules if not r.retired])} rules, no problems")
    return 0


if __name__ == "__main__":
    sys.exit(main())
