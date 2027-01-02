"""Tests for the rulebook lint."""

import importlib.util
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("rules_lint", Path(__file__).with_name("rules_lint.py"))
lint = importlib.util.module_from_spec(SPEC)
sys.modules["rules_lint"] = lint  # dataclasses look the module up
SPEC.loader.exec_module(lint)

README = textwrap.dedent("""\
    # Rulebook

    | Prefix | File | Covers |
    | --- | --- | --- |
    | `ABC` | [abc.md](abc.md) | Test rules |
    """)

WORKFLOW = textwrap.dedent("""\
    name: CI
    jobs:
      unit:
        runs-on: ubuntu-24.04
    """)


def rule(rid="ABC-001", level="MUST", sentence="Code MUST do the thing.", check="CI `unit`",
         scope="`src/`", extra=""):
    return textwrap.dedent(f"""\
        ### {rid} · Code does the thing

        - **Level:** {level}
        - **Scope:** {scope}
        - **Rule:** {sentence}
        - **Why:** Because.
        - **Check:** {check}
        - **Exceptions:** None.
        {extra}
        """)


class RulesLint(unittest.TestCase):
    def tree(self, rules: str, guides: dict[str, str] | None = None) -> Path:
        root = Path(tempfile.mkdtemp())
        (root / "docs/rules").mkdir(parents=True)
        (root / ".github/workflows").mkdir(parents=True)
        (root / "src").mkdir()
        (root / "docs/rules/README.md").write_text(README)
        (root / "docs/rules/abc.md").write_text("# ABC rules\n\n" + rules)
        (root / ".github/workflows/ci.yml").write_text(WORKFLOW)
        (root / "AGENTS.md").write_text("# Root\n")
        (root / "CLAUDE.md").write_text("@AGENTS.md\n")
        for path, text in (guides or {}).items():
            (root / path).parent.mkdir(parents=True, exist_ok=True)
            (root / path).write_text(text)
        return root

    def problems(self, rules: str, guides: dict[str, str] | None = None) -> list[str]:
        return lint.lint(self.tree(rules, guides))[0]

    def test_a_well_formed_rulebook_passes(self):
        self.assertEqual(self.problems(rule() + rule("ABC-002", "SHOULD NOT",
                                                     "Code SHOULD NOT do that.")), [])

    def test_a_missing_field_fails(self):
        text = rule().replace("- **Why:** Because.\n", "")
        self.assertTrue(any("missing field Why" in p for p in self.problems(text)))

    def test_the_level_word_must_appear_in_the_sentence(self):
        found = self.problems(rule(sentence="Code does the thing."))
        self.assertTrue(any("does not contain 'MUST'" in p for p in found))

    def test_an_unknown_level_fails(self):
        self.assertTrue(any("is not one of" in p for p in self.problems(rule(level="MAY",
                                                                              sentence="Code MAY."))))

    def test_duplicate_and_descending_ids_fail(self):
        found = self.problems(rule("ABC-002") + rule("ABC-001") + rule("ABC-001"))
        self.assertTrue(any("ascend" in p for p in found))
        self.assertTrue(any("duplicates" in p for p in found))

    def test_a_wrong_prefix_fails(self):
        self.assertTrue(any("prefix must be ABC" in p for p in self.problems(rule("XYZ-001"))))

    def test_checks_and_scopes_must_exist(self):
        found = self.problems(rule(check="CI `nope`; Test `tests/missing.py`", scope="`gone/`"))
        self.assertTrue(any("CI job nope" in p for p in found))
        self.assertTrue(any("tests/missing.py does not exist" in p for p in found))
        self.assertTrue(any("scope path gone/" in p for p in found))

    def test_a_check_must_name_something(self):
        self.assertTrue(any("names no CI job" in p for p in self.problems(rule(check="Someone looks"))))

    def test_references_must_name_live_rules(self):
        retired = rule("ABC-002", extra="- **Status:** retired: replaced by ABC-001")
        guides = {"src/AGENTS.md": "Rules: ABC-001, ABC-002, ABC-009\n",
                  "src/CLAUDE.md": "@AGENTS.md\n"}
        found = self.problems(rule() + retired, guides)
        self.assertTrue(any("retired rule ABC-002" in p for p in found))
        self.assertTrue(any("unknown rule ABC-009" in p for p in found))

    def test_a_scoped_guide_needs_its_pair_and_a_rule_id(self):
        found = self.problems(rule(), {"src/AGENTS.md": "# Guide\n"})
        self.assertTrue(any("has no CLAUDE.md" in p for p in found))
        self.assertTrue(any("names no rule ID" in p for p in found))

    def test_broken_links_and_anchors_fail(self):
        guides = {"src/AGENTS.md": "[a](../docs/rules/abc.md#abc-001--code-does-the-thing) "
                                   "[b](../docs/rules/abc.md#nope) [c](missing.md) ABC-001\n",
                  "src/CLAUDE.md": "@AGENTS.md\n"}
        found = self.problems(rule(), guides)
        self.assertTrue(any("missing anchor #nope" in p for p in found))
        self.assertTrue(any("missing missing.md" in p for p in found))
        self.assertFalse(any("abc-001--code" in p for p in found))

    def test_a_trailing_keep_comment_is_not_part_of_the_sentence(self):
        self.assertEqual(self.problems(rule(sentence="Code MUST do it. <!-- rebrand-r8: keep -->")), [])

    def test_the_summary_counts_levels(self):
        _, rules = lint.lint(self.tree(rule() + rule("ABC-002", "SHOULD", "Code SHOULD do it.")))
        self.assertIn("| ABC | 1 | 0 | 1 | 0 | 2 |", lint.summary(rules))


if __name__ == "__main__":
    unittest.main()
