"""Tests for the single-engine guard's patterns and ratchet."""

import importlib.util
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "single_engine_guard", Path(__file__).with_name("single_engine_guard.py"))
guard = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(guard)


class Patterns(unittest.TestCase):
    def test_a_sql_compiler_or_planner_is_a_second_engine(self):
        for line in ("class ChartSqlCompiler:", "class _Planner:", "def compile_sql(plan):",
                     "async def rewrite_sql(text):", "export class QueryParser {",
                     "function transpileSql(text) {", "def parse_sql_type(raw):"):
            self.assertRegex(line, guard.SECOND_ENGINE, line)

    def test_ordinary_names_are_not(self):
        for line in ("class CompiledSemanticQuery:", "def compile_calculations(sql):",
                     "def planner_prompt():", "class ParsedPlan:", "sql = compile(x)"):
            self.assertNotRegex(line, guard.SECOND_ENGINE, line)

    def test_switch_names(self):
        for line in ("    PROXY_ENABLED: bool = True", "enable_cache = true",
                     "experimental_joins: false", "lazy_opt_in = 1"):
            self.assertRegex(line, guard.SWITCH, line)
        self.assertNotRegex("cache_size = 1", guard.SWITCH)

    def test_skip_markers(self):
        for text in ("Sync progress [skip ci]", "x [ci skip]", "[no ci] y", "***NO_CI***",
                     "[skip actions]"):
            self.assertRegex(text, guard.SKIP_CI, text)
        self.assertNotRegex("skip the CI cache", guard.SKIP_CI)

    def test_jvm_in_an_image(self):
        self.assertRegex("RUN apt-get install -y openjdk-17-jre", guard.JVM_IMAGE)
        self.assertNotRegex("RUN cargo build --release", guard.JVM_IMAGE)


class Ratchet(unittest.TestCase):
    def test_counts_may_only_go_down(self):
        baseline = {"second_engine": {"a.py": 1}, "switches": {"c.yaml": 2}}
        self.assertEqual(guard.ratchet(
            {"second_engine": {"a.py": 1}, "switches": {"c.yaml": 1}}, baseline), [])
        problems = guard.ratchet(
            {"second_engine": {"a.py": 2, "b.py": 1}, "switches": {"c.yaml": 3}}, baseline)
        self.assertEqual(len(problems), 3)


if __name__ == "__main__":
    unittest.main()
