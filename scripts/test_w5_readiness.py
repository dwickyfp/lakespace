"""Tests of the W5 readiness report (scripts/w5_readiness.py).

Run: python -m unittest discover -s scripts -p 'test_w5_readiness.py'

The fixtures are Markdown table rows, which stay on one line each.
"""
# ruff: noqa: E501

from __future__ import annotations

import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import w5_readiness as w5  # noqa: E402

PLAN = textwrap.dedent("""\
    # W5 cutover execution plan

    ## Phase 0: readiness (before any window is scheduled)

    | # | Prerequisite | Owner | Gate | State at this plan's date |
    |---|---|---|---|---|
    | R1 | Engine paths | Lane C | Audit rows tested | Done |
    | R2 | Policy store (metadata 0002) | Lane C | PG tests | Store built (0001). Open: the gateway reading roles from the store |
    | R3 | Member roles | Lane C | Report | Decided 2026-12-05: not translated |
    | R4 | Equivalence | Lane C | `policy-equivalence.json` | Generated corpora pass. The production snapshot has not been run |
    | R10 | Metadata | Owners | Inventory | Done: all 3 rows are final, 2 `PG_AUTHORITY_ACTIVE` and 1 `RETIRED` (checked) |
    | R12 | Compose | Lane A | `docker compose config` | Template done (`deploy/production/compose.yaml`) |
    | R13 | Recovery | Lane A | Drills (`test_drills.py`, `test_restore_works`) | Drills pass. PG-side services move to Rust after W5 |

    ### Owner inputs

    #### R12

    1. The release tags.
    2. `PROXY_PUBLIC_HOST`.

    ## The window
    """)

AUDIT = textwrap.dedent("""\
    ## Product paths named for Lane C

    | Path | Entry points | Engine calls | Status | What blocks it |
    |---|---|---|---|---|
    | Sign-in | `auth` | port | **Port, LakeSpace-tested** (`test_sign_in`) | None |
    | Old tool | `migration` | admin | **Retired at W5** | None |

    ## Other callers

    | Area | Entry points | Engine calls | Status | What blocks it |
    |---|---|---|---|---|
    | Streams | `streams` | admin | **Port, refused** + System | The journal must commit with the data. More detail |
    """)

INVENTORY = textwrap.dedent("""\
    source_table,target_pg_table,cutover_status
    A,lakespace_meta.config_a,PG_AUTHORITY_ACTIVE
    B,lakespace_meta.config_b,PG_AUTHORITY_ACTIVE
    C,,RETIRED
    """)

MIGRATIONS = {
    "0001_a.sql": "CREATE TABLE lakespace_meta.config_a (id int);",
    "0002_b.sql": textwrap.dedent("""\
        DO $$ BEGIN
        FOREACH tbl IN ARRAY ARRAY['config_b','config_c'] LOOP
            EXECUTE format($ddl$CREATE TABLE lakespace_meta.%I (id int)$ddl$, tbl);
        END LOOP; END $$;
        """),
}

CI = textwrap.dedent("""\
    jobs:
      unit:
        steps:
          - run: uv run pytest tests/unit
      integration:
        steps:
          - run: uv run pytest tests/integration/test_drills.py -m gateway
          - run: uv run pytest tests/integration -m engine
    """)


def make_repo(root: Path, plan: str = PLAN, extra: dict[str, str] | None = None) -> Path:
    files = {
        w5.PLAN: plan,
        w5.AUDIT: AUDIT,
        w5.OWNERSHIP: INVENTORY,
        w5.CI: CI,
        "deploy/production/compose.yaml": "services: {}\n",
        "backend/tests/integration/test_drills.py": "def test_restore_works():\n    pass\n",
        **{f"{w5.MIGRATIONS}/{name}": sql for name, sql in MIGRATIONS.items()},
        **(extra or {}),
    }
    for path, text in files.items():
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    return root


def by_id(rows):
    return {row.id: row for row in rows}


class ClassifyTest(unittest.TestCase):
    def test_a_done_or_decided_state_records_nothing_remaining(self):
        for state in ("Done on `main` (#518). Tested in CI", "Decided 2026-12-05: not translated",
                      "Built. The `variant_write_pending` hold is gone"):
            self.assertEqual(w5.classify(state), ([], []), state)

    def test_engineering_work_and_owner_gated_steps_are_told_apart(self):
        remaining, owner = w5.classify(
            "Built (see `a.b`). Open: the gateway reading roles. The task body is still "
            "StarRocks-shaped. Open: the copy rehearsal, which waits for an approved window. "
            "Production user and secret not created")
        self.assertEqual(remaining, ["Open: the gateway reading roles",
                                     "The task body is still StarRocks-shaped"])
        self.assertEqual(owner, ["Open: the copy rehearsal, which waits for an approved window",
                                 "Production user and secret not created"])

    def test_work_after_w5_is_not_a_prerequisite(self):
        self.assertEqual(w5.classify("PG-side services move to Rust after W5, once ready"),
                         ([], []))

    def test_a_period_inside_parentheses_or_code_does_not_split(self):
        self.assertEqual(
            w5.split_sentences("Built (v1.2. see note). Uses `a.b. c`. Open: x"),
            ["Built (v1.2. see note)", "Uses `a.b. c`", "Open: x"])

    def test_the_owner_default_role_is_not_an_owner_input(self):
        remaining, owner = w5.classify(
            "Callers are never given the owner's default role, and move one per PR")
        self.assertEqual((len(remaining), owner), (1, []))

    def test_a_link_reads_as_its_text(self):
        self.assertEqual(w5.classify("Open: the [store](x.md#y) login"),
                         (["Open: the store login"], []))


class ParseTest(unittest.TestCase):
    def test_owner_inputs_are_read_by_prerequisite(self):
        self.assertEqual(w5.owner_inputs(PLAN),
                         {"R12": ["The release tags.", "`PROXY_PUBLIC_HOST`."]})

    def test_only_r_rows_of_the_phase_0_table_are_prerequisites(self):
        plan = PLAN + "\n| R99 | Not in Phase 0 | x | y | Open: z |\n"
        ids = [row.id for row in w5.prerequisites(plan)]
        self.assertEqual(ids, ["R1", "R2", "R3", "R4", "R10", "R12", "R13"])


class EvidenceTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def test_the_fixture_reads_as_expected(self):
        rows, general = w5.readiness(make_repo(self.root), run_compose=False)
        rows = by_id(rows)
        self.assertEqual(rows["R3"].status, w5.DONE)
        self.assertEqual(rows["R2"].status, w5.OPEN)
        self.assertEqual(rows["R2"].remaining, ["Open: the gateway reading roles from the store"])
        # An output file the row names is not looked for in the repository.
        self.assertEqual((rows["R4"].status, rows["R4"].evidence_failures), (w5.OWNER, []))
        self.assertEqual(rows["R12"].status, w5.OWNER)
        self.assertEqual(len(rows["R12"].owner_inputs), 2)
        self.assertEqual(rows["R13"].status, w5.DONE)
        self.assertEqual(rows["R10"].status, w5.DONE)
        # R1's own text says done, but the audit has a refused path.
        self.assertEqual(rows["R1"].status, w5.OPEN)
        self.assertEqual(rows["R1"].evidence_failures, [
            "audit: Streams is Port, refused: The journal must commit with the data"])
        self.assertIn("the plan has no row for R5, R6, R7, R8, R9, R11, R14, R15, R16, R17, R18, R19",
                      general)

    def test_duplicate_and_empty_states_cannot_pass(self):
        extra = (
            "| R3 | Member roles | Lane C | Report | Done |\n"
            "| R14 | Signed benchmark | Lane A | Approval |   |\n"
            "| R19 | Administration | Lane B | Audit | Done |\n"
        )
        plan = PLAN.replace("### Owner inputs", extra + "### Owner inputs")
        rows, general = w5.readiness(make_repo(self.root, plan), run_compose=False)
        self.assertIn("duplicate prerequisite R3", general)
        self.assertEqual(by_id(rows)["R14"].status, w5.OPEN)
        self.assertEqual(by_id(rows)["R19"].status, w5.DONE)

    def test_a_missing_scheduler_row_blocks_the_report(self):
        _, general = w5.readiness(make_repo(self.root), run_compose=False)
        self.assertIn("the plan has no row for R7 task scheduler ownership", general)

    def test_a_cancelled_row_does_not_block_and_needs_no_evidence(self):
        plan = PLAN.replace(
            "| R4 | Equivalence | Lane C | `policy-equivalence.json` | Generated corpora pass. "
            "The production snapshot has not been run |",
            "| R4 | Equivalence | Lane C | `gone/rehearsal.rs` | Cancelled (owner, 2026-12-07): "
            "LakeSpace starts fresh. The production snapshot has not been run |")
        rows, general = w5.readiness(make_repo(self.root, plan), run_compose=False)
        row = by_id(rows)["R4"]
        self.assertEqual((row.status, row.evidence_failures), (w5.CANCELLED, []))
        self.assertIn("1 cancelled", w5.summary(rows, general))
        text = w5.render_text(rows, general)
        self.assertIn("CANCELLED", text)
        self.assertNotIn("production snapshot", text)

    def test_a_named_test_file_ci_does_not_run_holds_the_row_open(self):
        plan = PLAN.replace("`test_drills.py`", "`test_orphan.py`")
        make_repo(self.root, plan, {"backend/tests/integration/test_orphan.py":
                                    "import pytest\npytestmark = pytest.mark.gateway\n"
                                    "def test_restore_works():\n    pass\n"})
        row = by_id(w5.readiness(self.root, run_compose=False)[0])["R13"]
        self.assertEqual(row.evidence_failures, [
            "`backend/tests/integration/test_orphan.py` is not run in CI (no CI job selects it)"])

    def test_an_engine_marked_integration_file_is_run_by_the_engine_job(self):
        plan = PLAN.replace("`test_drills.py`", "`test_engine_path.py`")
        make_repo(self.root, plan, {"backend/tests/integration/test_engine_path.py":
                                    "import pytest\npytestmark = pytest.mark.engine\n"})
        row = by_id(w5.readiness(self.root, run_compose=False)[0])["R13"]
        self.assertEqual(row.evidence_failures, [])

    def test_an_ignored_file_is_not_run(self):
        repo = w5.Repo(make_repo(self.root))
        ci = CI + "      - run: uv run pytest tests/unit --ignore=tests/unit/test_x.py\n"
        self.assertEqual(w5.ci_runs("backend/tests/unit/test_x.py", repo, ci),
                         (False, "CI ignores it"))
        self.assertTrue(w5.ci_runs("backend/tests/unit/test_y.py", repo, ci)[0])

    def test_a_file_ci_runs_as_a_module_is_run(self):
        repo = w5.Repo(make_repo(self.root))
        ci = CI + "      - run: uv run python -m tests.benchmark.engine.test_bench --out x\n"
        self.assertEqual(w5.ci_runs("backend/tests/benchmark/engine/test_bench.py", repo, ci),
                         (True, "run as a module in CI"))
        self.assertFalse(w5.ci_runs("backend/tests/benchmark/engine/test_other.py", repo, ci)[0])

    def test_missing_files_functions_and_migrations_are_named(self):
        plan = PLAN.replace(
            "Drills (`test_drills.py`, `test_restore_works`)",
            "Drills (`scripts/gone.sh`, `test_never_written`, metadata 0009)")
        rows, _ = w5.readiness(make_repo(self.root, plan), run_compose=False)
        self.assertEqual(by_id(rows)["R13"].evidence_failures, [
            "`scripts/gone.sh` is named but not in the repository",
            "test `test_never_written` is named but not defined",
            "metadata migration 0009 is named but missing",
        ])

    def test_an_inventory_row_that_is_not_final_or_has_no_table_holds_r10_open(self):
        inventory = INVENTORY.replace("C,,RETIRED", "C,,PG_SHADOW") + \
            "D,lakespace_meta.config_missing,PG_AUTHORITY_ACTIVE\n"
        make_repo(self.root, extra={w5.OWNERSHIP: inventory})
        row = by_id(w5.readiness(self.root, run_compose=False)[0])["R10"]
        self.assertEqual(row.status, w5.OPEN)
        self.assertEqual(row.evidence_failures, [
            "inventory: C is PG_SHADOW",
            "inventory: D targets config_missing, which no migration creates",
            "the plan's counts 3/2/1 differ from the inventory's 4/3/0",
        ])

    def test_active_inventory_row_requires_a_target_even_when_counts_match(self):
        for missing in ("", "  ", "lakespace_meta."):
            with self.subTest(target=missing):
                inventory = INVENTORY.replace("lakespace_meta.config_a", missing)
                make_repo(self.root, extra={w5.OWNERSHIP: inventory})
                row = by_id(w5.readiness(self.root, run_compose=False)[0])["R10"]
                self.assertEqual(row.status, w5.OPEN)
                self.assertEqual(row.evidence_failures, [
                    "inventory: A needs target_pg_table when active"])

    def test_migration_gaps_and_duplicates_are_reported(self):
        self.assertEqual(w5.migrations_contiguous([1, 2, 2, 5]), [
            "duplicate migration numbers 0002", "missing migration numbers 0003, 0004"])
        self.assertEqual(w5.migrations_contiguous([1, 2, 3]), [])

    def test_tables_created_directly_or_in_loops(self):
        sql = (MIGRATIONS["0001_a.sql"] + MIGRATIONS["0002_b.sql"]
               + "FOR item IN SELECT * FROM (VALUES ('config_d','x'),('config_e','y')) "
                 "AS t(tbl,w) LOOP EXECUTE format('CREATE TABLE lakespace_meta.%I ()', item.tbl); "
                 "END LOOP; FOREACH t IN ARRAY ARRAY['config_grant_only'] LOOP "
                 "EXECUTE format('GRANT SELECT ON lakespace_meta.%I TO r', t); END LOOP;")
        self.assertEqual(w5.created_tables(sql),
                         {"config_a", "config_b", "config_c", "config_d", "config_e"})


class OperationalDecisionTest(unittest.TestCase):
    pending = "| Pending | 123 | — | — | — |"
    approved = "| Approved | 123 | Alex Lee | 2025-10-02 | docs/decision.md |"
    baseline = "### W5 R14 sign-off\n[Job](https://github.com/org/project/actions/runs/123/job/9)"

    def check_record(self, record, state="Run 123 accepted in #907", baseline=baseline):
        decision = ""
        if record is not None:
            decision = ("### R14 operational decision\n"
                        "| Decision | SF1 run | Approver | Date | Review |\n"
                        "|---|---|---|---|---|\n" + record + "\n")
        plan = PLAN.replace("### Owner inputs",
                            f"| R14 | Benchmark | Lane A | Approval | {state} |\n"
                            + decision + "### Owner inputs")
        with tempfile.TemporaryDirectory() as tmp:
            root = make_repo(Path(tmp), plan, {
                w5.BASELINE: baseline,
                "docs/decision.md": "Alex Lee approved W5 operations for run 123.",
            })
            rows, _ = w5.readiness(root, run_compose=False)
            return by_id(rows)["R14"]

    def test_historical_acceptance_alone_never_authorizes_operations(self):
        for record in (None, self.pending):
            for state in ("Run 123 accepted in #907", "Run 123. Operational approval pending"):
                with self.subTest(record=record, state=state):
                    row = self.check_record(record, state)
                    self.assertEqual(row.status, w5.OWNER)
                    self.assertTrue(w5.summary([row], []).startswith("NO-GO"))

    def test_separate_operational_review_can_close_the_gate(self):
        for record in (self.approved, self.approved.replace("Alex Lee", "@alex").replace(
                "docs/decision.md", "https://github.com/org/project/issues/99#issuecomment-32")):
            with self.subTest(record=record):
                row = self.check_record(record)
                self.assertEqual(row.status, w5.DONE, row.evidence_failures)
                self.assertTrue(row.evidence_notes)

    def test_operational_approval_conflicting_with_the_plan_is_not_ready(self):
        for state in ("Operational approval pending", "Awaiting operational sign-off",
                      "The operational record waits for sign-off from the owner's delegate"):
            with self.subTest(state=state):
                row = self.check_record(self.approved, f"Run 123. {state}")
                self.assertEqual(row.status, w5.OPEN)
                self.assertFalse(row.evidence_notes)

    def test_wrong_or_missing_historical_run_blocks_approval(self):
        for baseline in ("", self.baseline.replace("123", "124"), self.baseline * 2):
            self.assertEqual(self.check_record(self.approved, baseline=baseline).status, w5.OPEN)
        self.assertEqual(self.check_record(self.approved, state="Run 124").status, w5.OPEN)

    def test_invalid_decisions_block_approval(self):
        for record in (
            self.approved + "\n" + self.pending,
            self.approved + "\n### R14 operational decision",
            self.approved.replace("Approved", "Historical baseline accepted"),
            self.approved.replace("Approved", "Pending"),
            self.approved.replace("123", "124"),
            self.approved.replace("Alex Lee", "TBD"),
            self.approved.replace("Alex Lee", ""),
            self.approved.replace("2025-10-02", "2025-02-29"),
            self.approved.replace("2025-10-02", "9999-01-01"),
            self.approved.replace(" | docs/decision.md", ""),
        ):
            with self.subTest(record=record):
                self.assertEqual(self.check_record(record).status, w5.OPEN)

    def test_invalid_or_historical_references_are_never_approval(self):
        for reference in (
            "", "docs/missing.md", "TBD", w5.PLAN, w5.BASELINE,
            "https://github.com/dwickyfp/lakespace/pull/907#review",
            "https://github.com/org/project/actions/runs/123/job/9",
            "https://user:example@host/decision", "https://host/decision?key=example",
            "https://[invalid", "http://host/decision",
        ):
            with self.subTest(reference=reference):
                row = self.check_record(self.approved.replace("docs/decision.md", reference))
                self.assertEqual(row.status, w5.OPEN)
                self.assertNotIn("example", w5.render_text([row], []))


class OutputTest(unittest.TestCase):
    def test_go_only_when_every_prerequisite_is_done(self):
        done = w5.Prerequisite("R1", "x", "Done")
        owner = w5.Prerequisite("R2", "y", "z", owner_inputs=["a"])
        self.assertTrue(w5.summary([done], []).startswith("GO:"))
        self.assertTrue(w5.summary([done, owner], []).startswith("NO-GO: 1 done, 0 open, 1"))
        self.assertTrue(w5.summary([done], ["missing migration numbers 0003"]).startswith("NO-GO"))

    def test_markdown_lists_owner_inputs_and_escapes_pipes(self):
        row = w5.Prerequisite("R12", "Compose", "s", remaining=["a | b"], owner_inputs=["tags"])
        text = w5.render_markdown([row], [])
        self.assertIn("| R12: Compose | OPEN | Remaining: a \\| b<br>Owner inputs: 1", text)
        self.assertIn("## R12 owner inputs\n\n1. tags", text)


class RepositoryTest(unittest.TestCase):
    def test_the_real_plan_has_every_prerequisite(self):
        rows, general = w5.readiness(w5.ROOT, run_compose=False)
        ids = {row.id for row in rows}
        self.assertTrue({f"R{n}" for n in range(1, 19)} <= ids, sorted(ids))
        self.assertFalse([p for p in general if "has no row" in p])
        # Owner decision 2026-12-07: a fresh install generates the deployment
        # inputs locally, so no row waits on owner inputs, and R15 is cancelled.
        self.assertEqual([r.id for r in rows if r.owner_inputs], [])
        self.assertEqual(by_id(rows)["R15"].status, w5.CANCELLED)


if __name__ == "__main__":
    unittest.main()
