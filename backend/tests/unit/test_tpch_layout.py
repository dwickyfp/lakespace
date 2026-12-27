"""Offline invariants for the optional SF5 writer-layout track."""

import json
import sqlite3
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from tests.benchmark.engine import tpch_layout as layout


class LayoutTest(unittest.TestCase):
    def setUp(self):
        self.source = Mock()
        self.rows = [(i, i * 200_000 + 1, (i + 1) * 200_000,
                      200_000 if i else 199_795, 50_000) for i in range(150)]
        self.source.execute.return_value.fetchall.return_value = self.rows

    def test_dispatch_scope(self):
        env = dict(GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REPOSITORY="dwickyfp/lakespace",
                   GITHUB_JOB="tpch-larger", GITHUB_WORKFLOW="Benchmarks",
                   GITHUB_REF="refs/heads/bench/sf5-date-layout")
        self.assertTrue(layout.dispatched(env))
        for k in env:
            self.assertFalse(layout.dispatched(env | {k: "other"}))

    def test_boundaries_and_duplicates(self):
        windows = layout.plan(self.source)
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.execute("CREATE TABLE lineitem (l_orderkey INTEGER)")
        keys = [(1,), (200000,), (200001,), (200001,), (30000000,)]
        db.executemany("INSERT INTO lineitem VALUES (?)", keys)
        for side in layout.KEYS:
            db.execute(f"ATTACH DATABASE ':memory:' AS arm_{side}")
            db.execute(f"CREATE TABLE arm_{side}.lineitem (l_orderkey INTEGER)")
            for low, high, _ in windows:
                db.execute(layout.insert(f"arm_{side}", "main", low, high))
            actual = db.execute(f"SELECT * FROM arm_{side}.lineitem ORDER BY 1").fetchall()
            self.assertEqual(actual, keys)

    def test_invalid_window_and_scattered_input(self):
        self.rows[0] = (0, 1, 200_001, 199_795, 50_000)
        with self.assertRaises(ValueError):
            layout.plan(self.source)
        self.source.execute.return_value.fetchall.return_value = [(1, 30_000_000, layout.ROWS)]
        with self.assertRaises(ValueError):
            layout.source_groups(self.source, Path("test.parquet"))

    def test_rotating_lead_and_exact_values(self):
        for q in range(1, 23):
            self.assertEqual([layout.sides(q, i)[0] for i in range(1, 5)].count("date"), 2)
        one = [(Decimal("1.00"),)]
        self.assertNotEqual(layout.digest(one), layout.digest([(1.0,)]))
        self.assertNotEqual(layout.digest(one), layout.digest(one + one))

    def test_counters(self):
        zero = dict.fromkeys(layout.COUNTERS, 0)
        self.assertEqual(layout.delta(zero, zero), zero)
        with self.assertRaises(KeyError):
            layout.delta({}, zero)
        with self.assertRaises(ValueError):
            layout.delta(zero | {"rows_decoded": 2}, zero)

    def test_low_disk(self):
        with patch.object(layout.shutil, "disk_usage", return_value=Mock(free=9_600_000_000)), \
                self.assertRaises(RuntimeError):
            layout.guard(Path("."))

    def test_committed_windows(self):
        windows = layout.plan(self.source)
        chain = [{"snapshot-id": i, "summary": {
            "operation": "append", "total-delete-files": "0",
            "added-data-files": "1", "added-records": str(rows), "added-files-size": "10",
        }} | ({"parent-snapshot-id": i - 1} if i else {})
                 for i, (_, _, rows) in enumerate(windows)]
        chain[-1]["summary"].update({"total-data-files": "150", "total-records": str(layout.ROWS),
                                     "total-files-size": "1500"})
        md = {"properties": {"write.parquet.compression-codec": "zstd",
                             "lakespace.cluster-by": "4"},
              "current-schema-id": 1, "current-snapshot-id": 149, "snapshots": chain,
              "schemas": [{"schema-id": 1, "fields": [{"name": "l_shipdate", "id": 4}]}]}
        self.assertEqual(layout.geometry(md, "date", windows)["total_bytes"], 1500)
        chain[2]["summary"]["added-data-files"] = "2"
        with self.assertRaises(ValueError):
            layout.geometry(md, "date", windows)

    def test_duplicate_scale_schema_and_sub_tolerance_drift(self):
        ref = layout.typed_result([(1.0,), (1.0,)], [["avg", "DOUBLE"]])
        schema = [["avg", "decimal(15,2)", True]]
        one = (Decimal("1.00"),)
        original = layout.typed_result([one, one], schema)
        verdict = {"verdict": "match", "order": "exact", "values": "exact"}
        check = layout.cross_engine(ref, original, verdict)
        self.assertIn("client_scalar_types", check["differences"])
        layout.accept(None, original, check, "first")
        for result in (layout.typed_result([one], schema),
                       layout.typed_result([one, (Decimal("1.01"),)], schema),
                       layout.typed_result([one, (Decimal("1.000"),)], schema),
                       layout.typed_result([one, one], [["avg", "decimal(18,2)", True]])):
            with self.assertRaises(ValueError):
                layout.accept(original, result, check, "repeat")
        with self.assertRaises(ValueError):
            layout.accept(original, original, {"contract": {"verdict": "mismatch"}}, "cross")

    def test_real_footer_requirements(self):
        def group(rows, low, high):
            cols = []
            for name in ["l_orderkey", "l_shipdate", *map(str, range(14))]:
                stats = SimpleNamespace(has_min_max=True, min=low, max=high, null_count=0)
                cols.append(SimpleNamespace(path_in_schema=name, compression="ZSTD",
                                            statistics=stats))
            return SimpleNamespace(num_rows=rows, num_columns=16, column=cols.__getitem__)

        groups = [group(131072, 1, 130000), group(68928, 130000, 200000)]
        meta = SimpleNamespace(num_row_groups=2, row_group=groups.__getitem__)
        record = layout.footer_record(meta, 100, "order")
        args = ([(1, 200001, 200000)], [100])
        self.assertEqual(layout.match_files([record], *args), [record])
        with self.assertRaises(ValueError):
            layout.match_files([], *args)
        for change in ({"groups": [131071, 68929]}, {"bytes": 101}, {"high": 199999}):
            with self.assertRaises(ValueError):
                layout.match_files([record | change], *args)
        groups[1].column(0).compression = "SNAPPY"
        with self.assertRaises(ValueError):
            layout.footer_record(meta, 100, "order")

    def test_completion_rejects_partial_or_reordered_receipts(self):
        loads = [{"side": s, "window": i} for i in range(150) for s in layout.sides(i, 0)]
        results = [{"track": f"layout_{s}", "query": f"Q{q}", "attempt": i}
                   for q in range(1, 23) for i in range(5) for s in layout.sides(q, i)]
        exp = {"footers": {k: [1] * 150 for k in layout.KEYS},
               "native": {f"Q{q}": [1] * 5 for q in range(1, 23)},
               "warm_p50_ms": {f"Q{q}": layout.KEYS for q in range(1, 23)}}
        with tempfile.TemporaryDirectory() as directory, patch.object(layout, "guard") as guard:
            out = Path(directory)
            load_file, query_file = out / "layout_load.jsonl", out / "layout_results.jsonl"
            load_file.write_text("\n".join(map(json.dumps, loads)))
            query_file.write_text("\n".join(map(json.dumps, results)))
            layout.complete(out, exp)
            guard.side_effect = RuntimeError("disk")
            with self.assertRaises(RuntimeError):
                layout.complete(out, exp)
            for partial in [results[:-1], results[::-1], results[:-1] + [results[0]]]:
                query_file.write_text("\n".join(map(json.dumps, partial)))
                with self.assertRaises(ValueError):
                    layout.complete(out, exp)


def test_original_numeric_contract_and_typed_repeat():
    from tests.benchmark.engine import tpch_gateway as bench

    ref = layout.typed_result([(1.0,)], [])
    exp = {"oracle": [ref] * 22}
    first = layout.typed_result([(Decimal("1.00"),)], [])
    small = layout.typed_result([(Decimal("1.01"),)], [])
    check = bench.check_layout(exp, 6, [(1.01,)], [(1.0,)], [], small)
    assert "numeric_within_tolerance" in check["differences"]
    layout.accept(None, small, check, "cross engine")
    with unittest.TestCase().assertRaises(ValueError):
        layout.accept(first, small, check, "same engine")
    wrong = layout.typed_result([(Decimal("1.02"),)], [])
    bad = bench.check_layout(exp, 6, [(1.02,)], [(1.0,)], [], wrong)
    with unittest.TestCase().assertRaises(ValueError):
        layout.accept(None, wrong, bad, "cross engine")


def test_limit_needs_independent_boundary_membership():
    from tests.benchmark.engine import tpch_gateway as bench

    expected = [(i, str(i)) for i in range(10)]
    legal = (9, "another")
    db = Mock()
    db.execute.return_value.fetchall.return_value = expected + [legal]
    boundary = bench.verify_limit(db, "SELECT x, y FROM t ORDER BY x LIMIT 10;",
                                  bench.CONTRACTS[3], expected, [0])
    assert boundary == [expected[-1], legal]
    exp = {"oracle": [layout.typed_result(expected, [])] * 3, "_boundary": [boundary] * 3}
    for replacement in [legal, (9, "invented")]:
        actual = expected[:-1] + [replacement]
        typed = layout.typed_result(actual, [])
        check = bench.check_layout(exp, 3, actual, expected, [0], typed)
        assert (check["contract"]["verdict"] == "match") == (replacement == legal)


class PinTest(unittest.TestCase):
    def pin(self, stats=None, snapshot=71):
        md = {
            "table-uuid": "private-uuid", "current-snapshot-id": snapshot,
            "last-sequence-number": 10, "current-schema-id": 1,
            "schemas": [{"schema-id": 1, "fields": []}],
            "snapshots": [{"snapshot-id": snapshot, "manifest-list": "private-manifest"}],
            "statistics": [{"snapshot-id": 70, "statistics-path": "private-old"}],
        }
        if stats:
            md["statistics"].append({"snapshot-id": snapshot, "statistics-path": stats})
        return layout.identity("private-location", md)

    def test_both_pin_gates_retain_redacted_evidence(self):
        pin = self.pin("private-stats")
        for phase in ("footer checks", "measurement"):
            for key in pin:
                before = {"date": {"identity": {"orders": pin}}}
                exp = {"pins": before}
                layout.check_pins(exp, phase, before)
                after = {"date": {"identity": {"orders": pin | {key: "0" * 64}}}}
                with self.assertRaises(ValueError):
                    layout.check_pins(exp, phase, after)
                self.assertEqual(exp["pin_failure"]["changed"], {"date": ["orders"]})
                self.assertEqual(exp["pin_failure"]["after"], after)
                self.assertNotIn("private", json.dumps(exp))

    def test_publication_requires_fresh_current_stats_and_stability(self):
        before = {"order": self.pin(), "date": self.pin("old")}
        partial = before | {"order": self.pin("fresh")}
        ready = partial | {"date": self.pin("new")}
        read = Mock(side_effect=[before, partial, ready, ready])
        with patch.object(layout.time, "sleep"):
            self.assertEqual(layout.wait_for_statistics(before, read, 30), ready)
        self.assertEqual(read.call_count, 4)
        for changed in (before, ready | {"order": self.pin("fresh", 72)},
                        ready | {"date": self.pin("again")}):
            with patch.object(layout.time, "sleep"), self.assertRaises(ValueError):
                layout.wait_for_statistics(before, Mock(side_effect=[ready, changed]), 30)

    def test_no_publication_and_denied_read_fail_closed(self):
        before = {"date": self.pin()}
        with (
            patch.object(layout.time, "monotonic", side_effect=[0, 0, 0, 5]),
            patch.object(layout.time, "sleep"),
            self.assertRaises(TimeoutError),
        ):
            layout.wait_for_statistics(before, lambda: before, 5)
        with self.assertRaises(PermissionError):
            layout.wait_for_statistics(before, Mock(side_effect=PermissionError), 5)
