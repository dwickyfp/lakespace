"""Run with the benchmark's pinned --with duckdb==1.1.3."""

import unittest
from importlib.util import find_spec

from tests.benchmark.engine import layout_relations as rel


@unittest.skipUnless(find_spec("duckdb"), "requires the optional benchmark runtime")
class MappingTest(unittest.TestCase):
    def setUp(self):
        import duckdb

        self.assertEqual(duckdb.__version__, "1.1.3")
        self.db = duckdb.connect(config={"enable_external_access": False, "threads": 1})
        self.addCleanup(self.db.close)
        self.db.execute("LOAD tpch")
        self.schemas = {"order": "memory.main", "date": "memory.ship"}
        self.queries = [row[0] for row in self.db.execute(
            "SELECT query FROM tpch_queries() ORDER BY query_nr").fetchall()]

    def test_all_templates(self):
        mapped, names = rel.resolve(self.db, self.queries, self.schemas)
        self.assertEqual(sum(len(rel.physical(k)) for k in self.schemas), 9)
        self.assertEqual([v.count("lineitem") for v in names.values()],
                         [1, 0, 1, 1, 1, 1, 1, 1, 1, 1, 0, 1, 0, 1, 1, 0, 2, 2, 1, 1, 3, 0])
        self.assertEqual(names["Q15"], ["lineitem", "supplier"])
        self.db.execute("CALL dbgen(sf=0.01)")
        self.db.execute("CREATE SCHEMA ship")
        self.db.execute("CREATE TABLE ship.lineitem AS SELECT * FROM lineitem")

        def answer(sql):
            result = self.db.execute(sql)
            return result.description, result.fetchall()

        for number, query in enumerate(self.queries):
            expected = answer(query)
            self.assertTrue(expected[1])
            for side in self.schemas:
                self.assertEqual(answer(mapped[side][number]), expected)
            if "lineitem" not in names[f"Q{number + 1}"]:
                self.assertEqual(mapped["order"][number], mapped["date"][number])

        self.db.execute("DELETE FROM ship.lineitem")
        self.assertEqual(answer(mapped["date"][5])[1], [(None,)])
        self.assertNotEqual(answer(mapped["order"][5])[1], [(None,)])

    def test_q18_names_only_the_projected_sum(self):
        mapped, _ = rel.resolve(self.db, self.queries, self.schemas)
        for side, schema in self.schemas.items():
            original, _ = rel.qualify(self.db, self.queries[17], self.schemas["order"], schema)
            sql = mapped[side][17]
            label = ' AS "sum(l_quantity)"'
            self.assertEqual(sql.count(label), 1)
            self.assertIn("sum(l_quantity)" + label + "\nFROM", sql)
            self.assertEqual(sql.replace(label, ""), original)
            self.assertIn("sum(l_quantity) > 300", sql)

    def test_nested_alias_and_non_relations(self):
        sql = ("select 'lineitem' from orders lineitem /* lineitem */ where exists "
               "(select 1 from lineitem l where l.l_orderkey=lineitem.o_orderkey)")
        mapped, names = rel.qualify(self.db, sql, "memory.main", "memory.ship")
        self.assertEqual(names, ["orders", "lineitem"])
        self.assertEqual(mapped, "select 'lineitem' from memory.main.orders lineitem "
                         "/* lineitem */ where exists (select 1 from memory.ship.lineitem l "
                         "where l.l_orderkey=lineitem.o_orderkey)")

    def test_fail_closed(self):
        for sql in (
            "with lineitem as (select 1) select * from lineitem",
            "select * from (with orders as (select 1) select * from orders) v",
            "select * from other.lineitem", "select * from unknown_table",
            "select * from orders, range(10)", "select * from orders; select 1",
            "create view x as select * from orders", "select * from revenue",
        ):
            with self.subTest(sql=sql), self.assertRaises(ValueError):
                rel.qualify(self.db, sql, "memory.main", "memory.ship")
        for target in ("memory.main", "memory.ship;drop", "other.ship"):
            with self.subTest(target=target), self.assertRaises(ValueError):
                rel.resolve(self.db, self.queries, self.schemas | {"date": target})
        with self.assertRaises(ValueError):
            rel.resolve(self.db, self.queries[::-1], self.schemas)
