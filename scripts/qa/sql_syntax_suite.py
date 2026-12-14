"""Every documented LakeSpace SQL statement, run on prod-local with its result checked.

Part A replays every runnable ``sql`` example of the ``/docs`` pages that the
CI gateway test proves (``backend/tests/integration/docs_examples.py``), in
reading order, with the same rules: a ``fails=<code>`` fence must fail with
that code, a ``waits`` fence is retried while the work it waits for lands, and
every task and pipe run must finish without failing.

Part B runs the statements of the SQL reference that no example runs, the
statements LakeSpace refuses, and the conformance cases whose engine half has
no test yet (NSQL-DML-001..004, NSQL-NAME-004, NSQL-STRM-002, NSQL-GOV-006,
NSQL-GOV-008), each with the result it must give.

Part C times every statement and samples each LakeSpace container's memory
(``docker stats``) before, during and after, so a run shows peaks; ``--rounds``
repeats everything so growth across rounds can be told apart from a peak.

Nothing outside ``qa_lakespace`` changes: names in the examples are moved
there (``lake`` becomes ``qa_lakespace``, each schema gets the round's suffix,
a database the examples create becomes ``qa_<name>_<stamp>``), and every
schema, database, role and connection the round makes is dropped at the end.

    python3 -I scripts/qa/sql_syntax_suite.py --rounds 2 --out <dir>

Writes ``results.json`` and ``report.md`` to ``--out``; exits 1 when any check
fails.
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import re
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parent))
from lakespace_client import Client, SqlError  # noqa: E402

_spec = importlib.util.spec_from_file_location(
    "docs_examples", ROOT / "backend/tests/integration/docs_examples.py"
)
de = importlib.util.module_from_spec(_spec)
sys.modules["docs_examples"] = de
_spec.loader.exec_module(de)

DB = "qa_lakespace"
OPEN, FINE = {"pending", "running"}, {"succeeded", "skipped"}
SCHEMAS = ("sql_demo", "ml_demo", "notebook_demo", "task_demo", "stage_demo")


# ── memory ─────────────────────────────────────────────────────────────
def _mib(text: str) -> float:
    value, unit = re.match(r"([\d.]+)\s*([KMGT]?i?B)", text).groups()
    return (
        float(value)
        * {
            "B": 1 / 2**20,
            "KiB": 1 / 1024,
            "MiB": 1,
            "GiB": 1024,
            "TiB": 2**20,
            "kB": 1 / 1024,
            "MB": 1,
            "GB": 1024,
        }[unit]
    )


def memory() -> dict[str, float]:
    out = subprocess.run(
        ["docker", "stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    found = {}
    for line in out.splitlines():
        name, usage = line.split("\t")
        if name.startswith("lakespace-lakespace-"):
            found[name.removeprefix("lakespace-lakespace-").removesuffix("-1")] = round(
                _mib(usage.split("/")[0].strip()), 1
            )
    return found


def engine_connections() -> int | None:
    """The gateway's open connections to the engine database.

    A database the suite creates and drops must give its connections back,
    so this count returns to where it started between rounds.
    """
    script = (
        "for p in /proc/[0-9]*; do tr '\\0' ' ' < $p/cmdline 2>/dev/null; echo; done"
        " | grep -c '^postgres: lakespace_engine_app '"
    )
    out = subprocess.run(
        ["docker", "exec", "lakespace-lakespace-catalog-db-1", "sh", "-c", script],
        capture_output=True,
        text=True,
    )
    return int(out.stdout.strip()) if out.stdout.strip().isdigit() else None


class Sampler(threading.Thread):
    """Samples container memory every few seconds and keeps each one's peak."""

    def __init__(self, every: float = 3.0):
        super().__init__(daemon=True)
        self.every, self.peak, self.stop = every, {}, threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            try:
                for name, mib in memory().items():
                    self.peak[name] = max(self.peak.get(name, 0.0), mib)
            except Exception:
                pass
            self.stop.wait(self.every)


# ── the round ──────────────────────────────────────────────────────────
class Round:
    def __init__(self, client: Client, stamp: str):
        self.c, self.stamp = client, stamp
        self.checks: list[dict] = []
        self.timings: list[dict] = []
        self.databases: list[str] = []
        self.schemas: list[str] = []
        self.cleanup: list[str] = []

    def check(self, part: str, name: str, fn) -> None:
        start = time.perf_counter()
        try:
            detail, ok = fn(), True
        except AssertionError as exc:
            ok, detail = False, f"mismatch: {exc}"
        except SqlError as exc:
            ok, detail = False, f"sql error: {exc.message[:500]}"
        except Exception as exc:
            ok, detail = False, f"{type(exc).__name__}: {str(exc)[:500]}"
        ms = round((time.perf_counter() - start) * 1000, 1)
        self.checks.append(
            {
                "part": part,
                "name": name,
                "ok": ok,
                "ms": ms,
                "detail": str(detail)[:600] if detail is not None else "",
            }
        )
        mark = "ok  " if ok else "FAIL"
        print(
            f"  {mark} {part} {name} ({ms} ms){'' if ok else ' :: ' + str(detail)[:300]}",
            flush=True,
        )

    def run(
        self, sql: str, *, database: str | None = DB, schema: str | None = None, label: str = ""
    ) -> list[dict]:
        """A worksheet script; returns every statement's result (never raises)."""
        payload: dict = {"sql": sql, "max_rows": 1000, "confirm_destructive": True}
        if database:
            payload["database"] = database
        if schema:
            payload["schema"] = schema
        start = time.perf_counter()
        results = self.c.post("/api/v1/query/execute", payload)
        wall = (time.perf_counter() - start) * 1000
        for r in results:
            self.timings.append(
                {
                    "label": label,
                    "sql": (r.get("original_sql") or "")[:160],
                    "engine_ms": r.get("elapsed_ms"),
                    "ok": bool(r.get("success")),
                }
            )
        if results:
            self.timings[-1]["wall_ms"] = round(wall, 1)
        return results

    def q(self, sql: str, **kw) -> list[list]:
        r = self.run(sql, **kw)[-1]
        if not r.get("success"):
            raise SqlError(sql, f"{r.get('error_code')}: {r.get('error')}")
        return [list(row) for row in r.get("rows") or []]

    def x(self, sql: str, **kw) -> dict:
        results = self.run(sql, **kw)
        bad = [r for r in results if not r.get("success")]
        if bad:
            raise SqlError(sql, f"{bad[0].get('error_code')}: {bad[0].get('error')}")
        return results[-1]

    def snapshots(self, schema: str, table: str) -> int:
        """The table's snapshot count, from SHOW TABLE HEALTH."""
        r = self.run(f"SHOW TABLE HEALTH IN SCHEMA {schema}", database=None)[-1]
        assert r.get("success"), r.get("error")
        cols = [c.lower() for c in r["columns"]]
        for row in r["rows"]:
            item = dict(zip(cols, row, strict=True))
            if str(item.get("name", "")).lower() == table:
                return int(item["snapshot_count"])
        raise AssertionError(f"{table} not in SHOW TABLE HEALTH")

    def refused(self, sql: str, needle: str | None = None, **kw) -> str:
        try:
            r = self.run(sql, **kw)[-1]
        except RuntimeError as exc:  # the worksheet's own guard answers 403
            text = str(exc)
            assert "-> 403" in text, text[:300]
            if needle:
                assert needle.lower() in text.lower(), text[:300]
            return "worksheet refused: " + text[text.find('"error"') :][:150]
        assert not r.get("success"), f"accepted: {sql}"
        text = f"{r.get('error_code')}: {r.get('error')}"
        if needle:
            assert needle.lower() in text.lower(), text
        return text[:160]

    # ── Part A: the docs examples ─────────────────────────────────────
    def rename(self, sql: str) -> str:
        for schema in SCHEMAS:
            sql = re.sub(rf"\b{schema}\b", f"{schema}_{self.stamp}", sql, flags=re.I)
        sql = re.sub(r"\biceberg_demo\b", f"qa_iceberg_demo_{self.stamp}", sql, flags=re.I)
        # `lake` the database, never inside a quoted string.
        parts = re.split(r"('(?:[^']|'')*')", sql)
        return "".join(
            p if i % 2 else re.sub(r"\blake\b", DB, p, flags=re.I) for i, p in enumerate(parts)
        )

    def task_runs(self, scope: tuple[str, str]) -> list[dict]:
        r = self.run(
            f"SHOW TASK RUNS IN SCHEMA {scope[0]}.{scope[1]} LIMIT 200",
            database=scope[0],
            schema=scope[1],
        )[-1]
        assert r.get("success"), r.get("error")
        return [dict(zip(r["columns"], row, strict=True)) for row in r["rows"]]

    def wait_runs(self, scope: tuple[str, str]) -> None:
        for _ in range(120):
            if not any(run["state"] in OPEN for run in self.task_runs(scope)):
                return
            time.sleep(1)
        raise AssertionError(f"runs did not finish: {self.task_runs(scope)}")

    def docs(self) -> None:
        for section, (_qualified, pages) in de.SECTIONS.items():
            database, schema = de.section_scope(section)
            scope = (self.rename(database), self.rename(schema))
            if scope[0] != DB:
                self.databases.append(scope[0])
            self.schemas.append(f"{scope[0]}.{scope[1]}")
            current: tuple[str, str] | None = None
            for page in pages:
                for example in de.examples(page):
                    if not example.run:
                        continue
                    sql = self.rename(example.sql)
                    for kind, name in de.created_objects(sql, *(current or scope)):
                        if kind == "database" and name not in self.databases:
                            self.databases.append(name)
                        elif kind == "schema" and name not in self.schemas:
                            self.schemas.append(name)

                    def one(sql=sql, example=example, current=current, scope=scope):
                        db, sc = current or (DB, None)
                        results = self.run(sql, database=db, schema=sc, label=example.label)
                        for _ in range(60 if example.waits else 0):
                            if results[-1].get("success"):
                                break
                            time.sleep(1)
                            results = self.run(sql, database=db, schema=sc, label=example.label)
                        last = results[-1]
                        if example.fails:
                            assert (
                                not last.get("success") and last.get("error_code") == example.fails
                            ), (
                                f"expected {example.fails}, got "
                                f"{last.get('error_code')} {last.get('error')}"
                            )
                        else:
                            bad = [
                                f"{r.get('error_code')} {r.get('error')}"
                                for r in results
                                if not r.get("success")
                            ]
                            assert not bad, "; ".join(bad)[:500]
                        if de.queues_work(sql):
                            self.wait_runs(scope)
                        return f"{len(results)} statements"

                    self.check("A", example.label, one)
                    current = scope
            if section in ("tasks", "stages", "sql"):

                def runs_fine(scope=scope):
                    self.wait_runs(scope)
                    failed = [r for r in self.task_runs(scope) if r["state"] not in FINE]
                    assert not failed, failed[:3]
                    return f"{len(self.task_runs(scope))} runs"

                self.check("A", f"{section}: every task and pipe run finished", runs_fine)

    # ── Part B: the rest of the reference ─────────────────────────────
    def reference(self) -> None:
        s = f"syntax_{self.stamp}"
        fq = f"{DB}.{s}"
        self.schemas.append(fq)
        B = lambda name, fn: self.check("B", name, fn)  # noqa: E731

        B(
            "CREATE SCHEMA with COMMENT, SHOW SCHEMAS LIKE",
            lambda: (
                (
                    self.x(f"CREATE SCHEMA {fq} COMMENT = 'syntax suite'"),
                    self.q(f"SHOW SCHEMAS LIKE '{s}' IN DATABASE {DB}"),
                )[1]
                or (_ for _ in ()).throw(AssertionError("not listed"))
            ),
        )

        def create_table():
            self.x(f"""CREATE TABLE {fq}.t (
                id BIGINT NOT NULL, name VARCHAR(40), amount DECIMAL(10,2),
                at TIMESTAMP, tags VARIANT) PARTITION BY (BUCKET(4, id))
                COMMENT = 'syntax' RETENTION = 3 DAYS""")
            cols = [r[0].lower() for r in self.q(f"SHOW COLUMNS IN TABLE {fq}.t")]
            assert cols[:4] == ["id", "name", "amount", "at"], cols

        B("CREATE TABLE with NOT NULL, PARTITION BY, COMMENT, RETENTION", create_table)

        def column_default():
            self.x(
                f"CREATE TABLE {fq}.with_default (id INT NOT NULL, "
                "status VARCHAR(10) NOT NULL DEFAULT 'open', qty INT DEFAULT 2 + 3)"
            )
            self.x(f"INSERT INTO {fq}.with_default (id) VALUES (1)")
            self.x(f"INSERT INTO {fq}.with_default VALUES (2, 'shut', DEFAULT), (3, DEFAULT, 9)")
            self.x(f"UPDATE {fq}.with_default SET status = DEFAULT, qty = DEFAULT WHERE id = 2")
            rows = [list(r) for r in self.q(f"SELECT * FROM {fq}.with_default ORDER BY id")]
            assert rows == [[1, "open", 5], [2, "open", 5], [3, "open", 9]], rows
            self.refused(f"CREATE TABLE {fq}.bad_default (r DOUBLE DEFAULT random())", "constant")
            self.x(f"DROP TABLE {fq}.with_default")
            return "left out and DEFAULT both write the default; random() refused"

        B("NSQL-DDL-026 column DEFAULT in CREATE TABLE, INSERT and UPDATE", column_default)

        def add_required_column():
            self.x(f"CREATE TABLE {fq}.grows (id INT NOT NULL)")
            self.x(f"INSERT INTO {fq}.grows VALUES (1), (2)")
            self.x(f"ALTER TABLE {fq}.grows ADD COLUMN tier VARCHAR(10) NOT NULL DEFAULT 'basic'")
            self.x(f"INSERT INTO {fq}.grows (id) VALUES (3)")
            rows = [list(r) for r in self.q(f"SELECT id, tier FROM {fq}.grows ORDER BY id")]
            assert rows == [[1, "basic"], [2, "basic"], [3, "basic"]], rows
            self.refused(f"ALTER TABLE {fq}.grows ADD COLUMN z INT NOT NULL", "DEFAULT")
            self.x(f"DROP TABLE {fq}.grows")
            return "old and new rows read the default; NOT NULL without DEFAULT refused"

        B("NSQL-DDL-028 ADD COLUMN NOT NULL DEFAULT", add_required_column)

        def insert_one_snapshot():
            before = self.snapshots(fq, "t")
            self.x(f"INSERT INTO {fq}.t (id, name, amount) VALUES (1,'a',10),(2,'b',20),(3,'c',30)")
            self.x(
                f"INSERT INTO {fq}.t (id, name, amount) SELECT id + 10, name, amount FROM {fq}.t"
            )
            after = self.snapshots(fq, "t")
            assert after - before == 2, f"{after - before} snapshots for two INSERTs"
            assert self.q(f"SELECT COUNT(*), SUM(amount) FROM {fq}.t") == [[6, 120]] or [
                [int(a), float(b)] for a, b in self.q(f"SELECT COUNT(*), SUM(amount) FROM {fq}.t")
            ] == [[6, 120.0]]
            return "one snapshot per INSERT"

        B(
            "NSQL-DML-001 INSERT VALUES and INSERT SELECT commit one snapshot each",
            insert_one_snapshot,
        )

        def by_name():
            self.x(f"INSERT INTO {fq}.t BY NAME SELECT 'z' AS name, 99 AS id")
            [[name, amount]] = self.q(f"SELECT name, amount FROM {fq}.t WHERE id = 99")
            assert name == "z" and amount is None, (name, amount)
            return "matched by name; the column left out is NULL"

        B("NSQL-DML-002 INSERT BY NAME matches names, NULL for the rest", by_name)

        def not_null():
            before = self.q(f"SELECT COUNT(*) FROM {fq}.t")
            text = self.refused(f"INSERT INTO {fq}.t (name) VALUES ('no id')")
            assert self.q(f"SELECT COUNT(*) FROM {fq}.t") == before
            return text

        B("NSQL-DML-004 NOT NULL without default fails before writing", not_null)

        def update_delete_merge():
            self.x(f"CREATE TABLE {fq}.src (id BIGINT, amount DECIMAL(10,2))")
            self.x(f"INSERT INTO {fq}.src VALUES (1, 15), (4, 40)")
            self.x(f"UPDATE {fq}.t SET amount = amount + 1 WHERE id = 2")
            self.x(f"UPDATE {fq}.t SET amount = s.amount FROM {fq}.src s WHERE {fq}.t.id = s.id")
            self.x(f"DELETE FROM {fq}.t USING {fq}.src s WHERE {fq}.t.id = s.id + 10")
            self.x(f"""MERGE INTO {fq}.t AS t USING {fq}.src AS s ON t.id = s.id
                WHEN MATCHED AND s.amount > 100 THEN DELETE
                WHEN MATCHED THEN UPDATE SET amount = s.amount * 2
                WHEN NOT MATCHED THEN
                    INSERT (id, name, amount) VALUES (s.id, 'merged', s.amount)""")
            got = {
                int(i): None if a is None else float(a)
                for i, a in self.q(f"SELECT id, amount FROM {fq}.t ORDER BY id")
            }
            want = {1: 30.0, 2: 21.0, 3: 30.0, 4: 40.0, 12: 20.0, 13: 30.0, 99: None}
            assert got == want, got

        B("UPDATE, UPDATE FROM, DELETE USING, MERGE with three clauses", update_delete_merge)

        def overwrite():
            before = self.snapshots(fq, "src")
            self.x(f"INSERT OVERWRITE INTO {fq}.src SELECT id * 100, amount FROM {fq}.src")
            after = self.snapshots(fq, "src")
            assert sorted(int(r[0]) for r in self.q(f"SELECT id FROM {fq}.src")) == [100, 400]
            assert after - before == 1, f"{after - before} snapshots"

        B("NSQL-DML-003 INSERT OVERWRITE replaces all rows in one snapshot", overwrite)

        def transaction():
            before = self.q(f"SELECT COUNT(*) FROM {fq}.t")
            self.x(f"BEGIN; INSERT INTO {fq}.t (id) VALUES (500); ROLLBACK;")
            assert self.q(f"SELECT COUNT(*) FROM {fq}.t") == before
            self.x(
                f"BEGIN; INSERT INTO {fq}.t (id) VALUES (501); "
                f"UPDATE {fq}.t SET amount = 5 WHERE id = 501; COMMIT;"
            )
            assert [[float(a)] for [a] in self.q(f"SELECT amount FROM {fq}.t WHERE id = 501")] == [
                [5.0]
            ]

        B("BEGIN / ROLLBACK leaves nothing, BEGIN / COMMIT keeps both", transaction)

        def queries():
            rows = self.q(f"""WITH x AS (SELECT id, amount, name FROM {fq}.t)
                SELECT id, amount, ROW_NUMBER() OVER (ORDER BY amount DESC NULLS LAST, id) AS rn,
                       SUM(amount) OVER (ORDER BY id
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running
                FROM x QUALIFY rn <= 3 ORDER BY rn""")
            assert len(rows) == 3 and float(rows[0][1]) == 40.0, rows
            u = self.q("SELECT 1 AS a, 2 AS b UNION ALL BY NAME SELECT 3 AS b, 4 AS a ORDER BY a")
            assert [[int(a), int(b)] for a, b in u] == [[1, 2], [4, 3]], u
            g = self.q(f"""SELECT name IS NULL AS no_name, COUNT(*), MIN(id), MAX(id)
                FROM {fq}.t GROUP BY 1 HAVING COUNT(*) > 0 ORDER BY 1""")
            assert len(g) >= 1, g
            j = self.q(f"""SELECT a.id FROM {fq}.t a LEFT JOIN {fq}.t b ON a.id = b.id + 1
                WHERE b.id IS NULL ORDER BY a.id LIMIT 3""")
            assert j, j
            return f"{len(rows)} ranked, union by name, group, anti-join"

        B("SELECT: CTE, window, QUALIFY, UNION ALL BY NAME, GROUP BY/HAVING, joins", queries)

        def semi_structured():
            self.x(
                f"""INSERT INTO {fq}.t (id, tags)
                    SELECT 700, PARSE_JSON('{{"k": [1, 2, 3], "s": "x"}}')"""
            )
            rows = self.q(f"""SELECT f.value::INT FROM {fq}.t,
                LATERAL FLATTEN(input => tags:k) f WHERE id = 700 ORDER BY 1""")
            assert [int(r[0]) for r in rows] == [1, 2, 3], rows
            [[sv]] = self.q(f"SELECT tags:s::VARCHAR FROM {fq}.t WHERE id = 700")
            assert sv == "x", sv

        B("VARIANT, PARSE_JSON, path access, LATERAL FLATTEN", semi_structured)

        def pivot():
            rows = self.q(f"""SELECT * FROM
                (SELECT name, amount FROM {fq}.t WHERE name IN ('a','b'))
                PIVOT (SUM(amount) FOR name IN ('a', 'b'))""")
            assert len(rows) == 1, rows

        B("PIVOT", pivot)

        def explain():
            rows = self.q(f"EXPLAIN SELECT COUNT(*) FROM {fq}.t WHERE id > 1")
            assert rows, "empty plan"

        B("EXPLAIN", explain)

        def alter_table():
            self.x(f"ALTER TABLE {fq}.t ADD COLUMN note VARCHAR(10)")
            self.x(f"ALTER TABLE {fq}.t RENAME COLUMN note TO memo")
            self.x(f"ALTER TABLE {fq}.t ALTER COLUMN memo SET DATA TYPE VARCHAR(50)")
            self.x(f"ALTER TABLE {fq}.t SET COMMENT = 'changed'")
            self.x(f"ALTER TABLE {fq}.t SET RETENTION = 5 DAYS")
            self.x(f"UPDATE {fq}.t SET memo = 'm' WHERE id = 1")
            assert self.q(f"SELECT memo FROM {fq}.t WHERE id = 1") == [["m"]]
            self.x(f"ALTER TABLE {fq}.t DROP COLUMN memo")
            cols = [r[0].lower() for r in self.q(f"SHOW COLUMNS IN TABLE {fq}.t")]
            assert "memo" not in cols and "note" not in cols, cols

        B(
            "ALTER TABLE ADD / RENAME / SET DATA TYPE / SET COMMENT / RETENTION / DROP COLUMN",
            alter_table,
        )

        def rename_table():
            self.x(f"CREATE TABLE {fq}.r1 (x INT)")
            self.x(f"INSERT INTO {fq}.r1 VALUES (1), (2)")
            self.x(f"CREATE VIEW {fq}.rv AS SELECT SUM(x) AS s FROM {fq}.r1")
            text = self.refused(f"ALTER TABLE {fq}.r1 RENAME TO r2", "read table")
            assert [[int(v)] for [v] in self.q(f"SELECT s FROM {fq}.rv")] == [[3]]
            self.x(f"DROP VIEW {fq}.rv")
            self.x(f"ALTER TABLE {fq}.r1 RENAME TO r2")
            assert [[int(v)] for [v] in self.q(f"SELECT SUM(x) FROM {fq}.r2")] == [[3]]
            self.refused(f"SELECT * FROM {fq}.r1", "does not exist")
            self.x(f"DROP TABLE {fq}.r2")
            return f"renamed with its rows; refused while a view reads it: {text}"

        B("NSQL-DDL-027 ALTER TABLE ... RENAME TO keeps the rows", rename_table)

        def views():
            self.x(
                f"CREATE OR REPLACE VIEW {fq}.v COMMENT = 'v' "
                f"AS SELECT id, amount FROM {fq}.t WHERE amount > 0"
            )
            assert self.q(f"DESCRIBE VIEW {fq}.v")
            assert any(r for r in self.q(f"SHOW VIEWS IN SCHEMA {fq}"))
            self.x(f"CREATE VIEW {fq}.v2 AS SELECT id FROM {fq}.v")
            self.x(f"DROP VIEW {fq}.v2")

        B("CREATE [OR REPLACE] VIEW, view on a view, DESCRIBE VIEW, SHOW VIEWS, DROP VIEW", views)
        B(
            "refused as reserved: SECURE VIEW",
            lambda: self.refused(
                f"CREATE SECURE VIEW {fq}.sv AS SELECT id FROM {fq}.t", "SECURE VIEW"
            ),
        )

        def time_travel():
            [[n]] = self.q(f"SELECT COUNT(*) FROM {fq}.t")
            time.sleep(2)
            self.x(f"DELETE FROM {fq}.t WHERE id > 100")
            [[old]] = self.q(f"SELECT COUNT(*) FROM {fq}.t AT (OFFSET => -1 SECOND)")
            assert int(old) == int(n), (old, n)
            self.x(f"CREATE TABLE {fq}.t_before AS SELECT * FROM {fq}.t AT (OFFSET => -1 SECOND)")
            [[copied]] = self.q(f"SELECT COUNT(*) FROM {fq}.t_before")
            assert int(copied) == int(n), copied

        B("time travel AT (OFFSET => ...) and CTAS from the past", time_travel)

        def undrop():
            self.x(f"DROP TABLE {fq}.t_before")
            self.x(f"UNDROP TABLE {fq}.t_before")
            assert self.q(f"SELECT COUNT(*) FROM {fq}.t_before")

        B("DROP TABLE then UNDROP TABLE", undrop)

        # Zero-copy clones and UNDROP of a schema and a database, each with
        # the rows it must give (grammar/ddl.md, NSQL-DDL-029..032).
        cs = f"{DB}.clone_{self.stamp}"
        self.schemas.append(cs)

        def ids(table: str) -> list[int]:
            return [int(r[0]) for r in self.q(f"SELECT id FROM {table} ORDER BY id")]

        def table_clone():
            self.x(f"CREATE SCHEMA {cs}")
            self.x(f"CREATE TABLE {cs}.base (id INT, v VARCHAR)")
            self.x(f"INSERT INTO {cs}.base VALUES (1, 'a'), (2, 'b'), (3, 'c')")
            self.x(f"CREATE TABLE {cs}.copy CLONE {cs}.base")
            assert ids(f"{cs}.copy") == [1, 2, 3], ids(f"{cs}.copy")
            self.x(f"INSERT INTO {cs}.copy VALUES (4, 'd')")
            self.x(f"DELETE FROM {cs}.base WHERE id = 1")
            assert ids(f"{cs}.base") == [2, 3], ids(f"{cs}.base")
            assert ids(f"{cs}.copy") == [1, 2, 3, 4], ids(f"{cs}.copy")
            return "same rows, then independent"

        B("CREATE TABLE ... CLONE: same rows, then source and clone change apart", table_clone)

        def clone_kinds():
            time.sleep(2)
            self.x(f"INSERT INTO {cs}.base VALUES (5, 'e')")
            self.x(f"CREATE TABLE {cs}.earlier CLONE {cs}.base AT (OFFSET => -1 SECOND)")
            assert ids(f"{cs}.earlier") == [2, 3], ids(f"{cs}.earlier")
            self.x(f"CREATE TABLE {cs}.copy2 CLONE {cs}.copy")
            assert ids(f"{cs}.copy2") == [1, 2, 3, 4], ids(f"{cs}.copy2")
            self.refused(f"CREATE TABLE {cs}.copy CLONE {cs}.base", "LAKESPACE_OBJECT_EXISTS")
            self.x(f"CREATE TABLE IF NOT EXISTS {cs}.copy CLONE {cs}.base")
            self.x(f"CREATE OR REPLACE TABLE {cs}.copy2 CLONE {cs}.base")
            assert ids(f"{cs}.copy2") == [2, 3, 5], ids(f"{cs}.copy2")
            return "AT, clone of a clone, IF NOT EXISTS, OR REPLACE"

        B("CLONE AT (OFFSET => ...), clone of a clone, IF NOT EXISTS, OR REPLACE", clone_kinds)

        def clone_outlives_source():
            self.x(f"DROP TABLE {cs}.base")
            assert ids(f"{cs}.copy") == [1, 2, 3, 4], ids(f"{cs}.copy")
            assert ids(f"{cs}.earlier") == [2, 3], ids(f"{cs}.earlier")
            self.x(f"UNDROP TABLE {cs}.base")
            assert ids(f"{cs}.base") == [2, 3, 5], ids(f"{cs}.base")
            self.refused(f"UNDROP TABLE {cs}.base", "LAKESPACE_OBJECT_NOT_FOUND")
            return "clones read on; the source comes back"

        B(
            "a clone reads on after DROP of its source; UNDROP of a live name is refused",
            clone_outlives_source,
        )

        def undrop_names():
            self.x(f"CREATE TABLE {cs}.u (id INT)")
            self.x(f"INSERT INTO {cs}.u VALUES (1)")
            self.x(f"DROP TABLE {cs}.u")
            self.x(f"CREATE TABLE {cs}.u (id INT)")
            self.refused(f"UNDROP TABLE {cs}.u", "LAKESPACE_OBJECT_EXISTS")
            # A one-part new name stays in the table's own schema.
            self.x(f"UNDROP TABLE {cs}.u RENAME TO u_old", database=None)
            assert ids(f"{cs}.u_old") == [1], ids(f"{cs}.u_old")
            assert ids(f"{cs}.u") == [], ids(f"{cs}.u")
            self.refused(f"UNDROP TABLE {cs}.u", "LAKESPACE_OBJECT_NOT_FOUND")
            return "taken name refused, restored under another name"

        B(
            "UNDROP TABLE: a name taken again is refused, RENAME TO restores beside it",
            undrop_names,
        )

        cs2 = f"{DB}.clone_copy_{self.stamp}"
        self.schemas.append(cs2)

        def schema_clone():
            self.x(f"CREATE VIEW {cs}.big AS SELECT id FROM {cs}.base WHERE id > 2")
            self.x(f"CREATE SCHEMA {cs2} CLONE {cs}")
            assert ids(f"{cs2}.base") == [2, 3, 5], ids(f"{cs2}.base")
            assert ids(f"{cs2}.copy") == [1, 2, 3, 4], ids(f"{cs2}.copy")
            assert ids(f"{cs2}.big") == [3, 5], ids(f"{cs2}.big")
            # The cloned view reads the cloned table, not the source.
            self.x(f"INSERT INTO {cs2}.base VALUES (9, 'z')")
            assert ids(f"{cs2}.big") == [3, 5, 9], ids(f"{cs2}.big")
            assert ids(f"{cs}.big") == [3, 5], ids(f"{cs}.big")
            self.refused(
                f"CREATE OR REPLACE SCHEMA {cs2} CLONE {cs}", "LAKESPACE_FEATURE_UNSUPPORTED"
            )
            return "tables and the view, the view reads the clone"

        B("CREATE SCHEMA ... CLONE: tables and views, a view reads the cloned table", schema_clone)

        def schema_undrop():
            self.x(f"DROP SCHEMA {cs2} CASCADE")
            self.refused(f"SELECT COUNT(*) FROM {cs2}.base", "LAKESPACE_OBJECT_NOT_FOUND")
            self.x(f"UNDROP SCHEMA {cs2}")
            assert ids(f"{cs2}.base") == [2, 3, 5, 9], ids(f"{cs2}.base")
            assert ids(f"{cs2}.big") == [3, 5, 9], ids(f"{cs2}.big")
            self.refused(f"UNDROP SCHEMA {cs2}", "LAKESPACE_OBJECT_EXISTS")
            return "tables and the view come back"

        B(
            "DROP SCHEMA CASCADE then UNDROP SCHEMA (tables and views); live name refused",
            schema_undrop,
        )

        def database_undrop():
            name = f"qa_undrop_db_{self.stamp}"
            self.databases.append(name)
            self.x(f"CREATE DATABASE {name}")
            self.x(f"CREATE TABLE {name}.public.k (id INT)")
            self.x(f"INSERT INTO {name}.public.k VALUES (1), (2)")
            self.x(f"CREATE VIEW {name}.public.kv AS SELECT id FROM {name}.public.k WHERE id > 1")
            self.refused(f"CREATE DATABASE {name}_c CLONE {name}", "LAKESPACE_FEATURE_UNSUPPORTED")
            self.x(f"DROP DATABASE {name} CASCADE")
            assert not self.q(f"SHOW DATABASES LIKE '{name}'")
            self.x(f"UNDROP DATABASE {name}")
            assert ids(f"{name}.public.k") == [1, 2], ids(f"{name}.public.k")
            assert ids(f"{name}.public.kv") == [2], ids(f"{name}.public.kv")
            self.refused(f"UNDROP DATABASE {name}", "LAKESPACE_OBJECT_EXISTS")
            return "the database, its table and view come back"

        B(
            "DROP DATABASE CASCADE then UNDROP DATABASE; DATABASE CLONE and live name refused",
            database_undrop,
        )

        def maintenance():
            for i in range(4):
                self.x(f"INSERT INTO {fq}.src VALUES ({i}, {i})")
            assert self.q(f"SHOW TABLE HEALTH IN SCHEMA {fq}")
            self.x(f"ALTER TABLE {fq}.src OPTIMIZE")
            self.x(f"ALTER TABLE {fq}.src EXPIRE SNAPSHOTS OLDER THAN 30 DAYS DRY RUN")
            [[n]] = self.q(f"SELECT COUNT(*) FROM {fq}.src")
            assert int(n) == 6, n

        B("SHOW TABLE HEALTH, OPTIMIZE, EXPIRE SNAPSHOTS DRY RUN (rows kept)", maintenance)

        def stream_offset():
            self.x(f"CREATE TABLE {fq}.ev (id INT)")
            self.x(f"CREATE STREAM {fq}.ev_s ON TABLE {fq}.ev")
            self.x(f"CREATE TABLE {fq}.ev_sink (id INT)")
            self.x(f"INSERT INTO {fq}.ev VALUES (1), (2)")
            self.x(f"BEGIN; INSERT INTO {fq}.ev_sink SELECT id FROM {fq}.ev_s; ROLLBACK;")
            [[pending]] = self.q(f"SELECT COUNT(*) FROM {fq}.ev_s")
            assert int(pending) == 2, f"rolled-back read moved the offset: {pending}"
            self.x(f"INSERT INTO {fq}.ev_sink SELECT id FROM {fq}.ev_s")
            [[left]] = self.q(f"SELECT COUNT(*) FROM {fq}.ev_s")
            assert int(left) == 0, f"committed read did not move the offset: {left}"
            assert self.q(f"SHOW STREAMS IN SCHEMA {fq}") and self.q(f"DESCRIBE STREAM {fq}.ev_s")
            return "rollback kept 2, commit consumed them"

        B("NSQL-STRM-002 stream offset moves on commit, not on rollback", stream_offset)

        def task():
            self.x(f"""CREATE TASK {fq}.tk SCHEDULE = EVERY 60 MINUTES
                AS INSERT INTO {fq}.ev_sink SELECT id FROM {fq}.ev_s""")
            self.x(f"INSERT INTO {fq}.ev VALUES (3)")
            self.x(f"EXECUTE TASK {fq}.tk")
            self.wait_runs((DB, s))
            assert [[int(v)] for [v] in self.q(f"SELECT MAX(id) FROM {fq}.ev_sink")] == [[3]]
            self.x(f"ALTER TASK {fq}.tk RESUME")
            self.x(f"ALTER TASK {fq}.tk SUSPEND")
            assert self.q(f"DESCRIBE TASK {fq}.tk") and self.q(f"SHOW TASKS IN SCHEMA {fq}")
            self.x(f"DROP TASK {fq}.tk")

        B("CREATE / EXECUTE / ALTER / DESCRIBE / DROP TASK on a stream", task)

        def dynamic_table():
            self.x(f"""CREATE DYNAMIC TABLE {fq}.dt TARGET_LAG = 1 MINUTE
                AS SELECT COUNT(*) AS n FROM {fq}.ev""")
            self.x(f"ALTER DYNAMIC TABLE {fq}.dt REFRESH")
            for _ in range(60):
                rows = self.run(f"SELECT n FROM {fq}.dt")[-1]
                if rows.get("success") and rows.get("rows"):
                    break
                time.sleep(1)
            assert [[int(v)] for [v] in self.q(f"SELECT n FROM {fq}.dt")] == [[3]]
            self.x(f"ALTER DYNAMIC TABLE {fq}.dt SUSPEND")
            self.x(f"ALTER DYNAMIC TABLE {fq}.dt RESUME")
            assert self.q(f"DESCRIBE DYNAMIC TABLE {fq}.dt")

        B("CREATE / REFRESH / SUSPEND / RESUME / DESCRIBE DYNAMIC TABLE", dynamic_table)

        def functions():
            self.x(f"CREATE OR REPLACE FUNCTION {fq}.plus_one(x INT) RETURNS INT AS 'x + 1'")
            assert [[int(v)] for [v] in self.q(f"SELECT {fq}.plus_one(41)")] == [[42]]
            assert self.q(f"SHOW USER FUNCTIONS IN SCHEMA {fq}")
            self.x(f"DROP FUNCTION {fq}.plus_one")

        B("CREATE FUNCTION, call it, SHOW USER FUNCTIONS, DROP FUNCTION", functions)

        def stage_files():
            self.x(f"CREATE STAGE {fq}.st COMMENT = 'suite'")
            self.x(
                f"COPY INTO @{fq}.st/out/ FROM (SELECT id, amount FROM {fq}.t ORDER BY id) "
                "FORMAT = (TYPE = CSV)"
            )
            listed = self.q(f"LIST @{fq}.st/out/ LIKE '%csv%'")
            assert listed, "nothing unloaded"
            self.x(f"CREATE TABLE {fq}.loaded (id BIGINT, amount DECIMAL(10,2))")
            self.x(f"COPY INTO {fq}.loaded FROM @{fq}.st/out/ FORMAT = (TYPE = CSV)")
            [[a]] = self.q(f"SELECT COUNT(*) FROM {fq}.loaded")
            [[b]] = self.q(f"SELECT COUNT(*) FROM {fq}.t")
            assert int(a) == int(b), (a, b)
            assert self.q(f"SELECT COUNT(*) FROM @{fq}.st/out/ (FORMAT => (TYPE = CSV))")
            self.q("SHOW LOADS")
            self.x(f"REMOVE @{fq}.st/out/")
            assert not self.q(f"LIST @{fq}.st/out/"), "files left"
            assert self.q(f"DESCRIBE STAGE {fq}.st") and self.q(f"SHOW STAGES IN SCHEMA {fq}")

        B("STAGE: unload, LIST LIKE, COPY INTO table, query file, SHOW LOADS, REMOVE", stage_files)

        def session():
            assert self.q(f"USE SCHEMA {fq}; DESCRIBE SESSION")
            rows = self.q("SHOW QUERIES LIMIT 5")
            assert rows
            return f"{len(rows)} queries listed"

        B("USE SCHEMA, DESCRIBE SESSION, SHOW QUERIES", session)

        def describe_query():
            r = self.x("SELECT 1")
            qid = r.get("query_id") or (r.get("engine_error") or {}).get("query_id")
            if not qid:
                qid = self.q("SHOW QUERIES LIMIT 1")[0][0]
            assert self.q(f"DESCRIBE QUERY '{qid}'")

        B("DESCRIBE QUERY", describe_query)

        role = f"QA_SYNTAX_{self.stamp}".upper()
        self.cleanup.append(f"DROP ROLE IF EXISTS {role}")

        def roles():
            self.x(f"CREATE ROLE {role} COMMENT = 'syntax suite'")
            self.x(f"CREATE ROLE IF NOT EXISTS {role}")
            assert self.q(f"SHOW ROLES LIKE '{role.lower()}'")
            self.x(f"GRANT USAGE ON SCHEMA {fq} TO ROLE {role}")
            self.x(f"GRANT SELECT ON TABLE {fq}.t TO ROLE {role}")
            grants = self.q(f"SHOW GRANTS TO ROLE {role}")
            assert any("SELECT" in str(g).upper() for g in grants), grants
            self.x(f"REVOKE SELECT ON TABLE {fq}.t FROM ROLE {role}")
            self.x(f"REVOKE USAGE ON SCHEMA {fq} FROM ROLE {role}")
            self.x(f"DROP ROLE {role}")

        B("CREATE ROLE, SHOW ROLES LIKE, GRANT / SHOW GRANTS / REVOKE, DROP ROLE", roles)

        B(
            "NSQL-GOV-006 DROP ROLE ACCOUNTADMIN is refused",
            lambda: self.refused("DROP ROLE ACCOUNTADMIN", "ACCOUNTADMIN"),
        )
        B(
            "NSQL-GOV-006 ALTER ROLE ACCOUNTADMIN is refused",
            lambda: self.refused("ALTER ROLE ACCOUNTADMIN SET COMMENT = 'x'", "ACCOUNTADMIN"),
        )
        B(
            "NSQL-GOV-006 REVOKE ACCOUNTADMIN is refused",
            lambda: self.refused("REVOKE ROLE ACCOUNTADMIN FROM USER admin", "ACCOUNTADMIN"),
        )

        def password_in_sql():
            text = self.refused(f"CREATE USER qa_pw_{self.stamp} PASSWORD = 'secret-in-text'")
            assert "secret-in-text" not in text, "the password was echoed"
            return text

        B("NSQL-GOV-008 a password in SQL text is refused and not echoed", password_in_sql)

        conn = f"qa_conn_{self.stamp}"
        self.cleanup.append(f"DROP CONNECTION IF EXISTS {conn}")

        def connection():
            self.x(f"""CREATE CONNECTION IF NOT EXISTS {conn} TYPE = POSTGRES
                ENDPOINT = 'postgres.invalid:5432/none' SECRET = 'lakespace://{conn}'
                COMMENT = 'suite'""")
            assert self.q("SHOW CONNECTIONS") and self.q(f"DESCRIBE CONNECTION {conn}")
            self.x(f"ALTER CONNECTION {conn} SET COMMENT = 'changed'")
            self.x(f"DROP CONNECTION IF EXISTS {conn}")

        B("CREATE / SHOW / DESCRIBE / ALTER / DROP CONNECTION", connection)

        def database_lifecycle():
            name = f"qa_syntax_db_{self.stamp}"
            self.databases.append(name)
            self.x(f"CREATE DATABASE IF NOT EXISTS {name}")
            assert self.q(f"SHOW DATABASES LIKE '{name}'")
            self.x(f"USE DATABASE {name}")
            self.x(f"CREATE TABLE {name}.public.k (x INT)")
            self.refused(f"DROP DATABASE {name} RESTRICT")
            self.x(f"DROP DATABASE IF EXISTS {name} CASCADE")
            assert not self.q(f"SHOW DATABASES LIKE '{name}'")

        B(
            "CREATE DATABASE IF NOT EXISTS, USE DATABASE, DROP RESTRICT / CASCADE",
            database_lifecycle,
        )

        for name, sql, needle in [
            ("TRUNCATE TABLE", f"TRUNCATE TABLE {fq}.t", "TRUNCATE"),
            (
                "CREATE MATERIALIZED VIEW",
                f"CREATE MATERIALIZED VIEW {fq}.mv AS SELECT 1",
                "materialized",
            ),
            (
                "DUPLICATE KEY / DISTRIBUTED BY",
                f"CREATE TABLE {fq}.dk (a INT) DUPLICATE KEY(a) DISTRIBUTED BY HASH(a)",
                None,
            ),
            ("USE <database>", f"USE {DB}", "USE"),
            ("DESC <table>", f"DESC {fq}.t", None),
        ]:
            B(f"refused: {name}", lambda sql=sql, needle=needle: self.refused(sql, needle))

        def drop_all():
            self.x(f"DROP STREAM {fq}.ev_s")
            self.x(f"DROP STAGE {fq}.st")
            self.x(f"DROP DYNAMIC TABLE {fq}.dt")
            self.x(f"DROP TABLE IF EXISTS {fq}.loaded")

        B("DROP STREAM / STAGE / DYNAMIC TABLE / TABLE IF EXISTS", drop_all)

    def finish(self) -> None:
        for sql in self.cleanup:
            self.run(sql, database=None)
        for name in reversed(self.schemas):
            self.check(
                "cleanup",
                f"drop {name}",
                lambda name=name: self.x(f"DROP SCHEMA IF EXISTS {name} CASCADE", database=None),
            )
        for name in self.databases:
            self.check(
                "cleanup",
                f"drop database {name}",
                lambda name=name: self.x(f"DROP DATABASE IF EXISTS {name} CASCADE", database=None),
            )


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=2)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--parts", default="AB")
    args = ap.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)

    client = Client()
    rounds, memory_points = [], [{"at": "start", **memory()}]
    connections = [{"at": "start", "count": engine_connections()}]
    for n in range(1, args.rounds + 1):
        stamp = f"r{n}_{dt.datetime.now():%H%M%S}"
        print(f"round {n} ({stamp})", flush=True)
        r = Round(client, stamp)
        sampler = Sampler()
        sampler.start()
        started = time.perf_counter()
        try:
            if "A" in args.parts:
                r.docs()
            if "B" in args.parts:
                r.reference()
        finally:
            r.finish()
            sampler.stop.set()
            sampler.join()
        time.sleep(10)
        memory_points.append({"at": f"after round {n}", **memory()})
        connections.append({"at": f"after round {n}", "count": engine_connections()})
        engine = [t["engine_ms"] for t in r.timings if t.get("engine_ms") is not None and t["ok"]]
        rounds.append(
            {
                "round": n,
                "stamp": stamp,
                "seconds": round(time.perf_counter() - started, 1),
                "checks": r.checks,
                "failed": [c for c in r.checks if not c["ok"]],
                "statements": len(r.timings),
                "engine_ms": {
                    "median": statistics.median(engine) if engine else None,
                    "p95": sorted(engine)[int(len(engine) * 0.95)] if engine else None,
                    "max": max(engine) if engine else None,
                },
                "slowest": sorted(
                    (t for t in r.timings if t.get("engine_ms")), key=lambda t: -t["engine_ms"]
                )[:10],
                "peak_mib": sampler.peak,
            }
        )
    results = {"rounds": rounds, "memory": memory_points, "engine_connections": connections}
    (args.out / "results.json").write_text(json.dumps(results, indent=2, default=str))

    lines = ["# SQL syntax suite on prod-local", ""]
    for rd in rounds:
        ok = sum(c["ok"] for c in rd["checks"])
        lines += [
            f"## Round {rd['round']}: {ok}/{len(rd['checks'])} checks pass, "
            f"{rd['statements']} statements, {rd['seconds']} s",
            "",
            f"Engine time per statement: median {rd['engine_ms']['median']} ms, "
            f"p95 {rd['engine_ms']['p95']} ms, max {rd['engine_ms']['max']} ms.",
            "",
        ]
        for c in rd["failed"]:
            lines.append(f"- FAIL {c['part']} {c['name']}: {c['detail'][:300]}")
        lines += ["", "| container | peak MiB |", "| --- | ---: |"]
        lines += [f"| {k} | {v} |" for k, v in sorted(rd["peak_mib"].items())]
        lines.append("")
    lines += [
        "## Memory between rounds (MiB)",
        "",
        "| container | " + " | ".join(p["at"] for p in memory_points) + " |",
        "| --- |" + " ---: |" * len(memory_points),
    ]
    for name in sorted(memory_points[0]):
        if name == "at":
            continue
        lines.append(
            f"| {name} | " + " | ".join(str(p.get(name, "")) for p in memory_points) + " |"
        )
    lines += [
        "",
        "## Gateway connections to the engine database",
        "",
        "| " + " | ".join(c["at"] for c in connections) + " |",
        "|" + " ---: |" * len(connections),
        "| " + " | ".join(str(c["count"]) for c in connections) + " |",
    ]
    (args.out / "report.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0 if all(not rd["failed"] for rd in rounds) else 1


if __name__ == "__main__":
    sys.exit(main())
