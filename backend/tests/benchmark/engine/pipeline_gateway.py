"""Stream pipelines on the LakeSpace gateway (grammar/pipelines.md §7).

Generates an ``orders`` fact table and a ``customers`` dimension with DuckDB
(``range`` and hashes, so no extension download), loads both into Iceberg
with ``CREATE TABLE ... AS SELECT`` and measures ``CREATE STREAM PIPELINE``
on four query shapes, each once as LakeSpace chooses (``AUTO``) and once with
``REFRESH_MODE = FULL`` as the baseline that recomputes the whole query:

- ``grouped``: revenue, order count and largest order per segment and
  nation over ``orders`` joined to ``customers`` (125 groups);
- ``grouped_sum``: the same groups with sums, counts and an average only,
  which keep running totals (``aggregate``);
- ``per_customer``: revenue and order count per customer (one group per
  customer);
- ``keyed``: one row per order with its customer's segment, ``PRIMARY KEY
  (order_id)``.

Measurements, all from the engine database's run records (one clock):

1. **Change runs**: an ``INSERT`` of ``n`` new orders, an ``UPDATE`` of
   ``n`` and a ``DELETE`` of ``n`` for each ``--changes`` size. Freshness is
   the source commit to the end of the run that published it (the last run
   to finish before the target equals the query again); the run's own time
   is its start to its end.
2. **Continuous inserts**: both ``AUTO`` pipelines live while a writer
   inserts ``--stream-rows`` orders every ``--stream-every`` seconds for
   ``--stream-seconds``; freshness per insert as above.
3. **Compaction**: reads of the keyed target after the stream (its runs
   add small files; ``AUTO_COMPACT`` is off until then), then after one
   compaction run.

After every change the target is compared with the query over the current
sources. Exits 1 on any wrong answer, failed run or timeout. Timings are
reported, never gated.

Run from ``backend/`` with the catalog stack started::

    LAKESPACE_GATEWAY_BIN=... LAKESPACE_INSPECT_TEST_CATALOG=engine/catalog-stack \\
    uv run --locked --with duckdb==2.0.1 python -m tests.benchmark.engine.pipeline_gateway \\
        --out /tmp/pipeline
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import statistics
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

from app.sql_frontend.engine.gateway import GatewayClient
from tests.benchmark.engine.ssb_gateway import public_key
from tests.benchmark.engine.tpch_gateway import (
    KEY,
    PRINCIPAL,
    ROLE,
    canonical,
    free_port,
    gateway,
    iceberg_config,
    nearest_rank,
    open_session,
    rows_of,
    stack_values,
)

#: Engine database schema of the run records.
ENGINE = "lakespace_engine"
#: New orders take ids from here up, clear of the generated ones.
NEW_IDS = 1_000_000_000
#: Longest wait for one run, in seconds.
RUN_TIMEOUT = 900

SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]

GROUPED = """SELECT c.segment, c.nation, SUM(o.amount) AS revenue, COUNT(*) AS orders,
       MAX(o.amount) AS biggest
FROM {lake}.orders o JOIN {lake}.customers c ON c.customer_id = o.customer_id
GROUP BY c.segment, c.nation"""
GROUPED_SUM = """SELECT c.segment, c.nation, SUM(o.amount) AS revenue, COUNT(*) AS orders,
       AVG(o.amount) AS mean
FROM {lake}.orders o JOIN {lake}.customers c ON c.customer_id = o.customer_id
GROUP BY c.segment, c.nation"""
PER_CUSTOMER = """SELECT o.customer_id, c.segment, SUM(o.amount) AS revenue, COUNT(*) AS orders
FROM {lake}.orders o JOIN {lake}.customers c ON c.customer_id = o.customer_id
GROUP BY o.customer_id, c.segment"""
KEYED = """SELECT o.order_id, o.amount, o.status, c.segment
FROM {lake}.orders o JOIN {lake}.customers c ON c.customer_id = o.customer_id
WHERE o.amount > 100"""
#: What compares a target with its query: every row for grouped, an
#: order-independent digest for keyed.
CHECKS = {
    "grouped": "SELECT * FROM ({query}) q ORDER BY segment, nation",
    "grouped_sum": "SELECT * FROM ({query}) q ORDER BY segment, nation",
    "per_customer": "SELECT count(*), sum(revenue), sum(orders), sum(customer_id * orders), "
                    "sum(revenue * (customer_id % 7)) FROM ({query}) q",
    "keyed": "SELECT count(*), sum(amount), sum(order_id), count(DISTINCT order_id), "
             "sum(CASE WHEN status = 'F' THEN amount ELSE 0 END) FROM ({query}) q",
}
SHAPES = {"grouped": GROUPED, "grouped_sum": GROUPED_SUM, "per_customer": PER_CUSTOMER,
          "keyed": KEYED}


def generate(duckdb: Any, orders: int, customers: int, directory: Path) -> dict[str, int]:
    """The two Parquet files and their row counts."""
    directory.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    segments = ", ".join(f"'{s}'" for s in SEGMENTS)
    con.execute(f"""COPY (SELECT range::BIGINT AS customer_id,
                     ([{segments}])[1 + (hash(range, 1) % 5)::INTEGER] AS segment,
                     (hash(range, 2) % 25)::INTEGER AS nation
                   FROM range({customers}))
                 TO '{directory / 'customers.parquet'}' (FORMAT PARQUET)""")
    con.execute(f"""COPY (SELECT range::BIGINT AS order_id,
                     (hash(range, 3) % {customers})::BIGINT AS customer_id,
                     (1 + hash(range, 4) % 100000)::BIGINT AS amount,
                     (['F', 'O', 'P'])[1 + (hash(range, 5) % 3)::INTEGER] AS status
                   FROM range({orders}))
                 TO '{directory / 'orders.parquet'}' (FORMAT PARQUET, ROW_GROUP_SIZE 122880)""")
    con.close()
    return {"customers": customers, "orders": orders}


class Records:
    """The engine database's records of the pipelines' runs."""

    def __init__(self, conninfo: str) -> None:
        import psycopg

        self.db = psycopg.connect(conninfo, autocommit=True)

    def now(self) -> Any:
        return self.db.execute("SELECT clock_timestamp()").fetchone()[0]

    def object_id(self, database: str, schema: str, name: str) -> str:
        row = self.db.execute(
            f"SELECT object_id::text FROM {ENGINE}.engine_objects WHERE database_name=%s "
            "AND schema_name=%s AND object_name=%s AND dropped_at IS NULL",
            (database, schema, name)).fetchone()
        if row is None:
            raise RuntimeError(f"{database}.{schema}.{name} is not in the catalog")
        return row[0]

    def runs(self, object_id: str, started_after: Any | None = None) -> list[dict[str, Any]]:
        rows = self.db.execute(
            f"SELECT reason, state, refresh_mode, error_code, created_at, started_at, finished_at "
            f"FROM {ENGINE}.engine_dynamic_refreshes WHERE object_id=%s::uuid "
            "AND (%s::timestamptz IS NULL OR COALESCE(started_at, created_at) >= %s::timestamptz) "
            "ORDER BY created_at, run_id", (object_id, started_after, started_after)).fetchall()
        keys = ("reason", "state", "mode", "error", "created", "started", "finished")
        return [dict(zip(keys, row, strict=True)) for row in rows]

    def busy(self, object_id: str) -> bool:
        return self.db.execute(
            f"SELECT count(*) FROM {ENGINE}.engine_dynamic_refreshes WHERE object_id=%s::uuid "
            "AND state IN ('pending','running','reconciling')", (object_id,)).fetchone()[0] > 0

    def since_compaction(self, object_id: str) -> int:
        return self.db.execute(
            f"SELECT commits_since_compaction FROM {ENGINE}.engine_dynamic_tables "
            "WHERE object_id=%s::uuid", (object_id,)).fetchone()[0]

    def close(self) -> None:
        self.db.close()


def first_run(records: Records, object_id: str, after: Any,
              reasons: tuple[str, ...] = ("change",)) -> dict[str, Any]:
    """The first finished run of ``reasons`` that started after ``after``;
    a failed one or a timeout raises."""
    deadline = time.monotonic() + RUN_TIMEOUT
    while time.monotonic() < deadline:
        for run in records.runs(object_id, after):
            if run["reason"] not in reasons:
                continue
            if run["state"] == "failed":
                raise RuntimeError(f"a {run['reason']} run failed: {run['error']}")
            if run["state"] == "up_to_date":
                return run | {"started": run["started"] or run["created"],
                              "finished": run["finished"] or run["started"] or run["created"]}
            if run["state"] == "succeeded":
                return run
        time.sleep(0.05)
    raise RuntimeError(f"no {'/'.join(reasons)} run finished within {RUN_TIMEOUT} s")


def idle(records: Records, object_id: str) -> None:
    deadline = time.monotonic() + RUN_TIMEOUT
    while records.busy(object_id):
        if time.monotonic() > deadline:
            raise RuntimeError("the pipeline stayed busy")
        time.sleep(0.05)


def seconds(start: Any, end: Any) -> float:
    return round((end - start).total_seconds(), 3)


def spread(samples: list[float]) -> dict[str, Any]:
    if not samples:
        return {"n": 0}
    return {"n": len(samples), "p50": round(statistics.median(samples), 3),
            "p95": round(nearest_rank(samples, 0.95), 3), "max": round(max(samples), 3)}


class Bench:
    def __init__(self, session: Any, records: Records, database: str, schema: str) -> None:
        self.session, self.records = session, records
        self.database, self.schema = database, schema
        self.lake = f"{database}.{schema}"
        self.next_id = NEW_IDS
        self.lock = threading.Lock()

    def sql(self, text: str) -> None:
        with self.lock:
            list(self.session.query(text).batches)

    def rows(self, text: str) -> list[tuple]:
        with self.lock:
            return [tuple(canonical(v) for v in row) for row in rows_of(self.session, text)]

    def committed(self, text: str) -> Any:
        """Runs a source change; returns the engine database's clock after it."""
        self.sql(text)
        return self.records.now()

    def verify(self, shape: str, target: str) -> None:
        query = SHAPES[shape].format(lake=self.lake)
        check = CHECKS[shape]
        have = self.rows(check.format(query=f"SELECT * FROM {self.lake}.{target}"))
        want = self.rows(check.format(query=query))
        if have != want:
            raise RuntimeError(f"{target} differs from its query: {have[:3]} vs {want[:3]}")

    def create(self, shape: str, target: str, full: bool) -> tuple[str, dict[str, Any]]:
        key = " PRIMARY KEY (order_id)" if shape == "keyed" else ""
        mode = " REFRESH_MODE = FULL" if full else ""
        before = self.records.now()
        self.sql(f"CREATE STREAM PIPELINE INTO {self.lake}.{target}{key}{mode} "
                 f"AUTO_COMPACT = OFF AS {SHAPES[shape].format(lake=self.lake)}")
        object_id = self.records.object_id(self.database, self.schema, target)
        run = first_run(self.records, object_id, before, ("create",))
        idle(self.records, object_id)
        self.verify(shape, target)
        return object_id, {"seconds": seconds(run["started"], run["finished"]),
                           "mode": run["mode"]}

    def changes(self, sizes: list[int], repeats: int, pipelines: dict[str, tuple[str, str]],
                raw: Any) -> list[dict[str, Any]]:
        """Each change against every pipeline in ``pipelines`` (target:
        (shape, object id)), one at a time with all of them idle."""
        found = []
        for size in sizes:
            for repeat in range(repeats):
                first = self.next_id
                self.next_id += size
                last = first + size - 1
                for op, text in (
                    ("insert", f"INSERT INTO {self.lake}.orders SELECT order_id + {first}, "
                               f"customer_id, amount, status FROM {self.lake}.orders "
                               f"WHERE order_id < {size}"),
                    ("update", f"UPDATE {self.lake}.orders SET amount = amount + 7 "
                               f"WHERE order_id BETWEEN {first} AND {last}"),
                    ("delete", f"DELETE FROM {self.lake}.orders "
                               f"WHERE order_id BETWEEN {first} AND {last}"),
                ):
                    at = self.committed(text)
                    for target, (shape, object_id) in pipelines.items():
                        run = self.covering(shape, target, object_id, at)
                        entry = {"target": target, "shape": shape, "op": op, "rows": size,
                                 "repeat": repeat, "mode": run["mode"],
                                 "fresh_s": seconds(at, run["finished"]),
                                 "run_s": seconds(run["started"], run["finished"])}
                        raw.write(json.dumps(entry) + "\n")
                        print(entry, flush=True)
                        found.append(entry)
        return found

    def stream(self, rows: int, every: float, duration: float,
               pipelines: dict[str, tuple[str, str]]) -> dict[str, Any]:
        """A writer inserting ``rows`` orders every ``every`` seconds while
        the pipelines follow; freshness of each insert per pipeline."""
        commits: list[Any] = []
        began = time.monotonic()
        while time.monotonic() - began < duration:
            tick = time.monotonic()
            first = self.next_id
            self.next_id += rows
            commits.append(self.committed(
                f"INSERT INTO {self.lake}.orders SELECT order_id + {first}, customer_id, amount, "
                f"status FROM {self.lake}.orders WHERE order_id < {rows}"))
            time.sleep(max(0.0, every - (time.monotonic() - tick)))
        elapsed = time.monotonic() - began
        out: dict[str, Any] = {"inserts": len(commits), "rows_per_insert": rows,
                               "seconds": round(elapsed, 1),
                               "rows_per_second": round(len(commits) * rows / elapsed, 1),
                               "pipelines": {}}
        for target, (shape, object_id) in pipelines.items():
            self.caught_up(shape, target, object_id)
            runs = [r for r in self.records.runs(object_id, commits[0])
                    if r["reason"] == "change" and r["state"] == "succeeded"]
            last = runs[-1]
            fresh = []
            for at in commits:
                # The first run that started after the commit; an insert that
                # landed while a run was reading went out with that run, which
                # the check above proves, so the last run covers it.
                done = next((r for r in runs if r["started"] >= at), last)
                fresh.append(seconds(at, done["finished"]))
            out["pipelines"][target] = {
                "shape": shape, "runs": len(runs), "fresh_s": spread(fresh),
                "run_s": spread([seconds(r["started"], r["finished"]) for r in runs]),
                "caught_up_s": seconds(commits[-1], last["finished"])}
            print(target, out["pipelines"][target], flush=True)
        return out

    def covering(self, shape: str, target: str, object_id: str, at: Any) -> dict[str, Any]:
        """The run that published a change committed at ``at``: once a run
        has finished after the commit and the target equals the query, the
        last change run that finished after the commit. A run can start
        just before the commit and still read it."""
        deadline = time.monotonic() + RUN_TIMEOUT
        while not self.finished_after(object_id, at):
            if time.monotonic() > deadline:
                raise RuntimeError(f"no change run finished within {RUN_TIMEOUT} s")
            time.sleep(0.05)
        self.caught_up(shape, target, object_id)
        return self.finished_after(object_id, at)[-1]

    def finished_after(self, object_id: str, at: Any) -> list[dict[str, Any]]:
        found = []
        for run in self.records.runs(object_id):
            if run["reason"] != "change" or run["finished"] is None or run["finished"] < at:
                continue
            if run["state"] == "failed":
                raise RuntimeError(f"a change run failed: {run['error']}")
            if run["state"] == "succeeded":
                found.append(run)
        return sorted(found, key=lambda r: r["finished"])

    def caught_up(self, shape: str, target: str, object_id: str) -> None:
        """Waits until the pipeline is idle and its target equals the query."""
        deadline = time.monotonic() + RUN_TIMEOUT
        while True:
            idle(self.records, object_id)
            try:
                self.verify(shape, target)
                return
            except RuntimeError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)

    def timed_reads(self, target: str, passes: int) -> dict[str, Any]:
        sql = (f"SELECT count(*), sum(amount), count(DISTINCT segment) "
               f"FROM {self.lake}.{target}")
        self.rows(sql)
        samples = []
        for _ in range(passes):
            begun = time.perf_counter()
            self.rows(sql)
            samples.append((time.perf_counter() - begun) * 1000)
        return {"warm_ms": spread(samples)}

    def compaction(self, target: str, object_id: str, passes: int) -> dict[str, Any]:
        commits = self.records.since_compaction(object_id)
        before = self.timed_reads(target, passes)
        at = self.records.now()
        self.sql(f"ALTER STREAM PIPELINE {self.lake}.{target} SET AUTO_COMPACT = ON "
                 "COMPACT_EVERY = 1")
        # A compaction that finds nothing to rewrite leaves no run record;
        # either way the count of runs since the last one starts again.
        deadline = time.monotonic() + RUN_TIMEOUT
        while self.records.since_compaction(object_id) != 0 or self.records.busy(object_id):
            if time.monotonic() > deadline:
                raise RuntimeError("the pipeline did not compact its target")
            time.sleep(0.1)
        runs = [r for r in self.records.runs(object_id, at)
                if r["reason"] == "compact" and r["state"] == "succeeded"]
        self.verify("keyed", target)
        after = self.timed_reads(target, passes)
        return {"runs_before": commits, "before": before, "after": after,
                "compact_run_s": seconds(runs[0]["started"], runs[0]["finished"])
                if runs else None}


def table(headers: list[str], rows: list[list[Any]]) -> list[str]:
    return (["| " + " | ".join(headers) + " |",
             "|" + "|".join("---:" if i else "---" for i in range(len(headers))) + "|"]
            + ["| " + " | ".join(str(c) for c in row) + " |" for row in rows] + [""])


def report(environment: dict[str, Any], summary: dict[str, Any]) -> str:
    data = environment["dataset"]
    lines = [
        "# Stream pipelines on the LakeSpace gateway", "",
        f"Commit `{environment['commit']}`, gateway build {environment['gateway_build']}, "
        f"{environment['host']['cpus']} CPUs. Sources: `orders` {data['orders']:,} rows, "
        f"`customers` {data['customers']:,} rows, in Iceberg on the catalog stack. "
        f"Pipelines check their sources every {summary['check_interval']}.", "",
        "**PASSED.**" if summary["status"] == "pass" else
        "**FAILED.** " + "; ".join(summary["failures"]), "",
        "Freshness is the source commit to the end of the pipeline run that published it; "
        "run is that run's own time. Both from the engine database's clock. "
        "Medians over the repeats, seconds.", "",
    ]
    if summary.get("create"):
        lines += ["## First fill", ""] + table(
            ["Pipeline", "Mode", "Seconds"],
            [[t, c["mode"], c["seconds"]] for t, c in summary["create"].items()])
    changes = summary.get("changes", [])
    if changes:
        lines += ["## One change at a time", ""]
        cells: dict[tuple[str, str, int], dict[str, list[float]]] = {}
        modes: dict[str, str] = {}
        for c in changes:
            slot = cells.setdefault((c["shape"], c["op"], c["rows"]), {})
            slot.setdefault(c["target"], []).append(c["run_s"])
            slot.setdefault(c["target"] + "#fresh", []).append(c["fresh_s"])
            modes[c["target"]] = c["mode"]
        rows = []
        for (shape, op, size), slot in sorted(cells.items()):
            auto, full = f"{shape}_auto", f"{shape}_full"
            a, f = slot.get(auto, []), slot.get(full, [])
            ma = statistics.median(a) if a else None
            mf = statistics.median(f) if f else None
            rows.append([shape, op, f"{size:,}", modes.get(auto, "—"),
                         f"{ma:.3f}" if ma is not None else "—",
                         f"{statistics.median(slot.get(auto + '#fresh', [0])):.3f}",
                         f"{mf:.3f}" if mf is not None else "—",
                         f"{statistics.median(slot.get(full + '#fresh', [0])):.3f}",
                         f"{mf / ma:.1f}x" if ma and mf else "—"])
        lines += table(["Shape", "Change", "Rows", "AUTO mode", "AUTO run s", "AUTO fresh s",
                        "FULL run s", "FULL fresh s", "FULL / AUTO run"], rows)
    if summary.get("stream"):
        s = summary["stream"]
        lines += ["## Continuous inserts", "",
                  f"{s['inserts']} inserts of {s['rows_per_insert']} orders over {s['seconds']} s "
                  f"({s['rows_per_second']} rows/s), both AUTO pipelines following.", ""]
        lines += table(["Pipeline", "Runs", "Fresh p50", "Fresh p95", "Fresh max",
                        "Run p50", "Caught up after last insert"],
                       [[t, p["runs"], p["fresh_s"].get("p50"), p["fresh_s"].get("p95"),
                         p["fresh_s"].get("max"), p["run_s"].get("p50"), p["caught_up_s"]]
                        for t, p in s["pipelines"].items()])
    if summary.get("compaction"):
        c = summary["compaction"]
        lines += ["## Compaction", "",
                  f"Reads of `keyed_auto` (count, sum and distinct segments) after "
                  f"{c['runs_before']} runs without compaction, then after one compaction "
                  + (f"run ({c['compact_run_s']} s)" if c["compact_run_s"] is not None
                     else "that found nothing to rewrite") + ", warm ms.",
                  ""]
        lines += table(["When", "p50", "p95", "max"],
                       [[w, c[w]["warm_ms"]["p50"], c[w]["warm_ms"]["p95"],
                         c[w]["warm_ms"]["max"]] for w in ("before", "after")])
    return "\n".join(lines)


def run(config: dict[str, Any], out: Path, args: argparse.Namespace, database: str,
        schema: str, files: str, summary: dict[str, Any], raw: Any) -> None:
    lake = f"{database}.{schema}"
    records = Records(config["coordinator"]["db"])
    with gateway(config, out) as address:
        client = GatewayClient("grpc://" + address, timeout_seconds=3600)
        session = open_session(client, database)
        bench = Bench(session, records, database, schema)
        targets: list[str] = []
        try:
            bench.sql(f"CREATE SCHEMA {lake}")
            for t in ("customers", "orders"):
                begun = time.perf_counter()
                bench.sql(f"CREATE TABLE {lake}.{t} AS SELECT * FROM {files}.{t}")
                summary["load"][t] = round(time.perf_counter() - begun, 2)
            summary["create"] = {}
            pipelines: dict[str, tuple[str, str]] = {}
            for shape in args.shapes:
                for full in (False, True):
                    target = f"{shape}_{'full' if full else 'auto'}"
                    object_id, created = bench.create(shape, target, full)
                    targets.append(target)
                    summary["create"][target] = created
                    pipelines[target] = (shape, object_id)
                    print(target, created, flush=True)
            # One pipeline at a time follows each change, the others
            # suspended, so runs never share the host.
            summary["changes"] = []
            for target, (shape, object_id) in pipelines.items():
                for other in pipelines:
                    verb = "RESUME" if other == target else "SUSPEND"
                    bench.sql(f"ALTER STREAM PIPELINE {lake}.{other} {verb}")
                # Catch up with changes made while it was suspended.
                bench.caught_up(shape, target, object_id)
                summary["changes"] += bench.changes(args.changes, args.repeats,
                                                    {target: (shape, object_id)}, raw)
            live = {t: p for t, p in pipelines.items() if t.endswith("_auto")}
            for target in pipelines:
                verb = "RESUME" if target in live else "SUSPEND"
                bench.sql(f"ALTER STREAM PIPELINE {lake}.{target} {verb}")
            for target, (shape, object_id) in live.items():
                bench.caught_up(shape, target, object_id)
            if args.stream_seconds > 0:
                summary["stream"] = bench.stream(args.stream_rows, args.stream_every,
                                                 args.stream_seconds, live)
            if "keyed_auto" in live:
                summary["compaction"] = bench.compaction("keyed_auto", live["keyed_auto"][1],
                                                         args.read_passes)
        finally:
            for target in targets:
                try:
                    bench.sql(f"DROP STREAM PIPELINE {lake}.{target}")
                except Exception as failure:
                    print(f"drop {target}: {failure}", flush=True)
            for t in ("orders", "customers"):
                try:
                    bench.sql(f"DROP TABLE {lake}.{t}")
                except Exception as failure:
                    print(f"drop {t}: {failure}", flush=True)
            try:
                bench.sql(f"DROP SCHEMA {lake}")
            except Exception as failure:
                print(f"drop schema: {failure}", flush=True)
            session.close()
            client.close()
            records.close()


def shapes(text: str) -> list[str]:
    names = [v.strip() for v in text.split(",") if v.strip()]
    if not names or any(n not in SHAPES for n in names):
        raise argparse.ArgumentTypeError(f"give shapes among {', '.join(SHAPES)}")
    return names


def sizes(text: str) -> list[int]:
    values = [int(v) for v in text.split(",") if v.strip()]
    if not values or any(v < 1 for v in values):
        raise argparse.ArgumentTypeError("give positive change sizes")
    return values


def main(argv: list[str] | None = None, runner: Callable[..., None] = run) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--orders", type=int, default=2_000_000)
    parser.add_argument("--customers", type=int, default=100_000)
    parser.add_argument("--changes", type=sizes, default=[1, 1_000, 100_000])
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--shapes", type=shapes, default=list(SHAPES))
    parser.add_argument("--stream-seconds", type=float, default=60.0)
    parser.add_argument("--stream-rows", type=int, default=100)
    parser.add_argument("--stream-every", type=float, default=0.5)
    parser.add_argument("--read-passes", type=int, default=5)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    if (args.orders < max(args.changes) or args.orders < args.stream_rows
            or args.customers < 1 or args.repeats < 1 or args.read_passes < 1):
        parser.error("orders must cover every change size; give positive counts")

    import duckdb  # supplied with ``uv run --with duckdb``

    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    values = stack_values(Path(os.environ["LAKESPACE_INSPECT_TEST_CATALOG"]))
    counts = generate(duckdb, args.orders, args.customers, out / "parquet")
    run_id = uuid4().hex[:10]
    database, schema = f"pipe_{run_id}", f"bench_{run_id}"
    files = f"pipe_src_{run_id}.files"
    lake = f"{database}.{schema}"
    targets = [f"{shape}_{m}" for shape in args.shapes for m in ("auto", "full")]
    iceberg = iceberg_config(values)
    config = {
        "coordinator": {"db": iceberg["engine_db"], "name": database.replace("_", "-"),
                        "heartbeat_secs": 1},
        "listen": "127.0.0.1:0",
        "metrics_listen": f"127.0.0.1:{free_port()}",
        "session_ttl_secs": 4 * 3600,
        "assertion_keys": {KEY.kid: public_key()},
        "tables": [{"name": f"{files}.{t}", "parquet": str(out / "parquet" / f"{t}.parquet")}
                   for t in counts],
        "databases": [{"name": database, "iceberg": iceberg}],
        "users": [{"name": PRINCIPAL, "roles": [ROLE]}],
        "roles": [{
            "name": ROLE,
            "grants": [{"table": f"{files}.{t}"} for t in counts]
                      + [{"table": f"{lake}.{t}"} for t in [*counts, *targets]],
            "privileges": [{"privilege": "create", "on": database},
                           {"privilege": "create", "on": lake},
                           {"privilege": "create dynamic table", "on": lake},
                           {"privilege": "ownership", "on": lake}]
                          + [{"privilege": p, "on": f"{lake}.{t}"}
                             for t in counts for p in ("ownership", "insert", "update",
                                                       "delete")]
                          + [{"kind": "dynamic_table", "privilege": p, "on": f"{lake}.{t}"}
                             for t in targets
                             for p in ("ownership", "select", "operate", "monitor")],
        }],
    }
    summary: dict[str, Any] = {"status": "pass", "failures": [], "load": {},
                               "check_interval": "1 second"}
    with (out / "raw_results.jsonl").open("w") as raw:
        try:
            runner(config, out, args, database, schema, files, summary, raw)
        except Exception as failure:  # the report still records what ran
            summary["status"] = "fail"
            summary["failures"].append(f"{type(failure).__name__}: "
                                       + (str(failure).splitlines() or [""])[0][:300])
    environment = {
        "commit": os.environ.get("GITHUB_SHA") or subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip(),
        "ci_run": os.environ.get("GITHUB_RUN_ID"),
        "gateway_build": os.environ.get("LAKESPACE_BENCH_PROFILE", "unknown"),
        "host": {"platform": platform.platform(), "cpus": os.cpu_count()},
        "dataset": {"generator": f"duckdb {duckdb.__version__}", **counts},
        "changes": args.changes, "repeats": args.repeats, "shapes": args.shapes,
    }
    (out / "environment.json").write_text(json.dumps(environment, indent=2))
    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    text = report(environment, summary)
    (out / "report.md").write_text(text)
    print(text)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a") as handle:
            handle.write(text)
    return 0 if summary["status"] == "pass" else 1


if __name__ == "__main__":
    raise SystemExit(main())
