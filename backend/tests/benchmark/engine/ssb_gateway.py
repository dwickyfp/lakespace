"""Star joins on the LakeSpace gateway (SSB or a TPC-DS store sales subset).

SSB is one fact table (``lineorder``) joined to small dimensions (``dates``,
``customer``, ``supplier``, ``part``) under selective dimension filters: the
star-join shape TPC-H covers only in part. Its data is derived from TPC-H's
with DuckDB (``lineitem`` joined to ``orders`` and ``partsupp`` gives
``lineorder``; nation and region names are folded into the dimensions; a
date dimension covers 1992 to 1998), the usual way to build SSB without its
own generator. The 13 SSB queries (flights 1 to 4) run through Flight SQL
over Iceberg tables loaded with ``CREATE TABLE ... AS SELECT``: one cold
pass then warm passes, with the gateway's caches off (``iceberg``) and with
the data cache at its default size (``iceberg_data_cache``). DuckDB answers
every query over the same Parquet files and is timed the same way as a
reference (``duckdb_parquet``, its own reader on local files, not Iceberg).

Run from ``backend/`` with the catalog stack started::

    LAKESPACE_GATEWAY_BIN=... LAKESPACE_INSPECT_TEST_CATALOG=engine/catalog-stack \\
    uv run --locked --with duckdb==1.1.3 python -m tests.benchmark.engine.ssb_gateway \\
        --scale 1 --warm 3 --out /tmp/ssb

Writes ``environment.json``, ``raw_results.jsonl``, ``summary.json`` and
``report.md`` to ``--out``. Exits 1 unless every table loads in full and both
LakeSpace tracks match DuckDB on every query of the selected workload.
Timings are reported, never gated.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import platform
import subprocess
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from app.sql_frontend.engine.gateway import GatewayClient
from tests.benchmark.engine.tpch_gateway import (
    DATA_CACHE_BYTES,
    DATA_CACHE_TRACK,
    KEY,
    PRINCIPAL,
    ROLE,
    Contract,
    canonical,
    free_port,
    gate,
    gateway,
    iceberg_config,
    key_positions,
    on_schema,
    open_session,
    result_cache_hits,
    rows_of,
    run_data_cache,
    run_track,
    scan_io,
    stack_values,
    summarize,
)

TABLES = ("dates", "customer", "supplier", "part", "lineorder")
#: DuckDB's own reader over the same Parquet files: a reference, not a gate.
DUCKDB_TRACK = "duckdb_parquet"

#: Each SSB table from TPC-H's tables (DuckDB SQL, after ``dbgen``).
DERIVE = {
    "dates": """
        SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER) AS d_datekey,
               CAST(year(d) AS INTEGER) AS d_year,
               CAST(strftime(d, '%Y%m') AS INTEGER) AS d_yearmonthnum,
               strftime(d, '%b%Y') AS d_yearmonth,
               CAST(month(d) AS INTEGER) AS d_monthnuminyear,
               CAST((dayofyear(d) - 1) // 7 + 1 AS INTEGER) AS d_weeknuminyear,
               CAST(isodow(d) AS INTEGER) AS d_daynuminweek
        FROM (SELECT CAST(unnest(generate_series(DATE '1992-01-01', DATE '1998-12-31',
                                                 INTERVAL 1 DAY)) AS DATE) AS d)""",
    "customer": """
        SELECT c_custkey, c_name, c_address,
               rpad(left(n_name, 9), 9, ' ') || CAST(c_custkey % 10 AS VARCHAR) AS c_city,
               n_name AS c_nation, r_name AS c_region, c_phone, c_mktsegment
        FROM customer JOIN nation ON c_nationkey = n_nationkey
             JOIN region ON n_regionkey = r_regionkey""",
    "supplier": """
        SELECT s_suppkey, s_name, s_address,
               rpad(left(n_name, 9), 9, ' ') || CAST(s_suppkey % 10 AS VARCHAR) AS s_city,
               n_name AS s_nation, r_name AS s_region, s_phone
        FROM supplier JOIN nation ON s_nationkey = n_nationkey
             JOIN region ON n_regionkey = r_regionkey""",
    "part": """
        SELECT p_partkey, p_name,
               'MFGR#' || substr(p_mfgr, 14) AS p_mfgr,
               'MFGR#' || substr(p_brand, 7) AS p_category,
               'MFGR#' || substr(p_brand, 7) || CAST(p_partkey % 40 + 1 AS VARCHAR) AS p_brand1,
               split_part(p_name, ' ', 1) AS p_color, p_type, p_size, p_container
        FROM part""",
    "lineorder": """
        SELECT l_orderkey AS lo_orderkey, l_linenumber AS lo_linenumber,
               o_custkey AS lo_custkey, l_partkey AS lo_partkey, l_suppkey AS lo_suppkey,
               CAST(strftime(o_orderdate, '%Y%m%d') AS INTEGER) AS lo_orderdate,
               o_orderpriority AS lo_orderpriority, o_shippriority AS lo_shippriority,
               CAST(l_quantity AS INTEGER) AS lo_quantity,
               l_extendedprice AS lo_extendedprice, o_totalprice AS lo_ordtotalprice,
               CAST(round(l_discount * 100) AS INTEGER) AS lo_discount,
               CAST(l_extendedprice * (1 - l_discount) AS DECIMAL(15, 2)) AS lo_revenue,
               CAST(ps_supplycost * l_quantity AS DECIMAL(15, 2)) AS lo_supplycost,
               CAST(round(l_tax * 100) AS INTEGER) AS lo_tax,
               CAST(strftime(l_commitdate, '%Y%m%d') AS INTEGER) AS lo_commitdate,
               l_shipmode AS lo_shipmode
        FROM lineitem JOIN orders ON l_orderkey = o_orderkey
             JOIN partsupp ON l_partkey = ps_partkey AND l_suppkey = ps_suppkey""",
}

_STAR = ("FROM lineorder, dates, part, supplier WHERE lo_orderdate = d_datekey "
         "AND lo_partkey = p_partkey AND lo_suppkey = s_suppkey")
_CUST = ("FROM customer, lineorder, supplier, dates WHERE lo_custkey = c_custkey "
         "AND lo_suppkey = s_suppkey AND lo_orderdate = d_datekey")
_ALL = ("FROM dates, customer, supplier, part, lineorder WHERE lo_custkey = c_custkey "
        "AND lo_suppkey = s_suppkey AND lo_partkey = p_partkey AND lo_orderdate = d_datekey")
_CITIES = "('UNITED KI1', 'UNITED KI5')"

#: The 13 SSB queries, flights 1.1 to 4.3, and their ORDER BY contracts.
QUERIES: list[tuple[str, Contract]] = [
    ("SELECT sum(lo_extendedprice * lo_discount) AS revenue FROM lineorder, dates "
     "WHERE lo_orderdate = d_datekey AND d_year = 1993 AND lo_discount BETWEEN 1 AND 3 "
     "AND lo_quantity < 25", Contract(())),
    ("SELECT sum(lo_extendedprice * lo_discount) AS revenue FROM lineorder, dates "
     "WHERE lo_orderdate = d_datekey AND d_yearmonthnum = 199401 "
     "AND lo_discount BETWEEN 4 AND 6 AND lo_quantity BETWEEN 26 AND 35", Contract(())),
    ("SELECT sum(lo_extendedprice * lo_discount) AS revenue FROM lineorder, dates "
     "WHERE lo_orderdate = d_datekey AND d_weeknuminyear = 6 AND d_year = 1994 "
     "AND lo_discount BETWEEN 5 AND 7 AND lo_quantity BETWEEN 26 AND 35", Contract(())),
    (f"SELECT sum(lo_revenue) AS revenue, d_year, p_brand1 {_STAR} "
     "AND p_category = 'MFGR#12' AND s_region = 'AMERICA' "
     "GROUP BY d_year, p_brand1 ORDER BY d_year, p_brand1",
     Contract((("d_year", False), ("p_brand1", False)))),
    (f"SELECT sum(lo_revenue) AS revenue, d_year, p_brand1 {_STAR} "
     "AND p_brand1 BETWEEN 'MFGR#2221' AND 'MFGR#2228' AND s_region = 'ASIA' "
     "GROUP BY d_year, p_brand1 ORDER BY d_year, p_brand1",
     Contract((("d_year", False), ("p_brand1", False)))),
    (f"SELECT sum(lo_revenue) AS revenue, d_year, p_brand1 {_STAR} "
     "AND p_brand1 = 'MFGR#2239' AND s_region = 'EUROPE' "
     "GROUP BY d_year, p_brand1 ORDER BY d_year, p_brand1",
     Contract((("d_year", False), ("p_brand1", False)))),
    (f"SELECT c_nation, s_nation, d_year, sum(lo_revenue) AS revenue {_CUST} "
     "AND c_region = 'ASIA' AND s_region = 'ASIA' AND d_year >= 1992 AND d_year <= 1997 "
     "GROUP BY c_nation, s_nation, d_year ORDER BY d_year ASC, revenue DESC",
     Contract((("d_year", False), ("revenue", True)))),
    (f"SELECT c_city, s_city, d_year, sum(lo_revenue) AS revenue {_CUST} "
     "AND c_nation = 'UNITED STATES' AND s_nation = 'UNITED STATES' "
     "AND d_year >= 1992 AND d_year <= 1997 "
     "GROUP BY c_city, s_city, d_year ORDER BY d_year ASC, revenue DESC",
     Contract((("d_year", False), ("revenue", True)))),
    (f"SELECT c_city, s_city, d_year, sum(lo_revenue) AS revenue {_CUST} "
     f"AND c_city IN {_CITIES} AND s_city IN {_CITIES} AND d_year >= 1992 AND d_year <= 1997 "
     "GROUP BY c_city, s_city, d_year ORDER BY d_year ASC, revenue DESC",
     Contract((("d_year", False), ("revenue", True)))),
    (f"SELECT c_city, s_city, d_year, sum(lo_revenue) AS revenue {_CUST} "
     f"AND c_city IN {_CITIES} AND s_city IN {_CITIES} AND d_yearmonth = 'Dec1997' "
     "GROUP BY c_city, s_city, d_year ORDER BY d_year ASC, revenue DESC",
     Contract((("d_year", False), ("revenue", True)))),
    (f"SELECT d_year, c_nation, sum(lo_revenue - lo_supplycost) AS profit {_ALL} "
     "AND c_region = 'AMERICA' AND s_region = 'AMERICA' "
     "AND (p_mfgr = 'MFGR#1' OR p_mfgr = 'MFGR#2') "
     "GROUP BY d_year, c_nation ORDER BY d_year, c_nation",
     Contract((("d_year", False), ("c_nation", False)))),
    (f"SELECT d_year, s_nation, p_category, sum(lo_revenue - lo_supplycost) AS profit {_ALL} "
     "AND c_region = 'AMERICA' AND s_region = 'AMERICA' AND (d_year = 1997 OR d_year = 1998) "
     "AND (p_mfgr = 'MFGR#1' OR p_mfgr = 'MFGR#2') "
     "GROUP BY d_year, s_nation, p_category ORDER BY d_year, s_nation, p_category",
     Contract((("d_year", False), ("s_nation", False), ("p_category", False)))),
    (f"SELECT d_year, s_city, p_brand1, sum(lo_revenue - lo_supplycost) AS profit {_ALL} "
     "AND c_region = 'AMERICA' AND s_nation = 'UNITED STATES' "
     "AND (d_year = 1997 OR d_year = 1998) AND p_category = 'MFGR#14' "
     "GROUP BY d_year, s_city, p_brand1 ORDER BY d_year, s_city, p_brand1",
     Contract((("d_year", False), ("s_city", False), ("p_brand1", False)))),
]
CONTRACTS = {number: contract for number, (_, contract) in enumerate(QUERIES, start=1)}
NAMES = ["1.1", "1.2", "1.3", "2.1", "2.2", "2.3", "3.1", "3.2", "3.3", "3.4",
         "4.1", "4.2", "4.3"]


STORE_SALES = ("date_dim", "item", "store", "time_dim", "household_demographics", "store_sales")
STORE_QUERIES = {
    3: Contract((("d_year", False), ("sum_agg", True), ("brand_id", False)), 100),
    52: Contract((("d_year", False), ("ext_price", True), ("brand_id", False)), 100),
    55: Contract((("ext_price", True), ("brand_id", False)), 100),
    96: Contract((), 100),  # One aggregate row.
}


# The multiplier is coprime to 10,000. Every bucket occurs exactly 100
# times, with matches spread throughout the file instead of one sorted run.
SCAN_DATA = """
SELECT i AS row_id, CAST((i * 7919) % 10000 AS INTEGER) AS bucket_id,
       CAST(i % 100000 AS DECIMAL(12,2)) AS amount,
       DATE '1960-01-01' + CAST(i % 30000 AS INTEGER) AS ship_day,
       CASE WHEN i % 11 <> 0 THEN 'group-' || CAST(i % 17 AS VARCHAR) END AS label,
       'item-' || CAST(i AS VARCHAR) AS description
FROM range(1000000) AS ids(i)
"""
CUTOFFS = (1, 100, 1000, 5000, 10000)
SELECTIVITY = {
    f"{width} {limit / 100:g}%":
        f"SELECT count(*), sum(row_id){extra} FROM scan_rows WHERE bucket_id < {limit}"
    for limit in CUTOFFS
    for width, extra in (
        ("narrow", ""),
        ("wide", ", sum(amount), min(ship_day), max(ship_day), count(label), "
                 "min(label), max(description)"),
    )
}


def generate(duckdb: Any, scale: float, directory: Path, *, workload: str = "ssb"
             ) -> tuple[Any, dict[str, int]]:
    """Return an oracle over exactly the Parquet files used by the gateway."""
    directory.mkdir(parents=True, exist_ok=True)
    tables = {"store_sales": STORE_SALES, "ssb": TABLES, "selectivity": ("scan_rows",)}[workload]
    counts = {}
    with duckdb.connect() as con:
        if workload == "selectivity":
            con.execute(f"CREATE VIEW scan_rows AS {SCAN_DATA}")
        elif workload == "store_sales":
            con.execute("INSTALL tpcds; LOAD tpcds")
            con.execute(f"CALL dsdgen(sf={scale})")
        else:
            con.execute("INSTALL tpch; LOAD tpch")
            con.execute(f"CALL dbgen(sf={scale})")
        for table in tables:
            path = str(directory / f"{table}.parquet").replace("'", "''")
            query = DERIVE[table] if workload == "ssb" else f"SELECT * FROM {table}"
            con.execute(f"COPY ({query}) TO '{path}' (FORMAT PARQUET, ROW_GROUP_SIZE 122880)")
            counts[table] = con.execute(f"SELECT count(*) FROM '{path}'").fetchone()[0]
    oracle = duckdb.connect()
    for table in tables:
        oracle.read_parquet(str(directory / f"{table}.parquet")).create_view(table)
    return oracle, counts


def report(environment: dict[str, Any], summary: dict[str, Any],
           tracks: dict[str, Any]) -> str:
    """The Markdown report: per query warm medians, then totals."""
    names = ["iceberg", DATA_CACHE_TRACK, DUCKDB_TRACK]
    dataset = environment["dataset"]
    lines = [f"# {dataset['benchmark']} SF{dataset['scale_factor']} on the LakeSpace gateway",
             "", f"Status: **{summary['status']}**. Commit `{environment['commit']}`, "
             f"CI run {environment['ci_run']}. Warm p50 in ms.", "",
             "| Query | " + " | ".join(names) + " |",
             "|---|" + "---:|" * len(names)]
    for number, name in enumerate(environment["query_names"], start=1):
        cells = []
        for track in names:
            key = name if environment["workload"] == "store_sales" else number
            entry = tracks.get(track, {}).get(f"Q{key}", {})
            value = entry.get("warm_p50_ms")
            cells.append("—" if value is None else f"{value:,.0f}"
                         + ("" if entry.get("outcome") == "match" else " (!)"))
        label = name if environment["workload"] == "selectivity" else f"Q{name}"
        lines.append(f"| {label} | " + " | ".join(cells) + " |")
    lines += ["", "| Track | Warm total s | Cold total s | Warm geomean ms | Matched |",
              "|---|---:|---:|---:|---:|"]
    for track in names:
        s = summary["tracks"].get(track)
        if s:
            lines.append(f"| {track} | {s['warm_p50_total_s']} | {s['cold_total_s']} | "
                         f"{s['warm_p50_geomean_ms']} | {s['passed']}/{s['expected']} |")
    if summary["failures"]:
        lines += ["", "Failures:", ""] + [f"- {f}" for f in summary["failures"]]
    return "\n".join(lines) + "\n"


def validate_selectivity(answers: list[list[tuple]]) -> None:
    expected = [limit * 100 for limit in CUTOFFS for _ in range(2)]
    if (len(answers) != len(expected)
            or any(len(rows) != 1 or not rows[0] or rows[0][0] != n
                   for rows, n in zip(answers, expected, strict=True))):
        raise ValueError("unexpected number of rows selected by scan workload")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--workload", choices=("ssb", "store_sales", "selectivity"), default="ssb")
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--warm", type=int, default=3)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    store_sales = args.workload == "store_sales"
    if args.warm < 1 or args.scale <= 0 or (args.workload != "ssb" and args.scale != 1):
        parser.error("use positive scale and warm passes, with SF1 for store_sales and selectivity")

    import duckdb  # supplied with ``uv run --with duckdb``

    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    values = stack_values(Path(os.environ["LAKESPACE_INSPECT_TEST_CATALOG"]))
    started = time.perf_counter()
    oracle, counts = generate(duckdb, args.scale, out / "parquet", workload=args.workload)
    generate_s = time.perf_counter() - started
    if args.workload == "selectivity":
        queries = list(SELECTIVITY.values())
        names = list(SELECTIVITY)
        contracts = {i: Contract(()) for i in range(1, len(queries) + 1)}
        benchmark = "Scan selectivity"
    elif store_sales:
        oracle.execute("LOAD tpcds")
        texts = dict(oracle.execute("SELECT query_nr, query FROM tpcds_queries()").fetchall())
        queries = [texts[n] for n in STORE_QUERIES]
        names = [str(n) for n in STORE_QUERIES]
        contracts = dict(enumerate(STORE_QUERIES.values(), start=1))
        benchmark = "TPC-DS store sales subset"
    else:
        queries = [sql for sql, _ in QUERIES]
        names, contracts = NAMES, CONTRACTS
        benchmark = "SSB (derived from TPC-H dbgen)"
    query_ids = list(STORE_QUERIES) if store_sales else None
    answers: list[list[tuple]] = []
    positions: list[list[int]] = []
    for number, sql in enumerate(queries, start=1):
        cursor = oracle.execute(sql)
        answers.append([tuple(canonical(v) for v in row) for row in cursor.fetchall()])
        positions.append(key_positions(contracts[number], [d[0] for d in cursor.description]))

    if args.workload == "selectivity":
        validate_selectivity(answers)

    run_id = uuid4().hex[:10]
    database, source = f"{args.workload}_{run_id}", f"{args.workload}_src"
    lake, files = f"{database}.{args.workload}", f"{source}.{args.workload}"
    config = {
        "coordinator": {"db": iceberg_config(values)["engine_db"],
                        "name": database.replace("_", "-")},
        "listen": "127.0.0.1:0",
        "metrics_listen": f"127.0.0.1:{free_port()}",
        "session_ttl_secs": 4 * 3600,
        "data_cache_bytes": 0,
        "assertion_keys": {KEY.kid: public_key()},
        "tables": [{"name": f"{files}.{t}", "parquet": str(out / "parquet" / f"{t}.parquet")}
                   for t in counts],
        "databases": [{"name": database, "iceberg": iceberg_config(values)}],
        "users": [{"name": PRINCIPAL, "roles": [ROLE]}],
        "roles": [{
            "name": ROLE,
            "grants": [{"table": f"{files}.{t}"} for t in counts]
                      + [{"table": f"{lake}.{t}"} for t in counts],
            "privileges": [{"privilege": "create", "on": database},
                           {"privilege": "create", "on": lake},
                           {"privilege": "ownership", "on": lake}]
                          + [{"privilege": "ownership", "on": f"{lake}.{t}"} for t in counts],
        }],
    }
    load: dict[str, Any] = {}
    tracks: dict[str, Any] = {}
    cache_hits: dict[str, int] = {}
    errors: list[str] = []
    with (out / "raw_results.jsonl").open("w") as raw:
        try:
            run(config, out, args, lake, files, counts, queries, answers, positions, raw,
                load, tracks, cache_hits, contracts, query_ids)
        except Exception as failure:  # the report still records what ran
            errors.append(f"run aborted: {type(failure).__name__}: "
                          + (str(failure).splitlines() or [""])[0][:300])
        def duckdb_rows(sql: str) -> list[tuple]:
            return [tuple(canonical(v) for v in row) for row in oracle.execute(sql).fetchall()]

        tracks[DUCKDB_TRACK] = run_track(duckdb_rows, DUCKDB_TRACK, "parquet", queries, answers,
                                         positions, args.warm, raw, contracts=contracts,
                                         query_ids=query_ids)
    oracle.close()
    required = ["iceberg", DATA_CACHE_TRACK]
    failures = gate(load, counts, tracks, required, [], len(queries), 1 + args.warm,
                    cache_hits, errors, query_ids)
    environment = {
        "run_group": run_id,
        "commit": os.environ.get("GITHUB_SHA") or subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip(),
        "ci_run": os.environ.get("GITHUB_RUN_ID"),
        "gateway_build": os.environ.get("LAKESPACE_BENCH_PROFILE", "unknown"),
        "host": {"platform": platform.platform(), "cpus": os.cpu_count()},
        "workload": args.workload,
        "query_names": names,
        "queries_sha256": hashlib.sha256(json.dumps(queries).encode()).hexdigest(),
        "dataset": {"benchmark": benchmark, "scale_factor": args.scale,
                    "generator": f"duckdb {duckdb.__version__}", "rows": counts,
                    "generate_seconds": round(generate_s, 1)},
        "warm_passes": args.warm,
    }
    summary = {
        "status": "fail" if failures else "pass", "failures": failures, "load": load,
        "result_cache_hits": cache_hits,
        "tracks": {name: summarize(track, len(queries)) for name, track in tracks.items()},
    }
    (out / "environment.json").write_text(json.dumps(environment, indent=2))
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    text = report(environment, summary, tracks)
    (out / "report.md").write_text(text)
    print(text)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a") as handle:
            handle.write(text)
    return 1 if failures else 0


def run(config: dict[str, Any], out: Path, args: argparse.Namespace, lake: str, files: str,
        counts: dict[str, int], queries: list[str], answers: list[list[tuple]],
        positions: list[list[int]], raw: Any, load: dict[str, Any], tracks: dict[str, Any],
        cache_hits: dict[str, int], contracts: dict[int, Contract],
        query_ids: list[int] | None) -> None:
    """Loads the tables, runs the cache-off track on the first gateway and
    the cache-on track on a second one, and drops the tables."""
    database = lake.split(".")[0]
    with gateway(config, out) as address:
        client = GatewayClient("grpc://" + address, timeout_seconds=1800)
        session = open_session(client, database)
        try:
            list(session.query(f"CREATE SCHEMA {lake}").batches)
            loaded_all = True
            for table in counts:
                begun = time.perf_counter()
                try:
                    list(session.query(
                        f"CREATE TABLE {lake}.{table} AS SELECT * FROM {files}.{table}").batches)
                    loaded = rows_of(session, f"SELECT count(*) FROM {lake}.{table}")[0][0]
                    load[table] = {"seconds": round(time.perf_counter() - begun, 2),
                                   "rows": loaded, "expected": counts[table]}
                    loaded_all &= loaded == counts[table]
                except Exception as failure:
                    load[table] = {"error": str(failure).splitlines()[0][:300]}
                    loaded_all = False
                print(f"load {table}: {load[table]}", flush=True)
            if loaded_all:
                hits = result_cache_hits(config["metrics_listen"])
                tracks["iceberg"] = run_track(
                    on_schema(session, lake), "iceberg", lake, queries, answers, positions,
                    args.warm, raw, io=lambda: scan_io(config["metrics_listen"]),
                    contracts=contracts, query_ids=query_ids)
                cache_hits["gateway"] = result_cache_hits(config["metrics_listen"]) - hits
                run_data_cache(config, out, database, lake, queries, answers, positions, args,
                               raw, tracks, cache_hits, track=DATA_CACHE_TRACK,
                               memory=DATA_CACHE_BYTES, disk=0, hits_key="data_cache",
                               contracts=contracts, query_ids=query_ids)
        finally:
            for table in counts:
                if "rows" in load.get(table, {}):
                    try:
                        list(session.query(f"DROP TABLE {lake}.{table}").batches)
                    except Exception as failure:
                        print(f"drop {table}: {failure}", flush=True)
            try:
                list(session.query(f"DROP SCHEMA {lake}").batches)
            except Exception as failure:
                print(f"drop schema: {failure}", flush=True)
            session.close()
            client.close()


def public_key() -> str:
    """The assertion key's public half, as the gateway's config takes it."""
    return base64.b64encode(
        KEY.private_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)).decode()


if __name__ == "__main__":
    raise SystemExit(main())
