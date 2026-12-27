"""TPC-H on the LakeSpace gateway (W5 R14).

Generates TPC-H at a scale factor with DuckDB, starts a gateway on the
disposable catalog stack, loads the eight tables into Iceberg with
``CREATE TABLE ... AS SELECT`` from the generated Parquet, and runs the 22
TPC-H queries through Flight SQL: one cold pass, then warm passes. It runs the
same queries over the Parquet files (the gateway's static tables) as a second
track. Every result is checked against DuckDB over the same files.

With ``--ballista N`` it starts a Ballista scheduler and ``N`` executors
(``lakespace-worker``) and a second gateway that sends the Iceberg reads to
them (``iceberg_ballista``). With ``--starrocks-image`` it starts that
StarRocks image as a CI-only baseline once the LakeSpace tracks are done:
``starrocks_iceberg`` reads the same Iceberg tables through an external REST
catalog on the same Polaris, and ``starrocks_native`` reads StarRocks' own
copy of them. StarRocks is never part of the product; it runs only here.
With ``--duckdb-iceberg`` DuckDB (the version that generates the data, with
its ``iceberg`` extension) reads the same Iceberg tables as a second CI-only
baseline (``duckdb_iceberg``): each table's current metadata file and storage
credentials come once from the same Polaris, as the planner principal.
With ``LAKESPACE_GATEWAY_BASE_BIN`` naming a gateway built from the change's
base, it also runs a same-run A/B (``run_ab``, written to ``ab.json``): both
gateways up side by side with the cache-on track's settings, each query's
warm passes alternating between them.

The SF5 experiment uses ``--date-layout`` or a manual Benchmarks dispatch on
``bench/sf5-date-layout`` with scale 5, warm 4 and no base SHA. Both arms
use ZSTD and the standard cache budget. LINEITEM is sorted independently
per order-key window. All existing tracks read the order-key control or
the original Parquet. See layout.json and layout_{load,results}.jsonl.

Run from ``backend/`` with the catalog stack started (CI's
"Engine TPC-H benchmark" job)::

    LAKESPACE_GATEWAY_BIN=... LAKESPACE_INSPECT_TEST_CATALOG=engine/catalog-stack \
    uv run --locked --with duckdb==1.1.3 python -m tests.benchmark.engine.tpch_gateway \
        --scale 1 --warm 5 --out /tmp/tpch

LAKESPACE_TPCH_RESOURCES=1 opts into Linux samples. Use only this run's
environment.json resource_sidecar with complete=true, matching byte count
and raw_results.jsonl SHA-256. Join by track, source, query and attempt.
CPU includes background work. Summed RSS sampled every 100 ms can miss
spikes and count shared pages repeatedly. Unstable groups give nulls.
Ballista is unavailable and DuckDB is excluded. Output is best effort.

Writes ``environment.json``, ``raw_results.jsonl``, ``summary.json`` and
``report.md`` to ``--out``, also when the run fails. Exits 1 unless every
table loads in full and both tracks run all 22 queries with one cold and
``--warm`` warm attempts, each matching DuckDB. A query error, a mismatch, a
missing track, query or attempt, a result the gateway's result cache answered,
or an aborted run fails it; the totals of a failed track are marked partial.
A StarRocks baseline track must run, but a StarRocks error or mismatch only
leaves that query out of the comparison. Timings are reported, never gated:
one shared CI host is too noisy for a speed gate.

Results are compared under each query's written ORDER BY/LIMIT contract
(``CONTRACTS``): rows may change places only among rows tied on the ORDER BY
keys, rows of a query without ORDER BY compare as a multiset, and tied rows at
a LIMIT cut may differ. A numeric value equal only within the tolerance is
reported as ``within_tolerance``, not as exact.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import datetime as dt
import decimal
import hashlib
import json
import math
import os
import platform
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from app.sql_frontend.engine.assertion import AssertionKey, sign_assertion
from app.sql_frontend.engine.gateway import GatewayClient, GatewaySession
from tests.benchmark.engine import layout_relations, resources
from tests.benchmark.engine import tpch_layout as layout

TABLES = layout_relations.TABLES
KEY = AssertionKey("tpch-bench", Ed25519PrivateKey.generate())  # per run, never stored
PRINCIPAL, ROLE = "bench", "bench"


def stack_values(directory: Path) -> dict[str, str]:
    return dict(
        line.split("=", 1)
        for name in (".env", "principals.env")
        for line in (directory / name).read_text().splitlines() if "=" in line
    )


def iceberg_config(values: dict[str, str]) -> dict[str, Any]:
    def credential(role: str) -> str:
        key = f"LAKESPACE_{role}_CLIENT"
        return values[f"{key}_ID"] + ":" + values[f"{key}_SECRET"]

    return {
        "uri": values["LAKESPACE_CATALOG_POLARIS_URI"],
        "warehouse": values["LAKESPACE_CATALOG_NAME"],
        "credential": credential("PLANNER"), "ddl_credential": credential("WRITER"),
        # For ALTER TABLE ... REFRESH STATISTICS after the load; nothing
        # queues maintenance on its own, so no job runs during the tracks.
        "maintenance_credential": credential("MAINTENANCE"),
        "lake_root": f"s3://{values['LAKE_BUCKET']}/warehouse",
        "storage": {"s3.region": "us-east-1", "s3.path-style-access": "true"},
        "engine_db": (
            f"host={values['LAKESPACE_ENGINE_DB_HOST']} port={values['LAKESPACE_ENGINE_DB_PORT']} "
            "dbname=lakespace_engine user=lakespace_engine_app "
            f"password={values['LAKESPACE_ENGINE_DB_APP_PASSWORD']}"
        ),
    }


def generate(duckdb: Any, scale: float, directory: Path) -> tuple[Any, dict[str, int], list[str]]:
    """The TPC-H Parquet files, their row counts and the 22 queries; the
    DuckDB connection answers over the same files."""
    directory.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("INSTALL tpch; LOAD tpch")
    con.execute(f"CALL dbgen(sf={scale})")
    counts = {}
    for table in TABLES:
        path = directory / f"{table}.parquet"
        con.execute(f"COPY {table} TO '{path}' (FORMAT PARQUET, ROW_GROUP_SIZE 122880)")
        counts[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    queries = [row[0] for row in con.execute(
        "SELECT query FROM tpch_queries() ORDER BY query_nr").fetchall()]
    # The oracle reads the files, not DuckDB's own tables.
    oracle = duckdb.connect()
    for table in TABLES:
        oracle.execute(
            f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{directory / table}.parquet')")
    con.close()
    return oracle, counts, queries


#: The LakeSpace processes running now, by name (pid), and the metrics
#: endpoints of the gateways among them: what :class:`MemoryProbe` watches.
WATCHED: dict[str, int] = {}
METRICS: dict[str, str] = {}


def peak_rss_mib(pid: int) -> float | None:
    """A process's peak resident memory since its last reset (Linux VmHWM);
    ``None`` where /proc does not say."""
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        return None
    return None


def reset_peak_rss(pid: int) -> None:
    """Starts a process's peak resident memory again from its current size
    (Linux: ``5`` to clear_refs)."""
    with contextlib.suppress(OSError):
        Path(f"/proc/{pid}/clear_refs").write_text("5")


def pool_gauges(metrics: str) -> tuple[int, int, int, dict[str, int]]:
    """A gateway's memory reserved by its workload pools, spill space in use
    and statements refused so far, plus current cache weights by tier."""
    weights: dict[str, int] = {}
    memory = spill = rejected = 0
    with urllib.request.urlopen(f"http://{metrics}/metrics", timeout=10) as response:
        for line in response.read().decode().splitlines():
            if line.startswith("lakespace_gateway_pool_memory_bytes{"):
                memory += int(float(line.split()[-1]))
            elif line.startswith("lakespace_gateway_pool_spill_bytes{"):
                spill += int(float(line.split()[-1]))
            elif line.startswith("lakespace_gateway_pool_rejected_total{"):
                rejected += int(float(line.split()[-1]))
            elif line.startswith('lakespace_gateway_cache_weight_bytes{tier="'):
                weights[line.split('"')[1]] = int(line.split()[-1])
    return memory, spill, rejected, weights


class MemoryProbe:
    """Memory one query uses, over all its attempts: each watched process's
    peak resident memory (reset when the query starts), and the gateways'
    peak pool reservation and spill, sampled every 100 ms, plus statements
    the pools refused. StarRocks runs in a container and is not watched."""

    def __init__(self) -> None:
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.pool = self.spill = 0
        self.rejected_before = 0
        self.cache: dict[str, dict[str, int]] = {}
        self.sampled = False

    def _sample(self) -> int:
        rejected = 0
        for name, metrics in list(METRICS.items()):
            try:
                memory, spill, refused, weights = pool_gauges(metrics)
            except OSError:
                continue
            self.sampled = True
            self.pool, self.spill = max(self.pool, memory), max(self.spill, spill)
            if weights and (name not in self.cache
                            or sum(weights.values()) > sum(self.cache[name].values())):
                self.cache[name] = weights
            rejected += refused
        return rejected

    def start(self) -> None:
        for pid in WATCHED.values():
            reset_peak_rss(pid)
        self.pool = self.spill = 0
        self.sampled = False
        self.cache.clear()
        self.rejected_before = self._sample()
        self._stop.clear()

        def loop() -> None:
            while not self._stop.wait(0.1):
                self._sample()

        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        if self._thread:
            self._thread.join()
        rejected = self._sample() - self.rejected_before
        found: dict[str, Any] = {"rss_peak_mib": {name: peak_rss_mib(pid)
                                                  for name, pid in WATCHED.items()}}
        if self.sampled:
            found |= {"pool_peak_mib": round(self.pool / 2**20, 1),
                      "spill_peak_mib": round(self.spill / 2**20, 1),
                      "pool_rejections": rejected}
        if self.cache:
            found["cache_at_peak_bytes"] = dict(self.cache)
        return found


@contextmanager
def gateway(config: dict[str, Any], work: Path, log: str = "gateway.log",
            binary: str | None = None) -> Iterator[str]:
    """The gateway on loopback (``binary``, by default the one under test).
    Its config holds the stack's credentials, so it lives in a private
    temporary directory, never beside the report."""
    binary = binary or os.environ["LAKESPACE_GATEWAY_BIN"]
    private = Path(tempfile.mkdtemp(prefix="tpch-gateway-"))
    path = private / "gateway.json"
    path.touch(mode=0o600)
    path.write_text(json.dumps(config))
    audit = (work / log).open("w")
    process = subprocess.Popen([binary, "--config", str(path)],
                               stdout=subprocess.PIPE, stderr=audit, text=True)
    name = log.removesuffix(".log")
    WATCHED[name] = process.pid
    resources.register(name, child=process)
    if config.get("metrics_listen"):
        METRICS[name] = config["metrics_listen"]
    try:
        while True:
            line = process.stdout.readline() if process.stdout else ""
            if line.startswith("lakespace-gateway listening on "):
                yield line.strip().rsplit(" ", 1)[-1]
                return
            if not line:
                audit.flush()
                tail = (work / log).read_text().strip().splitlines()[-5:]
                raise RuntimeError("the gateway exited before listening:\n" + "\n".join(tail))
    finally:
        WATCHED.pop(name, None)
        METRICS.pop(name, None)
        process.terminate()
        try:
            process.wait(timeout=20)
        except subprocess.TimeoutExpired:
            process.kill()
        audit.close()
        shutil.rmtree(private, ignore_errors=True)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def private_file(directory: Path, name: str, content: dict[str, Any]) -> Path:
    """A configuration file only this user can read: it holds credentials."""
    path = directory / name
    path.touch(mode=0o600)
    path.write_text(json.dumps(content))
    return path


@contextmanager
def ballista(values: dict[str, str], database: str, executors: int,
             work: Path) -> Iterator[tuple[str, Path]]:
    """A Ballista scheduler (planner principal) and ``executors`` executors
    (executor principal, 2 task slots each) as ``lakespace-worker``
    processes on loopback. Yields the scheduler address and the directory of
    the executors' scan evidence (one line per scan partition run)."""
    binary = os.environ["LAKESPACE_WORKER_BIN"]
    private = Path(tempfile.mkdtemp(prefix="tpch-workers-"))
    evidence = work / "ballista-evidence"
    evidence.mkdir(parents=True, exist_ok=True)
    iceberg = iceberg_config(values)

    def profile(role: str) -> dict[str, Any]:
        key = f"LAKESPACE_{role}_CLIENT"
        return {f"lake.{database}": {
            "uri": iceberg["uri"], "warehouse": iceberg["warehouse"],
            "credential": values[f"{key}_ID"] + ":" + values[f"{key}_SECRET"],
            "lake_root": iceberg["lake_root"], "storage": iceberg["storage"]}}

    scheduler_port = free_port()
    configs = [("scheduler", private_file(private, "scheduler.json", {
        "bind_host": "127.0.0.1", "external_host": "127.0.0.1", "port": scheduler_port,
        "profiles": profile("PLANNER")}))]
    for i in range(executors):
        shuffle = private / f"work-{i}"
        shuffle.mkdir()
        configs.append(("executor", private_file(private, f"exec-{i}.json", {
            "bind_host": "127.0.0.1", "external_host": "127.0.0.1", "port": free_port(),
            "grpc_port": free_port(), "scheduler": f"127.0.0.1:{scheduler_port}",
            "executor_id": f"exec-{i}", "vcores": 2, "work_dir": str(shuffle),
            "evidence_file": str(evidence / f"exec-{i}.jsonl"), "data_cache_bytes": 0,
            "profiles": profile("EXECUTOR")})))
    processes: list[subprocess.Popen] = []
    logs = []
    try:
        for number, (role, path) in enumerate(configs):
            log = (work / f"worker-{number}-{role}.log").open("w")
            logs.append(log)
            processes.append(subprocess.Popen([binary, role, "--config", str(path)],
                                              stdout=log, stderr=log))
            WATCHED[f"{role}-{number}"] = processes[-1].pid
            if role == "scheduler":
                wait_for_port(scheduler_port, processes[-1], "the Ballista scheduler")
        time.sleep(3)  # executors register with the scheduler
        if any(process.poll() is not None for process in processes):
            raise RuntimeError("a Ballista worker exited at start; see worker-*.log")
        yield f"127.0.0.1:{scheduler_port}", evidence
    finally:
        for number, (role, _) in enumerate(configs):
            WATCHED.pop(f"{role}-{number}", None)
        for process in processes:
            process.terminate()
        for process in processes:
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
        for log in logs:
            log.close()
        shutil.rmtree(private, ignore_errors=True)


def wait_for_port(port: int, process: subprocess.Popen, what: str) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"{what} exited before listening")
        with socket.socket() as probe:
            if probe.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise RuntimeError(f"{what} did not listen within 60 s")


def partition_metrics(evidence: Path, offsets: dict[Path, int]) -> dict[str, Any]:
    """Aggregate new executor records without exporting file paths or task identifiers."""
    timings: list[float] = []
    workers: dict[str, Any] = {}
    groups: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for path in sorted(evidence.glob("exec-*.jsonl")):
        with path.open("rb") as handle:
            handle.seek(offsets.get(path, 0))
            for line in handle:
                event = json.loads(line)
                worker = workers.setdefault(path.stem, {"scans": 0, "rows": 0, "bytes_read": 0})
                worker["scans"] += 1
                worker["rows"] += event["rows"]
                worker["bytes_read"] += event["bytes_read"]
                timings.append(event["elapsed_micros"] / 1000)
                key = (event["table"], event["snapshot_id"])
                groups.setdefault(key, []).append({
                    "partition": event["partition"], "partitions": event["partitions"],
                    "sample": {
                        "ms": event["elapsed_micros"] / 1000,
                        "rows": event["rows"],
                        "bytes_read": event["bytes_read"],
                        "range_bytes": sum(w["length"] for w in event["works"]),
                        "delete_files": sum(w["delete_files"] for w in event["works"]),
                    },
                })
    metrics: dict[str, Any] = {"workers": workers, "scans": len(timings)}
    if timings:
        metrics.update(p50_ms=nearest_rank(timings, 0.5), p95_ms=nearest_rank(timings, 0.95),
                       max_ms=max(timings))
    complete = []
    for key in sorted(groups):
        events = groups[key]
        # A self-join or retry can report the same ordinal twice. The
        # executor evidence has no scan node ID to disambiguate them.
        if (any(e["partitions"] != len(events) for e in events)
                or {e["partition"] for e in events} != set(range(len(events)))):
            continue
        samples = [e["sample"] for e in sorted(events, key=lambda e: e["partition"])]
        times = [sample["ms"] for sample in samples]
        complete.append({"samples": samples, "median_ms": statistics.median(times),
                         "max_ms": max(times)})
    metrics.update(scan_groups=complete, excluded_groups=len(groups) - len(complete))
    return metrics


def result_cache_hits(metrics: str) -> int:
    """The gateway's result cache hits so far, from its metrics endpoint."""
    with urllib.request.urlopen(f"http://{metrics}/metrics", timeout=10) as response:
        for line in response.read().decode().splitlines():
            if line.startswith("lakespace_gateway_result_cache_hits_total "):
                return int(float(line.split()[1]))
    raise RuntimeError("the gateway reports no result cache counter")


def scan_io(metrics: str) -> dict[str, int]:
    """The gateway's scan reads so far, by kind (catalog loads and their time,
    metadata files, manifests, Parquet opens, footer probes and bytes, row
    groups planned and skipped), and its statements' time per stage
    (``stage_<name>``, microseconds), from its metrics."""
    reads: dict[str, int] = {}
    with urllib.request.urlopen(f"http://{metrics}/metrics", timeout=10) as response:
        for line in response.read().decode().splitlines():
            if line.startswith('lakespace_gateway_scan_io_total{kind="'):
                kind = line.split('"')[1]
                reads[kind] = int(float(line.split()[-1]))
            elif line.startswith('lakespace_gateway_statement_stage_micros_total{stage="'):
                reads["stage_" + line.split('"')[1]] = int(float(line.split()[-1]))
    return reads


def io_delta(before: dict[str, int], after: dict[str, int]) -> dict[str, int]:
    return {kind: after[kind] - before.get(kind, 0) for kind in after}


#: Read counts the report shows per statement, in this order.
IO_COLUMNS = ("catalog_loads", "metadata_reads", "manifest_list_reads", "manifest_reads",
              "metadata_cache_hits", "parquet_opens", "footer_cache_hits", "footer_bytes",
              "parquet_bytes", "data_cache_hits", "data_cache_misses", "data_disk_cache_hits",
              "data_disk_cache_writes", "data_disk_cache_skipped")


#: StarRocks sessions read every block from the object store, as LakeSpace
#: does: no query cache and no local data cache for external tables.
STARROCKS_SESSION = {"enable_query_cache": "false", "enable_scan_datacache": "false",
                     "enable_populate_datacache": "false", "query_timeout": "3600"}
STARROCKS_PORT = 9030


@contextmanager
def starrocks(image: str, work: Path, secrets: list[str]) -> Iterator[Any]:
    """A StarRocks all-in-one container on the host network (it reaches
    Polaris and the object store on loopback, as their vended endpoint
    says). Yields a MySQL connection as ``root``; removes the container."""
    import pymysql  # supplied with ``uv run --with pymysql``

    name = f"lakespace-bench-starrocks-{uuid4().hex[:8]}"
    subprocess.run(["docker", "run", "-d", "--rm", "--network", "host", "--name", name, image],
                   check=True, capture_output=True)
    connection = None
    try:
        deadline = time.monotonic() + 900
        while connection is None:
            try:
                candidate = pymysql.connect(host="127.0.0.1", port=STARROCKS_PORT, user="root",
                                            password="", autocommit=True, read_timeout=3600)
                if starrocks_nodes_alive(candidate):
                    connection = candidate
                    break
                candidate.close()
            except pymysql.err.MySQLError:
                pass
            if time.monotonic() > deadline:
                raise RuntimeError("StarRocks had no live node within 15 minutes")
            time.sleep(5)
        resources.register("starrocks", container=name)
        yield connection
    finally:
        if connection is not None:
            connection.close()
        logs = subprocess.run(["docker", "logs", "--tail", "300", name],
                              capture_output=True, text=True)
        (work / "starrocks.log").write_text(scrub(logs.stdout + logs.stderr, secrets))
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def starrocks_nodes_alive(connection: Any) -> bool:
    for statement in ("SHOW BACKENDS", "SHOW COMPUTE NODES"):
        with connection.cursor() as cursor:
            cursor.execute(statement)
            columns = [d[0] for d in cursor.description]
            if any(str(row[columns.index("Alive")]).lower() == "true"
                   for row in cursor.fetchall()):
                return True
    return False


def scrub(text: str, secrets: list[str]) -> str:
    for secret in secrets:
        text = text.replace(secret, "***")
    return text


def starrocks_sql(query: str) -> str:
    """The TPC-H text for StarRocks: ``SUBSTRING(s FROM a FOR n)`` becomes
    ``SUBSTRING(s, a, n)``; the rest of dbgen's text runs as written."""
    return re.sub(r"substring\(([a-z_]+) FROM (\d+) FOR (\d+)\)", r"substring(\1, \2, \3)",
                  query, flags=re.IGNORECASE)


def lakespace_sql(query: str) -> str:
    """The TPC-H text in LakeSpace SQL (ADR-002): two spellings the dialect
    takes in its own form, as TPC-H allows for minor syntax variants.
    ``EXTRACT(YEAR FROM t)`` becomes ``DATE_PART(year, t)`` and
    ``SUBSTRING(s FROM a FOR n)`` becomes ``SUBSTRING(s, a, n)``."""
    query = re.sub(r"extract\(year FROM ([a-z_]+)\)", r"date_part(year, \1)", query,
                   flags=re.IGNORECASE)
    return re.sub(r"substring\(([a-z_]+) FROM (\d+) FOR (\d+)\)", r"substring(\1, \2, \3)",
                  query, flags=re.IGNORECASE)


def canonical(value: Any) -> Any:
    if isinstance(value, decimal.Decimal | float):
        return float(value)
    if isinstance(value, dt.date):  # dates and timestamps
        return value.isoformat()
    if isinstance(value, str):
        return value.rstrip()
    return value


@dataclass(frozen=True)
class Contract:
    """A query's ORDER BY keys, by output column name with ``True`` for
    ``DESC``, and its LIMIT. Written out per query, not parsed at run time;
    ``contract_drift`` checks it against the query text."""

    order: tuple[tuple[str, bool], ...]
    limit: int | None = None


#: The 22 queries of DuckDB 1.1.3's dbgen (``tpch_queries()``).
CONTRACTS: dict[int, Contract] = {
    1: Contract((("l_returnflag", False), ("l_linestatus", False))),
    2: Contract((("s_acctbal", True), ("n_name", False), ("s_name", False),
                 ("p_partkey", False)), 100),
    3: Contract((("revenue", True), ("o_orderdate", False)), 10),
    4: Contract((("o_orderpriority", False),)),
    5: Contract((("revenue", True),)),
    6: Contract(()),
    7: Contract((("supp_nation", False), ("cust_nation", False), ("l_year", False))),
    8: Contract((("o_year", False),)),
    9: Contract((("nation", False), ("o_year", True))),
    10: Contract((("revenue", True),), 20),
    11: Contract((("value", True),)),
    12: Contract((("l_shipmode", False),)),
    13: Contract((("custdist", True), ("c_count", True))),
    14: Contract(()),
    15: Contract((("s_suppkey", False),)),
    16: Contract((("supplier_cnt", True), ("p_brand", False), ("p_type", False),
                  ("p_size", False))),
    17: Contract(()),
    18: Contract((("o_totalprice", True), ("o_orderdate", False)), 100),
    19: Contract(()),
    20: Contract((("s_name", False),)),
    21: Contract((("numwait", True), ("s_name", False)), 100),
    22: Contract((("cntrycode", False),)),
}

TRACKS = ("iceberg", "parquet")
BALLISTA_TRACK = "iceberg_ballista"
#: The Iceberg track again through a gateway with its Parquet data block
#: cache on; every other track runs with it off, so they compare with
#: earlier runs.
DATA_CACHE_TRACK = "iceberg_data_cache"
#: The gateway's own default (512 MiB).
DATA_CACHE_BYTES = 512 * 1024 * 1024
#: The disk tier on and off with the same small memory tier, smaller than a
#: pass reads, so warm passes find evicted blocks on disk or nowhere.
SMALL_CACHE_TRACK = "iceberg_small_cache"
DATA_DISK_TRACK = "iceberg_data_disk"
SMALL_CACHE_BYTES = 64 * 1024 * 1024
DATA_DISK_BYTES = 2 * 1024 * 1024 * 1024
#: (track, memory tier bytes, disk tier bytes, result cache hits key).
CACHE_TRACKS = (
    (DATA_CACHE_TRACK, DATA_CACHE_BYTES, 0, "data_cache"),
    (SMALL_CACHE_TRACK, SMALL_CACHE_BYTES, 0, "small_cache"),
    (DATA_DISK_TRACK, SMALL_CACHE_BYTES, DATA_DISK_BYTES, "data_disk"),
)
#: Baselines: they must run, but a query they fail is only left out of the
#: comparison.
BASELINE_TRACKS = ("starrocks_iceberg", "starrocks_native")
DUCKDB_TRACK = "duckdb_iceberg"
#: The same-run A/B: rounds per query, each running the warm passes on the
#: change's gateway and on its base's, in alternating order.
AB_ROUNDS = 4
AB_PASSES = 2
#: Numeric results are equal within this tolerance; a result that needs it
#: is reported as ``within_tolerance``, never as exact.
REL_TOL, ABS_TOL = 1e-9, 0.011


def parsed_contract(query: str) -> Contract:
    """The ORDER BY keys and LIMIT as the query text states them."""
    body = query.strip().rstrip(";")
    limit_match = re.search(r"\blimit\s+(\d+)\s*$", body, flags=re.IGNORECASE)
    limit = int(limit_match.group(1)) if limit_match else None
    if limit_match:
        body = body[:limit_match.start()]
    order_match = re.search(r"\border\s+by\s+([^()]*?)\s*$", body,
                            flags=re.IGNORECASE | re.DOTALL)
    if not order_match:
        return Contract((), limit)
    keys = []
    for item in order_match.group(1).split(","):
        words = item.split()
        keys.append((words[0].lower(), len(words) > 1 and words[1].lower() == "desc"))
    return Contract(tuple(keys), limit)


def contract_drift(queries: list[str]) -> list[str]:
    """Each query whose text no longer matches its written contract."""
    problems = []
    if len(queries) != len(CONTRACTS):
        problems.append(f"expected {len(CONTRACTS)} queries, dbgen gave {len(queries)}")
    for number, query in enumerate(queries, start=1):
        if number in CONTRACTS and parsed_contract(query) != CONTRACTS[number]:
            problems.append(f"Q{number}: the query text's ORDER BY/LIMIT differs from its contract")
    return problems


def key_positions(contract: Contract, columns: list[str]) -> list[int]:
    """The result positions of the contract's ORDER BY keys."""
    names = [name.lower() for name in columns]
    missing = [name for name, _ in contract.order if name not in names]
    if missing:
        raise ValueError(f"ORDER BY keys {missing} are not result columns {names}")
    return [names.index(name) for name, _ in contract.order]


def value_equality(x: Any, y: Any) -> str | None:
    """``exact``, ``within_tolerance`` or ``None`` when the values differ."""
    if x is None or y is None:
        return "exact" if x is None and y is None else None
    if (isinstance(x, float) or isinstance(y, float)) and not isinstance(x, bool | str) \
            and not isinstance(y, bool | str):
        if x == y:
            return "exact"
        return "within_tolerance" if math.isclose(x, y, rel_tol=REL_TOL, abs_tol=ABS_TOL) else None
    return "exact" if x == y else None


def row_equality(left: tuple, right: tuple) -> str | None:
    if len(left) != len(right):
        return None
    worst = "exact"
    for x, y in zip(left, right, strict=True):
        found = value_equality(x, y)
        if found is None:
            return None
        if found == "within_tolerance":
            worst = found
    return worst


def multiset_equality(left: list[tuple], right: list[tuple]) -> str | None:
    """Rows equal as multisets: each row pairs with one row of the other
    side, exact pairs first, so a duplicate counts as many times as it occurs."""
    if len(left) != len(right):
        return None
    unused = list(range(len(right)))
    pending = []
    for row in left:
        index = next((i for i in unused if row_equality(row, right[i]) == "exact"), None)
        if index is None:
            pending.append(row)
        else:
            unused.remove(index)
    worst = "exact"
    for row in pending:
        index = next((i for i in unused if row_equality(row, right[i]) is not None), None)
        if index is None:
            return None
        unused.remove(index)
        worst = "within_tolerance"
    return worst


def compare(engine: list[tuple], oracle: list[tuple], contract: Contract,
            positions: list[int]) -> dict[str, str]:
    """The engine's rows against the oracle's under the query's contract.

    ``order`` is ``exact`` when every row is in the oracle's position,
    ``ties_reordered`` when rows changed places only among rows with equal
    ORDER BY keys, ``limit_boundary_tie`` when rows tied on the keys at the
    LIMIT cut differ (SQL leaves which tied rows survive open), and
    ``unordered`` for a query without ORDER BY. ``values`` is ``exact`` or
    ``within_tolerance``.
    """
    def mismatch(detail: str) -> dict[str, str]:
        return {"verdict": "mismatch", "detail": detail}

    if len(engine) != len(oracle):
        return mismatch(f"{len(engine)} rows, expected {len(oracle)}")
    if not contract.order:
        values = multiset_equality(engine, oracle)
        if values is None:
            return mismatch("the rows differ as a multiset")
        return {"verdict": "match", "order": "unordered", "values": values}

    def key(row: tuple) -> tuple:
        return tuple(row[p] for p in positions)

    worst = "exact"
    for index, (got, want) in enumerate(zip(engine, oracle, strict=True)):
        found = row_equality(key(got), key(want))
        if found is None:
            return mismatch(f"row {index + 1}: ORDER BY key {key(got)!r}, expected {key(want)!r}")
        if found == "within_tolerance":
            worst = found
    order = "exact"
    start = 0
    while start < len(oracle):
        end = start + 1
        while end < len(oracle) and key(oracle[end]) == key(oracle[start]):
            end += 1
        group, expected = engine[start:end], oracle[start:end]
        positional = [row_equality(a, b) for a, b in zip(group, expected, strict=True)]
        if all(found is not None for found in positional):
            if "within_tolerance" in positional:
                worst = "within_tolerance"
        else:
            values = multiset_equality(group, expected)
            if values is not None:
                order = "ties_reordered" if order == "exact" else order
                if values == "within_tolerance":
                    worst = values
            elif contract.limit is not None and end == len(oracle) == contract.limit:
                order = "limit_boundary_tie"
            else:
                return mismatch(f"rows {start + 1}-{end} (tied on the ORDER BY keys) differ")
        start = end
    return {"verdict": "match", "order": order, "values": worst}


def rows_of(session: GatewaySession, sql: str) -> list[tuple]:
    result = session.query(sql)
    rows: list[tuple] = []
    for batch in result.batches:
        columns = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
        rows.extend(tuple(canonical(v) for v in row) for row in zip(*columns, strict=True))
    return rows


def nearest_rank(samples: list[float], q: float) -> float:
    ordered = sorted(samples)
    return ordered[max(0, math.ceil(q * len(ordered)) - 1)]


ORDER_RANK = {"exact": 0, "ties_reordered": 1, "limit_boundary_tie": 2, "unordered": 3}


def run_track(run: Callable[[str], list[tuple]], name: str, source: str, queries: list[str],
              answers: list[list[tuple]], positions: list[list[int]], warm: int,
              raw: Any, evidence: Path | None = None,
              io: Callable[[], dict[str, int]] | None = None,
              contracts: dict[int, Contract] | None = None,
              query_ids: list[int] | None = None,
              after_query: Callable[[int], None] | None = None) -> dict[str, Any]:
    """Every query through ``run``, one cold attempt then ``warm`` warm ones.
    An error or a mismatch stops that query's attempts; every attempt is a
    raw record. With ``evidence``, each query records how many scan partitions
    the Ballista executors ran for it. With ``io``, each attempt records the
    reads it made (one statement runs at a time), and the query keeps its
    cold attempt's and last warm attempt's. ``contracts``: the queries'
    ORDER BY/LIMIT contracts, TPC-H's by default."""
    contracts = CONTRACTS if contracts is None else contracts
    engines = {key: f"gateway-{suffix}" for key, _, _, suffix in CACHE_TRACKS}
    engine = ("starrocks" if name in BASELINE_TRACKS else
              "gateway" if name in TRACKS else engines.get(name, "unavailable"))
    track: dict[str, Any] = {}
    for number, sql in enumerate(queries, start=1):
        label = query_ids[number - 1] if query_ids is not None else number
        timings: list[float] = []
        entry: dict[str, Any] = {"outcome": "match", "order": "exact", "values": "exact"}
        if evidence is not None:
            entry.update(cluster_scans=0, partitions=[])
        probe = MemoryProbe()
        probe.start()
        for attempt in range(1 + warm):
            record = {"track": name, "source": source, "query": f"Q{label}", "attempt": attempt,
                      "cache": "COLD_BEST_EFFORT" if attempt == 0 else "WARM"}
            if evidence is not None:
                offsets = {p: p.stat().st_size for p in evidence.glob("exec-*.jsonl")}
            io_before = io() if io else None
            window = (contextlib.nullcontext() if name == DUCKDB_TRACK
                      else resources.attempt(record, engine))
            try:
                with window:
                    started = time.perf_counter()
                    rows = run(sql)
                    elapsed = (time.perf_counter() - started) * 1000
            except Exception as failure:  # the engine's refusal is the result
                entry = {"outcome": "error", "error": str(failure).splitlines()[0][:300]}
                raw.write(json.dumps(record | {"correctness": "error",
                                               "error": entry["error"]}) + "\n")
                break
            if after_query:
                after_query(number)
            timings.append(elapsed)
            if io and io_before is not None:
                reads = io_delta(io_before, io())
                record["io"] = reads
                entry["io_cold" if attempt == 0 else "io_warm"] = reads
                if attempt:
                    entry["io_warm_ms"] = round(elapsed, 1)
            if evidence is not None:
                metrics = partition_metrics(evidence, offsets)
                entry["cluster_scans"] += metrics["scans"]
                entry["partitions"].append(metrics)
                record["partitions"] = metrics
            verdict = compare(rows, answers[number - 1], contracts[number], positions[number - 1])
            raw.write(json.dumps(record | {"ms": round(elapsed, 3), "rows": len(rows),
                                           "correctness": verdict["verdict"]}
                                 | {k: v for k, v in verdict.items() if k != "verdict"}) + "\n")
            if verdict["verdict"] == "mismatch":
                entry = {"outcome": "mismatch", "detail": verdict["detail"]}
                break
            if ORDER_RANK[verdict["order"]] > ORDER_RANK[entry["order"]]:
                entry["order"] = verdict["order"]
            if verdict["values"] == "within_tolerance":
                entry["values"] = "within_tolerance"
        entry["attempts"] = len(timings)
        entry["memory"] = probe.stop()
        if timings:
            entry["cold_ms"] = round(timings[0], 1)
        if len(timings) > 1:
            hot = timings[1:]
            entry |= {"warm_p50_ms": round(nearest_rank(hot, 0.5), 1),
                      "warm_p95_ms": round(nearest_rank(hot, 0.95), 1),
                      "warm_min_ms": round(min(hot), 1),
                      "warm_max_ms": round(max(hot), 1)}
        track[f"Q{label}"] = entry
        print(f"{name} Q{label}: {entry}", flush=True)
    return track


def gate(load: dict[str, Any], tables: dict[str, int], tracks: dict[str, Any],
         required: list[str], baselines: list[str], query_count: int, attempts: int,
         cache_hits: dict[str, int], run_errors: list[str],
         query_ids: list[int] | None = None) -> list[str]:
    """Why the run fails; empty when it passes. A load error or short load, a
    missing track or query, a query error or mismatch, fewer attempts than
    one cold plus the warm passes, and a result-cache answer each fail the
    run. A baseline track only has to run."""
    failures = list(run_errors)
    for gateway_name, hits in cache_hits.items():
        if hits:
            failures.append(f"{gateway_name} gateway: {hits} results came from its result cache")
    for name in baselines:
        if name not in tracks:
            failures.append(f"baseline {name}: not run")
    for table, expected in tables.items():
        entry = load.get(table)
        if entry is None:
            failures.append(f"load {table}: not run")
        elif "error" in entry:
            failures.append(f"load {table}: {entry['error']}")
        elif entry.get("rows") != expected:
            failures.append(f"load {table}: {entry.get('rows')} rows, expected {expected}")
    for name in required:
        track = tracks.get(name)
        if track is None:
            failures.append(f"track {name}: not run")
            continue
        for index in range(query_count):
            number = query_ids[index] if query_ids is not None else index + 1
            entry = track.get(f"Q{number}")
            if entry is None:
                failures.append(f"{name} Q{number}: not run")
            elif entry["outcome"] != "match":
                reason = entry.get("error") or entry.get("detail") or entry["outcome"]
                failures.append(f"{name} Q{number}: {entry['outcome']}: {reason}")
            elif entry["attempts"] != attempts:
                failures.append(f"{name} Q{number}: {entry['attempts']} of {attempts} attempts")
    return failures


def summarize(track: dict[str, Any], query_count: int) -> dict[str, Any]:
    """Counts and totals for one track. The totals add every attempted
    query's timing; with any query not passing they are marked partial."""
    passed = [e for e in track.values() if e["outcome"] == "match"]
    complete = len(passed) == query_count == len(track)
    timed = [e for e in track.values() if "cold_ms" in e]
    warm = [e["warm_p50_ms"] for e in timed if "warm_p50_ms" in e]
    return {
        "queries": track,
        "passed": len(passed), "expected": query_count,
        "errors": sum(e["outcome"] == "error" for e in track.values()),
        "mismatches": sum(e["outcome"] == "mismatch" for e in track.values()),
        "ties_reordered": sum(e.get("order") in ("ties_reordered", "limit_boundary_tie")
                              for e in passed),
        "within_tolerance": sum(e.get("values") == "within_tolerance" for e in passed),
        "totals": "complete" if complete else "partial",
        "cold_total_s": round(sum(e["cold_ms"] for e in timed) / 1000, 2),
        "warm_p50_total_s": round(sum(warm) / 1000, 2),
        "warm_p50_geomean_ms": geomean(warm),
    } | {f"{key}_total": io_total([e[key] for e in timed if key in e])
         for key in ("io_cold", "io_warm") if any(key in e for e in timed)
         } | {"memory": memory_total([e["memory"] for e in track.values() if "memory" in e])}


def memory_total(found: list[dict[str, Any]]) -> dict[str, Any]:
    """The track's peaks: each process's highest per-query peak resident
    memory, the highest pool reservation and spill, and refusals added up."""
    rss: dict[str, float] = {}
    for entry in found:
        for name, mib in entry.get("rss_peak_mib", {}).items():
            if mib is not None:
                rss[name] = max(rss.get(name, 0.0), mib)
    total: dict[str, Any] = {"rss_peak_mib": rss}
    pools = [e for e in found if "pool_peak_mib" in e]
    if pools:
        total |= {"pool_peak_mib": max(e["pool_peak_mib"] for e in pools),
                  "spill_peak_mib": max(e["spill_peak_mib"] for e in pools),
                  "pool_rejections": sum(e["pool_rejections"] for e in pools)}
    return total


def io_total(reads: list[dict[str, int]]) -> dict[str, int]:
    """Every query's reads of one kind of attempt, added up."""
    total: dict[str, int] = {}
    for entry in reads:
        for kind, n in entry.items():
            total[kind] = total.get(kind, 0) + n
    return total


def geomean(values: list[float], digits: int = 1) -> float | None:
    """The geometric mean; ``None`` when a value is not positive (a timing
    that rounds to zero has no logarithm) or there are none."""
    if not values or min(values) <= 0:
        return None
    return round(math.exp(statistics.fmean(math.log(v) for v in values)), digits)


#: (label, LakeSpace track, the track it is compared with).
COMPARISONS = (
    ("LakeSpace (gateway) vs StarRocks on the same Iceberg tables", "iceberg", "starrocks_iceberg"),
    ("LakeSpace (gateway) vs StarRocks native tables", "iceberg", "starrocks_native"),
    ("LakeSpace (gateway) vs DuckDB on the same Iceberg tables", "iceberg", DUCKDB_TRACK),
    ("LakeSpace on Ballista vs StarRocks on the same Iceberg tables", BALLISTA_TRACK,
     "starrocks_iceberg"),
    ("LakeSpace on Ballista vs LakeSpace on the gateway", BALLISTA_TRACK, "iceberg"),
    ("LakeSpace with the data block cache vs without it", DATA_CACHE_TRACK, "iceberg"),
    ("LakeSpace with a 64 MiB data block cache: its disk tier on vs off", DATA_DISK_TRACK,
     SMALL_CACHE_TRACK),
)


def comparisons(tracks: dict[str, Any]) -> list[dict[str, Any]]:
    """Per pair, the other engine's time divided by LakeSpace's for every
    query both answered correctly: above 1 means LakeSpace was faster."""
    found = []
    for label, ours, theirs in COMPARISONS:
        if ours not in tracks or theirs not in tracks:
            continue
        rows = []
        for query, mine in tracks[ours].items():
            other = tracks[theirs].get(query, {})
            if mine.get("outcome") == other.get("outcome") == "match" \
                    and "warm_p50_ms" in mine and "warm_p50_ms" in other:
                rows.append({"query": query, "lakespace_warm_p50_ms": mine["warm_p50_ms"],
                             "other_warm_p50_ms": other["warm_p50_ms"],
                             "lakespace_cold_ms": mine["cold_ms"],
                             "other_cold_ms": other["cold_ms"],
                             "warm_ratio": ratio(other["warm_p50_ms"], mine["warm_p50_ms"])})
        warm_ratios = [r["warm_ratio"] for r in rows if r["warm_ratio"] is not None]

        def total(key: str, rows: list[dict[str, Any]] = rows) -> float:
            return round(sum(r[key] for r in rows) / 1000, 2)

        found.append({
            "label": label, "lakespace": ours, "other": theirs, "queries": rows,
            "compared": len(rows), "lakespace_faster": sum(r > 1 for r in warm_ratios),
            "warm_ratio_geomean": geomean(warm_ratios, digits=3),
            "lakespace_warm_total_s": total("lakespace_warm_p50_ms"),
            "other_warm_total_s": total("other_warm_p50_ms"),
            "lakespace_cold_total_s": total("lakespace_cold_ms"),
            "other_cold_total_s": total("other_cold_ms"),
        })
    return found


def ratio(other: float, mine: float) -> float | None:
    return round(other / mine, 3) if mine > 0 else None


ICEBERG_CODECS = ("SNAPPY", "ZSTD", "UNCOMPRESSED")


def iceberg_ctas(lake: str, files: str, table: str, codec: str | None) -> str:
    if codec is not None and codec not in ICEBERG_CODECS:
        raise ValueError("invalid Iceberg codec")
    option = f" PARQUET_COMPRESSION = {codec}" if codec else ""
    return f"CREATE TABLE {lake}.{table}{option} AS SELECT * FROM {files}.{table}"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--warm", type=int, default=5)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--ballista", type=int, default=0, metavar="EXECUTORS",
                        help="also run the Iceberg track on a Ballista cluster of this many "
                             "executors (needs LAKESPACE_WORKER_BIN)")
    parser.add_argument("--starrocks-image", metavar="IMAGE",
                        help="also run StarRocks (this all-in-one image, pinned by digest) as "
                             "a CI-only baseline on the same data")
    parser.add_argument("--duckdb-iceberg", action="store_true",
                        help="also run DuckDB's iceberg extension on the same Iceberg tables "
                             "as a CI-only baseline")
    parser.add_argument("--iceberg-codec", choices=ICEBERG_CODECS, action="append",
                        help="request Parquet compression on Iceberg CTAS only (once)")
    parser.add_argument("--date-layout", action="store_true",
                        default=layout.dispatched(dict(os.environ)),
                        help="SF5 per-INSERT ordering A/B (also manual Benchmarks on "
                             "bench/sf5-date-layout with --warm 4)")
    args = parser.parse_args()
    if args.iceberg_codec and len(args.iceberg_codec) > 1:
        parser.error("--iceberg-codec may be specified only once")
    args.iceberg_codec = args.iceberg_codec[0] if args.iceberg_codec else None
    if args.ballista < 0:
        parser.error("--ballista takes a number of executors")

    if args.date_layout:
        if os.environ.get("GITHUB_ACTIONS") and not layout.dispatched(dict(os.environ)):
            parser.error("date layout requires manual dispatch on its experiment branch")
        if (args.scale != 5 or args.warm != 4 or args.ballista or not args.duckdb_iceberg
                or args.iceberg_codec not in (None, "ZSTD")
                or os.environ.get("LAKESPACE_GATEWAY_BASE_BIN")
                or os.environ.get("LAKESPACE_BENCH_PROFILE") != "release"
                or not re.fullmatch(r"starrocks/allin1-ubuntu@sha256:[0-9a-f]{64}",
                                    args.starrocks_image or "")):
            parser.error("date layout needs release SF5, warm=4, pinned StarRocks, no base or "
                         "Ballista, ZSTD and --duckdb-iceberg")
        args.iceberg_codec = "ZSTD"
    return args


def main() -> int:
    args = parse_args()
    import duckdb  # supplied with ``uv run --with duckdb``

    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    values = stack_values(Path(os.environ["LAKESPACE_INSPECT_TEST_CATALOG"]))
    experiment: dict[str, Any] = {}
    if args.date_layout:
        if any(out.glob("layout*.json*")):
            raise ValueError("date layout requires fresh output")
        (out / "layout.json").write_text(json.dumps({"status": "incomplete"}))
        if duckdb.__version__ != "1.1.3":
            raise ValueError("date layout requires DuckDB 1.1.3")
        experiment = {"admission": layout.guard(out, 12_000_000_000), "oracle": [],
                      "scope": "per INSERT, order key vs ship date, no compaction",
                      "data_cache_bytes": DATA_CACHE_BYTES, "failures": [], "_boundary": [],
                      "cross_engine_tolerance": {"absolute": ABS_TOL, "relative": REL_TOL},
                      "resources": {"gateway_pool_bytes_each": 2 << 30,
                                    "gateway_spill_limit_bytes_each": 16 << 30,
                                    "decoded_bytes_each": 384 << 20, "block_bytes_each": 128 << 20,
                                    "metadata_and_footers_bytes_each": 512 << 20,
                                    "source": "built-in gateway defaults at validation head",
                                    "active_statements": 1, "layout_readers": 2,
                                    "idle_writer": 1, "native": "separate, no Docker limit set",
                                    "guard": "admission samples only, not a hard quota"}}
    data = out / "parquet"
    started = time.perf_counter()
    oracle, counts, queries = generate(duckdb, args.scale, data)
    generate_s = time.perf_counter() - started
    run_errors = contract_drift(queries)
    if experiment:
        if run_errors or counts["lineitem"] != layout.ROWS:
            raise ValueError("SF5 fixture drift")
        size = sum(p.stat().st_size for p in data.glob("*.parquet"))
        experiment["before_load"] = layout.guard(out, max(4 * size, 6_000_000_000))
        experiment["windows"] = layout.plan(oracle)
        counts_text = json.dumps([n for _, _, n in experiment["windows"]], separators=(",", ":"))
        observed = hashlib.sha256(counts_text.encode()).hexdigest()
        reference = "441adb99047c1e94eed10821533272769167e2e2038c24056dcaeec2056067be"
        experiment["window_counts"] = {"duckdb_1_1_3_sha256": observed,
                                       "external_1_4_4_sha256": reference,
                                       "compact_json_match": observed == reference}
        if observed != reference:
            experiment["failures"].append("window counts differ from external compact JSON digest")
            (out / "layout.json").write_text(json.dumps(experiment | {"status": "fail"}))
            raise ValueError(f"SF5 window count vector changed: {observed}")
        experiment["source"] = source_digests(data)
        experiment["source_groups"] = layout.source_groups(oracle, data / "lineitem.parquet")
    answers: list[list[tuple]] = []
    positions: list[list[int]] = []
    for number, sql in enumerate(queries, start=1):
        cursor = oracle.execute(sql)
        original = cursor.fetchall()
        if experiment:
            schema = [[str(d[0]), str(d[1])] for d in cursor.description]
            experiment["oracle"].append(layout.typed_result(original, schema))
        answers.append([tuple(canonical(v) for v in row) for row in original])
        contract = CONTRACTS.get(number, Contract(()))
        try:
            positions.append(key_positions(contract, [d[0] for d in cursor.description]))
        except ValueError as problem:
            run_errors.append(f"Q{number}: {problem}")
            positions.append([])
        if experiment:
            if run_errors:
                raise ValueError("unresolved DuckDB contract")
            experiment["_boundary"].append(verify_limit(
                oracle, sql, contract, answers[-1], positions[-1]))

    run_id = uuid4().hex[:10]
    database, source = f"tpch_{run_id}", "tpch_src"
    lake, files = f"{database}.tpch", f"{source}.tpch"
    iceberg = iceberg_config(values)
    config = {
        "coordinator": {"db": iceberg["engine_db"], "name": database.replace("_", "-")},
        "listen": "127.0.0.1:0",
        "metrics_listen": f"127.0.0.1:{free_port()}",
        "session_ttl_secs": 4 * 3600,
        # Off for every track but the CACHE_TRACKS.
        "data_cache_bytes": 0,
        "assertion_keys": {KEY.kid: base64.b64encode(
            KEY.private_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
        ).decode()},
        "tables": [{"name": f"{files}.{t}", "parquet": str(data / f"{t}.parquet")}
                   for t in TABLES],
        "databases": [{"name": database, "iceberg": iceberg}],
        "users": [{"name": PRINCIPAL, "roles": [ROLE]}],
        # Without a policy store, owning a table grants DDL on it, not reads:
        # the role reads back what it loads by a grant.
        "roles": [{
            "name": ROLE,
            "grants": [{"table": f"{files}.{t}"} for t in TABLES]
                      + [{"table": f"{lake}.{t}"} for t in TABLES],
            "privileges": [{"privilege": "create", "on": database},
                           {"privilege": "create", "on": lake},
                           {"privilege": "ownership", "on": lake}]
                          + [{"privilege": "ownership", "on": f"{lake}.{t}"} for t in TABLES],
        }],
    }

    if experiment:
        oracle.close()
        other = f"{database}.tpch_date_{run_id}"
        experiment["schemas"] = {"order": lake, "date": other}
        role = config["roles"][0]
        role["grants"].append({"table": f"{other}.lineitem"})
        role["privileges"].extend([{"privilege": "create", "on": other},
                                   {"privilege": "ownership", "on": other}])
        role["privileges"].append({"privilege": "ownership", "on": f"{other}.lineitem"})
    required = (list(TRACKS) + [t[0] for t in CACHE_TRACKS]
                + ([BALLISTA_TRACK] if args.ballista else []))
    baselines = ((list(BASELINE_TRACKS) if args.starrocks_image else [])
                 + ([DUCKDB_TRACK] if args.duckdb_iceberg else []))
    load: dict[str, Any] = {}
    tracks: dict[str, Any] = {}
    cache_hits: dict[str, int] = {}
    baseline: dict[str, Any] = {}
    statistics: dict[str, Any] = {}
    secrets = [values[k] for k in values if k.endswith(("_SECRET", "_PASSWORD"))]
    (out / "raw_results.jsonl").write_text("")  # present even when the gateway never starts
    sidecar = None
    try:
        with resources.tpch(out, run_id) as sidecar:
            execute(config, values, args, out, lake, files, counts, queries, answers,
                    positions, load, tracks, cache_hits, baseline, statistics, secrets, experiment)
    except Exception as failure:  # the report still records what ran
        run_errors.append(scrub(f"run aborted: {type(failure).__name__}: "
                                + (str(failure).splitlines() or [""])[0][:300], secrets))
    ab = json.loads((out / "ab.json").read_text()) if (out / "ab.json").exists() else None
    if ab and "error" in ab:
        run_errors.append(f"A/B: {ab['error']}")

    if experiment:
        if not experiment.get("complete"):
            run_errors.append("SF5 layout comparison incomplete")
        run_errors.extend(experiment["failures"])
    failures = gate(load, counts, tracks, required, baselines, len(queries), 1 + args.warm,
                    cache_hits, run_errors)
    if experiment:
        experiment.pop("_boundary")
        experiment["failures"] = failures
        experiment["complete"] = bool(experiment.get("complete")) and not failures
        experiment["status"] = "fail" if failures else "pass"
    fixtures = hashlib.sha256("\n".join(queries).encode()).hexdigest()
    environment = {
        "run_group": run_id,
        "resource_sidecar": sidecar,
        "commit": os.environ.get("GITHUB_SHA") or subprocess.run(
            ["git", "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip(),
        "ci_run": os.environ.get("GITHUB_RUN_ID"),
        "gateway_build": os.environ.get("LAKESPACE_BENCH_PROFILE", "unknown"),
        "host": {"platform": platform.platform(), "cpus": os.cpu_count(),
                 "memory_gib": round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
                                     / 2**30, 1)},
        "dataset": {"benchmark": "TPC-H", "scale_factor": args.scale, "generator":
                    f"duckdb {duckdb.__version__} dbgen", "rows": counts,
                    "generate_seconds": round(generate_s, 1)},
        "queries_sha256": fixtures,
        "query_text": "dbgen's 22 queries; EXTRACT and SUBSTRING FROM/FOR in LakeSpace's form",
        "warm_passes": args.warm,
        "catalog": "Polaris + RustFS object store (engine/catalog-stack), single host",
        "client": "Flight SQL, one session, one statement at a time",
        "ballista": (f"1 scheduler and {args.ballista} executors (2 task slots each), "
                     "lakespace-worker processes on the same host; a second gateway with "
                     "`distributed` (partitions 8)") if args.ballista else None,
        "starrocks": ({"image": args.starrocks_image} | baseline.get("environment", {}))
                     if args.starrocks_image else None,
        "duckdb": baseline.get("duckdb", {"version": duckdb.__version__})
                  if args.duckdb_iceberg else None,
        "sign_off": "pending: coordinator under owner delegation",
    }
    if experiment:
        environment["lineitem_layout"] = experiment["scope"]
        environment["client"] = "Flight SQL, separate layout sessions, serial statements"
    if args.iceberg_codec is not None:
        environment["requested_iceberg_codec"] = args.iceberg_codec
    summary: dict[str, Any] = {
        "status": "fail" if failures else "pass", "failures": failures,
        "required": {"tracks": required, "baselines": baselines,
                     "queries_per_track": len(queries), "attempts_per_query": 1 + args.warm},
        "load": load,
        "statistics": statistics,
        "result_cache_hits": cache_hits,
        "baseline_load": baseline.get("load", {}),
        "tracks": {name: summarize(track, len(queries)) for name, track in tracks.items()},
        "comparisons": comparisons(tracks),
    }
    if ab and "geomean_ratio" in ab:
        summary["ab"] = {"geomean_ratio": ab["geomean_ratio"],
                         "ratios": {q: e["ratio"] for q, e in ab["queries"].items()}}
    (out / "environment.json").write_text(json.dumps(environment, indent=2))
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    (out / "report.md").write_text(report(environment, summary))
    print(report(environment, summary))
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if step_summary:
        with open(step_summary, "a") as handle:
            handle.write(report(environment, summary))
    if experiment:
        (out / "layout.json").write_text(json.dumps(experiment, indent=2))
    return 1 if failures else 0


def execute(config: dict[str, Any], values: dict[str, str], args: argparse.Namespace, out: Path,
            lake: str, files: str, counts: dict[str, int], queries: list[str],
            answers: list[list[tuple]], positions: list[list[int]], load: dict[str, Any],
            tracks: dict[str, Any], cache_hits: dict[str, int], baseline: dict[str, Any],
            statistics: dict[str, Any], secrets: list[str], experiment: dict[str, Any]) -> None:
    """Loads the tables, refreshes their statistics and runs every track, one
    engine at a time, filling ``load``, ``statistics``, ``tracks``,
    ``cache_hits`` and ``baseline`` as it goes so a failure part way still
    leaves what ran. The tables are dropped last."""
    database = lake.split(".")[0]
    engine_queries = [lakespace_sql(sql) for sql in queries]
    paired: dict[str, list[str]] = {}
    if experiment:
        import duckdb

        with duckdb.connect(config={"enable_external_access": False}) as parser:
            mapped, inventory = layout_relations.resolve(parser, queries, experiment["schemas"])
        paired = {side: [lakespace_sql(q) for q in texts] for side, texts in mapped.items()}
        experiment["shared_schema"] = lake
        experiment["relations"] = inventory
    with gateway(config, out) as address, (out / "raw_results.jsonl").open("w") as raw:
        client = GatewayClient("grpc://" + address, timeout_seconds=1800)
        session = open_session(client, database)
        try:
            list(session.query(f"CREATE SCHEMA {lake}").batches)
            loaded_all = True
            for table in TABLES:
                begun = time.perf_counter()
                try:
                    if experiment and table == "lineitem":
                        if not loaded_all:
                            raise ValueError("incomplete dimensions")
                        load_layout(session, experiment, files, out)
                    else:
                        sql = iceberg_ctas(lake, files, table, args.iceberg_codec)
                        list(session.query(sql).batches)
                    loaded = rows_of(session, f"SELECT count(*) FROM {lake}.{table}")[0][0]
                    load[table] = {"seconds": round(time.perf_counter() - begun, 2),
                                   "rows": loaded, "expected": counts[table]}
                    if experiment and table == "lineitem":
                        load[table]["seconds"] = experiment["insert_s"]["order"]
                        load[table]["timing"] = "order arm INSERTs only, see layout.json"
                    loaded_all &= loaded == counts[table]
                except Exception as failure:
                    if experiment:
                        raise
                    load[table] = {"error": str(failure).splitlines()[0][:300]}
                    loaded_all = False
                print(f"load {table}: {load[table]}", flush=True)
            if loaded_all:
                if experiment:
                    experiment["pre_refresh"] = layout_identities(values, experiment["schemas"])
                statistics.update(refresh_statistics(session, lake))
                print(f"statistics: {statistics}", flush=True)
            if loaded_all and experiment:
                run_layout(config, values, session, experiment, statistics, out,
                           paired, answers, positions, args.warm)
            hits = result_cache_hits(config["metrics_listen"])
            if loaded_all:
                tracks["iceberg"] = run_track(on_schema(session, lake), "iceberg", lake,
                                              engine_queries, answers, positions, args.warm, raw,
                                              io=lambda: scan_io(config["metrics_listen"]))
            tracks["parquet"] = run_track(on_schema(session, files), "parquet", files,
                                          engine_queries, answers, positions, args.warm, raw)
            cache_hits["gateway"] = result_cache_hits(config["metrics_listen"]) - hits
            if loaded_all:
                for track, memory, disk, hits_key in CACHE_TRACKS:
                    run_data_cache(config, out, database, lake, engine_queries, answers,
                                   positions, args, raw, tracks, cache_hits,
                                   track=track, memory=memory, disk=disk, hits_key=hits_key)
            base_binary = os.environ.get("LAKESPACE_GATEWAY_BASE_BIN")
            if loaded_all and base_binary:
                try:
                    ab = run_ab(config, out, database, lake, engine_queries, answers, positions,
                                base_binary)
                except Exception as failure:  # the report records it; the other tracks still run
                    ab = {"error": scrub((str(failure).splitlines() or [""])[0][:300], secrets)}
                (out / "ab.json").write_text(json.dumps(ab, indent=1))
            if loaded_all and args.ballista:
                run_ballista(config, values, args, out, database, lake, engine_queries, answers,
                             positions, raw, tracks, cache_hits)
            if loaded_all and args.duckdb_iceberg:
                run_duckdb(values, lake, queries, answers, positions, args.warm, raw, counts,
                           tracks, baseline, secrets)
            if loaded_all and args.starrocks_image:
                if experiment:
                    layout.guard(out, 4_000_000_000)
                run_starrocks(args, values, out, lake, starrocks_queries(queries), answers,
                              positions, raw, counts, tracks, baseline, secrets, experiment)
                if experiment:
                    native = tracks["starrocks_native"]
                    experiment["failures"].extend(gate(
                        baseline["load"]["native"], counts, tracks, ["starrocks_native"], [],
                        len(queries), 1 + args.warm, {}, []))
                    if baseline["environment"]["session"] != STARROCKS_SESSION:
                        experiment["failures"].append("StarRocks cache policy unconfirmed")
                    if source_digests(out / "parquet") != experiment["source"]:
                        raise ValueError("source changed during experiment")
                    experiment["native_warm_p50_ms"] = {
                        q: row.get("warm_p50_ms") for q, row in native.items()}
                    layout.complete(out, experiment)
                    experiment["complete"] = not experiment["failures"]
        finally:
            if experiment.get("date_created"):
                other = experiment["schemas"]["date"]
                try:
                    list(session.query(f"DROP SCHEMA {other} CASCADE").batches)
                except Exception:
                    experiment["failures"].append("could not drop date schema")
            for table in TABLES:
                if "rows" in load.get(table, {}):
                    try:
                        list(session.query(f"DROP TABLE {lake}.{table}").batches)
                    except Exception as failure:
                        print(f"drop {table}: {failure}", file=sys.stderr)
            try:
                list(session.query(f"DROP SCHEMA {lake}").batches)
            except Exception as failure:
                print(f"drop schema: {failure}", file=sys.stderr)
            session.close()
            client.close()


#: How long the statistics refresh after the load may take, all tables.
STATISTICS_TIMEOUT_S = 1800


def refresh_statistics(
    session: GatewaySession, lake: str, tables: tuple[str, ...] = TABLES,
) -> dict[str, Any]:
    """Queues ``ALTER TABLE ... REFRESH STATISTICS`` for every table and waits
    until ``SHOW TABLE HEALTH`` no longer recommends it, as StarRocks's own
    tables are analyzed after their load. The planner then has distinct
    counts. A failure is recorded, not fatal: the tracks run without them."""
    begun = time.perf_counter()
    try:
        for table in tables:
            list(session.query(f"ALTER TABLE {lake}.{table} REFRESH STATISTICS").batches)
        pending = list(tables)
        while pending and time.perf_counter() - begun < STATISTICS_TIMEOUT_S:
            batches = list(session.query(f"SHOW TABLE HEALTH IN SCHEMA {lake}").batches)
            stale = set()
            for batch in batches:
                rows = batch.to_pylist()
                for row in rows:
                    if "REFRESH STATISTICS" in str(row.get("recommended_action") or ""):
                        stale.add(str(row.get("name")).lower())
            pending = [t for t in tables if t in stale]
            if pending:
                time.sleep(5)
        return {"seconds": round(time.perf_counter() - begun, 1), "pending": pending}
    except Exception as failure:  # the report records it; the tracks still run
        return {"seconds": round(time.perf_counter() - begun, 1),
                "error": (str(failure).splitlines() or [""])[0][:300]}


def open_session(client: GatewayClient, database: str) -> GatewaySession:
    """A benchmark session: warm passes run every query again, so kept
    results are turned off (``USE_CACHED_RESULT = FALSE``)."""
    assertion = sign_assertion(KEY, principal=PRINCIPAL, role=ROLE, security_context_version=1,
                               session=f"tpch-{database}-{uuid4().hex[:6]}")
    session = client.open_session(assertion)
    list(session.query("ALTER SESSION SET USE_CACHED_RESULT = FALSE").batches)
    return session


def on_schema(session: GatewaySession, schema: str) -> Callable[[str], list[tuple]]:
    list(session.query(f"USE SCHEMA {schema}").batches)
    return lambda sql: rows_of(session, sql)


def run_ballista(config: dict[str, Any], values: dict[str, str], args: argparse.Namespace,
                 out: Path, database: str, lake: str, queries: list[str],
                 answers: list[list[tuple]], positions: list[list[int]], raw: Any,
                 tracks: dict[str, Any], cache_hits: dict[str, int]) -> None:
    """The Iceberg track again through a second gateway whose reads of the
    same database go to a Ballista cluster; the first gateway stays idle."""
    with ballista(values, database, args.ballista, out) as (scheduler, evidence):
        distributed = config | {
            "coordinator": config["coordinator"] | {"name": config["coordinator"]["name"] + "-d"},
            "metrics_listen": f"127.0.0.1:{free_port()}",
            "distributed": {"scheduler": scheduler, "databases": [database], "partitions": 8},
        }
        with gateway(distributed, out, "gateway-ballista.log") as address:
            client = GatewayClient("grpc://" + address, timeout_seconds=1800)
            session = open_session(client, database)
            try:
                hits = result_cache_hits(distributed["metrics_listen"])
                tracks[BALLISTA_TRACK] = run_track(
                    on_schema(session, lake), BALLISTA_TRACK, lake, queries, answers, positions,
                    args.warm, raw, evidence=evidence)
                cache_hits["ballista"] = result_cache_hits(distributed["metrics_listen"]) - hits
            finally:
                session.close()
                client.close()


def run_data_cache(config: dict[str, Any], out: Path, database: str, lake: str,
                   queries: list[str], answers: list[list[tuple]], positions: list[list[int]],
                   args: argparse.Namespace, raw: Any, tracks: dict[str, Any],
                   cache_hits: dict[str, int], *, track: str, memory: int, disk: int,
                   hits_key: str, contracts: dict[int, Contract] | None = None,
                   query_ids: list[int] | None = None) -> None:
    """The Iceberg track again through another gateway with the Parquet
    data cache on (``memory`` bytes, and ``disk`` bytes of disk tier when not
    0): its cold pass fills the cache, warm passes read from it. The main
    cache track splits ``memory`` as the gateway does by default, a quarter
    for data blocks and three quarters for decoded column chunks.
    The first gateway stays idle. The disk tier has no key file: a random
    key, and its directory starts empty."""
    cached = config | {
        "coordinator": config["coordinator"]
        | {"name": f"{config['coordinator']['name']}-{hits_key.replace('_', '-')}"},
        "metrics_listen": f"127.0.0.1:{free_port()}",
        "data_cache_bytes": memory,
    }
    if track != DATA_CACHE_TRACK:
        # The small and disk tiers measure data blocks alone: no decoded
        # column cache takes a share of their memory.
        cached["decoded_cache_bytes"] = 0
    if disk:
        cached |= {"data_disk_cache_bytes": disk,
                   "data_disk_cache_dir": str(out / f"{hits_key}-blocks")}
    with gateway(cached, out, f"gateway-{hits_key}.log") as address:
        client = GatewayClient("grpc://" + address, timeout_seconds=1800)
        session = open_session(client, database)
        try:
            hits = result_cache_hits(cached["metrics_listen"])
            tracks[track] = run_track(
                on_schema(session, lake), track, lake, queries, answers, positions,
                args.warm, raw, io=lambda: scan_io(cached["metrics_listen"]),
                contracts=contracts, query_ids=query_ids)
            cache_hits[hits_key] = result_cache_hits(cached["metrics_listen"]) - hits
        finally:
            session.close()
            client.close()


def run_ab(config: dict[str, Any], out: Path, database: str, lake: str, queries: list[str],
           answers: list[list[tuple]], positions: list[list[int]], base: str) -> dict[str, Any]:
    """The same-run A/B: the cache-on gateway built from the change and the
    one built from its base (``base``), up side by side with the main cache
    track's settings. Each fills its cache with one pass over the queries;
    then each query runs ``AB_ROUNDS`` rounds of ``AB_PASSES`` warm passes
    on each gateway, the order alternating, so both meet the same runner at
    the same moment. A wrong answer on either fails the run like a track's.
    Returns each query's passes and medians, and the geometric mean of the
    change's median over the base's (below 1: the change is faster)."""
    def cached(name: str) -> dict[str, Any]:
        coordinator = config["coordinator"]
        return config | {
            "coordinator": coordinator | {"name": f"{coordinator['name']}-ab-{name}"},
            "metrics_listen": f"127.0.0.1:{free_port()}",
            "data_cache_bytes": DATA_CACHE_BYTES,
        }
    result: dict[str, Any] = {"rounds": AB_ROUNDS, "passes": AB_PASSES, "queries": {}}
    with gateway(cached("change"), out, "gateway-ab-change.log") as change, \
            gateway(cached("base"), out, "gateway-ab-base.log", binary=base) as before:
        clients = {"change": GatewayClient("grpc://" + change, timeout_seconds=1800),
                   "base": GatewayClient("grpc://" + before, timeout_seconds=1800)}
        sessions = {side: open_session(client, database) for side, client in clients.items()}
        try:
            run = {side: on_schema(session, lake) for side, session in sessions.items()}

            def checked(side: str, number: int) -> float:
                started = time.perf_counter()
                rows = run[side](queries[number - 1])
                elapsed = (time.perf_counter() - started) * 1000
                verdict = compare(rows, answers[number - 1], CONTRACTS[number],
                                  positions[number - 1])
                if verdict["verdict"] == "mismatch":
                    raise RuntimeError(f"A/B {side} Q{number}: {verdict['detail']}")
                return elapsed

            for side in run:
                for number in range(1, len(queries) + 1):
                    checked(side, number)
            ratios = []
            for number in range(1, len(queries) + 1):
                times: dict[str, list[float]] = {"change": [], "base": []}
                for round_ in range(AB_ROUNDS):
                    for side in (("base", "change") if round_ % 2 == 0 else ("change", "base")):
                        times[side].extend(checked(side, number) for _ in range(AB_PASSES))
                medians = {side: statistics.median(t) for side, t in times.items()}
                ratio = medians["change"] / medians["base"]
                ratios.append(ratio)
                result["queries"][f"Q{number}"] = {
                    "change_ms": [round(t, 1) for t in times["change"]],
                    "base_ms": [round(t, 1) for t in times["base"]],
                    "change_median_ms": round(medians["change"], 1),
                    "base_median_ms": round(medians["base"], 1),
                    "ratio": round(ratio, 3)}
                print(f"A/B Q{number}: change {medians['change']:.1f} ms, "
                      f"base {medians['base']:.1f} ms, ratio {ratio:.3f}", flush=True)
            result["geomean_ratio"] = round(math.exp(sum(map(math.log, ratios)) / len(ratios)), 4)
            print(f"A/B geomean change / base: {result['geomean_ratio']}", flush=True)
        finally:
            for session in sessions.values():
                session.close()
            for client in clients.values():
                client.close()
    return result


def source_digests(data: Path) -> dict[str, str]:
    result = {}
    for table in TABLES:
        with (data / f"{table}.parquet").open("rb") as stream:
            result[table] = hashlib.file_digest(stream, "sha256").hexdigest()
    return result


def load_layout(session: GatewaySession, exp: dict[str, Any], files: str, out: Path) -> None:
    # LINEITEM comes last. Share the seven immutable inputs without duplicating their files.
    schemas = exp["schemas"]
    started = time.perf_counter()
    rows_of(session, f"CREATE SCHEMA {schemas['date']}")
    exp["date_created"] = True
    exp["date_schema_s"] = time.perf_counter() - started
    exp["insert_s"] = dict.fromkeys(schemas, 0.0)
    load_start = time.perf_counter()
    exp["ddl_s"] = {}
    for side, schema in schemas.items():
        started = time.perf_counter()
        rows_of(session, iceberg_ctas(schema, files, "lineitem", "ZSTD") + " WHERE FALSE")
        rows_of(session, f"ALTER TABLE {schema}.lineitem CLUSTER BY ({layout.KEYS[side]})")
        exp["ddl_s"][side] = time.perf_counter() - started
    with (out / "layout_load.jsonl").open("w", buffering=1) as raw:
        for i, (low, high, expected) in enumerate(exp["windows"]):
            for side in layout.sides(i, 0):
                admission = layout.guard(out)
                sql = layout.insert(schemas[side], files, low, high)
                started = time.perf_counter()
                inserted = session.update(sql)
                elapsed = time.perf_counter() - started
                if inserted != expected:
                    raise ValueError(f"{side} INSERT {i}: expected {expected} rows")
                exp["insert_s"][side] += elapsed
                raw.write(json.dumps({"side": side, "window": i, "rows": expected,
                                      "seconds": elapsed, **admission}) + "\n")
            if i in (4, 24, 74, 149):
                wall = time.perf_counter() - load_start
                estimate = wall * len(exp["windows"]) / (i + 1)
                exp.setdefault("load_progress", []).append({
                    "statements": 2 * (i + 1), "elapsed_s": wall,
                    "projected_s": estimate, "inserts_per_second": 2 * (i + 1) / wall})
                print(f"SF5 {2 * (i + 1)}/300 INSERTs, estimated total {estimate:.1f}s",
                      flush=True)
    for schema in schemas.values():
        if rows_of(session, f"SELECT COUNT(*) FROM {schema}.lineitem") != [(layout.ROWS,)]:
            raise ValueError(f"incomplete load in {schema}")


def physical_files(table: dict[str, Any], values: dict[str, str], side: str,
                   windows: list[tuple[int, int, int]], sizes: list[int]) -> list[dict[str, Any]]:
    """Use the same DuckDB extensions as the existing baseline, with one scoped secret.
    This table only has append snapshots. Directory listing is never a fallback.
    """
    import duckdb
    import pyarrow.fs as fs
    import pyarrow.parquet as pq

    storage = table["storage"]
    url = values["LAKESPACE_CATALOG_S3_ENDPOINT"].rstrip("/")
    endpoint = urllib.parse.urlsplit(url)
    root = table["metadata"].rsplit("/metadata/", 1)[0] + "/"
    if (storage.get("s3.endpoint", url).rstrip("/") != url
            or endpoint.hostname not in ("127.0.0.1", "localhost")
            or not root.startswith(f"s3://{values['LAKE_BUCKET']}/warehouse/")
            or "/metadata/" not in table["metadata"]):
        raise ValueError("unexpected catalog scope")
    keys = ("s3.access-key-id", "s3.secret-access-key", "s3.session-token")
    if not all(storage.get(k) for k in keys):
        raise ValueError("incomplete vended LINEITEM credentials")
    access, secret, token = (storage[k] for k in keys)
    region = storage.get("client.region", "us-east-1")
    options = {"KEY_ID": access, "SECRET": secret, "SESSION_TOKEN": token,
               "REGION": region, "ENDPOINT": endpoint.netloc, "URL_STYLE": "path",
               "SCOPE": root}
    body = ", ".join(f"{k} {duckdb_text(v)}" for k, v in options.items())
    with duckdb.connect() as con:
        for ext in ("httpfs", "iceberg"):
            con.execute(f"INSTALL {ext}")
            con.execute(f"LOAD {ext}")
        try:
            tls = "true" if endpoint.scheme == "https" else "false"
            con.execute(f"CREATE SECRET layout_reader (TYPE S3, USE_SSL {tls}, {body})")
            paths = con.execute("SELECT file_path, record_count FROM iceberg_metadata("
                                f"{duckdb_text(table['metadata'])})").fetchall()
        except Exception:
            raise RuntimeError("pinned iceberg_metadata file list unavailable") from None
    if len(paths) != len(windows) or len({path for path, _ in paths}) != len(paths):
        raise ValueError("incomplete or duplicate manifest files")
    files = []
    try:
        store = fs.S3FileSystem(access_key=access, secret_key=secret, session_token=token,
                                region=region, endpoint_override=endpoint.netloc,
                                scheme=endpoint.scheme)
        for path, rows in paths:
            if (not path.startswith(root) or "/../" in path or not path.endswith(".parquet")
                    or any(c in path for c in "?#%")):
                raise ValueError("file outside pinned table")
            with store.open_input_file(path.removeprefix("s3://")) as stream:
                meta = pq.read_metadata(stream)
                size = stream.size()
            if meta.num_rows != rows:
                raise ValueError("manifest row count mismatch")
            schema = str(meta.schema.to_arrow_schema().remove_metadata())
            files.append(layout.footer_record(meta, size, side) | {
                "path_sha256": hashlib.sha256(path.encode()).hexdigest(),
                "schema_sha256": hashlib.sha256(schema.encode()).hexdigest()})
    except Exception as failure:
        raise RuntimeError(f"{side} footer verification failed at file {len(files)} "
                           f"({type(failure).__name__})") from None
    return layout.match_files(files, windows, sizes)


def verify_limit(oracle: Any, query: str, contract: Contract, expected: list[tuple],
                 keys: list[int]) -> list[tuple]:
    """Supplement the unchanged 22 queries with a bounded DuckDB boundary check."""
    if not contract.limit or len(expected) < contract.limit:
        return []
    n = contract.limit + 256
    expanded, replacements = re.subn(r"(?i)\blimit\s+\d+\s*;?\s*$", f"LIMIT {n}", query)
    if replacements != 1:
        raise ValueError("expected a simple final LIMIT")
    rows = [tuple(canonical(v) for v in row) for row in oracle.execute(expanded).fetchall()]
    boundary = tuple(expected[-1][i] for i in keys)
    if len(rows) == n and tuple(rows[-1][i] for i in keys) == boundary:
        raise ValueError("LIMIT boundary tie exceeds verification budget")
    return [row for row in rows if tuple(row[i] for i in keys) == boundary]


def check_layout(exp: dict[str, Any], number: int, rows: list[tuple], answers: list[tuple],
                 keys: list[int], typed: dict[str, Any]) -> dict[str, Any]:
    verdict = compare(rows, answers, CONTRACTS[number], keys)
    if verdict.get("order") == "limit_boundary_tie":
        # The normal contract allows substitutions at the cut. Require each
        # substituted row to actually occur in DuckDB's expanded tied group.
        candidates = list(exp["_boundary"][number - 1])
        boundary = tuple(answers[-1][i] for i in keys)
        for index in reversed(range(len(answers))):
            if tuple(answers[index][i] for i in keys) != boundary:
                break
            match = next((i for i, row in enumerate(candidates)
                          if row_equality(rows[index], row) is not None), None)
            if match is None:
                verdict = {"verdict": "mismatch", "detail": "unauthorized LIMIT substitution"}
                break
            candidates.pop(match)
    return layout.cross_engine(exp["oracle"][number - 1], typed, verdict)


def layout_identities(values: dict[str, str], schemas: dict[str, str]) -> dict:
    result = {}
    for side, schema in schemas.items():
        identities: dict[str, Any] = {}
        polaris_tables(values, schema.split(".")[1], identities=identities,
                       tables=layout_relations.physical(side))
        result.update({f"{side}.{name}": pin for name, pin in identities.items()})
    if len(result) != 9 or len({p["uuid"] for p in result.values()}) != 9:
        raise ValueError("expected nine distinct physical tables")
    return result


def run_layout(config: dict[str, Any], values: dict[str, str], writer: GatewaySession,
               exp: dict[str, Any], stats: dict[str, Any], out: Path, queries: dict[str, list[str]],
               answers: list[list[tuple]], positions: list[list[int]], warm: int) -> None:
    schemas = exp["schemas"]
    exp["statistics"] = {
        "order": stats, "date": refresh_statistics(writer, schemas["date"], ("lineitem",)),
    }
    if any(s.get("pending") != [] for s in exp["statistics"].values()):
        raise ValueError("layout statistics incomplete")

    def observe() -> dict:
        current = layout_identities(values, schemas)
        exp["last_refresh_observation"] = current
        return current

    settled = layout.wait_for_statistics(exp["pre_refresh"], observe, STATISTICS_TIMEOUT_S)
    del exp["last_refresh_observation"]
    exp["footers"] = {}

    def pins(phase: str, inspect: bool = False) -> dict[str, Any]:
        result = {}
        for side, schema in schemas.items():
            md: dict[str, Any] = {}
            identities: dict[str, Any] = {}
            tables = polaris_tables(values, schema.split(".")[1], lineitem=md,
                                    identities=identities, tables=layout_relations.physical(side))
            # Record identity drift even if the new snapshot would fail geometry().
            for name, pin in identities.items():
                table = f"{side}.{name}"
                if pin != settled[table]:
                    exp.setdefault("identity_drift", {})[table] = {
                        "phase": phase, "before": settled[table], "after": pin,
                    }
            result[side] = {
                "identity": identities,
                "metadata_sha256": {k: hashlib.sha256(v["metadata"].encode()).hexdigest()
                                    for k, v in tables.items()},
                "lineitem": layout.geometry(md, side, exp["windows"]),
            }
            if inspect:
                exp["footers"][side] = physical_files(
                    tables["lineitem"], values, side, exp["windows"],
                    result[side]["lineitem"]["file_bytes"])
        return result

    exp["pins"] = pins("before footer checks", inspect=True)
    if len({f["schema_sha256"] for files in exp["footers"].values() for f in files}) != 1:
        raise ValueError("physical schema drift")
    if exp.get("identity_drift"):
        raise ValueError("layout metadata changed before footer checks")
    layout.check_pins(exp, "footer checks", pins("footer checks"))
    exp["warm_p50_ms"] = {}
    exp["before_readers"] = layout.guard(out)
    with contextlib.ExitStack() as stack:
        raw = stack.enter_context((out / "layout_results.jsonl").open("w", buffering=1))
        readers = {}
        for side, schema in schemas.items():
            coordinator = config["coordinator"]
            metrics = f"127.0.0.1:{free_port()}"
            settings = config | {
                "coordinator": coordinator | {"name": f"{coordinator['name']}-{side}"},
                "metrics_listen": metrics, "data_cache_bytes": DATA_CACHE_BYTES,
            }
            address = stack.enter_context(gateway(settings, out, f"gateway-layout-{side}.log"))
            client = GatewayClient("grpc://" + address, timeout_seconds=1800)
            stack.callback(client.close)
            session = open_session(client, schema.split(".")[0])
            stack.callback(session.close)
            on_schema(session, schemas["order"])
            readers[side] = session, metrics, result_cache_hits(metrics)

        # Adjacent pairs, alternating first arm over both queries and repeats.
        # Each isolated cache sees exactly Q1 x 5, Q2 x 5, ... as on the native track.
        for number in range(1, 23):
            times: dict[str, list[float]] = {side: [] for side in readers}
            first = None
            for attempt in range(warm + 1):
                for side in layout.sides(number, attempt):
                    session, metrics, _ = readers[side]
                    sql = queries[side][number - 1]
                    uses_fact = "lineitem" in exp["relations"][f"Q{number}"]
                    record = {"track": f"layout_{side}", "source": schemas["order"],
                              "lineitem_schema": schemas[side] if uses_fact else None,
                              "sql_sha256": hashlib.sha256(sql.encode()).hexdigest(),
                              "query": f"Q{number}", "attempt": attempt,
                              "cache": "WARM" if attempt else "COLD_BEST_EFFORT"}
                    admission = layout.guard(out)
                    before = scan_io(metrics)
                    original: list[tuple] = []
                    probe = MemoryProbe()
                    probe.start()
                    try:
                        started = time.perf_counter()
                        result = session.query(sql)
                        for batch in result.batches:
                            columns = [col.to_pylist() for col in batch.columns]
                            original.extend(zip(*columns, strict=True))
                        rows = [tuple(canonical(v) for v in row) for row in original]
                        elapsed = (time.perf_counter() - started) * 1000
                    finally:
                        memory = probe.stop()
                    io = layout.delta(before, scan_io(metrics))
                    schema = [[f.name, str(f.type), f.nullable] for f in result.schema]
                    typed = layout.typed_result(original, schema)
                    check = check_layout(exp, number, rows, answers[number - 1],
                                         positions[number - 1], typed)
                    raw.write(json.dumps(record | admission | {
                        "ms": elapsed, "io": io, "typed": typed, "oracle": check,
                        "same_engine_exact": first is None or first == typed,
                        "memory_all_gateways": memory,
                    }) + "\n")
                    layout.accept(first, typed, check, f"{side} Q{number} attempt {attempt}")
                    if result_cache_hits(metrics) != readers[side][2]:
                        raise ValueError(f"{side} used a result cache")
                    if first is None:
                        first = typed
                    if attempt:
                        times[side].append(elapsed)
            exp["warm_p50_ms"][f"Q{number}"] = {
                side: nearest_rank(samples, 0.5) for side, samples in times.items()}
    layout.check_pins(exp, "measurement", pins("measurement"))


def starrocks_queries(queries: list[str]) -> list[str]:
    return [starrocks_sql(sql) for sql in queries]


def run_starrocks(args: argparse.Namespace, values: dict[str, str], out: Path, lake: str,
                  queries: list[str], answers: list[list[tuple]], positions: list[list[int]],
                  raw: Any, counts: dict[str, int], tracks: dict[str, Any],
                  baseline: dict[str, Any], secrets: list[str],
                  experiment: dict[str, Any]) -> None:
    """StarRocks over the same Iceberg tables (external REST catalog on the
    same Polaris, the planner principal's vended credentials; nothing writes
    the tables after the load, so it reads the snapshot LakeSpace read), then
    over its own copy of them (CREATE TABLE AS SELECT, then ANALYZE)."""
    iceberg = iceberg_config(values)
    native_rows: list[tuple] = []

    native_schema: list[list[Any]] = []

    def exact_native(number: int) -> None:
        records = experiment.setdefault("native", {}).setdefault(f"Q{number}", [])
        typed = layout.typed_result(native_rows, list(native_schema))
        rows = [tuple(canonical(v) for v in row) for row in native_rows]
        check = check_layout(experiment, number, rows, answers[number - 1],
                             positions[number - 1], typed)
        first = records[0]["typed"] if records else None
        records.append({"typed": typed, "oracle": check})
        layout.accept(first, typed, check, f"native Q{number} attempt {len(records) - 1}")

    with starrocks(args.starrocks_image, out, secrets) as connection:
        def run(sql: str) -> list[tuple]:
            with connection.cursor() as cursor:
                cursor.execute(sql)
                if cursor.description is None:
                    return []
                rows = cursor.fetchall()
                if experiment:
                    native_rows[:] = rows
                    native_schema[:] = [[str(v) for v in d] for d in cursor.description]
                return [tuple(canonical(v) for v in row) for row in rows]

        environment: dict[str, Any] = {"version": run("SELECT current_version()")[0][0],
                                       "session": {}}
        baseline["environment"] = environment
        for name, value in STARROCKS_SESSION.items():
            try:
                run(f"SET {name} = {value}")
                environment["session"][name] = value
            except Exception as failure:
                environment["session"][name] = f"not set: {str(failure)[:120]}"
        properties = {
            "type": "iceberg", "iceberg.catalog.type": "rest",
            "iceberg.catalog.uri": iceberg["uri"],
            "iceberg.catalog.warehouse": iceberg["warehouse"],
            "iceberg.catalog.security": "oauth2",
            "iceberg.catalog.oauth2.credential": iceberg["credential"],
            "iceberg.catalog.oauth2.scope": "PRINCIPAL_ROLE:ALL",
            "iceberg.catalog.vended-credentials-enabled": "true",
            "aws.s3.region": "us-east-1",
            "aws.s3.endpoint": values["LAKESPACE_CATALOG_S3_ENDPOINT"],
            "aws.s3.enable_path_style_access": "true", "aws.s3.enable_ssl": "false",
        }
        body = ", ".join(f'"{k}" = "{v}"' for k, v in properties.items())
        try:
            run(f"CREATE EXTERNAL CATALOG bench_lake PROPERTIES ({body})")
        except Exception as failure:  # the statement holds a credential
            raise RuntimeError(scrub(f"StarRocks catalog: {failure}", secrets)) from None
        schema = lake.split(".")[1]  # a gateway schema is a Polaris namespace of that name
        load = baseline.setdefault("load", {})
        load |= {"iceberg": {}, "native": {}}
        for table in TABLES:
            load["iceberg"][table] = {"rows": row_count(run, f"bench_lake.{schema}.{table}"),
                                      "expected": counts[table]}
        run(f"USE bench_lake.{schema}")
        tracks["starrocks_iceberg"] = run_track(run, "starrocks_iceberg", f"bench_lake.{schema}",
                                                queries, answers, positions, args.warm, raw)
        # The session still points at bench_lake: switch to the internal
        # catalog, or the database would be a namespace in the gateway's Polaris.
        run("SET CATALOG default_catalog")
        run("CREATE DATABASE bench_native")
        run("USE default_catalog.bench_native")
        for table in TABLES:
            begun = time.perf_counter()
            try:
                run(f'CREATE TABLE {table} PROPERTIES ("replication_num" = "1") '
                    f"AS SELECT * FROM bench_lake.{schema}.{table}")
                run(f"ANALYZE TABLE {table} WITH SYNC MODE")
                load["native"][table] = {"rows": row_count(run, table), "expected": counts[table],
                                         "seconds": round(time.perf_counter() - begun, 2)}
            except Exception as failure:
                load["native"][table] = {"error": str(failure)[:300]}
            print(f"starrocks native {table}: {load['native'][table]}", flush=True)
        tracks["starrocks_native"] = run_track(run, "starrocks_native", "bench_native", queries,
                                               answers, positions, args.warm, raw,
                                               after_query=exact_native if experiment else None)


def http_json(url: str, token: str | None = None, form: dict[str, str] | None = None,
              headers: dict[str, str] | None = None) -> dict[str, Any]:
    request = urllib.request.Request(
        url, data=urllib.parse.urlencode(form).encode() if form is not None else None,
        headers=(headers or {}) | ({"Authorization": f"Bearer {token}"} if token else {}))
    with urllib.request.urlopen(request, timeout=60) as response:
        return json.loads(response.read())


def polaris_tables(values: dict[str, str], schema: str, *,
                   tables: tuple[str, ...] = TABLES,
                   identities: dict[str, Any] | None = None,
                   lineitem: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Each table's current metadata file and the storage settings Polaris
    vends for it, read once through the REST catalog as the planner
    principal (the identity StarRocks uses)."""
    iceberg = iceberg_config(values)
    uri = iceberg["uri"].rstrip("/")
    client_id, client_secret = iceberg["credential"].split(":", 1)
    token = http_json(f"{uri}/v1/oauth/tokens", form={
        "grant_type": "client_credentials", "client_id": client_id,
        "client_secret": client_secret, "scope": "PRINCIPAL_ROLE:ALL"})["access_token"]
    config = http_json(f"{uri}/v1/config?"
                       + urllib.parse.urlencode({"warehouse": iceberg["warehouse"]}), token)
    prefix = config.get("overrides", {}).get("prefix") or config.get("defaults", {}).get("prefix")
    base = f"{uri}/v1/{urllib.parse.quote(prefix, safe='')}" if prefix else f"{uri}/v1"
    found = {}
    for table in tables:
        loaded = http_json(f"{base}/namespaces/{schema}/tables/{table}", token,
                           headers={"X-Iceberg-Access-Delegation": "vended-credentials"})
        if identities is not None:
            identities[table] = layout.identity(loaded["metadata-location"], loaded["metadata"])
        if lineitem is not None and table == "lineitem":
            lineitem.update(loaded["metadata"])
        storage = dict(loaded.get("config") or {})
        for entry in loaded.get("storage-credentials") or []:
            storage |= entry.get("config") or {}
        found[table] = {"metadata": loaded["metadata-location"], "storage": storage}
    return found


def duckdb_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def run_duckdb(values: dict[str, str], lake: str, queries: list[str],
               answers: list[list[tuple]], positions: list[list[int]], warm: int, raw: Any,
               counts: dict[str, int], tracks: dict[str, Any], baseline: dict[str, Any],
               secrets: list[str]) -> None:
    """DuckDB over the same Iceberg tables: ``iceberg_scan`` of each table's
    current metadata file, with the credentials Polaris vended for it. Nothing
    writes the tables after the load, so DuckDB reads the snapshot LakeSpace
    read. It runs in this process with its default threads; this process's
    peak resident memory is reported as ``duckdb`` (it also holds the
    harness, whose answer connection is idle by then)."""
    import duckdb  # supplied with ``uv run --with duckdb``

    tables = polaris_tables(values, lake.split(".")[1])
    fallback = urllib.parse.urlsplit(values["LAKESPACE_CATALOG_S3_ENDPOINT"])
    con = duckdb.connect()
    for statement in ("INSTALL httpfs", "LOAD httpfs", "INSTALL iceberg", "LOAD iceberg"):
        con.execute(statement)
    for number, (table, found) in enumerate(tables.items()):
        storage = found["storage"]
        endpoint = urllib.parse.urlsplit(storage.get("s3.endpoint") or fallback.geturl())
        options = {"TYPE": "S3", "REGION": storage.get("client.region", "us-east-1"),
                   "ENDPOINT": endpoint.netloc, "URL_STYLE": "path",
                   "USE_SSL": "true" if endpoint.scheme == "https" else "false",
                   "SCOPE": found["metadata"].rsplit("/metadata/", 1)[0]}
        for setting, name in (("s3.access-key-id", "KEY_ID"),
                              ("s3.secret-access-key", "SECRET"),
                              ("s3.session-token", "SESSION_TOKEN")):
            if storage.get(setting):
                options[name] = storage[setting]
                if name != "KEY_ID":
                    secrets.append(storage[setting])
        body = ", ".join(f"{k} {v if k in ('TYPE', 'USE_SSL') else duckdb_text(v)}"
                         for k, v in options.items())
        try:
            con.execute(f"CREATE SECRET bench_{number} ({body})")
        except Exception as failure:  # the statement holds a credential
            raise RuntimeError(scrub(f"DuckDB secret: {failure}", secrets)) from None
        con.execute(f"CREATE VIEW {table} AS SELECT * FROM iceberg_scan("
                    f"{duckdb_text(found['metadata'])})")
    extension = con.execute("SELECT extension_version FROM duckdb_extensions() "
                            "WHERE extension_name = 'iceberg'").fetchone()
    baseline["duckdb"] = {
        "version": duckdb.__version__,
        "iceberg_extension": extension[0] if extension else None,
        "threads": con.execute("SELECT current_setting('threads')").fetchone()[0],
        "reads": "iceberg_scan of each table's current metadata file, resolved once from "
                 "Polaris with the planner principal's vended credentials; no catalog call "
                 "per query",
    }
    baseline.setdefault("load", {})["duckdb_iceberg"] = {
        table: {"rows": row_count(lambda sql: con.execute(sql).fetchall(), table),
                "expected": counts[table]} for table in tables}

    def run(sql: str) -> list[tuple]:
        return [tuple(canonical(v) for v in row) for row in con.execute(sql).fetchall()]

    watched, metrics = dict(WATCHED), dict(METRICS)
    WATCHED.clear()
    METRICS.clear()
    WATCHED["duckdb"] = os.getpid()
    try:
        tracks[DUCKDB_TRACK] = run_track(run, DUCKDB_TRACK, lake, queries, answers, positions,
                                         warm, raw)
    finally:
        WATCHED.clear()
        WATCHED.update(watched)
        METRICS.update(metrics)
        con.close()


def row_count(run: Callable[[str], list[tuple]], table: str) -> int | str:
    try:
        return run(f"SELECT count(*) FROM {table}")[0][0]
    except Exception as failure:
        return f"error: {str(failure)[:200]}"


def report(environment: dict[str, Any], summary: dict[str, Any]) -> str:
    lines = [
        f"# TPC-H SF{environment['dataset']['scale_factor']:g} on the LakeSpace gateway", "",
        f"Commit `{environment['commit']}`, CI run {environment['ci_run']}, gateway build "
        f"{environment['gateway_build']}, {environment['host']['cpus']} CPUs, "
        f"{environment['host']['memory_gib']} GiB, {environment['catalog']}. "
        f"{environment['client']}; {environment['warm_passes']} warm passes after one cold "
        "pass. Results checked against DuckDB over the same Parquet files. Engines ran one "
        "after another on the same host.", "",
    ]
    if environment.get("ballista"):
        lines += [f"Ballista: {environment['ballista']}.", ""]
    if summary.get("ab"):
        ab = summary["ab"]
        worst = sorted(ab["ratios"].items(), key=lambda item: -item[1])[:3]
        best = sorted(ab["ratios"].items(), key=lambda item: item[1])[:3]
        lines += [f"Same-run A/B, cache on, this change against its base: geometric mean of "
                  f"the per-query median ratio {ab['geomean_ratio']:.3f} (below 1 is faster). "
                  "Fastest: " + ", ".join(f"{q} {r:.2f}" for q, r in best) + "; slowest: "
                  + ", ".join(f"{q} {r:.2f}" for q, r in worst) + ".", ""]
    if environment.get("starrocks"):
        sr = environment["starrocks"]
        lines += [f"StarRocks (CI-only baseline): `{sr['image']}`, version "
                  f"{sr.get('version', 'unknown')}, all-in-one container; session "
                  + ", ".join(f"`{k}` {v}" for k, v in sr.get("session", {}).items()) + ".", ""]
    if environment.get("duckdb"):
        dk = environment["duckdb"]
        lines += [f"DuckDB (CI-only baseline): version {dk.get('version', 'unknown')}, iceberg "
                  f"extension {dk.get('iceberg_extension', 'unknown')}, "
                  f"{dk.get('threads', 'default')} threads, in the harness process; "
                  f"{dk.get('reads', 'not run')}.", ""]
    required = summary["required"]
    tracks_needed = ", ".join(required["tracks"])
    if summary["failures"]:
        lines += [f"**FAILED.** The run needs the tracks {tracks_needed}, "
                  f"{required['queries_per_track']} queries per track, "
                  f"{required['attempts_per_query']} successful attempts per query and no "
                  "result-cache answers. Totals below are partial.", ""]
        lines += [f"- {failure}" for failure in summary["failures"]] + [""]
    else:
        lines += [f"**PASSED.** Tracks {tracks_needed}: {required['queries_per_track']} "
                  f"queries each, {required['attempts_per_query']} successful attempts per "
                  "query, no result-cache answers.", ""]
    lines += ["Timings are reported, not gated: one shared CI host is too noisy for a speed "
              "gate, and one run is not a trend.", ""]
    lines += engine_lines(summary)
    for comparison in summary.get("comparisons", []):
        lines += comparison_lines(comparison)
    title = "## Load (CREATE TABLE AS SELECT into Iceberg)"
    if environment.get("lineitem_layout"):
        lines += ["The standard Iceberg results use the order-key control. The paired run "
                  "sorts LINEITEM within each INSERT by order key or ship date. Both readers "
                  "use the same seven original tables for all other inputs. Each arm has "
                  "its own 512 MiB cache. See `layout.json` for exact checks, load times and "
                  "warm p50s, plus `layout_results.jsonl` for statement deltas. The first "
                  "attempt is best effort. StarRocks native runs separately.", ""]
        title = "## Iceberg load (LINEITEM shows order-key INSERTs only)"
    lines += [title, "",
              "| Table | Rows | Seconds |", "|---|---:|---:|"]
    for table, entry in summary["load"].items():
        lines.append(f"| {table} | {entry.get('rows', '—')} | "
                     f"{entry.get('seconds', entry.get('error', '—'))} |")
    stats = summary.get("statistics") or {}
    if stats:
        state = (f"error: {stats['error']}" if "error" in stats
                 else f"still pending: {', '.join(stats['pending'])}" if stats.get("pending")
                 else "refreshed")
        lines += ["", f"Statistics (ALTER TABLE ... REFRESH STATISTICS): {state}, "
                      f"{stats.get('seconds')} s."]
    for kind, tables in summary.get("baseline_load", {}).items():
        engine = "DuckDB Iceberg" if kind == DUCKDB_TRACK else f"StarRocks {kind}"
        lines += ["", f"{engine} tables: "
                  + ", ".join(f"{t} {e.get('rows', e.get('error'))}"
                              + ("" if e.get("rows") == e.get("expected") else " (SHORT)")
                              for t, e in tables.items()) + "."]
    for name, track in summary["tracks"].items():
        totals = "Totals" if track["totals"] == "complete" else "PARTIAL totals (attempted queries)"
        cluster = name == BALLISTA_TRACK
        lines += ["", f"## {name} track", "",
                  f"Passed {track['passed']} of {track['expected']}, errors {track['errors']}, "
                  f"mismatches {track['mismatches']}; {track['ties_reordered']} with tied rows "
                  f"in another order, {track['within_tolerance']} equal within the numeric "
                  f"tolerance (rel {REL_TOL:g}, abs {ABS_TOL:g}). {totals}: cold "
                  f"{track['cold_total_s']} s, warm p50 {track['warm_p50_total_s']} s, warm p50 "
                  f"geometric mean {track['warm_p50_geomean_ms']} ms.", "",
                  "| Query | Result | Attempts | Cold ms | Warm p50 ms | Warm p95 ms | "
                  "Warm min-max ms | Peak RSS MiB | Pool / spill peak MiB |"
                  + (" Cluster scans |" if cluster else ""),
                  "|---|---|---:|---:|---:|---:|---:|---|---|" + ("---:|" if cluster else "")]
        for query, entry in track["queries"].items():
            if entry["outcome"] == "match":
                result = f"match (order {entry['order']}, values {entry['values']})"
            else:
                result = entry["outcome"] + ": " + (entry.get("error") or entry.get("detail", ""))
            lines.append(f"| {query} | {result.replace('|', '/')} | {entry['attempts']} | "
                         f"{entry.get('cold_ms', '—')} | {entry.get('warm_p50_ms', '—')} | "
                         f"{entry.get('warm_p95_ms', '—')} | "
                         f"{entry.get('warm_min_ms', '—')}-{entry.get('warm_max_ms', '—')} | "
                         f"{rss_cell(entry.get('memory', {}))} | "
                         f"{pool_cell(entry.get('memory', {}))} |"
                         + (f" {entry.get('cluster_scans', '—')} |" if cluster else ""))
        memory = track.get("memory", {})
        if memory.get("rss_peak_mib") or "pool_peak_mib" in memory:
            lines += ["", f"Track peaks: resident memory {rss_cell(memory)} MiB; pool "
                      f"reservation / spill {pool_cell(memory)} MiB; statements refused by "
                      f"a pool {memory.get('pool_rejections', '—')}. Resident peaks are "
                      "per query (VmHWM reset at each query's start, over its cold and warm "
                      "attempts); pool figures are sampled every 100 ms."]
        if any("io_cold" in e for e in track["queries"].values()):
            lines += io_lines(track)
            lines += stage_lines(track)
        if cluster:
            no_scan = [q for q, e in track["queries"].items() if e.get("cluster_scans") == 0]
            lines += ["", "Cluster scans count the scan partitions the executors ran for the "
                      "query. Zero means no scan was reported (" + (", ".join(no_scan) or "none")
                      + "). The JSON scan_groups compare partitions within one table snapshot. "
                      "Incomplete or repeated sets count toward excluded_groups."]
    for name in required["tracks"] + required.get("baselines", []):
        if name not in summary["tracks"]:
            lines += ["", f"## {name} track", "", "Not run."]
    return "\n".join(lines) + "\n"


#: (column, track) of the engines table, in this order.
ENGINES = (("LakeSpace", "iceberg"), ("DuckDB on Iceberg", DUCKDB_TRACK),
           ("StarRocks on Iceberg", "starrocks_iceberg"), ("StarRocks native", "starrocks_native"))


def engine_lines(summary: dict[str, Any]) -> list[str]:
    """Every engine's warm p50 per query side by side, and the fastest of
    those that answered it correctly; only when a baseline ran."""
    shown = [(label, name) for label, name in ENGINES if name in summary["tracks"]]
    if len(shown) < 2:
        return []

    def warm(name: str, query: str) -> float | None:
        entry = summary["tracks"][name]["queries"].get(query, {})
        return entry.get("warm_p50_ms") if entry.get("outcome") == "match" else None

    lines = ["## Every engine, warm p50 ms", "",
             "The median of the warm attempts of each query that engine answered correctly; "
             "— where it did not. The same host ran the engines one after another.", "",
             "| Query | " + " | ".join(label for label, _ in shown) + " | Fastest |",
             "|---|" + "---:|" * len(shown) + "---|"]
    for query in summary["tracks"]["iceberg"]["queries"] if "iceberg" in summary["tracks"] \
            else []:
        times = [(warm(name, query), label) for label, name in shown]
        answered = [(ms, label) for ms, label in times if ms is not None]
        fastest = min(answered)[1] if answered else "—"
        lines.append(f"| {query} | " + " | ".join("—" if ms is None else str(ms)
                                                   for ms, _ in times) + f" | {fastest} |")
    totals = [summary["tracks"][name] for _, name in shown]
    lines.append("| Total warm p50 s | " + " | ".join(
        str(track["warm_p50_total_s"]) + ("" if track["totals"] == "complete" else " (partial)")
        for track in totals) + " | |")
    lines.append("| Total cold s | " + " | ".join(
        str(track["cold_total_s"]) + ("" if track["totals"] == "complete" else " (partial)")
        for track in totals) + " | |")
    return lines + [""]


def rss_cell(memory: dict[str, Any]) -> str:
    """Peak resident memory by process, e.g. ``gateway 812.3``."""
    found = memory.get("rss_peak_mib") or {}
    shown = [f"{name} {mib}" for name, mib in found.items() if mib is not None]
    return ", ".join(shown) or "—"


def pool_cell(memory: dict[str, Any]) -> str:
    if "pool_peak_mib" not in memory:
        return "—"
    return f"{memory['pool_peak_mib']} / {memory['spill_peak_mib']}"


def io_lines(track: dict[str, Any]) -> list[str]:
    """Reads per statement on the gateway: the cold attempt, then the last
    warm one, each as catalog loads / metadata files / manifest lists /
    manifests / metadata cache hits / Parquet opens / footer cache hits /
    data cache block hits / data cache block misses / footer KiB / Parquet
    MiB."""
    def cells(reads: dict[str, int] | None) -> str:
        if not reads:
            return "—"
        counts = [str(reads.get(k, 0)) for k in IO_COLUMNS if not k.endswith("_bytes")]
        sizes = [str(round(reads.get("footer_bytes", 0) / 1024, 1)),
                 str(round(reads.get("parquet_bytes", 0) / 1048576, 1))]
        return " / ".join(counts + sizes)
    lines = ["", "Reads per statement (catalog loads / metadata files / manifest lists / "
             "manifests / metadata cache hits / Parquet opens / footer cache hits / "
             "data cache block hits / data cache block misses / footer KiB / "
             "Parquet MiB):", "",
             "| Query | Cold | Warm |", "|---|---|---|"]
    for query, entry in track["queries"].items():
        lines.append(f"| {query} | {cells(entry.get('io_cold'))} | "
                     f"{cells(entry.get('io_warm'))} |")
    lines.append(f"| Total | {cells(track.get('io_cold_total'))} | "
                 f"{cells(track.get('io_warm_total'))} |")
    return lines


#: Gateway stages the report shows, in this order (microsecond counters).
STAGES = ("prepare", "handoff", "first_batch", "execute", "transfer")


def stage_lines(track: dict[str, Any]) -> list[str]:
    """Where the last warm attempt of each query spent its time, measured on
    the gateway, beside the client's time for that attempt; and what the
    scans planned and skipped."""
    def ms(reads: dict[str, int], key: str) -> str:
        return "—" if key not in reads else str(round(reads[key] / 1000, 1))

    def mib(n: int | None) -> str:
        return "—" if n is None else str(round(n / 1048576, 1))

    lines = ["", "Time per stage, last warm attempt, ms (measured on the gateway): prepare "
             "covers admission, parsing, authorization, catalog loads and planning, and the "
             "catalog column is its catalog share; handoff waits for the client to ask for "
             "the rows; execute includes first batch; transfer is encoding, sending and "
             "the client reading; other is the client's time not covered by those (network "
             "and client work). Row groups: planned / skipped by statistics, bloom filters "
             "or a limit / skipped by dynamic filters; pages and rows skipped by the page "
             "index; rows decoded / removed by the reader's row filter / returned by the "
             "reader; data MiB as uncompressed bytes (delete-free ranges only).", "",
             "| Query | Client | Prepare | Catalog | Handoff | First batch | Execute | "
             "Transfer | Other | Row groups | Pages / rows skipped | Rows decoded / "
             "filtered / out | Data MiB |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|---:|"]
    totals: dict[str, float] = {}
    for query, entry in track["queries"].items():
        reads = entry.get("io_warm") or {}
        if "stage_statements" not in reads:
            continue
        client = entry.get("io_warm_ms")
        measured = sum(reads.get(f"stage_{s}", 0) for s in ("prepare", "handoff", "execute",
                                                             "transfer")) / 1000
        other = round(client - measured, 1) if client is not None else "—"
        row = {"client": client or 0.0, "catalog": reads.get("catalog_micros", 0) / 1000}
        row |= {s: reads.get(f"stage_{s}", 0) / 1000 for s in STAGES}
        for key, value in row.items():
            totals[key] = totals.get(key, 0.0) + value
        lines.append(
            f"| {query} | {client if client is not None else '—'} | "
            f"{ms(reads, 'stage_prepare')} | {ms(reads, 'catalog_micros')} | "
            + " | ".join(ms(reads, f"stage_{s}") for s in STAGES[1:])
            + f" | {other} | {reads.get('row_groups_planned', '—')} / "
            f"{reads.get('row_groups_pruned', '—')} / "
            f"{reads.get('row_groups_pruned_dynamic', '—')} | "
            f"{reads.get('pages_pruned', '—')} / {reads.get('page_rows_pruned', '—')} | "
            f"{reads.get('rows_decoded', '—')} / {reads.get('filter_rows_pruned', '—')} / "
            f"{reads.get('rows_out', '—')} | "
            f"{mib(reads.get('decompressed_bytes'))} |")
    if not totals:
        return []
    if totals:
        lines.append("| Total | " + " | ".join(
            str(round(totals[k], 1))
            for k in ("client", "prepare", "catalog", *STAGES[1:])) + " | | | | | |")
    return lines


def comparison_lines(comparison: dict[str, Any]) -> list[str]:
    lines = [f"## {comparison['label']}", "",
             f"{comparison['compared']} queries both answered correctly. Speed is the "
             f"`{comparison['other']}` warm p50 divided by the `{comparison['lakespace']}` warm "
             "p50: above 1 means LakeSpace was faster. "
             f"LakeSpace was faster on {comparison['lakespace_faster']} of "
             f"{comparison['compared']}; geometric mean speed "
             f"{comparison['warm_ratio_geomean']}. Warm p50 totals: LakeSpace "
             f"{comparison['lakespace_warm_total_s']} s, other "
             f"{comparison['other_warm_total_s']} s; cold totals "
             f"{comparison['lakespace_cold_total_s']} s and {comparison['other_cold_total_s']} s.",
             "", "| Query | LakeSpace warm p50 ms | Other warm p50 ms | Speed |",
             "|---|---:|---:|---:|"]
    for row in comparison["queries"]:
        lines.append(f"| {row['query']} | {row['lakespace_warm_p50_ms']} | "
                     f"{row['other_warm_p50_ms']} | {row['warm_ratio']} |")
    return lines + [""]

if __name__ == "__main__":
    sys.exit(main())
