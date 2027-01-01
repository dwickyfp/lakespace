"""Opt-in multi-session Flight SQL load after the serial TPC-H tracks.

Each client has its own signed session, even when several clients share one
principal. The controller schedules one statement per session at a time.
"""

from __future__ import annotations

import base64
import json
import math
import os
import random
import re
import time
import urllib.request
from collections import Counter, deque
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from contextlib import ExitStack
from dataclasses import dataclass, fields
from http.client import HTTPException
from pathlib import Path
from threading import Event
from typing import Any
from uuid import uuid4

from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from app.sql_frontend.engine.gateway import GatewayFailure
from tests.benchmark.engine import tpch_gateway as t
from tests.benchmark.engine.report import P99_MIN_SAMPLES, percentile
from tests.benchmark.engine.tpch_memory import REFUSALS, diagnostics

LEVELS = (1, 8, 32, 64)
SEED = 20261130
# A block contains twelve dashboard requests, five analytical and three heavy.
# Rotate within each class before shuffling so rare queries cannot disappear.
MIX = {"dashboard": 12, "analytical": 5, "heavy": 3}
CLASS_GAUGES = {"class_running", "class_queued", "class_oldest_wait_us"}
CPU_COUNTERS = {"nr_periods", "nr_throttled", "throttled_usec"}


@dataclass(frozen=True)
class Request:
    name: str
    group: str
    sql: str
    expected: list[tuple]
    positions: list[int]
    number: int | None = None

    def check(self, rows: list[tuple]) -> str:
        if self.number is None:
            return "match" if rows == self.expected else "mismatch"
        return t.compare(rows, self.expected, t.CONTRACTS[self.number], self.positions)["verdict"]


def workload(
    oracle: Any, queries: list[str], answers: list[list[tuple]], positions: list[list[int]]
) -> list[Request]:
    requests = []
    for month in (1, 4, 7, 10):
        sql = (
            "SELECT count(*), sum(o_totalprice) FROM orders WHERE "
            f"o_orderdate >= DATE '1995-{month:02}-01' AND "
            f"o_orderdate < DATE '1995-{month + 1:02}-01'"
        )
        rows = [tuple(t.canonical(v) for v in r) for r in oracle.execute(sql).fetchall()]
        requests.append(Request(f"KPI{month}", "dashboard", sql, rows, []))
    for n in (3, 7, 12, 19, 20, 9, 17, 18, 21):
        group = "heavy" if n in (9, 17, 18, 21) else "analytical"
        requests.append(
            Request(f"Q{n}", group, queries[n - 1], answers[n - 1], positions[n - 1], n)
        )
    return requests


def schedule(requests: Sequence[Request], seed: int) -> Iterator[Request]:
    rng = random.Random(seed)
    groups = {k: [r for r in requests if r.group == k] for k in MIX}
    if not all(groups.values()):
        raise ValueError("missing workload class")
    offset: Counter[str] = Counter()
    while True:
        block = []
        for k, count in MIX.items():
            for _ in range(count):
                block.append(groups[k][offset[k] % len(groups[k])])
                offset[k] += 1
        rng.shuffle(block)
        yield from block


def cgroup_cpu(proc: Path) -> dict[str, int]:
    """Optional cgroup v2 counters shared with other processes in the quota."""
    try:
        for line in (proc / "cgroup").read_text().splitlines():
            if line.startswith("0::/"):
                relative = Path(line[4:])
                if relative.is_absolute() or ".." in relative.parts:
                    return {}
                stat = Path("/sys/fs/cgroup") / relative / "cpu.stat"
                return {
                    f"cgroup_{key}": int(value)
                    for key, value in (s.split() for s in stat.read_text().splitlines())
                    if key in CPU_COUNTERS
                }
    except OSError:
        pass
    return {}


class RunQueue:
    """Phase-local Linux scheduler deltas for gateway threads seen twice.

    Counts exclude new, vanished or reset threads across each interval.
    No thread IDs or names leave the sampler. A zero delay on a kernel
    with accounting disabled does not prove an idle run queue.
    """

    def __init__(self, proc: Path):
        self.tasks = proc / "task"
        self.previous: dict[tuple[str, int], tuple[int, int]] = {}
        self.cpu_ns = self.delay_ns = self.intervals = 0

    def read(self) -> dict[str, int]:
        current = {}
        try:
            for task in self.tasks.iterdir():
                try:
                    # Field 22 after the command, which may itself contain ')'.
                    fields = (task / "stat").read_bytes().rsplit(b")", 1)[1].split()
                    key = (task.name, int(fields[19]))
                    cpu, delay, _ = map(int, (task / "schedstat").read_bytes().split())
                except (OSError, ValueError, IndexError):
                    continue
                if cpu < 0 or delay < 0:
                    continue
                current[key] = cpu, delay
                prior = self.previous.get(key)
                if prior is not None and cpu >= prior[0] and delay >= prior[1]:
                    self.cpu_ns += cpu - prior[0]
                    self.delay_ns += delay - prior[1]
                    self.intervals += 1
        except OSError:
            pass
        self.previous = current
        if not (current or self.intervals):
            return {}
        return {
            "sched_cpu_ns": self.cpu_ns,
            "sched_wait_ns": self.delay_ns,
            "sched_thread_intervals": self.intervals,
        }


def sample(pid: int, metrics: str) -> dict[str, int]:
    # One scrape for all pools. CPU and I/O belong to the gateway process,
    # not a single query. Aggregate them only across an entire load phase.
    proc = Path(f"/proc/{pid}")
    fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
    values = Counter(
        cpu_ticks=int(fields[11]) + int(fields[12]),
        rss=int(fields[21]) * os.sysconf("SC_PAGE_SIZE"),
    )
    values.update(cgroup_cpu(proc))
    for line in (proc / "io").read_text().splitlines():
        k, v = line.split(":")
        if k in ("read_bytes", "write_bytes"):
            values[k] = int(v)
    with urllib.request.urlopen(f"http://{metrics}/metrics", timeout=5) as response:
        for line in response.read().decode().splitlines():
            if line.startswith("lakespace_gateway_pool_"):
                name = line.split("{")[0].removeprefix("lakespace_gateway_pool_")
                value = int(line.split()[-1])
                if name in CLASS_GAUGES:
                    label = re.search(r'[{,]class="(interactive|analytical|heavy)"[,}]', line)
                    if label is None:
                        raise ValueError("invalid pool class label")
                    name += "_" + label[1]
                    if name.startswith("class_oldest_wait_us_"):
                        values[name] = max(values[name], value)
                        continue
                values[name] += value
            elif line.startswith("lakespace_gateway_plan_cache_lookups_total{"):
                values["plan_" + line.split('"')[1]] += int(line.split()[-1])
    if not {"running", "queued", "spill_bytes", "memory_bytes", "rejected_total"} <= values.keys():
        raise RuntimeError("incomplete workload pool metrics")
    return dict(values)


def summarize(rows: list[dict[str, Any]]) -> dict[str, Any]:
    times = [r["ms"] for r in rows if r["status"] == "match"]
    return {
        "attempts": len(rows),
        "completed": len(times),
        "outcomes": dict(Counter(r["status"] for r in rows)),
        "p50_ms": percentile(times, 0.50),
        "p95_ms": percentile(times, 0.95),
        "p99_ms": percentile(times, 0.99),
        "p99_reliable": len(times) >= P99_MIN_SAMPLES,
    }


def failure_reason(error: GatewayFailure) -> str:
    """Only emit bounded categories. Arrow's text may contain private details."""
    # Retryable engine errors also use gRPC UNAVAILABLE.
    if error.code != "LAKESPACE_RESOURCE_EXHAUSTED":
        return "transport" if error.unreachable and not error.code else "gateway"
    message = error.message
    if message.startswith("workload pool "):
        if message.endswith("its queue is full"):
            return "queue_full"
        if message.endswith("no place came free in time"):
            return "queue_timeout"
    return {
        "the query ran out of memory": "memory",
        "the query ran out of spill space": "spill",
        "this gateway is stopping and takes no new statement": "draining",
    }.get(message, "resource_unknown")


class Reader:
    """Single in-flight request per authenticated session, including stream drain."""

    def __init__(self, session: t.GatewaySession, schema: str):
        list(session.query(f"USE SCHEMA {schema}").batches)
        self.session = session
        self.detail: dict[str, Any] = {}

    def __call__(self, sql: str) -> list[tuple]:
        self.detail = {"phase": "submit"}
        start = time.monotonic()
        result = self.session.query(sql)
        self.detail.update(phase="stream", schema_ms=1000 * (time.monotonic() - start))
        if re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", result.query_id):
            self.detail["query_id"] = result.query_id
        rows = []
        for batch in result.batches:
            if "first_batch_ms" not in self.detail:
                self.detail["first_batch_ms"] = 1000 * (time.monotonic() - start)
            columns = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
            rows.extend(tuple(t.canonical(v) for v in row) for row in zip(*columns, strict=True))
        self.detail["phase"] = "complete"
        return rows


def execute_one(
    run: Callable[[str], list[tuple]], request: Request, release: float
) -> dict[str, Any]:
    detail: dict[str, Any] = {}
    start = time.monotonic()
    try:
        result = run(request.sql)
        end = time.monotonic()
        status = request.check(result)
    except GatewayFailure as error:
        end = time.monotonic()
        status = error.code or "gateway_error"
        detail["reason"] = failure_reason(error)
        if error.query_id and re.fullmatch(
            r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", error.query_id
        ):
            detail["query_id"] = error.query_id
    if isinstance(run, Reader):
        detail.update(run.detail)
    return {
        **detail,
        "ms": 1000 * (end - release),
        "dispatch_ms": 1000 * (start - release),
        "status": status,
    }


def settled(
    pid: int, metrics: str, initial: dict[str, int], *, grace_s: float = 2.0
) -> dict[str, int]:
    """A cancelled DataFusion task can finish cleanup after its stream drops."""
    deadline = time.monotonic() + grace_s
    while True:
        final = sample(pid, metrics)
        if (
            not final["running"]
            and not final["queued"]
            and final["memory_bytes"] <= initial["memory_bytes"]
            and final["spill_bytes"] <= initial["spill_bytes"]
        ):
            return final
        if time.monotonic() >= deadline:
            raise RuntimeError("workload pool did not release slots, reservations or spill")
        time.sleep(0.05)


def phase(
    clients: list[Callable[[str], list[tuple]]],
    requests: list[Request],
    duration: int | None,
    pid: int,
    metrics: str,
    folder: Path,
    *,
    rate: float | None = None,
    count: int | None = None,
    memory_log: Path | None = None,
    audit_log: Path | None = None,
    classified: bool = False,
    recovery_probe: bool = False,
) -> dict[str, Any]:
    if (
        not clients
        or (duration is None) == (count is None)
        or (duration is not None and duration <= 0)
        or (count is not None and (count < 1 or rate is not None))
        or (rate is not None and not (0 < rate < math.inf))
    ):
        raise ValueError("invalid load parameters")
    folder.mkdir()
    # Both reports normally share mixed.log. Capture one boundary per input.
    offsets = {
        log: log.stat().st_size for log in dict.fromkeys((audit_log, memory_log)) if log is not None
    }
    stream = schedule(requests, SEED)
    idle = deque(range(len(clients)))
    pending = {}
    rows = []
    probes = []
    run_queue = RunQueue(Path(f"/proc/{pid}"))
    missed = 0
    with (
        (folder / "requests.jsonl").open("x") as raw,
        (folder / "resources.jsonl").open("x") as resources,
        ThreadPoolExecutor(max_workers=1) as monitor,
        ThreadPoolExecutor(max_workers=len(clients)) as executor,
    ):

        def record(
            req: Request, user: int | None, release: float, ordinal: int, result: dict[str, Any]
        ) -> None:
            row = {
                "submission": ordinal,
                "query": req.name,
                "group": req.group,
                "user": user,
                "release_s": release - start,
                **result,
            }
            rows.append(row)
            raw.write(json.dumps(row) + "\n")
            raw.flush()

        def observe() -> None:
            # A saturated executor can also delay the metrics endpoint. Keep
            # at most one request outstanding, outside the scheduling thread.
            nonlocal missed
            while not stop.wait(0.25):
                try:
                    reading = sample(pid, metrics) | run_queue.read()
                except (OSError, HTTPException):
                    missed += 1
                    resources.write(
                        json.dumps(
                            {"missed": True, "elapsed_ms": round((time.monotonic() - start) * 1000)}
                        )
                        + "\n"
                    )
                    continue
                reading["elapsed_ms"] = round((time.monotonic() - start) * 1000)
                probes.append(reading)
                resources.write(json.dumps(reading) + "\n")

        stop = Event()
        probes.append(sample(pid, metrics) | run_queue.read() | {"elapsed_ms": 0})
        resources.write(json.dumps(probes[0]) + "\n")
        start = time.monotonic()
        # In fixed-count mode, drain starts at the last scheduled submission.
        end = start + (duration or 0)
        polling = monitor.submit(observe)
        try:
            sent = 0
            while True:
                for job in [j for j in pending if j.done()]:
                    idx, item, release, ordinal = pending.pop(job)
                    idle.append(idx)
                    record(item, idx, release, ordinal, job.result())
                now = time.monotonic()
                release = now if rate is None else start + sent / rate
                remaining = sent < count if count is not None else release < end
                if remaining and release <= now and (idle or rate is not None):
                    if count is not None:
                        end = release
                    item = next(stream)
                    if idle:
                        idx = idle.popleft()
                        job = executor.submit(execute_one, clients[idx], item, release)
                        pending[job] = (idx, item, release, sent)
                    else:
                        record(
                            item, None, release, sent, {"ms": None, "status": "client_at_capacity"}
                        )
                    sent += 1
                    continue
                if not pending and not remaining and now >= end:
                    break
                timeout = max(0, min(release, end) - now) if now < release else None
                if timeout == 0:
                    timeout = None
                if pending:
                    wait(pending, timeout=timeout, return_when=FIRST_COMPLETED)
                else:
                    time.sleep(max(0, min(release, end) - now))
            elapsed = time.monotonic() - start
        finally:
            stop.set()
            polling.result()
        probes.append(
            settled(pid, metrics, probes[0])
            | run_queue.read()
            | {"elapsed_ms": round((time.monotonic() - start) * 1000)}
        )
        resources.write(json.dumps(probes[-1]) + "\n")
    initial, final = probes[0], probes[-1]
    recovery: dict[str, Any] = {}
    if recovery_probe:
        # Probe before parsing potentially large audit files, outside timed resource deltas.
        begin = time.monotonic()
        recovery["recovery_delay_ms"] = 1000 * (begin - start - elapsed)
        try:
            recovery["recovery"] = requests[0].check(clients[0](requests[0].sql))
        except GatewayFailure as error:
            recovery["recovery"] = failure_reason(error)
        recovery["recovery_probe_ms"] = 1000 * (time.monotonic() - begin)
    stats = summarize(rows)
    cpu = (final["cpu_ticks"] - initial["cpu_ticks"]) / os.sysconf("SC_CLK_TCK")
    summary = {
        **stats,
        **recovery,
        "reasons": dict(Counter(r["reason"] for r in rows if "reason" in r)),
        "missed_samples": missed,
        "samples": len(probes),
        "largest_interval_ms": max(
            b["elapsed_ms"] - a["elapsed_ms"] for a, b in zip(probes[:-1], probes[1:], strict=True)
        ),
        "drain_seconds": max(0, elapsed - (end - start)),
        "queue_seconds_sampled": sum(
            a["queued"] * (b["elapsed_ms"] - a["elapsed_ms"]) / 1000
            for a, b in zip(probes[:-1], probes[1:], strict=True)
        ),
        "pool_after_drain": {
            k: final[k] for k in ("running", "queued", "memory_bytes", "spill_bytes")
        },
        "rss_start": initial["rss"],
        "rss_end": final["rss"],
        "clients_completed": dict(Counter(r["user"] for r in rows if r["status"] == "match")),
        "seconds": duration if duration is not None else end - start,
        "sent_target": count,
        "sessions": len(clients),
        "rate": rate,
        "elapsed_with_drain_s": elapsed,
        "completed_per_s": stats["completed"] / elapsed,
        "cpu_s": cpu,
        "cpu_s_per_success": cpu / stats["completed"] if stats["completed"] else None,
        "groups": {g: summarize([r for r in rows if r["group"] == g]) for g in MIX},
        "peak": {
            k: max(x[k] for x in probes)
            for k in initial
            if k in ("rss", "running", "queued", "memory_bytes", "spill_bytes")
            or k.startswith("class_")
        },
        "delta": {
            k: final[k] - initial[k]
            for k in initial
            if k.endswith("_total")
            or k.startswith("plan_")
            or (k.startswith(("cgroup_", "sched_")) and k in final)
            or k in ("read_bytes", "write_bytes")
        },
        "sessions_completed": len({r["user"] for r in rows if r["status"] == "match"}),
    }
    if "background_limit" in initial:
        limits = [probe["background_limit"] for probe in probes]
        summary["background_limit"] = {"min": min(limits), "max": max(limits)}
    for log, offset in offsets.items():
        by_class, memory_count = diagnostics(
            log,
            offset,
            rows,
            admission_out=folder / "admission.jsonl" if log == audit_log else None,
            memory_out=folder / "memory.jsonl" if log == memory_log else None,
            classified=classified,
        )
        if log == audit_log:
            summary["admission_receipts"] = len(by_class)
            summary["admission_classes"] = {
                label: summarize([rows[i] for i, actual in by_class.items() if actual == label])
                for label in sorted(set(by_class.values()))
            }
        if log == memory_log:
            summary["memory_receipts"] = memory_count
    (folder / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def acceptance(phases: dict[str, Any]) -> dict[str, bool]:
    """A completed experiment can still miss the service objectives."""
    gates = {}
    for n in LEVELS:
        phase = phases.get(f"closed-{n}")
        if phase is None:
            gates[str(n)] = False
            continue
        groups = phase["groups"]
        dashboard = groups["dashboard"]
        recovered = phase.get("recovery") == "match"
        progress = all(groups[g]["completed"] for g in MIX)
        if n == 64:
            gates[str(n)] = (
                recovered
                and phase["recovery_probe_ms"] <= 2000
                and phase["attempts"] - phase["completed"] == phase["delta"]["rejected_total"]
                and sum(phase["reasons"].values()) == phase["delta"]["rejected_total"]
                and all(k in REFUSALS for k in phase["reasons"])
                and progress
            )
        else:
            gates[str(n)] = (
                phase["attempts"] == phase["completed"]
                and phase["sessions_completed"] == n
                and recovered
                and progress
                and (n != 32 or groups["heavy"]["p95_ms"] <= 120_000)
                and (
                    n == 1
                    or (
                        dashboard["completed"] >= 100
                        and dashboard["p95_ms"] <= (1000 if n == 8 else 2000)
                    )
                )
            )
    return gates


@dataclass(frozen=True, kw_only=True)
class PoolOptions:
    """The same pool settings drive the gateway configuration and its receipt."""

    shares: Sequence[int] | None = None
    memory_diagnostics: bool = False
    compact_sort_views: bool = False
    adaptive_admission: bool = False
    local_query_partitions: int | None = None
    local_join_reduction: bool = False
    early_admission: bool = False
    pressure_partitions: bool = False
    max_interactive: int | None = None
    single_partition_background: bool = False
    grouped_join_filter: bool = False
    local_shared_build: bool = False
    local_run_sum: bool = False
    aggregate_reuse: bool = False
    immutable_parquet_reuse: bool = False
    early_dimension: bool = False
    large_join_filters: bool = False

    def as_config(self) -> dict[str, Any]:
        options = {field.name: getattr(self, field.name) for field in fields(PoolOptions)}
        shares = options.pop("shares")
        options["class_slots"] = list(shares) if shares is not None else None
        return options


@dataclass(frozen=True, kw_only=True)
class LoadSettings(PoolOptions):
    """Both CLI and direct callers validate before creating a run directory."""

    seconds: int | None = None
    count: int | None = None
    identity: str = "distinct"
    open_seconds: int = 60
    soak: int = 0
    levels: tuple[int, ...] = LEVELS

    @property
    def diagnostic(self) -> bool:
        return self.count is not None or self.levels != LEVELS

    def __post_init__(self) -> None:
        # Keep the validated limits independent of a caller's mutable CLI lists.
        object.__setattr__(self, "levels", tuple(self.levels))
        if self.shares is not None:
            object.__setattr__(self, "shares", tuple(self.shares))
        if (
            not self.levels
            or any(type(n) is not int for n in self.levels)
            or not set(self.levels).issubset(LEVELS)
            or (64 in self.levels and 32 not in self.levels)
            or list(self.levels) != sorted(set(self.levels))
        ):
            raise ValueError("expected increasing client counts, with 32 before 64")
        if self.identity not in ("shared", "distinct"):
            raise ValueError("invalid mixed identity")
        if self.open_seconds < 1 or (self.seconds is not None and self.seconds < 1):
            raise ValueError("mixed phases require a positive duration")
        if self.count is not None and (self.count < 1 or self.seconds is not None):
            raise ValueError("mixed count must be positive and excludes a timed phase")
        if self.soak < 0 or (self.diagnostic and self.soak):
            raise ValueError("soak requires nonnegative seconds and the full timed sequence")
        shares = self.shares
        if shares is not None and (
            len(shares) != 3
            or any(type(n) is not int or n < 1 for n in shares)
            or sum(shares) > 1024
        ):
            raise ValueError("mixed shares require three positive counts with sum at most 1024")
        if (self.adaptive_admission or self.pressure_partitions) and shares is None:
            raise ValueError("adaptive admission and pressure partitions require mixed shares")
        if self.early_admission and not self.adaptive_admission:
            raise ValueError("early admission requires adaptive admission")
        if self.max_interactive is not None and (
            not self.adaptive_admission
            or shares is None
            or type(self.max_interactive) is not int
            or not 1 <= self.max_interactive <= sum(shares) - 2
        ):
            raise ValueError("interactive cap requires adaptive admission and two background slots")
        if self.single_partition_background and not self.pressure_partitions:
            raise ValueError("single partition background requires pressure partitions")
        limit = self.local_query_partitions
        if limit is not None and (type(limit) is not int or not 1 <= limit <= 1024):
            raise ValueError("invalid local partition limit")


def run(
    config: dict[str, Any], out: Path, schema: str, requests: list[Request], **options: Any
) -> dict[str, Any]:
    """Direct Python entry point. Keyword arguments follow LoadSettings."""
    return run_configured(config, out, schema, requests, LoadSettings(**options))


def run_configured(
    config: dict[str, Any],
    out: Path,
    schema: str,
    requests: list[Request],
    settings: LoadSettings,
) -> dict[str, Any]:
    """Run after the serial tracks. Never grant the benchmark writer role."""
    shares = settings.shares
    if shares is not None and config.get("pools"):
        raise ValueError("mixed shares require no preset pools")
    if settings.immutable_parquet_reuse and (
        not settings.aggregate_reuse or "coordinator" in config or not config.get("tables")
    ):
        raise ValueError("immutable Parquet reuse requires aggregate reuse on a static fixture")
    levels = settings.levels
    identity = settings.identity
    count = settings.count
    seconds = None if count is not None else (settings.seconds or 120)
    out.mkdir()
    principal_count = 1 if identity == "shared" else max(levels)
    principals = [f"reader_{i:02d}" for i in range(principal_count)]
    role = "load_reader"
    metrics = f"127.0.0.1:{t.free_port()}"
    key = t.KEY.private_key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    cfg = config | {
        "metrics_listen": metrics,
        "assertion_keys": {t.KEY.kid: base64.b64encode(key).decode()},
        "users": [{"name": user, "roles": [role]} for user in principals],
        "roles": [{"name": role, "grants": [{"table": f"{schema}.{n}"} for n in t.TABLES]}],
    }
    pool = settings.as_config()
    options = {
        key: value for key, value in pool.items() if value is not None and value is not False
    }
    if shares is not None or (options and not cfg.get("pools")):
        cfg["pools"] = [
            {
                "name": "default",
                "max_concurrent": sum(shares) if shares else 16,
                "queue_len": 64,
                "queue_timeout_ms": 30_000,
                "memory_bytes": 8 << 30,
                "spill_bytes": 16 << 30,
            }
        ]
    if options:
        cfg["pools"] = [pool | options for pool in cfg["pools"]]
    if "coordinator" in cfg:
        cfg["coordinator"] = cfg["coordinator"] | {"name": cfg["coordinator"]["name"] + "-mix"}
        cfg.pop("data_cache_bytes", None)
        cfg.update(
            data_disk_cache_bytes=t.PRODUCT_DATA_DISK_BYTES,
            data_disk_cache_dir=str(out / "mixed-blocks"),
        )
    summary: dict[str, Any] = {"seed": SEED, "mix": MIX, "phases": {}, "complete": False}
    summary.update(
        pool, identity=identity, diagnostic=settings.diagnostic, count=count, levels=levels
    )
    summary["source"] = "iceberg_data_cache" if "coordinator" in cfg else "parquet"
    path = out / "summary.json"
    path.write_text(json.dumps(summary, indent=2))
    with t.gateway(cfg, out, "mixed.log") as address, ExitStack() as stack:
        pid = t.WATCHED["mixed"]
        clients = []
        for slot in range(max(levels)):
            name = principals[0 if identity == "shared" else slot]
            client = t.GatewayClient("grpc://" + address, timeout_seconds=300)
            stack.callback(client.close)
            token = t.sign_assertion(
                t.KEY, principal=name, role=role, security_context_version=1, session=uuid4().hex
            )
            session = stack.enter_context(client.open_session(token))
            list(session.query("ALTER SESSION SET USE_CACHED_RESULT = FALSE").batches)
            clients.append(Reader(session, schema))
        for item in requests:
            if item.check(clients[0](item.sql)) != "match":
                raise RuntimeError(f"warmup mismatch on {item.name}")

        def measure(
            name: str, n: int, duration: int | None, rate: float | None = None
        ) -> dict[str, Any]:
            result = phase(
                clients[:n],
                requests,
                duration,
                pid,
                metrics,
                out / name,
                rate=rate,
                count=count,
                memory_log=out / "mixed.log" if settings.memory_diagnostics else None,
                audit_log=out / "mixed.log",
                classified=shares is not None,
                recovery_probe=True,
            )
            summary["phases"][name] = result
            summary["cache_hits"] = t.result_cache_hits(metrics)
            summary["acceptance"] = acceptance(summary["phases"])
            path.write_text(json.dumps(summary, indent=2))
            print(
                f"mixed {name}: {result['outcomes']}, {result['completed_per_s']:.2f}/s", flush=True
            )
            if result["recovery"] != "match":
                raise RuntimeError(f"failed recovery probe after {name}")
            failures = set(result["outcomes"]) - {
                "match",
                "client_at_capacity",
                "LAKESPACE_RESOURCE_EXHAUSTED",
            }
            if failures or summary["cache_hits"] or not result["completed"]:
                raise RuntimeError(f"failed load phase {name}")
            if (
                set(result["reasons"]) - REFUSALS
                or result["outcomes"].get("LAKESPACE_RESOURCE_EXHAUSTED", 0)
                != result["delta"]["rejected_total"]
            ):
                raise RuntimeError("resource error without matching admission counter")
            return result

        stable = []
        for n in levels:
            result = measure(f"closed-{n}", n, seconds)
            if not summary["acceptance"][str(n)]:
                summary["limited_at"] = n
                path.write_text(json.dumps(summary, indent=2))
                return summary
            if result["attempts"] == result["completed"] and result["sessions_completed"] == n:
                stable.append((result["completed_per_s"], n))
        if not settings.diagnostic:
            baseline = max(x for x, _ in stable)
            highest = stable[-1][1]
            summary.update(reference_rps=baseline, highest_stable=highest)
            for percent in (50, 80, 100, 120):
                measure(f"open-{percent}", highest, settings.open_seconds, baseline * percent / 100)
            if settings.soak:
                result = measure("soak", highest, settings.soak)
                if result["attempts"] != result["completed"]:
                    raise RuntimeError("soak refused requests")
        summary["cache_hits"] = t.result_cache_hits(metrics)
        if summary["cache_hits"]:
            raise RuntimeError("cached answers during mixed benchmark")
        summary["complete"] = True
        path.write_text(json.dumps(summary, indent=2))
        return summary
