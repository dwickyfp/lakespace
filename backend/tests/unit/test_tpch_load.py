"""Contract tests for multi-user TPC-H load."""

import sys
from collections import Counter
from functools import partial
from itertools import islice
from pathlib import Path

import pytest

from app.sql_frontend.engine.gateway import GatewayFailure
from tests.benchmark.engine import tpch_gateway as tpch
from tests.benchmark.engine import tpch_load as load


def queries():
    return [
        load.Request(str(i), group, "SELECT 1", [(1,)], []) for group in load.MIX for i in range(4)
    ]


def idle_sample(_pid, _metrics, *, rss=10):
    return dict(
        cpu_ticks=0,
        rss=rss,
        queued=0,
        running=0,
        spill_bytes=0,
        memory_bytes=0,
        rejected_total=0,
    )


def test_seeded_blocks_preserve_mix_and_rotate_heavy_queries():
    make = queries()
    a = list(islice(load.schedule(make, 77), 80))
    assert a == list(islice(load.schedule(make, 77), 80))
    for n in range(0, 80, 20):
        assert Counter(x.group for x in a[n : n + 20]) == load.MIX
    assert Counter(x.name for x in a if x.group == "heavy") == dict.fromkeys("0123", 3)
    with pytest.raises(ValueError):
        next(load.schedule(make[:1], 0))


def test_nearest_rank_excludes_failed_records_and_counts_refusals():
    rows = [{"ms": i, "status": "match"} for i in range(1, 21)]
    result = load.summarize(
        rows + [{"status": "client_at_capacity"}, {"status": "mismatch", "ms": 500}]
    )
    assert (result["p50_ms"], result["p95_ms"], result["p99_ms"]) == (10, 19, 20)
    assert not result["p99_reliable"]
    assert result["attempts"] == 22 and result["completed"] == 20
    assert load.summarize(rows * 5)["p99_reliable"]
    assert load.summarize([])["p99_ms"] is None


def test_record_failure_never_includes_credentials():
    def fail(_sql):
        raise GatewayFailure("sensitive", {"code": "LAKESPACE_RESOURCE_EXHAUSTED"})

    error = load.execute_one(fail, queries()[0], 0.0)
    assert error["status"] == "LAKESPACE_RESOURCE_EXHAUSTED"
    assert "sensitive" not in str(error)
    assert load.execute_one(lambda _: [(2,)], queries()[0], 0)["status"] == "mismatch"


def test_order_and_duplicate_contract():
    request = load.Request("Q4", "analytical", "", [("a", 3), ("b", 5)], [0], 4)
    assert request.check([("b", 5), ("a", 3)]) == "mismatch"
    assert request.check([("a", 3), ("a", 3)]) == "mismatch"
    assert request.check(request.expected) == "match"


@pytest.mark.parametrize("levels", [(), (0,), (65,), (8, 1), (1, 1)])
def test_reject_bad_levels_before_launch(tmp_path: Path, levels):
    with pytest.raises(ValueError):
        load.run({}, tmp_path / "never", "s", queries(), levels=levels)
    assert not (tmp_path / "never").exists()


def test_soak_requires_opt_in(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["tpch", "--out", "/tmp/x", "--mixed-soak", "2"])
    with pytest.raises(SystemExit):
        tpch.parse_args()
    monkeypatch.setattr(
        sys, "argv", ["tpch", "--out", "/tmp/x", "--mixed-load", "--mixed-soak", "2"]
    )
    assert tpch.parse_args().mixed_soak == 2


def test_plan_counters_do_not_increment_result_hits(monkeypatch):
    from io import BytesIO

    data = (
        b'lakespace_gateway_plan_cache_lookups_total{outcome="hit"} 9\n'
        b"lakespace_gateway_result_cache_hits_total 0\n"
    )
    monkeypatch.setattr(tpch.urllib.request, "urlopen", lambda *a, **kw: BytesIO(data))
    assert tpch.scan_io("test") == {"plan_hit": 9}
    assert tpch.result_cache_hits("test") == 0


def test_open_loop_includes_empty_tail_and_writes_every_attempt(tmp_path, monkeypatch):
    import json

    monkeypatch.setattr(load, "sample", idle_sample)
    stats = load.phase([lambda sql: [(1,)]], queries(), 1, 1, "fake", tmp_path / "open", rate=2)
    assert stats["elapsed_with_drain_s"] >= 1
    assert stats["completed"] == stats["attempts"] == 2
    lines = (tmp_path / "open" / "requests.jsonl").read_text().splitlines()
    assert [json.loads(x)["release_s"] for x in lines] == [0, 0.5]


def test_too_many_arrivals_do_not_share_a_busy_session(tmp_path, monkeypatch):
    import time

    def slow(_):
        time.sleep(0.22)
        return [(1,)]

    monkeypatch.setattr(load, "sample", idle_sample)
    stats = load.phase([slow], queries(), 1, 1, "fake", tmp_path / "open", rate=10)
    assert stats["attempts"] == 10
    assert stats["outcomes"]["client_at_capacity"] >= 1
    assert stats["completed"] <= 5


def test_timeout_mid_phase_is_counted_without_interrupting_queries(tmp_path, monkeypatch):
    import threading

    def sample(_pid, _metrics):
        if threading.current_thread() != threading.main_thread():
            raise TimeoutError
        return idle_sample(_pid, _metrics)

    monkeypatch.setattr(load, "sample", sample)
    stats = load.phase([lambda _: [(1,)]], queries(), 1, 1, "fake", tmp_path / "open", rate=2)
    assert stats["attempts"] == stats["completed"] == 2
    assert stats["missed_samples"] >= 1 and stats["samples"] == 2
    monkeypatch.setattr(load, "sample", lambda *_: (_ for _ in ()).throw(TimeoutError()))
    with pytest.raises(TimeoutError):
        load.phase([lambda _: [(1,)]], queries(), 1, 1, "fake", tmp_path / "missing", rate=2)


@pytest.mark.parametrize(
    ("message", "reason"),
    [
        ("the query ran out of memory", "memory"),
        ("the query ran out of spill space", "spill"),
        ("workload pool private is busy: its queue is full", "queue_full"),
        ("workload pool private is busy: no place came free in time", "queue_timeout"),
        ("private details", "resource_unknown"),
    ],
)
def test_retryable_resource_errors_beat_unavailable_status(message, reason):
    error = GatewayFailure(message, {"code": "LAKESPACE_RESOURCE_EXHAUSTED"}, unreachable=True)
    assert load.failure_reason(error) == reason
    assert load.failure_reason(GatewayFailure(message, unreachable=True)) == "transport"


def test_partial_stream_preserves_query_id_and_redacts_message():
    from types import SimpleNamespace
    from uuid import uuid4

    qid = str(uuid4())

    def fail():
        raise GatewayFailure(
            "the query ran out of memory",
            {"code": "LAKESPACE_RESOURCE_EXHAUSTED"},
            unreachable=True,
        )
        yield

    def query(sql):
        return SimpleNamespace(query_id=qid, batches=[] if sql.startswith("USE") else fail())

    reader = load.Reader(SimpleNamespace(query=query), "bench")
    record = load.execute_one(reader, queries()[0], 0.0)
    assert record["query_id"] == qid and record["phase"] == "stream"
    assert record["reason"] == "memory" and "first_batch_ms" not in record
    assert "the query" not in str(record)


def test_acceptance_requires_all_sessions_and_a_representative_sample():
    group = {"completed": 100, "p95_ms": 2000}
    phase = {
        "groups": {k: group for k in load.MIX},
        "attempts": 300,
        "completed": 300,
        "sessions_completed": 32,
        "recovery": "match",
    }
    result = load.acceptance({"closed-32": phase})
    assert result == {"1": False, "8": False, "32": True, "64": False}
    phase["groups"]["heavy"] = {"completed": 100, "p95_ms": 120_000}
    assert load.acceptance({"closed-32": phase})["32"]
    phase["groups"]["heavy"]["p95_ms"] += 0.01
    assert not load.acceptance({"closed-32": phase})["32"]
    phase["groups"]["heavy"] = group
    for key, value in [("sessions_completed", 31), ("attempts", 301), ("recovery", "transport")]:
        assert not load.acceptance({"closed-32": phase | {key: value}})["32"]
    group["completed"] = 99
    assert not load.acceptance({"closed-32": phase})["32"]


def test_overload_requires_attributed_rejection_and_fast_recovery():
    phase = {
        "groups": {k: {"completed": 3} for k in load.MIX},
        "attempts": 10,
        "completed": 9,
        "delta": {"rejected_total": 1},
        "reasons": {"queue_full": 1},
        "recovery_probe_ms": 2000,
        "recovery": "match",
    }
    assert load.acceptance({"closed-64": phase})["64"]
    for key, value in [("recovery_probe_ms", 2001), ("reasons", {"memory": 1}), ("reasons", {})]:
        assert not load.acceptance({"closed-64": phase | {key: value}})["64"]


def test_fixed_count_and_independent_switches_cli(monkeypatch):
    base = ["tpch", "--out", "/tmp/x"]
    for invalid in (
        "--mixed-count 200",
        "--mixed-level 8",
        "--mixed-identity shared",
        "--mixed-load --mixed-count 0",
        "--mixed-load --mixed-count 2 --mixed-seconds 3",
        "--mixed-load --mixed-count 200 --mixed-soak 1",
        "--mixed-load --mixed-level 32 --mixed-soak 1",
        "--mixed-load --mixed-level 64",
        "--mixed-load --mixed-early-admission",
        "--mixed-load --mixed-pressure-partitions",
        "--mixed-load --mixed-single-partition-background",
        "--mixed-load --mixed-slots 3 4 9 --mixed-max-interactive 3",
        "--mixed-load --mixed-slots 3 4 9 --mixed-adaptive --mixed-max-interactive 0",
        "--mixed-load --mixed-slots 3 4 9 --mixed-adaptive --mixed-max-interactive 15",
        "--mixed-early-dimension",
        "--mixed-grouped-join-filter",
        "--mixed-large-join-filters",
        "--mixed-aggregate-reuse",
    ):
        monkeypatch.setattr(sys, "argv", base + invalid.split())
        with pytest.raises(SystemExit):
            tpch.parse_args()
    opts = "--mixed-load --mixed-count 200 --mixed-identity shared --mixed-level 32"
    opts += " --mixed-slots 3 4 9 --mixed-adaptive --mixed-early-admission"
    opts += " --mixed-pressure-partitions --mixed-grouped-join-filter --mixed-aggregate-reuse"
    opts += " --mixed-early-dimension --mixed-large-join-filters"
    opts += " --mixed-max-interactive 3 --mixed-single-partition-background"
    monkeypatch.setattr(sys, "argv", base + opts.split())
    args = tpch.parse_args()
    assert args.mixed_count == 200 and args.mixed_seconds is None
    assert args.mixed_identity == "shared" and args.mixed_level == 32
    assert args.mixed_early_admission and args.mixed_pressure_partitions
    assert args.mixed_max_interactive == 3 and args.mixed_single_partition_background
    assert args.mixed_grouped_join_filter and args.mixed_aggregate_reuse
    assert args.mixed_early_dimension and args.mixed_large_join_filters
    assert not args.mixed_join_reduction


def test_count_phase_limits_attempts_including_refusals(monkeypatch, tmp_path):
    import json
    from itertools import count

    calls = count()

    def run(_):
        if next(calls) % 10 == 0:
            raise GatewayFailure(
                "workload pool redacted is busy: its queue is full",
                {"code": "LAKESPACE_RESOURCE_EXHAUSTED"},
            )
        return [(1,)]

    monkeypatch.setattr(load, "sample", partial(idle_sample, rss=1))
    for duration, limit, rate in ((None, None, None), (None, 0, None), (1, 1, None), (None, 1, 2)):
        with pytest.raises(ValueError):
            load.phase(
                [run], queries(), duration, 1, "fake", tmp_path / "bad", count=limit, rate=rate
            )
    s = load.phase([run] * 8, queries(), None, 1, "fake", tmp_path / "fixed", count=200)
    assert next(calls) == s["attempts"] == s["sent_target"] == 200
    assert s["completed"] == 180 and s["reasons"] == {"queue_full": 20}
    assert s["sessions_completed"] == 8
    assert {k: v["attempts"] for k, v in s["groups"].items()} == {
        "dashboard": 120,
        "analytical": 50,
        "heavy": 30,
    }
    assert s["elapsed_with_drain_s"] == pytest.approx(s["seconds"] + s["drain_seconds"])
    rows = (tmp_path / "fixed" / "requests.jsonl").read_text().splitlines()
    ordered = sorted(map(json.loads, rows), key=lambda row: row["submission"])
    assert [r["submission"] for r in ordered] == list(range(200))
    expected = islice(load.schedule(queries(), load.SEED), 200)
    assert [(r["group"], r["query"]) for r in ordered] == [(q.group, q.name) for q in expected]


def test_probe_is_after_drain_and_excluded_from_timed_counts(monkeypatch, tmp_path):
    events = []

    def sample(*_):
        events.append("sample")
        return dict(cpu_ticks=0, rss=1, queued=0, running=0, spill_bytes=0, memory_bytes=0)

    def query(_):
        events.append("query")
        return [(1,)]

    monkeypatch.setattr(load, "sample", sample)
    s = load.phase(
        [query], queries(), None, 1, "fake", tmp_path / "fixed", count=1, recovery_probe=True
    )
    assert events[0] == "sample" and events[-2:] == ["sample", "query"]
    assert events.count("query") == 2 and s["attempts"] == s["completed"] == 1
    assert s["recovery"] == "match"
    assert s["recovery_probe_ms"] >= 0 and s["recovery_delay_ms"] >= 0


def test_dispatch_lag_counts_towards_the_service_objective(monkeypatch):
    clock = iter([9.5, 10.5])
    monkeypatch.setattr(load.time, "monotonic", lambda: next(clock))
    row = load.execute_one(lambda _: [(1,)], queries()[0], 8.0)
    assert row["ms"] == 2500 and row["dispatch_ms"] == 1500


def test_admission_class_for_refusals_and_success_comes_from_gateway(tmp_path):
    import json

    from tests.benchmark.engine import tpch_memory as m

    rows = [
        dict(group="analytical", status="match", query_id="a"),
        dict(
            group="analytical",
            status="LAKESPACE_RESOURCE_EXHAUSTED",
            reason="queue_timeout",
            phase="submit",
            query_id="b",
        ),
        dict(status="client_at_capacity"),
    ]
    success = dict(
        event="statement_stream",
        query_id="a",
        outcome="ok",
        admission_us=1000,
        admission_class="heavy",
        prepare_after_admission_us=20,
        duration_ms=100,
        first_batch_us=15,
        first_poll_us=10,
        poll_count=3,
        max_poll_us=5,
        execution_partitions=2,
        statement_text="secret",
    )
    refusal = dict(
        event="statement_admission",
        code="LAKESPACE_RESOURCE_EXHAUSTED",
        outcome="error",
        query_id="b",
        admission_us=30_000_000,
        reason="queue_timeout",
        admission_class="heavy",
        principal="secret",
    )
    log = tmp_path / "log"
    dst = tmp_path / "receipt"

    def write(items):
        log.write_text("".join("lakespace-gateway audit: " + json.dumps(r) + "\n" for r in items))

    write([refusal, success])
    assert m.admissions(log, 0, rows, dst, True) == {0: "heavy", 1: "heavy"}
    assert "query_id" not in dst.read_text() and "secret" not in dst.read_text()
    accepted, rejected = map(json.loads, dst.read_text().splitlines())
    assert accepted["request"] == 0 and accepted["execution_partitions"] == 2
    assert accepted["poll_count"] == 3 and accepted["first_batch_us"] == 15
    assert rejected["request"] == 1 and rejected["reason"] == "queue_timeout"
    for invalid in (
        [success],
        [refusal, success, refusal],
        [refusal, success | {"admission_class": None}],
        [refusal, success | {"poll_count": "secret"}],
        [refusal | {"code": "secret"}, success],
        [refusal, success | {"outcome": "error"}],
        [refusal | {"reason": "queue_full"}, success],
        [refusal, success | {"admission_class": "secret"}],
    ):
        write(invalid)
        with pytest.raises(ValueError) as err:
            m.admissions(log, 0, rows, tmp_path / "bad", True)
        assert "secret" not in str(err.value)


def test_metrics_keep_each_class_and_oldest_time_without_names(monkeypatch):
    import os
    from io import BytesIO

    lines = [
        f'lakespace_gateway_pool_{name}{{pool="sensitive"}} 0'
        for name in ("running", "queued", "spill_bytes", "memory_bytes", "rejected_total")
    ]
    lines += [
        'lakespace_gateway_pool_class_queued{pool="x",class="heavy"} 4',
        'lakespace_gateway_pool_class_queued{pool="y",class="heavy"} 2',
        'lakespace_gateway_pool_class_queued{pool="x",class="interactive"} 1',
        'lakespace_gateway_pool_class_oldest_wait_us{pool="x",class="heavy"} 17',
        'lakespace_gateway_pool_class_oldest_wait_us{pool="y",class="heavy"} 11',
    ]
    data = "\n".join(lines).encode()
    monkeypatch.setattr(load.urllib.request, "urlopen", lambda *a, **kw: BytesIO(data))
    stats = load.sample(os.getpid(), "fake")
    assert stats["class_queued_heavy"] == 6 and stats["class_queued_interactive"] == 1
    assert stats["class_oldest_wait_us_heavy"] == 17 and "sensitive" not in str(stats)


@pytest.mark.parametrize(
    ("fail_at", "identity", "levels", "phases"),
    [
        (8, "shared", load.LEVELS, ["closed-1", "closed-8"]),
        (32, "distinct", load.LEVELS, ["closed-1", "closed-8", "closed-32"]),
        (None, "shared", (32,), ["closed-32"]),
        (
            None,
            "distinct",
            load.LEVELS,
            [
                "closed-1",
                "closed-8",
                "closed-32",
                "closed-64",
                "open-50",
                "open-80",
                "open-100",
                "open-120",
                "soak",
            ],
        ),
    ],
)
def test_progression_requires_gate_and_shared_identity_uses_unique_sessions(
    tmp_path, monkeypatch, fail_at, identity, levels, phases
):
    from contextlib import nullcontext
    from types import SimpleNamespace

    config = {}
    tokens = []
    diagnostics = levels != load.LEVELS

    def gateway(cfg, *args):
        config.update(cfg)
        return nullcontext("fake")

    def sign(_key, **kwargs):
        tokens.append(kwargs)
        return "signed"

    def open_session(token):
        assert token == "signed"
        return nullcontext(SimpleNamespace(query=lambda sql: SimpleNamespace(batches=[])))

    def measure(clients, requests, duration, pid, metrics, folder, **kw):
        folder.mkdir()
        n = len(clients)
        assert n == len(set(clients))
        assert kw["classified"] and kw["recovery_probe"]
        if diagnostics:
            assert duration is None and kw["count"] == 200
        elif folder.name.startswith("closed"):
            assert duration == 300 and kw["count"] is None
        else:
            assert n == 32
        overloaded = n == 64
        return {
            "recovery": "match",
            "recovery_probe_ms": 10,
            "groups": {
                "dashboard": {"completed": 120, "p95_ms": 1001 if n == fail_at == 8 else 100},
                "analytical": {"completed": 49 if overloaded else 50},
                "heavy": {"completed": 30, "p95_ms": 120001 if n == fail_at == 32 else 25},
            },
            "attempts": 200,
            "completed": 199 if overloaded else 200,
            "completed_per_s": n,
            "sessions_completed": n,
            "reasons": {"queue_timeout": 1} if overloaded else {},
            "outcomes": {"match": 199, "LAKESPACE_RESOURCE_EXHAUSTED": 1}
            if overloaded
            else {"match": 200},
            "delta": {"rejected_total": int(overloaded)},
        }

    monkeypatch.setattr(tpch, "gateway", gateway)
    monkeypatch.setattr(tpch, "free_port", lambda: 1)
    monkeypatch.setitem(tpch.WATCHED, "mixed", 1)
    monkeypatch.setattr(tpch, "sign_assertion", sign)
    monkeypatch.setattr(tpch, "result_cache_hits", lambda _: 0)
    monkeypatch.setattr(
        tpch,
        "GatewayClient",
        lambda *a, **k: SimpleNamespace(close=lambda: None, open_session=open_session),
    )
    monkeypatch.setattr(load, "Reader", lambda *a: lambda _: [(1,)])
    monkeypatch.setattr(load, "phase", measure)
    summary = load.run(
        {},
        tmp_path / "run",
        "s",
        queries(),
        identity=identity,
        levels=levels,
        shares=[3, 4, 9],
        count=200 if diagnostics else None,
        seconds=None if diagnostics else 300,
        soak=0 if diagnostics else 1800,
        adaptive_admission=True,
        early_admission=True,
        pressure_partitions=True,
        max_interactive=2,
        single_partition_background=True,
        grouped_join_filter=True,
        early_dimension=True,
    )
    assert list(summary["phases"]) == phases
    assert summary["complete"] == (fail_at is None)
    assert summary["diagnostic"] == diagnostics and summary.get("limited_at") == fail_at
    assert len(tokens) == len({token["session"] for token in tokens}) == max(levels)
    assert len(config["users"]) == (1 if identity == "shared" else max(levels))
    assert {t["principal"] for t in tokens} == {user["name"] for user in config["users"]}
    assert {t["role"] for t in tokens} == {"load_reader"}
    pool = config["pools"][0]
    assert pool["early_admission"] and pool["pressure_partitions"] and pool["grouped_join_filter"]
    assert pool["max_interactive"] == summary["max_interactive"] == 2
    assert pool["single_partition_background"] and summary["single_partition_background"]
    assert (
        pool["early_dimension"]
        and "large_join_filters" not in pool
        and "aggregate_reuse" not in pool
    )
    assert pool["max_concurrent"] == 16 and pool["queue_timeout_ms"] == 30_000
    if not fail_at and not diagnostics:
        assert all(summary["acceptance"].values()) and summary["highest_stable"] == 32


@pytest.mark.parametrize("shares", [[2, 0, 2], [3, 2], [1, 1, 1024]])
def test_invalid_shares_rejected_before_launch(tmp_path, shares):
    with pytest.raises(ValueError):
        load.run({}, tmp_path / "never", "s", queries(), shares=shares)
    assert not (tmp_path / "never").exists()


def test_class_slots_cli_is_opt_in(monkeypatch):
    args = ["tpch", "--out", "/tmp/x"]
    monkeypatch.setattr(sys, "argv", args)
    assert tpch.parse_args().mixed_slots is None
    slots = ["--mixed-slots", "4", "4", "2"]
    for options in (slots, ["--mixed-load", "--mixed-seconds", "0"]):
        monkeypatch.setattr(sys, "argv", args + options)
        with pytest.raises(SystemExit):
            tpch.parse_args()
    monkeypatch.setattr(sys, "argv", args + ["--mixed-load", "--mixed-seconds", "300"] + slots)
    parsed = tpch.parse_args()
    assert parsed.mixed_slots == [4, 4, 2] and parsed.mixed_seconds == 300


@pytest.mark.parametrize(
    "flag",
    [
        "--mixed-memory",
        "--mixed-compact-sort-views",
        "--mixed-local-shared-build",
        "--mixed-local-run-sum",
    ],
)
def test_mixed_memory_options_are_independent_and_explicit(monkeypatch, flag):
    args = ["tpch", "--out", "/tmp/x"]
    monkeypatch.setattr(sys, "argv", args)
    parsed = tpch.parse_args()
    assert not parsed.mixed_memory and not parsed.mixed_compact_sort_views
    assert not parsed.mixed_local_shared_build and not parsed.mixed_local_run_sum
    monkeypatch.setattr(sys, "argv", args + [flag])
    with pytest.raises(SystemExit):
        tpch.parse_args()
    monkeypatch.setattr(sys, "argv", args + ["--mixed-load", flag])
    parsed = tpch.parse_args()
    assert parsed.mixed_local_shared_build == (flag == "--mixed-local-shared-build")
    assert parsed.mixed_local_run_sum == (flag == "--mixed-local-run-sum")
    assert parsed.mixed_memory == (flag == "--mixed-memory")
    assert parsed.mixed_compact_sort_views == (flag == "--mixed-compact-sort-views")


@pytest.mark.parametrize("key", ["queued", "running", "spill_bytes", "memory_bytes"])
def test_pool_must_return_to_baseline_before_recovery(monkeypatch, key):
    start = dict(queued=0, running=0, spill_bytes=8, memory_bytes=512)
    blocked = start | {key: start[key] + 1}
    monkeypatch.setattr(load, "sample", lambda *_: blocked)
    with pytest.raises(RuntimeError, match="release"):
        load.settled(1, "fake", start, grace_s=0)
    samples = iter([blocked, start])
    monkeypatch.setattr(load, "sample", lambda *_: next(samples))
    assert load.settled(1, "fake", start) == start


def test_memory_receipts_match_queries_and_skip_admission_refusals(tmp_path):
    import json

    from tests.benchmark.engine import tpch_memory as memory

    def audit(event, key, outcome, **extra):
        return (
            "lakespace-gateway audit: "
            + json.dumps(
                dict(event=event, query_id=key, outcome=outcome, principal="sensitive", **extra)
            )
            + "\n"
        )

    log = tmp_path / "test.log"
    dst = tmp_path / "receipts.jsonl"
    stats = {
        "peak_bytes": 80,
        "held_bytes": 0,
        "operators": {
            "sort": dict.fromkeys(memory.COUNTERS, 0)
            | dict.fromkeys(memory.SPILLS)
            | {"refusals": 3, "secret": "sensitive"}
        },
        "failure": None,
    }
    code = "LAKESPACE_RESOURCE_EXHAUSTED"
    refusal = dict.fromkeys(memory.SAMPLES, 1) | {
        "operator": "sort",
        "can_spill": True,
        "path": "sensitive",
    }
    err = stats | {"failure": {"stage": "reservation", "reservation": refusal}}
    before = audit("statement", "a", "ok")
    lines = (
        audit("statement", "a", "ok")
        + audit("statement", "b", "ok")
        + audit("statement", "c", "error", code=code)
        + audit("statement_stream", "b", "error", code=code, reason="memory", memory=err)
        + audit("statement_stream", "a", "ok", memory=stats)
    )
    log.write_text(before + lines)
    rows = [
        dict(query_id="a", status="match"),
        dict(query_id="b", status=code, phase="stream", reason="memory"),
        dict(query_id="c", status=code, phase="submit", reason="queue_timeout"),
        dict(status="client_at_capacity"),
    ]
    assert memory.receipts(log, len(before), rows, dst) == 3
    assert "sensitive" not in dst.read_text()
    good, failed, refused = map(json.loads, dst.read_text().splitlines())
    assert good["operators"]["sort"]["refusals"] == 3 and "stage" not in good
    assert failed["reservation"]["additional_bytes"] == 1
    assert refused == {"request": 2, "admission_refusal": True}
    with pytest.raises(ValueError, match="duplicate"):
        memory.receipts(log, 0, rows, tmp_path / "dup")
    log.write_text(lines + audit("statement_stream", "a", "ok", memory=stats))
    with pytest.raises(ValueError, match="unpaired"):
        memory.receipts(log, 0, rows, tmp_path / "late")
    log.write_text(lines.replace(code, "unrelated", 1))
    with pytest.raises(ValueError, match="unexpected preparation failure"):
        memory.receipts(log, 0, rows, tmp_path / "wrong-code")
    log.write_text(lines.splitlines()[0] + "\n")
    with pytest.raises(ValueError, match="incomplete"):
        memory.receipts(log, 0, rows, tmp_path / "lost")


def test_memory_receipts_reject_unknown_names_and_non_numeric_fields():
    from tests.benchmark.engine import tpch_memory as memory

    snapshot = dict(peak_bytes=1, held_bytes=0, operators={}, failure=None)
    for updates in (
        {"operators": {"sensitive": {}}},
        {"failure": {"stage": "sensitive"}},
        {"held_bytes": "sensitive"},
        {"peak_bytes": -1},
        {"peak_bytes": True},
    ):
        with pytest.raises(ValueError) as e:
            memory.snapshot(snapshot | updates)
        assert "sensitive" not in str(e.value)


def test_mixed_adaptation_and_local_optimizer_are_opt_in(monkeypatch, tmp_path):
    args = ["tpch", "--out", "/tmp/x"]
    monkeypatch.setattr(sys, "argv", args)
    parsed = tpch.parse_args()
    assert not parsed.mixed_adaptive and not parsed.mixed_join_reduction
    assert parsed.mixed_local_partitions is None
    for options in (
        ["--mixed-load", "--mixed-adaptive"],
        ["--mixed-local-partitions", "2"],
        ["--mixed-load", "--mixed-local-partitions", "0"],
        ["--mixed-load", "--mixed-local-partitions", "1025"],
        ["--mixed-join-reduction"],
    ):
        monkeypatch.setattr(sys, "argv", args + options)
        with pytest.raises(SystemExit):
            tpch.parse_args()
    flags = "--mixed-load --mixed-slots 3 4 9 --mixed-adaptive"
    flags += " --mixed-local-partitions 2 --mixed-join-reduction"
    monkeypatch.setattr(sys, "argv", args + flags.split())
    parsed = tpch.parse_args()
    assert parsed.mixed_slots == [3, 4, 9] and parsed.mixed_adaptive
    assert parsed.mixed_local_partitions == 2 and parsed.mixed_join_reduction
    assert parsed.mixed_max_interactive is None and not parsed.mixed_single_partition_background
    for invalid in ({"adaptive_admission": True}, {"local_query_partitions": 0}):
        with pytest.raises(ValueError):
            load.run({}, tmp_path / "never", "s", queries(), **invalid)
        assert not (tmp_path / "never").exists()


@pytest.mark.parametrize(
    ("config", "enabled"),
    [
        ({"tables": [{"name": "facts"}]}, False),
        ({}, True),
        ({"coordinator": {}, "tables": [{"name": "facts"}]}, True),
    ],
)
def test_immutable_fixture_reuse_is_explicit_and_local(tmp_path, config, enabled):
    with pytest.raises(ValueError, match="static fixture"):
        load.run(
            config,
            tmp_path / "never",
            "s",
            queries(),
            aggregate_reuse=enabled,
            immutable_parquet_reuse=True,
        )
    assert not (tmp_path / "never").exists()


def test_run_queue_counts_only_matching_threads_and_never_exports_ids(tmp_path):
    def write(name, start, cpu, delay):
        task = tmp_path / "task" / name
        task.mkdir(parents=True, exist_ok=True)
        (task / "stat").write_text("1 (sensitive) job) S " + "0 " * 18 + str(start))
        (task / "schedstat").write_text(f"{cpu} {delay} 1")

    queue = load.RunQueue(tmp_path)
    assert queue.read() == {}
    write("123", 10, 500, 900)
    assert queue.read() == dict(sched_cpu_ns=0, sched_wait_ns=0, sched_thread_intervals=0)
    write("123", 10, 900, 950)
    write("456", 50, 1200, 3000)
    delta = dict(sched_cpu_ns=400, sched_wait_ns=50, sched_thread_intervals=1)
    assert queue.read() == delta
    write("123", 20, 2000, 2000)
    write("456", 50, 900, 4000)
    assert queue.read() == delta
    (tmp_path / "task/123/schedstat").unlink()
    (tmp_path / "task/456/schedstat").write_text("malformed")
    assert queue.read() == delta
    write("456", 50, 1800, 4000)
    assert queue.read() == delta
    assert load.RunQueue(tmp_path).read()["sched_wait_ns"] == 0


@pytest.mark.parametrize(
    "options",
    [
        {"max_interactive": 2},
        {"shares": [2, 1, 1], "max_interactive": 1},
        {"shares": [2, 1, 1], "adaptive_admission": True, "max_interactive": 3},
        {"shares": [2, 1, 1], "adaptive_admission": True, "max_interactive": 0},
        {"shares": [2, 1, 1], "adaptive_admission": True, "max_interactive": True},
        {"shares": [2, 1, 1], "single_partition_background": True},
    ],
)
def test_mixed_cpu_controls_reject_invalid_limits_before_start(tmp_path, options):
    out = tmp_path / "never"
    with pytest.raises(ValueError):
        load.run({}, out, "s", queries(), **options)
    assert not out.exists()
