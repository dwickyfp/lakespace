"""The stream pipeline benchmark harness without a gateway: what it waits
for, how it summarizes and what its report says."""

from __future__ import annotations

import argparse
import datetime as dt

import pytest

from tests.benchmark.engine import pipeline_gateway as bench

T0 = dt.datetime(2026, 12, 28, tzinfo=dt.UTC)


def at(seconds: float) -> dt.datetime:
    return T0 + dt.timedelta(seconds=seconds)


class FakeRecords:
    def __init__(self, runs: list[dict]) -> None:
        self.listed = runs

    def runs(self, object_id: str, started_after=None) -> list[dict]:
        return [r for r in self.listed
                if started_after is None or (r["started"] or r["created"]) >= started_after]


def run(reason: str, state: str, started: float, finished: float | None, **rest) -> dict:
    return {"reason": reason, "state": state, "mode": rest.get("mode", "keyed"),
            "error": rest.get("error"), "created": at(started - 0.1),
            "started": at(started), "finished": at(finished) if finished is not None else None}


def test_the_first_run_after_a_commit_is_the_one_that_read_it():
    records = FakeRecords([run("change", "succeeded", 1.0, 1.5),
                           run("compact", "succeeded", 2.0, 2.4),
                           run("change", "succeeded", 3.0, 3.2)])
    found = bench.first_run(records, "o", at(1.8))
    assert found["started"] == at(3.0)
    assert bench.seconds(at(1.8), found["finished"]) == 1.4


def test_a_failed_run_fails_the_wait():
    records = FakeRecords([run("change", "failed", 1.0, 1.1, error="LAKESPACE_X")])
    with pytest.raises(RuntimeError, match="LAKESPACE_X"):
        bench.first_run(records, "o", at(0.5))


def test_an_up_to_date_run_counts_from_its_record_times():
    records = FakeRecords([run("manual", "up_to_date", 2.0, None)])
    found = bench.first_run(records, "o", at(1.0), ("manual",))
    assert found["finished"] == at(2.0)


def test_change_sizes_are_positive():
    assert bench.sizes("1, 1000,100000") == [1, 1000, 100000]
    with pytest.raises(argparse.ArgumentTypeError):
        bench.sizes("0,5")


def test_spread_of_no_samples_says_so():
    assert bench.spread([]) == {"n": 0}
    assert bench.spread([3.0, 1.0, 2.0]) == {"n": 3, "p50": 2.0, "p95": 3.0, "max": 3.0}


def test_the_report_puts_auto_beside_full_per_change():
    changes = [
        {"target": f"keyed_{m}", "shape": "keyed", "op": "insert", "rows": 1000, "repeat": r,
         "mode": "keyed" if m == "auto" else "full", "run_s": run_s, "fresh_s": run_s + 0.5}
        for m, run_s in (("auto", 0.2), ("full", 2.0)) for r in range(3)
    ]
    summary = {
        "status": "pass", "failures": [], "check_interval": "1 second",
        "create": {"keyed_auto": {"seconds": 1.0, "mode": "full"}},
        "changes": changes,
        "stream": {"inserts": 10, "rows_per_insert": 100, "seconds": 5.0,
                   "rows_per_second": 200.0,
                   "pipelines": {"keyed_auto": {"shape": "keyed", "runs": 3,
                                                "fresh_s": {"n": 10, "p50": 1.0, "p95": 2.0,
                                                            "max": 2.0},
                                                "run_s": {"n": 3, "p50": 0.2},
                                                "caught_up_s": 0.5}}},
        "compaction": {"runs_before": 3, "compact_run_s": None,
                       "before": {"warm_ms": {"p50": 40, "p95": 41, "max": 42}},
                       "after": {"warm_ms": {"p50": 30, "p95": 31, "max": 32}}},
    }
    environment = {"commit": "abc", "gateway_build": "release", "host": {"cpus": 4},
                   "dataset": {"orders": 2_000_000, "customers": 100_000}}
    text = bench.report(environment, summary)
    assert "**PASSED.**" in text
    assert "| keyed | insert | 1,000 | keyed | 0.200 | 0.700 | 2.000 | 2.500 | 10.0x |" in text
    assert "| keyed_auto | 3 | 1.0 | 2.0 | 2.0 | 0.2 | 0.5 |" in text
    assert "found nothing to rewrite" in text


def test_a_failed_run_is_reported_with_its_reason():
    summary = {"status": "fail", "failures": ["RuntimeError: a change run failed: X"],
               "check_interval": "1 second"}
    environment = {"commit": "abc", "gateway_build": "release", "host": {"cpus": 4},
                   "dataset": {"orders": 10, "customers": 1}}
    assert "**FAILED.** RuntimeError: a change run failed: X" in bench.report(environment,
                                                                               summary)


def test_a_run_that_started_before_the_commit_can_still_cover_it():
    records = FakeRecords([run("change", "succeeded", 0.5, 0.9),
                           run("change", "succeeded", 1.9, 2.4),
                           run("compact", "succeeded", 2.5, 2.6)])
    harness = bench.Bench(None, records, "d", "s")
    found = harness.finished_after("o", at(2.0))
    assert [r["started"] for r in found] == [at(1.9)]
