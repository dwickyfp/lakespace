"""Compare within-runner TPC-H ratios across three independent runners."""

import json
import math
import statistics
import sys
from pathlib import Path

QUERIES = [f"Q{i}" for i in range(1, 23)]


def distribution(values):
    return {
        "trials": values,
        "median": statistics.median(values),
        "sample_variance": statistics.variance(values),
    }


def native_performance(summary):
    """Report the cache-on comparison separately from change/base A/B ratios."""
    pair = next((
        row for row in summary.get("comparisons", [])
        if row["lakespace"] == "iceberg_data_cache" and row["other"] == "starrocks_native"
    ), None)
    if pair is None:
        return None
    rows = pair["queries"]
    if len(rows) != len(QUERIES) or {r["query"] for r in rows} != set(QUERIES):
        return None
    ratios = {}
    for phase in ("warm_p50", "cold"):
        samples = {}
        for row in rows:
            ours = row[f"lakespace_{phase}_ms"]
            native = row[f"other_{phase}_ms"]
            if any(v is None or not math.isfinite(v) or v <= 0 for v in (ours, native)):
                return None
            samples[row["query"]] = native / ours
        ratios[phase] = {
            "native_over_lakespace": samples,
            "geomean": statistics.geometric_mean(samples.values()),
        }
    cold_total = sum(r["other_cold_ms"] for r in rows) / sum(r["lakespace_cold_ms"] for r in rows)
    return {
        **ratios,
        "cold_total_ratio": cold_total,
        "meets_target": ratios["warm_p50"]["geomean"] > 1.5
        and ratios["cold"]["geomean"] >= 1.0 and cold_total >= 1.0,
    }


def report(root):
    inputs = sorted(root.glob("tpch-*-gateway-trial-*"))
    if len(inputs) != 3:
        raise ValueError("expected three paired trials")
    ratios = {query: [] for query in QUERIES}
    trials = []
    identity = None
    not_comparable = set()
    for trial, path in enumerate(inputs, 1):
        commits = json.loads((path / "commits.json").read_text())
        env = json.loads((path / "environment.json").read_text())
        summary = json.loads((path / "summary.json").read_text())
        ab = json.loads((path / "ab.json").read_text())
        if commits["trial"] != str(trial) or commits["candidate"] != env["commit"]:
            raise ValueError(f"{path.name} has inconsistent provenance")
        if (
            summary["status"] != "pass"
            or not summary["result_cache_hits"]
            or any(hits != 0 for hits in summary["result_cache_hits"].values())
        ):
            raise ValueError(f"{path.name} failed correctness or used cached results")
        dataset = env["dataset"]
        if isinstance(ab.get("not_comparable"), str) and not ab.get("error"):
            # The base refused the engine database this change migrated.
            not_comparable.add(ab["not_comparable"])
            trials.append({"host": env["host"], "not_comparable": ab["not_comparable"]})
            continue
        if ab.get("error") or set(ab["queries"]) != set(QUERIES):
            raise ValueError(f"{path.name} lacks a complete paired result")
        current = {
            "base": commits["base"],
            "candidate": commits["candidate"],
            "ci_run": env["ci_run"],
            "queries_sha256": env["queries_sha256"],
            "rounds": ab["rounds"],
            "passes": ab["passes"],
            "dataset": {
                k: dataset[k]
                for k in ("benchmark", "generator", "scale_factor", "rows")
            },
        }
        if identity is not None and current != identity:
            raise ValueError(f"{path.name} uses different inputs")
        identity = current
        gm = ab["geomean_ratio"]
        if not math.isfinite(gm) or gm <= 0:
            raise ValueError(f"{path.name} invalid geometric mean")
        totals = {}
        for side in ("base", "change"):
            for query, result in ab["queries"].items():
                samples = result[f"{side}_ms"]
                if len(samples) != ab["rounds"] * ab["passes"] or not samples:
                    raise ValueError(f"{path.name} {query} missing samples")
                median = result[f"{side}_median_ms"]
                if not all(
                    math.isfinite(x) and x > 0 for x in samples
                ) or not math.isclose(
                    statistics.median(samples), median, abs_tol=0.100001
                ):
                    raise ValueError(f"{path.name} {query} invalid duration")
            totals[side] = sum(q[f"{side}_median_ms"] for q in ab["queries"].values())
        for query, result in ab["queries"].items():
            ratio = result["ratio"]
            if not math.isfinite(ratio) or ratio <= 0:
                raise ValueError(f"{path.name} {query} invalid ratio")
            ratios[query].append(ratio)
        trials.append(
            {
                "host": env["host"],
                "sum_of_medians_ms": totals,
                "native": native_performance(summary),
                "geomean_ratio": ab["geomean_ratio"],
            }
        )
    if not_comparable:
        if len(not_comparable) != 1 or len(trials) != len(inputs) or any(
            "not_comparable" not in t for t in trials
        ):
            raise ValueError("the paired trials disagree on whether the base is comparable")
        return {"not_comparable": not_comparable.pop(), "trials": trials}
    return {
        "inputs": identity,
        "sf5_trials_meeting_target": (
            sum(1 for trial in trials if trial["native"] and trial["native"]["meets_target"])
            if str(identity["dataset"]["scale_factor"]) in ("5", "5.0") else None
        ),
        "trials": trials,
        "geomean_ratio": distribution([t["geomean_ratio"] for t in trials]),
        "queries": {q: distribution(values) for q, values in ratios.items()},
        "slower_in_every_trial": [q for q, values in ratios.items() if min(values) > 1],
    }


if __name__ == "__main__":
    print(json.dumps(report(Path(sys.argv[1])), indent=2, allow_nan=False))
