"""Independent SF1 warm=1 acceptance model. No paths or identity output."""

import hashlib
import json
import math
import os
import re
import stat
import sys
from pathlib import Path

from .socket_owner import REASONS

FAILURES = {f"{phase}.{code}" for phase in ("register", "start", "poll", "end")
            for code in REASONS}
PRIMARY = ("iceberg", "starrocks_native")
TRACKS = (*PRIMARY, "starrocks_iceberg", "parquet", "iceberg_data_cache",
          "iceberg_small_cache", "iceberg_data_disk")
REFERENCE = "duckdb_iceberg"


def require(value):
    if not value:
        raise ValueError("resource coverage unavailable")


def unique(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result)
        result[key] = value
    return result


def rows(data, tracks):
    require(0 < len(data) <= 16_000_000 and data.endswith(b"\n"))
    require(data.count(b"\n") == len(tracks) * 44)
    result = {}
    for line in data.splitlines():
        obj = json.loads(line, object_pairs_hook=unique)
        track, query, attempt = obj["track"], obj["query"], obj["attempt"]
        require(track in tracks and re.fullmatch(r"Q(?:[1-9]|1[0-9]|2[0-2])", query))
        require(type(attempt) is int and attempt in (0, 1))
        require(obj["cache"] == ("WARM" if attempt else "COLD_BEST_EFFORT"))
        require(isinstance(obj["source"], str) and obj["source"])
        key = track, query, attempt
        require(key not in result)
        result[key] = obj
    require(len(result) == len(tracks) * 44)
    return result


def numeric(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def sidecar_name(env):
    run = env["run_group"]
    require(re.fullmatch("[a-f0-9]{10}", run))
    name = f"resources-{run}.jsonl"
    manifest = env["resource_sidecar"]
    require(manifest["file"] == name and manifest["complete"] is True)
    return name


def validate(env, raw, side):
    """Checks internal consistency only. Verify artifact provenance separately."""
    run = env["run_group"]
    require(env["dataset"]["benchmark"] == "TPC-H" and numeric(env["dataset"]["scale_factor"])
            and env["dataset"]["scale_factor"] == 1)
    require(type(env["warm_passes"]) is int and env["warm_passes"] == 1 and env["ballista"] is None)
    m = env["resource_sidecar"]
    sidecar_name(env)
    require(type(m["bytes"]) is int and m["bytes"] == len(side))
    require(m["raw_sha256"] == hashlib.sha256(raw).hexdigest())
    require(m["sidecar_sha256"] == hashlib.sha256(side).hexdigest())
    hz, page = m["ticks_per_second"], m["page_bytes"]
    require(type(hz) is int and hz > 0 and type(page) is int and page > 0)
    require(m["interval_ms"] == 100)
    require(m["rss"] == "sampled_sum_shared_pages_may_repeat")
    require(m["cpu"] == "engine_including_background" and m["matched_caps_verified"] is False)
    results = rows(raw, (*TRACKS, REFERENCE))
    require(all(entry["correctness"] == "match" for entry in results.values()))
    sources = {"parquet": "tpch_src.tpch", "starrocks_native": "bench_native",
               "starrocks_iceberg": "bench_lake.tpch"}
    for (track, _, _attempt), row in results.items():
        require(row["source"] == sources.get(track, f"tpch_{run}.tpch"))
    samples = rows(side, TRACKS)
    coverage = {t: dict(short=0, long=0, endpoints=0, periodic=0, missing=0) for t in TRACKS}
    failures = {t: {} for t in TRACKS}
    warm = {track: [] for track in PRIMARY}
    for key, entry in samples.items():
        track = key[0]
        result = results[key]
        require(result["source"] == entry["source"] and result["correctness"] == "match")
        require(entry["scope"] == "engine_processes")
        ms, count = result["ms"], entry["samples"]
        require(numeric(ms) and type(count) is int and count >= 0)
        cpu, rss = entry["cpu_seconds"], entry["sampled_peak_rss_bytes"]
        summary = coverage[track]
        if cpu is None or rss is None:
            require(cpu is None and rss is None)
            code = entry.get("failure", "unspecified")
            require(code in FAILURES or "failure" not in entry)
            failures[track][code] = failures[track].get(code, 0) + 1
            summary["missing"] += 1
            continue
        require("failure" not in entry)
        docker = track.startswith("starrocks_")
        expected = "docker_endpoint_boundaries" if docker else "launched_child"
        require(entry["membership"] == expected)
        size = entry["member_count"]
        require(type(size) is int and (1 <= size <= 128 if docker else size == 1))
        require(count >= 2 and numeric(cpu) and type(rss) is int and rss > 0)
        require(rss % page == 0 and abs(cpu * hz - round(cpu * hz)) < 1e-6)
        summary["endpoints" if count == 2 else "periodic"] += 1
        if track in warm and key[2] == 1:
            warm[track].append((round(cpu * hz), rss, count))
        if ms < 100:
            summary["short"] += 1
        if ms >= 200 and count >= 3:
            summary["long"] += 1
    primary = {}
    for track, measurements in warm.items():
        complete = len(measurements) == 22 and not coverage[track]["missing"]
        primary[track] = {
            "endpoints": sum(count == 2 for _, _, count in measurements),
            "periodic": sum(count > 2 for _, _, count in measurements),
            "missing": 22 - len(measurements),
            "cpu_seconds_total": sum(m[0] for m in measurements) / hz if complete else None,
            "sampled_peak_rss_bytes_max": max(m[1] for m in measurements) if complete else None,
        }
    # Keep actual short durations separate from successfully attributed short queries.
    short_gate = {}
    for t in PRIMARY:
        short = sum(row["ms"] < 100 for (track, _, _), row in results.items() if track == t)
        short_gate[t] = {"attempts": short, "valid": coverage[t]["short"],
                         "exercised": short > 0, "passed": coverage[t]["short"] > 0}
    passed = all(not coverage[t]["missing"] and short_gate[t]["passed"]
                 and coverage[t]["long"] > 0 for t in PRIMARY)
    return {
        "failures": failures, "required_short": short_gate,
        "numeric_coverage": passed, "tracks": coverage, "primary_warm": primary,
        "ticks_per_second": hz, "page_bytes": page, "interval_ms": 100,
        "scope": "engine_processes", "matched_caps_verified": False,
        "rss": "sampled_sum_shared_pages_may_repeat", "cpu": "engine_including_background",
    }


def bounded(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and 0 < info.st_size <= limit)
        data = stream.read(limit + 1)
        require(len(data) == info.st_size)
        return data


def main(args):
    try:
        require(len(args) in (1, 2))
        root = Path(args[0])
        metadata = bounded(root / "environment.json", 1_000_000)
        env = json.loads(metadata, object_pairs_hook=unique)
        name = sidecar_name(env)
        raw = bounded(root / "raw_results.jsonl", 16_000_000)
        side = bounded(root / name, 16_000_000)
        summary = validate(env, raw, side)
        # Preserve verified inputs even if numeric attribution failed. Never glob the work dir.
        if len(args) == 2:
            output = Path(args[1])
            output.mkdir(mode=0o700)
            (output / "environment.json").write_bytes(metadata)
            (output / "raw_results.jsonl").write_bytes(raw)
            (output / name).write_bytes(side)
    except Exception:
        print('{"numeric_coverage": false, "invalid_artifact": true}')
        return 1
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["numeric_coverage"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
