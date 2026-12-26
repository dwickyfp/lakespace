"""One CI-only StarRocks endpoint check, separate from TPC-H acceptance."""

import hashlib
import json
import math
import os
import tempfile
from pathlib import Path

from . import resources
from .resource_acceptance import FAILURES, bounded, unique

IMAGE = (
    "starrocks/allin1-ubuntu@sha256:"
    "2c7afcae44e549b9e79655984f39fef23107645dc18ed2b81636eeb0a5027984"
)
LABEL = {"track": "starrocks_smoke", "attempt": 0}
SIDECAR = "resources-smoke.jsonl"


def missing(category: str) -> dict[str, object]:
    return {"category": category, "cpu_seconds": None, "sampled_peak_rss_bytes": None}


def coverage(manifest: dict[str, object], raw: bytes, data: bytes) -> dict[str, object]:
    """Only echo known codes. Never credit a partial or contradictory measurement."""
    invalid = missing("invalid_evidence")
    if (
        manifest.get("complete") is not True
        or manifest.get("file") != SIDECAR
        or not 0 < len(data) <= 4096
        or manifest.get("bytes") != len(data)
        or manifest.get("raw_sha256") != hashlib.sha256(raw).hexdigest()
        or manifest.get("sidecar_sha256") != hashlib.sha256(data).hexdigest()
    ):
        return invalid
    try:
        row = json.loads(data, object_pairs_hook=unique)
    except (ValueError, RecursionError):
        return invalid
    if not isinstance(row, dict) or row.get("scope") != "engine_processes":
        return invalid
    if any(row.get(k) != v or type(row[k]) is not type(v) for k, v in LABEL.items()):
        return invalid
    samples = row.get("samples")
    if type(samples) is not int or not 0 <= samples <= 100_000:
        return invalid
    if "cpu_seconds" not in row or "sampled_peak_rss_bytes" not in row:
        return invalid
    cpu, rss = row["cpu_seconds"], row["sampled_peak_rss_bytes"]
    if cpu is None and rss is None:
        if "membership" in row or "member_count" in row:
            return invalid
        reason = row.get("failure")
        code = reason if isinstance(reason, str) and reason in FAILURES else "unverified"
        return {**missing(code), "samples": samples}
    members = row.get("member_count")
    if (
        "failure" in row
        or row.get("membership") != "docker_endpoint_boundaries"
        or type(members) is not int or not 1 <= members <= 128
        or samples < 2
        or type(cpu) is not float or not math.isfinite(cpu) or cpu < 0
        or type(rss) is not int or not 0 < rss < 2**63
    ):
        return invalid
    return {
        "category": "verified", "samples": samples, "members": members,
        "cpu_seconds": cpu, "sampled_peak_rss_bytes": rss,
    }


def main() -> int:
    capability = None
    phase = "dependencies"
    try:
        from . import tpch_gateway

        phase = "collector"
        with tempfile.TemporaryDirectory() as directory:
            out = Path(directory)
            with resources.tpch(out, "smoke") as manifest:
                if manifest is None:
                    raise RuntimeError
                phase = "startup"
                with tpch_gateway.starrocks(IMAGE, out, []) as connection:
                    phase = "connection"
                    if not isinstance(connection, resources.Owned):
                        raise RuntimeError
                    phase = "session"
                    tpch_gateway.configure_starrocks_smoke(connection)
                    phase = "query"
                    with resources.attempt(LABEL, "starrocks"), connection.cursor() as cursor:
                        cursor.execute("SELECT 1")
                        rows = cursor.fetchall()
                        if rows != ((1,),) or type(rows[0][0]) is not int:
                            raise RuntimeError
                    if os.getenv("LAKESPACE_STARROCKS_CAPABILITY") == "1":
                        from .starrocks_capability import diagnose

                        run = resources._active.get()
                        if run and run.probe:
                            capability = diagnose(connection, *run.probe, IMAGE)
                    phase = "cleanup"
                phase = "sidecar"
                raw = (json.dumps(LABEL) + "\n").encode()
                (out / "raw_results.jsonl").write_bytes(raw)
            result = coverage(manifest, raw, bounded(out / SIDECAR, 4096))
    except Exception:
        result = missing(phase)
    if capability is not None:
        result["capability_only"] = capability
    print(json.dumps(result, allow_nan=False))
    return int(result["category"] != "verified")


if __name__ == "__main__":
    raise SystemExit(main())
