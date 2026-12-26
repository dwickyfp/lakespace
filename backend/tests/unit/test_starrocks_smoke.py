"""Offline evidence controls for the isolated StarRocks smoke."""

import hashlib
import json
import os
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from tests.benchmark.engine import resources
from tests.benchmark.engine.starrocks_smoke import LABEL, SIDECAR, coverage, missing

RAW = (json.dumps(LABEL) + "\n").encode()
BASE = {**LABEL, "scope": "engine_processes", "samples": 2}
GOOD = dict(BASE, membership="docker_endpoint_boundaries", member_count=3,
            cpu_seconds=0.0, sampled_peak_rss_bytes=4096)
NULL = dict(BASE, cpu_seconds=None, sampled_peak_rss_bytes=None)


def check(data: bytes, **changes: object) -> dict[str, object]:
    manifest: dict[str, object] = {
        "complete": True, "file": SIDECAR, "bytes": len(data),
        "raw_sha256": hashlib.sha256(RAW).hexdigest(),
        "sidecar_sha256": hashlib.sha256(data).hexdigest(),
    }
    manifest.update(changes)
    return coverage(manifest, RAW, data)


class Smoke(TestCase):
    def test_real_missing_registration(self) -> None:
        with tempfile.TemporaryDirectory() as directory, patch.dict(
            os.environ, LAKESPACE_TPCH_RESOURCES="1"
        ):
            out = Path(directory)
            with resources.tpch(out, "smoke") as manifest:
                with resources.attempt(LABEL, "starrocks"):
                    pass
                (out / "raw_results.jsonl").write_bytes(RAW)
            if manifest is None:
                self.fail("collector disabled")
            result = coverage(manifest, RAW, (out / SIDECAR).read_bytes())
            self.assertEqual(result, dict(missing("start.registry"), samples=0))

    def test_categories(self) -> None:
        for reason in ("register.fd_permission", "start.session", "poll.counter", "end.worker"):
            self.assertEqual(check(json.dumps(dict(NULL, failure=reason)).encode()),
                             dict(missing(reason), samples=2))
        for row in (NULL, dict(NULL, failure="private"), dict(NULL, failure=["verified"])):
            self.assertEqual(check(json.dumps(row).encode()),
                             dict(missing("unverified"), samples=2))

    def test_strict_numbers(self) -> None:
        self.assertEqual(check(json.dumps(GOOD).encode())["category"], "verified")
        for k, v in (("samples", True), ("samples", 1), ("member_count", 0),
                     ("membership", "launched_child"), ("cpu_seconds", float("nan")),
                     ("cpu_seconds", None), ("sampled_peak_rss_bytes", None),
                     ("failure", "end.worker"), ("failure", "verified")):
            self.assertEqual(check(json.dumps({**GOOD, k: v}).encode()),
                             missing("invalid_evidence"))
        for k in ("samples", "cpu_seconds", "sampled_peak_rss_bytes"):
            self.assertEqual(check(json.dumps({i: v for i, v in NULL.items() if i != k}).encode()),
                             missing("invalid_evidence"))

    def test_integrity(self) -> None:
        data = json.dumps(GOOD).encode()
        for k, v in (("bytes", 0), ("file", "other"), ("complete", False),
                     ("raw_sha256", "bad"), ("sidecar_sha256", "bad")):
            self.assertEqual(check(data, **{k: v}), missing("invalid_evidence"))
        for bad in (data + data, b"{", b"null", b'{"a":0,"a":1}', data + b" " * 4096):
            self.assertEqual(check(bad), missing("invalid_evidence"))
