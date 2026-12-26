import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path
from unittest import TestCase

from tests.benchmark.engine.resource_acceptance import REFERENCE, TRACKS, validate


class Coverage(TestCase):
    def setUp(self):
        self.raw, self.side = [], []
        for t in (*TRACKS, REFERENCE):
            for q in range(1, 23):
                for a in (0, 1):
                    sources = {"starrocks_native": "bench_native", "parquet": "tpch_src.tpch",
                               "starrocks_iceberg": "bench_lake.tpch"}
                    source = sources.get(t, "tpch_0123456789.tpch")
                    label = dict(track=t, source=source, query=f"Q{q}", attempt=a,
                                 cache="WARM" if a else "COLD_BEST_EFFORT")
                    self.raw.append(dict(label, correctness="match", ms=10 if q == 1 else 250))
                    if t != REFERENCE:
                        self.side.append(dict(label, scope="engine_processes", cpu_seconds=0,
                                              membership=("docker_endpoint_boundaries"
                                                          if t.startswith("starrocks_")
                                                          else "launched_child"),
                                              member_count=1, samples=2 if q == 1 else 3,
                                              sampled_peak_rss_bytes=4096))

    def fixture(self, **changes):
        raw, side = [b"".join((json.dumps(x)+"\n").encode() for x in seq)
                     for seq in (self.raw, self.side)]
        m = dict(file="resources-0123456789.jsonl", complete=True, bytes=len(side),
                 raw_sha256=hashlib.sha256(raw).hexdigest(),
                 sidecar_sha256=hashlib.sha256(side).hexdigest(),
                 rss="sampled_sum_shared_pages_may_repeat",
                 cpu="engine_including_background", matched_caps_verified=False,
                 ticks_per_second=100, page_bytes=4096, interval_ms=100)
        m.update(changes)
        env = dict(run_group="0123456789", resource_sidecar=m, warm_passes=1,
                   dataset=dict(benchmark="TPC-H", scale_factor=1), ballista=None)
        return env, raw, side

    def check(self, **changes):
        return validate(*self.fixture(**changes))

    def test_cli(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env, raw, side = self.fixture()
            manifest = root / "environment.json"
            path = root / env["resource_sidecar"]["file"]
            path.write_bytes(side)
            (root / "raw_results.jsonl").write_bytes(raw)

            def invoke(success, *extra):
                manifest.write_text(json.dumps(env))
                result = subprocess.run(
                    [sys.executable, "-m", "tests.benchmark.engine.resource_acceptance",
                     directory, *extra],
                    cwd=Path(__file__).resolve().parents[2], capture_output=True, text=True,
                    timeout=10, check=False,
                )
                self.assertEqual(result.returncode, 0 if success else 1)
                self.assertEqual(result.stderr, "")
                self.assertNotIn(directory, result.stdout)
                self.assertNotIn("0123456789", result.stdout)
                report = json.loads(result.stdout)
                self.assertIs(report["numeric_coverage"], success)
                return report

            self.assertEqual(invoke(True)["tracks"]["starrocks_native"]["endpoints"], 2)
            self.side[0].update(cpu_seconds=None, sampled_peak_rss_bytes=None)
            env, _, side = self.fixture()
            path.write_bytes(side)
            evidence = root / "verified"
            (root / "setup.log").write_text("excluded")
            (root / "resources-other.jsonl").write_bytes(side)
            self.assertEqual(invoke(False, evidence)["tracks"]["iceberg"]["missing"], 1)
            self.assertEqual({p.name for p in evidence.iterdir()},
                             {"environment.json", "raw_results.jsonl", path.name})
            for item in evidence.iterdir():
                self.assertEqual(item.read_bytes(), (root / item.name).read_bytes())
            path.write_bytes(b"x" + side[1:])
            self.assertTrue(invoke(False, root / "invalid")["invalid_artifact"])
            self.assertFalse((root / "invalid").exists())
            path.unlink()
            path.symlink_to(root / "raw_results.jsonl")
            self.assertTrue(invoke(False)["invalid_artifact"])
            env["resource_sidecar"]["file"] = "../other"
            self.assertTrue(invoke(False)["invalid_artifact"])
            env["resource_sidecar"] = None
            self.assertTrue(invoke(False)["invalid_artifact"])

    def test_wrong_source_on_both_sides(self):
        self.raw[0]["source"] = self.side[0]["source"] = "wrong"
        with self.assertRaises(ValueError):
            self.check()

    def test_warm_totals(self):
        for entry in self.side:
            if entry["attempt"] == 0:
                entry.update(cpu_seconds=99, sampled_peak_rss_bytes=65536)
            elif entry["track"] == "iceberg":
                entry.update(cpu_seconds=0.03, sampled_peak_rss_bytes=8192)
        self.side[1]["sampled_peak_rss_bytes"] = 16384
        report = self.check()["primary_warm"]
        self.assertEqual(report["iceberg"], {
            "endpoints": 1, "periodic": 21, "missing": 0,
            "cpu_seconds_total": 0.66, "sampled_peak_rss_bytes_max": 16384,
        })
        self.assertEqual(report["starrocks_native"]["cpu_seconds_total"], 0)
        self.side[1].update(cpu_seconds=None, sampled_peak_rss_bytes=None)
        missing = self.check()["primary_warm"]["iceberg"]
        self.assertEqual(missing["missing"], 1)
        self.assertIsNone(missing["cpu_seconds_total"])
        self.assertIsNone(missing["sampled_peak_rss_bytes_max"])

    def test_zero_cpu(self):
        self.assertTrue(self.check()["numeric_coverage"])

    def test_manifest(self):
        for name, value in (("file","old"), ("complete",False), ("bytes",1),
                            ("sidecar_sha256","wrong"), ("raw_sha256","wrong"),
                            ("ticks_per_second",0), ("page_bytes",0)):
            with self.assertRaises(ValueError):
                self.check(**{name:value})

    def test_bad_row(self):
        for name, value in (("membership","unknown"), ("scope","all"), ("source","other"),
                            ("cpu_seconds",-1),
                            ("cpu_seconds",float("nan")), ("cpu_seconds",True),
                            ("sampled_peak_rss_bytes",0), ("sampled_peak_rss_bytes",1),
                            ("samples",1), ("cpu_seconds",None), ("cache","other")):
            original = self.side[0].copy()
            with self.assertRaises(ValueError):
                self.side[0][name] = value
                self.check()
            self.side[0] = original

    def test_missing(self):
        self.side[0].update(cpu_seconds=None, sampled_peak_rss_bytes=None)
        result = self.check()
        self.assertFalse(result["numeric_coverage"])
        self.assertEqual(result["tracks"]["iceberg"]["missing"], 1)

    def test_endpoints(self):
        for entry in self.side:
            entry["samples"] = 2
        self.assertFalse(self.check()["numeric_coverage"])

    def test_duplicate_or_missing(self):
        for seq in (self.raw, self.side):
            saved = seq.pop()
            with self.assertRaises(ValueError):
                self.check()
            seq.append(seq[0])
            with self.assertRaises(ValueError):
                self.check()
            seq[-1] = saved

    def test_mismatch(self):
        self.raw[0]["correctness"] = "error"
        with self.assertRaises(ValueError):
            self.check()
