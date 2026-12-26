"""Offline collector checks without Docker or a query engine."""

import hashlib
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tests.benchmark.engine import resources as r


class Resources(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.out = Path(directory.name)
        self.path = self.out / "resources-first.jsonl"
        (self.out / "raw_results.jsonl").write_bytes(b"")
        env = patch.dict(os.environ, LAKESPACE_TPCH_RESOURCES="1")
        env.start()
        self.addCleanup(env.stop)

    def rows(self):
        return [json.loads(line) for line in self.path.read_text().splitlines()]

    def test_boundaries_and_simultaneous_peak(self):
        state = {1: (91, 10, 7), 2: (92, 20, 2)}
        with (
            r.tpch(self.out, "first"),
            patch.object(r, "process", side_effect=lambda pid: state[pid]),
        ):
            with patch.object(r, "container_members", return_value=lambda: set(state)):
                r.register("sr", container="fixture")
            with r.attempt({"attempt": 0}, "sr"):
                state = {1: (91, 13, 1), 2: (92, 22, 9)}
            state = {1: (91, 80, 1), 2: (92, 22, 9)}
            with (
                self.assertRaisesRegex(RuntimeError, "refused"),
                r.attempt({"attempt": 1}, "sr"),
            ):
                raise RuntimeError("refused")
        cold, warm = self.rows()
        self.assertEqual(cold["cpu_seconds"], 5 / os.sysconf("SC_CLK_TCK"))
        self.assertEqual(cold["sampled_peak_rss_bytes"], 10 * os.sysconf("SC_PAGE_SIZE"))
        self.assertEqual(warm["cpu_seconds"], 0)
        self.assertEqual(warm["attempt"], 1)

    def test_partial_stale_and_missing(self):
        child = Mock(pid=7)
        child.poll.return_value = None
        with r.tpch(self.out, "first"), patch.object(r, "process", return_value=(1, 3, 4)) as read:
            r.register("gateway", child=child)
            for end in ((1, 2, 4), (2, 5, 4), PermissionError()):
                read.side_effect = [(1, 3, 4), end]
                with r.attempt({}, "gateway"):
                    pass
            read.side_effect = None
            read.return_value = (2, 5, 4)
            with r.attempt({}, "gateway"):
                pass
            with r.attempt({}, "unavailable"):
                pass
        self.assertEqual(len(self.rows()), 5)
        for row in self.rows():
            self.assertIsNone(row["cpu_seconds"])
            self.assertIsNone(row["sampled_peak_rss_bytes"])

    def test_membership_change(self):
        state = {1, 2}
        with r.tpch(self.out, "first"), patch.object(r, "process", return_value=(1, 3, 4)):
            with patch.object(r, "container_members", return_value=lambda: state.copy()):
                r.register("sr", container="fixture")
            with r.attempt({}, "sr"):
                state.remove(2)
        self.assertIsNone(self.rows()[0]["cpu_seconds"])

    def test_thread_errors(self):
        child = Mock(pid=7)
        child.poll.return_value = None
        with r.tpch(self.out, "first"), patch.object(r, "process", return_value=(1, 3, 4)):
            r.register("gateway", child=child)
            for method in ("start", "join"):
                with (
                    patch.object(r.threading.Thread, method, side_effect=RuntimeError),
                    self.assertRaisesRegex(ValueError, "query"),
                    r.attempt({}, "gateway"),
                ):
                    raise ValueError("query")
        self.assertEqual([row["cpu_seconds"] for row in self.rows()], [None, None])

    def test_output_failures(self):
        for method in ("open", "write", "flush", "close"):
            with patch.object(Path, "open") as opened:
                target = opened if method == "open" else getattr(opened.return_value, method)
                opened.return_value.write.side_effect = len
                target.side_effect = OSError
                with (
                    self.assertRaisesRegex(ValueError, "query"),
                    r.tpch(self.out, "first"),
                    r.attempt({}, "missing"),
                ):
                    raise ValueError("query")
                target.assert_called_once()

    def test_run_scope(self):
        with r.attempt({}, "gateway"):  # SSB without TPC-H entrypoint
            pass
        self.assertFalse(list(self.out.glob("resources-*")))
        with r.tpch(self.out, "first") as first, r.attempt({}, "gateway"):
            pass
        saved = self.path.read_bytes()
        self.assertTrue(first["complete"])
        self.assertEqual(first["bytes"], len(saved))
        self.assertEqual(first["raw_sha256"], hashlib.sha256(b"").hexdigest())
        with (
            patch.dict(os.environ, LAKESPACE_TPCH_RESOURCES="0"),
            r.tpch(self.out, "disabled") as disabled,
            r.attempt({}, "gateway"),
        ):
            self.assertIsNone(disabled)
        with (
            patch.object(Path, "open", side_effect=OSError),
            r.tpch(self.out, "failed") as failed,
            r.attempt({}, "gateway"),
        ):
            self.assertIsNone(failed)
        with r.tpch(self.out, "second") as second, r.attempt({"run": 2}, "gateway"):
            pass
        self.assertTrue(second["complete"])
        self.assertNotEqual(first["file"], second["file"])
        self.assertEqual(self.path.read_bytes(), saved)
        self.assertEqual(json.loads((self.out / second["file"]).read_text())["run"], 2)

    def test_partial_and_aborted(self):
        with patch.object(Path, "open") as opened:
            opened.return_value.write.return_value = 1
            with r.tpch(self.out, "short") as short, r.attempt({}, "missing"):
                pass
        self.assertFalse(short["complete"])
        with (
            self.assertRaises(ValueError),
            r.tpch(self.out, "failed") as failed,
        ):
            raise ValueError
        self.assertFalse(failed["complete"])

    def test_stat_excludes_child_time(self):
        fields = [0] * 22
        fields[11:15] = [7, 8, 100, 200]
        fields[19], fields[21] = 22, 11
        data = b"12 (x) y) " + " ".join(map(str, fields)).encode()
        with patch.object(Path, "read_bytes", return_value=data):
            self.assertEqual(r.process(12), (22, 15, 11))

    def test_docker_leaf_only(self):
        identity = "a" * 64
        with patch.object(r.subprocess, "check_output", return_value=f"{identity} 3".encode()):
            with patch.object(Path, "read_text", return_value="0::/"):
                self.assertFalse(r.container_members("fixture")())
            files = [f"0::/docker/{identity}", "nr_descendants 0", "3\n4\n4",
                     "nr_descendants 1", "nr_descendants 0", "4"]
            with patch.object(Path, "read_text", side_effect=files):
                members = r.container_members("fixture")
                self.assertEqual(members(), {3, 4})
                self.assertFalse(members())
                self.assertFalse(members())
