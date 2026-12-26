"""Offline fault injection. All transports, processes and Docker are test doubles."""

import json
import os
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from tests.benchmark.engine import resources as r
from tests.benchmark.engine import socket_owner as o
from tests.unit import test_resource_acceptance as acceptance


class Diagnostics(TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, LAKESPACE_TPCH_RESOURCES="1"))
        self.conn = Mock(spec=o.Owned)

    def attempts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "raw_results.jsonl").write_bytes(b"")
            with r.tpch(root, "test") as manifest:
                r.register("starrocks", container="private", launched=b"a" * 64,
                           connection=self.conn)
                for _ in range(2):
                    with r.attempt({}, "starrocks"):
                        pass
            self.assertTrue(manifest["complete"])
            text = (root / manifest["file"]).read_text()
            self.assertNotIn("private", text)
            return list(map(json.loads, text.splitlines()))

    def missing(self, expected):
        for row in self.attempts():
            self.assertEqual(row["failure"], expected)
            self.assertIsNone(row["cpu_seconds"])
            self.assertIsNone(row["sampled_peak_rss_bytes"])
            self.assertNotIn("membership", row)

    def cohort(self):
        self.enterContext(patch.object(r, "container_members", return_value=lambda: {7}))
        return self.enterContext(patch.object(r, "process", return_value=(1, 3, 4)))

    def test_launch_and_inspection(self):
        with patch.object(r.subprocess, "check_output", return_value=b"b" * 64 + b" 7"):
            self.missing("register.launch")
        with patch.object(r.subprocess, "check_output", side_effect=OSError("private")):
            self.missing("register.inspect")

    def test_cgroup(self):
        with patch.object(r.subprocess, "check_output", return_value=b"a" * 64 + b" 7"):
            with patch.object(Path, "read_text", return_value="invalid"):
                with self.assertRaises(o.Failure) as f:
                    r.container_members("private", "a" * 64, strict=True)
                self.assertEqual(f.exception.reason, "cgroup_parse")
            with (
                patch.object(Path, "read_text", side_effect=["0::/docker/" + "a" * 64,
                                                            "nr_descendants 1"]),
                patch.object(Path, "stat"),
            ):
                with self.assertRaises(o.Failure) as f:
                    r.container_members("private", "a" * 64, strict=True)()
                self.assertEqual(f.exception.reason, "cgroup_leaf")

    def test_first_failure(self):
        read = self.cohort()
        read.side_effect = [(1, 3, 4), (2, 3, 4)]
        self.missing("register.member_generation")
        read.side_effect = PermissionError("private")
        self.missing("register.process_read")

    def test_ns_and_fd(self):
        self.cohort()
        # Replace the owner module's os reference only. No /proc reads.
        with patch.object(o, "server_inode", return_value=55), patch.object(o, "os") as os_mock:
            os_mock.stat.side_effect = PermissionError("private")
            self.missing("register.namespace_permission")
            os_mock.stat.side_effect = None
            os_mock.scandir.side_effect = PermissionError("private")
            self.missing("register.fd_permission")
            os_mock.scandir.side_effect = None
            entries = os_mock.scandir.return_value.__enter__
            entries.return_value = []
            self.missing("register.fd_missing")
            entry = Mock()
            entry.name = "5"
            entries.return_value = [entry, entry]
            os_mock.readlink.return_value = "socket:[55]"
            self.missing("register.fd_ambiguous")
            with patch.object(o, "monotonic", side_effect=[0, 1]):
                self.missing("register.deadline")

    def test_boundary_and_latch(self):
        self.cohort()
        a = (7, 4, 55)
        for ok, phase in ((1, "start"), (2, "end")):
            with patch.object(o, "owner", side_effect=[a] * ok + [(7, 5, 55)]) as check:
                self.missing(phase + ".fd_changed")
                self.assertEqual(check.call_count, ok + 1)
        with patch.object(o, "owner", side_effect=OSError("private")):
            self.missing("register.tuple_read")
        self.conn.verified_socket.side_effect = o.Failure("identity")
        self.missing("register.identity")

    def test_success(self):
        self.cohort()
        with patch.object(o, "owner", return_value=(7, 4, 55)):
            for row in self.attempts():
                self.assertNotIn("failure", row)
                self.assertEqual(row["cpu_seconds"], 0)
                self.assertGreater(row["sampled_peak_rss_bytes"], 0)

    def test_summary_rejects_untrusted_codes(self):
        c = acceptance.Coverage()
        c.setUp()
        c.side[0]["failure"] = "register.fd_permission"
        with self.assertRaises(ValueError):
            c.check()
        c.side[0].update(cpu_seconds=None, sampled_peak_rss_bytes=None)
        report = c.check()
        self.assertFalse(report["numeric_coverage"])
        self.assertEqual(report["failures"]["iceberg"], {"register.fd_permission": 1})
        c.side[0]["failure"] = "register.private"
        with self.assertRaises(ValueError):
            c.check()

    def test_zero_short_stays_failed(self):
        c = acceptance.Coverage()
        c.setUp()
        for row in c.raw:
            if row["track"] == "iceberg":
                row["ms"] = 200
        for row in c.side:
            if row["track"] in ("starrocks_native", "starrocks_iceberg"):
                row.update(cpu_seconds=None, sampled_peak_rss_bytes=None,
                           failure="register.namespace_permission")
        report = c.check()
        self.assertFalse(report["numeric_coverage"])
        self.assertEqual(report["required_short"]["iceberg"], {
            "attempts": 0, "valid": 0, "exercised": False, "passed": False,
        })
        self.assertEqual(report["required_short"]["starrocks_native"], {
            "attempts": 2, "valid": 0, "exercised": True, "passed": False,
        })
        for track in ("starrocks_native", "starrocks_iceberg"):
            self.assertEqual(report["failures"][track], {"register.namespace_permission": 44})
        self.assertIsNone(report["primary_warm"]["starrocks_native"]["cpu_seconds_total"])
