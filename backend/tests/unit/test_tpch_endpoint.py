import hashlib
import json
import os
import platform
import socket
import sys
import tempfile
from io import StringIO
from pathlib import Path
from unittest import TestCase, skipUnless
from unittest.mock import Mock, patch

from tests.benchmark.engine import resources as r
from tests.benchmark.engine import socket_owner as o


class Endpoint(TestCase):
    def setUp(self):
        self.driver = Mock(VERSION_STRING="1.1.1")
        self.conn = self.driver.connect.return_value
        self.conn.open = self.conn.ssl = False
        self.conn.thread_id.return_value = 9
        self.conn.connect.side_effect = lambda **kw: setattr(self.conn, "open", True)
        self.options = dict(host="127.0.0.1", port=9030, user="", password="",
                            read_timeout=3600, autocommit=True)
        self.enterContext(patch.object(o, "version", return_value="1.1.1"))

    def test_off(self):
        self.assertIs(r.connect(self.driver, **self.options), self.conn)
        self.driver.connect.assert_called_once_with(**self.options)

    def test_other_launch(self):
        with patch.object(r.subprocess, "check_output", return_value=b"a" * 64 + b" 1"):
            self.assertEqual(r.container_members("mock", "b" * 64)(), set())

    def test_driver(self):
        with (
            patch.object(socket, "create_connection") as dial,
            patch.object(o, "identity", return_value=(1, 2, 3)),
        ):
            owned = o.Owned(self.driver, self.options)
            self.conn.connect.assert_called_once_with(sock=dial.return_value)
            self.assertIs(owned.verified_socket(), dial.return_value)
            self.conn.thread_id.return_value = 10
            with self.assertRaises(ValueError):
                owned.verified_socket()
            owned.close()
            dial.return_value.close.assert_called_once()
            self.conn.ping.assert_not_called()

    def test_failures(self):
        with patch.object(socket, "create_connection") as dial:
            with self.assertRaises(ValueError):
                o.Owned(self.driver, self.options | {"ssl": {}})
            self.driver.VERSION_STRING = "other"
            with self.assertRaises(ValueError):
                o.Owned(self.driver, self.options)
            dial.assert_not_called()
            self.driver.VERSION_STRING = "1.1.1"
            self.conn.connect.side_effect = ValueError
            with self.assertRaises(ValueError):
                o.Owned(self.driver, self.options)
            dial.return_value.close.assert_called_once()

    def test_mapped_and_ambiguous(self):
        sock = Mock(family=socket.AF_INET)
        sock.getsockname.return_value = ("127.0.0.1", 50000)
        sock.getpeername.return_value = ("127.0.0.1", 9030)
        a, b = (o.encoded(addr, False) for addr in (sock.getsockname(), sock.getpeername()))
        client = f"0: {a} {b} 01 - - - - - 10"
        server = f"1: {b} {a} 01 - - - - - 11"
        mapped = server.replace("0100007F", "0000000000000000FFFF00000100007F")
        for rows, valid in (([mapped], True), ([mapped, mapped], False), ([], False),
                            ([mapped.replace("C350", "C351")], False)):
            with (
                patch.object(Path, "open", side_effect=[
                    StringIO("inode\n" + client), StringIO("inode\n" + "\n".join(rows))]),
                patch.object(os, "fstat", return_value=Mock(st_ino=10)),
            ):
                if valid:
                    self.assertEqual(o.server_inode(sock, float("inf")), 11)
                else:
                    with self.assertRaises(ValueError):
                        o.server_inode(sock, float("inf"))

    @skipUnless(sys.platform == "linux" and platform.machine() == "x86_64", "Linux x86-64")
    def test_self_owned_loopback(self):
        with (
            socket.socket() as listener,
            tempfile.TemporaryDirectory() as tmp,
            patch.dict(os.environ, LAKESPACE_TPCH_RESOURCES="1"),
        ):
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            listener.settimeout(1)
            self.options["port"] = listener.getsockname()[1]
            out = Path(tmp)
            (out / "raw_results.jsonl").write_bytes(b"")
            with r.tpch(out, "test") as manifest:
                owned = r.connect(self.driver, **self.options)
                self.addCleanup(owned.close)
                with listener.accept()[0] as server:
                    client = owned.verified_socket()
                    pid = os.getpid()
                    self.assertEqual(o.owner(client, {pid})[2], os.fstat(server.fileno()).st_ino)
                    with self.assertRaises(ValueError):
                        o.owner(client, set())
                    with patch.object(os, "readlink", side_effect=PermissionError):
                        self.assertFalse(o.binding(owned, lambda: {pid})())
                    with patch.object(os.path, "samestat", return_value=False):
                        self.assertFalse(o.binding(owned, lambda: {pid})())
                    self.assertFalse(o.binding(owned, Mock(side_effect=[{pid}, set()]))())
                    with server.dup(), self.assertRaises(ValueError):
                        o.owner(client, {pid})
                    with patch.object(r, "container_members", return_value=lambda: {pid}):
                        r.register("starrocks", container="mock", launched=b"a" * 64,
                                   connection=owned)
                    with r.attempt({}, "starrocks"):
                        pass
                    with r.attempt({}, "starrocks"):
                        self.conn.thread_id.return_value = 11
                    self.conn.thread_id.return_value = 9
                    with r.attempt({}, "starrocks"):
                        pass
            data = (out / manifest["file"]).read_bytes()
            self.assertEqual(manifest["sidecar_sha256"], hashlib.sha256(data).hexdigest())
            good, stale, retry = map(json.loads, data.splitlines())
            self.assertEqual(good["membership"], "docker_endpoint_boundaries")
            self.assertEqual(good["member_count"], 1)
            for record in (stale, retry):
                self.assertIsNone(record["cpu_seconds"])
                self.assertIsNone(record["sampled_peak_rss_bytes"])
