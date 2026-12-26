"""Offline boundary tests. No Docker daemon or external sockets."""

import io
import json
import os
import subprocess
from contextlib import ExitStack, nullcontext, redirect_stdout
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock, patch

from tests.benchmark import engine
from tests.benchmark.engine import resources, starrocks_smoke
from tests.benchmark.engine import starrocks_capability as c

LAUNCH = "a" * 64
INFO = f"{LAUNCH} true true true".encode()


class Capability(TestCase):
    def setUp(self) -> None:
        stack = self.enterContext(ExitStack())
        self.info = stack.enter_context(patch.object(subprocess, "check_output", return_value=INFO))
        self.run = stack.enter_context(patch.object(subprocess, "run"))
        self.run.return_value.returncode = 40
        self.mapping = stack.enter_context(patch.object(c, "_mapping", return_value={"1": 22}))
        self.inode = stack.enter_context(patch.object(c, "server_inode", return_value=44))
        self.conn = Mock()
        self.cohort = Mock(return_value={101})

    def probe(self) -> str:
        return c.diagnose(self.conn, LAUNCH, self.cohort, "pinned")

    def test_exact_launch(self) -> None:
        for token in (LAUNCH, "true"):
            self.info.return_value = INFO.replace(token.encode(), b"other")
            self.assertEqual(self.probe(), "inspect")
        self.run.assert_not_called()

    def test_direct_exec(self) -> None:
        self.assertEqual(self.probe(), "owner_visible")
        argv = self.run.call_args.args[0]
        self.assertEqual(argv[:-1], ["docker", "exec", "-i", LAUNCH, "/usr/bin/python3",
                                     "-I", "-S", "-B", "-c"])
        compile(argv[-1], "<probe>", "exec")
        self.assertEqual(self.cohort.call_count, 2)
        self.assertIs(self.run.call_args.kwargs["stdout"], subprocess.DEVNULL)
        self.assertIs(self.run.call_args.kwargs["stderr"], subprocess.DEVNULL)

    def test_timeout(self) -> None:
        self.run.side_effect = subprocess.TimeoutExpired("private", 6)
        self.assertEqual(self.probe(), "timeout")

    def test_unavailable(self) -> None:
        for code in (126, 127):
            self.run.return_value.returncode = code
            self.assertEqual(self.probe(), "interpreter_unavailable")
        self.run.return_value.returncode = 1
        self.assertEqual(self.probe(), "exec_failed")

    def test_changed(self) -> None:
        for changed in ({"1": 23}, {"1": 22, "2": 33}):
            self.mapping.side_effect = [{"1": 22}, changed]
            self.assertEqual(self.probe(), "changed_cohort")

    def test_reconnect(self) -> None:
        self.conn.verified_socket.side_effect = [object(), object()]
        self.assertEqual(self.probe(), "changed_client")

    def test_changed_inode(self) -> None:
        self.inode.side_effect = [44, 55]
        self.assertEqual(self.probe(), "changed_client")


class Helper(TestCase):
    def probe(self, matches: int, start: int = 22, *,
              scans: tuple[tuple[int, ...] | None, ...] = ((1, 2), (1, 2))) -> int:
        ns = os.stat("/proc/self/ns/net")
        data = json.dumps([[ns.st_dev, ns.st_ino], 44, {"1": start}]).encode()
        snapshots = iter(scans)

        def scan(path: str) -> nullcontext:
            if path != "/proc":
                return nullcontext(fds)
            tasks = next(snapshots)
            if tasks is None:
                raise PermissionError
            return nullcontext([SimpleNamespace(name=str(task)) for task in tasks])

        fds = [SimpleNamespace(path="mock") for _ in range(matches)]
        stat = b"1 (name) S " + b"0 " * 18 + b"22"
        with ExitStack() as s:
            s.enter_context(patch("signal.alarm"))
            s.enter_context(patch("sys.stdin", SimpleNamespace(buffer=io.BytesIO(data))))
            s.enter_context(patch("os.stat", return_value=ns))
            s.enter_context(patch("os.getpid", return_value=2))
            s.enter_context(patch("builtins.open", side_effect=lambda *_: io.BytesIO(stat)))
            s.enter_context(patch("os.scandir", side_effect=scan))
            link = s.enter_context(patch("os.readlink", return_value="socket:[44]"))
            if matches < 0:
                fds.append(SimpleNamespace(path="mock"))
                link.side_effect = PermissionError
            return c._helper()

    def test_cohort_diagnostics(self) -> None:
        cases = {
            "permission": (None,),
            "limit": (tuple(range(1, 131)),),
            "extra": ((1, 2, 3),),
            "missing": ((2,),),
            "both": ((2, 3),),
            "changed": ((1, 2), (1, 2, 3)),
        }
        for reason, scans in cases.items():
            with self.subTest(reason=reason):
                self.assertEqual(c.STATUS[self.probe(1, scans=scans)], "helper_cohort_" + reason)

    def test_generation_and_owner(self) -> None:
        self.assertEqual(self.probe(1), 40)
        self.assertEqual(self.probe(1, start=23), 43)
        self.assertEqual(self.probe(-1), 44)
        self.assertEqual(self.probe(0), 46)
        self.assertEqual(self.probe(2), 47)


class Integration(TestCase):
    def test_probe_cannot_credit_attempt(self) -> None:
        conn = Mock(spec=resources.Owned)
        cursor = Mock()
        cursor.fetchall.return_value = ((1,),)
        conn.cursor.side_effect = lambda: nullcontext(cursor)

        def launch(*_: object) -> nullcontext:
            resources.register("starrocks", container="fixture", launched=LAUNCH.encode(),
                               connection=conn)
            return nullcontext(conn)

        gateway = SimpleNamespace(configure_starrocks_smoke=Mock(), starrocks=launch)
        with ExitStack() as stack:
            stack.enter_context(patch.dict(os.environ, LAKESPACE_TPCH_RESOURCES="1",
                                          LAKESPACE_STARROCKS_CAPABILITY="1"))
            stack.enter_context(patch.object(engine, "tpch_gateway", gateway, create=True))
            stack.enter_context(patch.object(resources, "container_members",
                                             return_value=lambda: {101}))
            stack.enter_context(patch.object(resources, "process", return_value=(22, 0, 1)))
            stack.enter_context(patch("tests.benchmark.engine.socket_owner.owner",
                                      side_effect=resources.Failure("namespace_permission")))
            probe = stack.enter_context(patch.object(c, "diagnose", return_value="owner_visible"))
            output = stack.enter_context(redirect_stdout(io.StringIO()))
            self.assertEqual(starrocks_smoke.main(), 1)
            gateway.configure_starrocks_smoke.assert_called_once_with(conn)
            probe.assert_called_once()
            self.assertEqual(json.loads(output.getvalue()), {
                "category": "register.namespace_permission", "samples": 0,
                "cpu_seconds": None, "sampled_peak_rss_bytes": None,
                "capability_only": "owner_visible",
            })


class Mapping(TestCase):
    def test_pid_namespace(self) -> None:
        with patch.object(c, "process", return_value=(22, 1, 1)), patch.object(
            c.Path, "open"
        ) as status:
            status.return_value = io.BytesIO(b"NSpid:\t101\t1\n")
            self.assertEqual(c._mapping({101}), {"1": 22})
            for line in (b"NSpid: 101", b"NSpid: 102 1", b"NSpid: 101 2 1", b"NSpid: 101 3"):
                status.return_value = io.BytesIO(line)
                with self.assertRaises(ValueError):
                    c._mapping({101})
