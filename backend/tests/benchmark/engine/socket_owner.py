"""Linux x86-64 only. Keep transport and cohort evidence inside this benchmark."""

from __future__ import annotations

import os
import platform
import socket
import sys
from collections.abc import Callable
from contextlib import suppress
from importlib.metadata import version
from pathlib import Path
from time import monotonic
from typing import Any

# Only fixed codes reach the sidecar. Never stringify exceptions or system values.
REASONS = frozenset({
    "cgroup_generation",
    "cgroup_leaf",
    "cgroup_parse",
    "cgroup_read",
    "client_inode",
    "cohort",
    "counter",
    "deadline",
    "fd_ambiguous",
    "fd_changed",
    "fd_missing",
    "fd_permission",
    "fd_read",
    "identity",
    "inspect",
    "internal",
    "launch",
    "limit",
    "member_generation",
    "namespace_mismatch",
    "namespace_permission",
    "namespace_read",
    "process_read",
    "registry",
    "reverse_inode",
    "session",
    "tuple_ambiguous",
    "tuple_invalid",
    "tuple_read",
    "worker",
})


class Failure(ValueError):
    def __init__(self, reason: str):
        super().__init__("unverified engine endpoint")
        self.reason = reason if reason in REASONS else "internal"


def reason(exc: Exception, fallback: str) -> str:
    return exc.reason if isinstance(exc, Failure) else fallback


def require(ok: bool, code: str = "internal") -> None:
    if not ok:
        raise Failure(code)


def identity(sock: socket.socket) -> tuple[int, int, int]:
    require(sys.platform == "linux" and platform.machine() == "x86_64")
    fd = sock.fileno()
    # Linux x86-64 SO_COOKIE. Some Python versions omit the constant.
    cookie = sock.getsockopt(socket.SOL_SOCKET, getattr(socket, "SO_COOKIE", 57), 8)
    require(len(cookie) == 8 and any(cookie))
    return fd, os.fstat(fd).st_ino, int.from_bytes(cookie, "little")


class Owned:
    """Only expose the cursor and close operations used by this harness."""

    def __init__(self, driver: Any, options: dict[str, Any]):
        require(version("PyMySQL") == driver.VERSION_STRING == "1.1.1")
        require(set(options) == {"host", "port", "user", "password", "autocommit", "read_timeout"})
        require(options["host"] == "127.0.0.1")
        conn = self._connection = driver.connect(defer_connect=True, ssl_disabled=True, **options)
        try:
            require(not conn.open and not conn.ssl)
            sock = self._owned = socket.create_connection((options["host"], options["port"]), 10)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            sock.settimeout(None)
            self._identity = None
            with suppress(Exception):
                self._identity = identity(sock)
            conn.connect(sock=sock)
            self._session = conn.thread_id()
            require(conn.open and not conn.ssl and 0 <= self._session < 2**32)
        except BaseException as exc:
            with suppress(Exception):
                conn.close()
            if hasattr(self, "_owned"):
                self._owned.close()
            if isinstance(exc, OSError):
                raise driver.err.OperationalError(2003, "connection unavailable") from None
            raise

    def cursor(self) -> Any:
        return self._connection.cursor()

    def close(self) -> None:
        try:
            self._connection.close()
        finally:
            self._owned.close()

    def verified_socket(self) -> socket.socket:
        conn = self._connection
        require(conn.open and not conn.ssl and conn.thread_id() == self._session, "session")
        try:
            require(identity(self._owned) == self._identity, "identity")
        except Exception:
            raise Failure("identity") from None
        return self._owned


def encoded(address: tuple[str, int], mapped: bool) -> str:
    ip, port = address
    require(ip == "127.0.0.1" and 0 < port < 65536, "tuple_invalid")
    prefix = "0000000000000000FFFF0000" if mapped else ""
    return f"{prefix}0100007F:{port:04X}"


def server_inode(sock: socket.socket, deadline: float) -> int:
    """Require one established client and exactly one reversed server tuple."""
    local, peer = sock.getsockname(), sock.getpeername()
    require(local != peer and sock.family == socket.AF_INET, "tuple_invalid")
    client = server = 0
    for table in ("tcp", "tcp6"):
        a, b = (encoded(addr, table == "tcp6") for addr in (local, peer))
        with (Path("/proc/self/net") / table).open(encoding="ascii") as rows:
            require("inode" in next(rows), "tuple_invalid")
            for i, row in enumerate(rows):
                require(i < 16384 and len(row) < 1024, "limit")
                require(monotonic() < deadline, "deadline")
                fields = row.split()
                require(len(fields) >= 10, "tuple_invalid")
                pair = fields[1], fields[2]
                if pair in ((a, b), (b, a)):
                    inode = int(fields[9])
                    require(fields[3] == "01" and inode > 0, "tuple_invalid")
                    if pair == (a, b):
                        require(not client and table == "tcp", "tuple_ambiguous")
                        client = inode
                    else:
                        require(not server, "tuple_ambiguous")
                        server = inode
    require(client == os.fstat(sock.fileno()).st_ino, "client_inode")
    require(server > 0 and server != client, "reverse_inode")
    return server


def owner(sock: socket.socket, pids: set[int]) -> tuple[int, int, int]:
    deadline = monotonic() + 0.25
    inode = server_inode(sock, deadline)
    match = None
    count = 0
    try:
        net = os.stat("/proc/self/ns/net")
        for pid in pids:
            require(os.path.samestat(net, os.stat(f"/proc/{pid}/ns/net")), "namespace_mismatch")
            try:
                with os.scandir(f"/proc/{pid}/fd") as entries:
                    for entry in entries:
                        count += 1
                        require(count <= 32768, "limit")
                        require(monotonic() < deadline, "deadline")
                        if os.readlink(entry.path) == f"socket:[{inode}]":
                            require(match is None, "fd_ambiguous")
                            match = pid, int(entry.name), inode
            except PermissionError:
                raise Failure("fd_permission") from None
            except OSError:
                raise Failure("fd_read") from None
    except PermissionError:
        raise Failure("namespace_permission") from None
    except OSError:
        raise Failure("namespace_read") from None
    require(monotonic() < deadline, "deadline")
    if match is None:
        raise Failure("fd_missing")
    require(server_inode(sock, deadline) == inode, "reverse_inode")
    require(monotonic() < deadline, "deadline")
    return match


def binding(conn: Owned, cohort: Callable[[], set[int]],
            failed_at: Callable[[str], None] | None = None) -> Callable[[], bool]:
    """Latch any failed boundary. No observation implies continuous ownership."""
    reference = None
    failed = False

    def check() -> bool:
        nonlocal reference, failed
        if failed:
            return False
        failed = True
        stage = "cohort"
        try:
            members = cohort()
            stage = "session"
            sock = conn.verified_socket()
            stage = "tuple_read"
            found = owner(sock, members)
            stage = "cohort"
            require(cohort() == members, "cohort")
            stage = "session"
            require(conn.verified_socket() is sock, "identity")
            if reference is None:
                reference = found
            require(found == reference, "fd_changed")
            failed = False
            return True
        except Exception as exc:
            if failed_at is not None:
                failed_at(reason(exc, stage))
            return False

    return check
