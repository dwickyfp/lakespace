"""Opt-in Linux engine-only samples. Excludes clients and shared infrastructure.

Sum current RSS once per PID at each sample. Shared pages can count in more
than one process. This is neither a kernel high-water mark nor unique RAM.
CPU includes background engine activity during the attempt.
"""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from pathlib import Path
from typing import Any, TextIO

from .socket_owner import Failure, Owned, binding, reason, require

Members = Callable[[], set[int]]


def container_members(name: str, expected: str | None = None, *, strict: bool = False) -> Members:
    """Only a locally visible, dedicated Docker cgroup v2 leaf is eligible."""
    stage = "inspect"
    try:
        output = subprocess.check_output(
            ["docker", "inspect", "--type", "container", "--format",
             "{{.Id}} {{.State.Pid}}", name], timeout=5, stderr=subprocess.DEVNULL,
        )
        identity, pid = output.decode("ascii").split()
        if expected is not None and (identity != expected or not all(
                c in "0123456789abcdef" for c in identity)):
            raise Failure("launch")
        root = int(pid)
        stage = "cgroup_read"
        record = Path(f"/proc/{root}/cgroup").read_text()
        stage = "cgroup_parse"
        prefix, path = record.strip().split("::")
        group = Path("/sys/fs/cgroup") / path.lstrip("/")
        if (prefix != "0" or len(identity) != 64 or ".." in group.parts
                or group.name not in {identity, f"docker-{identity}.scope"}):
            raise Failure("cgroup_parse")
        stage = "cgroup_read"
        original = group.stat() if expected is not None else None
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        if strict:
            raise Failure(reason(exc, stage)) from None
        return set

    def members() -> set[int]:
        if "nr_descendants 0" not in (group / "cgroup.stat").read_text().splitlines():
            if strict:
                raise Failure("cgroup_leaf")
            return set()
        pids = set(map(int, (group / "cgroup.procs").read_text().split()))
        if original is not None:
            if len(pids) > 128 or not os.path.samestat(original, group.stat()):
                if strict:
                    raise Failure("limit" if len(pids) > 128 else "cgroup_generation")
                return set()
            for member in pids:
                if Path(f"/proc/{member}/cgroup").read_text().strip() != f"0::{path}":
                    if strict:
                        raise Failure("cohort")
                    return set()
        return pids if root in pids else set()

    def checked() -> set[int]:
        try:
            return members()
        except (OSError, ValueError) as exc:
            raise Failure(reason(exc, "cgroup_read")) from None

    return checked if strict else members


def process(pid: int) -> tuple[int, int, int]:
    # stat fields 22, 14+15 and 24. Exclude child times and individual threads.
    fields = Path(f"/proc/{pid}/stat").read_bytes().rsplit(b") ", 1)[1].split()
    if fields[0] in (b"Z", b"X"):
        raise ValueError
    return int(fields[19]), int(fields[11]) + int(fields[12]), int(fields[21])


class Run:
    def __init__(self, stream: TextIO):
        self.stream = stream
        self.groups: dict[str, tuple[Members, dict[int, int]]] = {}
        self.bound: Callable[[], bool] | None = None
        self.issues: dict[str, str] = {}
        self.probe: tuple[str, Members] | None = None
        self.broken = False
        self.size = 0


_active: ContextVar[Run | None] = ContextVar("tpch_resources", default=None)


@contextmanager
def tpch(out: Path, run_id: str) -> Iterator[dict[str, object] | None]:
    """Publish a usable reference only after normal return and verified close."""
    run = manifest = None
    if os.environ.get("LAKESPACE_TPCH_RESOURCES") == "1":
        with suppress(Exception):
            path = out / f"resources-{run_id}.jsonl"
            run = Run(path.open("x", encoding="ascii"))
            manifest = {"file": path.name, "complete": False}
    token = _active.set(run)
    finished = False
    try:
        yield manifest
        finished = True
    finally:
        _active.reset(token)
        if run and manifest:
            with suppress(Exception):
                run.stream.close()
                if finished and not run.broken and path.stat().st_size == run.size:
                    raw = (out / "raw_results.jsonl").read_bytes()
                    manifest.update(raw_sha256=hashlib.sha256(raw).hexdigest(),
                                    sidecar_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                                    ticks_per_second=os.sysconf("SC_CLK_TCK"),
                                    page_bytes=os.sysconf("SC_PAGE_SIZE"), interval_ms=100,
                                    rss="sampled_sum_shared_pages_may_repeat",
                                    cpu="engine_including_background",
                                    matched_caps_verified=False, bytes=run.size, complete=True)


def connect(driver: Any, **options: Any) -> Any:
    if _active.get() is None:
        return driver.connect(**options)
    return Owned(driver, options)


def register(key: str, *, child: subprocess.Popen | None = None,
             container: str | None = None, launched: bytes = b"",
             connection: Owned | None = None) -> None:
    """Capture launch identities before attempts, including the ready container cohort."""
    run = _active.get()
    if not run:
        return
    run.groups.pop(key, None)
    run.issues.pop(key, None)
    stage = "registry"
    issues = run.issues

    def latch(code: str) -> None:
        issues.setdefault(key, code)

    try:
        if child is not None:
            def members() -> set[int]:
                return {child.pid} if child.poll() is None else set()
        elif container:
            if key == "starrocks":
                run.bound = None
                run.probe = None
                stage = "launch"
                require(isinstance(connection, Owned), "session")
                require(bool(launched), "launch")
                launch_id = launched.decode("ascii").strip()
                members = container_members(container, launch_id, strict=True)
            else:
                members = container_members(container)
        else:
            return
        stage = "process_read"
        starts = {pid: process(pid)[0] for pid in members()}
        if starts and members() == starts.keys():
            if key == "starrocks":
                if connection is None:
                    return

                def cohort() -> set[int]:
                    current = members()
                    require(current == starts.keys(), "cohort")
                    try:
                        observed = {pid: process(pid)[0] for pid in current}
                    except Exception:
                        raise Failure("process_read") from None
                    require(observed == starts, "member_generation")
                    return current

                run.bound = binding(connection, cohort, latch)
                if not run.bound():
                    if (issues.get(key) == "namespace_permission"
                            and os.getenv("LAKESPACE_STARROCKS_CAPABILITY") == "1"):
                        run.probe = launch_id, cohort
                    return
            run.groups[key] = members, starts
        else:
            latch("cohort")
    except Exception as exc:
        latch(reason(exc, stage))
    finally:
        if key in issues:
            issues[key] = "register." + issues[key]


@contextmanager
def attempt(label: dict[str, object], key: str) -> Iterator[None]:
    """Best effort. Keep the caller's exception outside collector error handling."""
    run = _active.get()
    if not run or run.broken:
        yield
        return

    ticks = peak = samples = 0
    previous: dict[int, int] = {}
    valid = False
    issue = "start.registry"

    def sample() -> None:
        nonlocal ticks, peak, samples
        require(members() == starts.keys(), "cohort")
        pages = 0
        for pid, origin in starts.items():
            start, cpu, rss = process(pid)
            before = previous.get(pid, cpu)
            require(start == origin, "member_generation")
            require(cpu >= before and min(cpu, rss) >= 0, "counter")
            ticks += cpu - before
            pages += rss
            previous[pid] = cpu
        peak = max(peak, pages)
        samples += 1

    def poll() -> None:
        nonlocal valid, issue
        try:
            while not stop.wait(0.1):
                sample()
        except Exception as exc:
            issue = "poll." + reason(exc, "process_read")
            valid = False

    bound = run.bound if key == "starrocks" else None

    def check_boundary(phase: str) -> None:
        if key == "starrocks" and (bound is None or not bound()):
            code = run.issues.get(key, "")
            if code and "." not in code:
                run.issues[key] = f"{phase}.{code}"
            raise Failure("registry")

    started = False
    stage = "registry"
    try:
        members, starts = run.groups[key]
        check_boundary("start")
        stage = "worker"
        stop = threading.Event()
        worker = threading.Thread(target=poll, daemon=True)
        stage = "process_read"
        sample()
        stage = "worker"
        valid = True
        worker.start()
        started = True
    except Exception as exc:
        issue = "start." + reason(exc, stage)
    try:
        yield
    finally:
        cpu_seconds = rss_bytes = None
        if started:
            stage = "worker"
            try:
                stop.set()
                worker.join(timeout=1)
                if worker.is_alive():
                    issue = "end.worker"
                elif valid:
                    stage = "process_read"
                    sample()
                    check_boundary("end")
                    cpu_seconds, rss_bytes = (ticks / os.sysconf("SC_CLK_TCK"),
                                              peak * os.sysconf("SC_PAGE_SIZE"))
            except Exception as exc:
                issue = "end." + reason(exc, stage)
        try:
            row = dict(label, scope="engine_processes", samples=samples,
                       cpu_seconds=cpu_seconds, sampled_peak_rss_bytes=rss_bytes)
            if cpu_seconds is not None:
                row["membership"] = "docker_endpoint_boundaries" if bound else "launched_child"
                row["member_count"] = len(starts)
            else:
                row["failure"] = run.issues.get(key, issue)
            line = json.dumps(row) + "\n"
            if run.stream.write(line) != len(line):
                raise OSError("short sidecar write")
            run.size += len(line)
            run.stream.flush()
        except Exception:
            run.broken = True
