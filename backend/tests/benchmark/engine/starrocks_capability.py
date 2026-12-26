"""Optional post-attempt diagnostic. No observation enters resource attribution."""

import inspect
import json
import os
import re
import subprocess
from pathlib import Path
from time import monotonic

from .resources import Members, process
from .socket_owner import Owned, server_inode

# The helper sends no output. Docker reserves 125-127 for launch failures.
STATUS = {
    40: "owner_visible",
    41: "helper_namespace",
    42: "helper_cohort_permission",
    43: "helper_generation",
    44: "helper_fd_permission",
    45: "helper_fd_limit",
    46: "helper_fd_missing",
    47: "helper_fd_ambiguous",
    48: "helper_read",
    49: "helper_cohort_limit",
    50: "helper_cohort_extra",
    51: "helper_cohort_missing",
    52: "helper_cohort_both",
    53: "helper_cohort_changed",
    126: "interpreter_unavailable",
    127: "interpreter_unavailable",
}


def _helper() -> int:
    """Self-contained Python, run once under the image's existing default user."""
    import json
    import os
    import signal
    import sys

    signal.alarm(3)
    stage = 48
    try:
        net, inode, expected = json.loads(sys.stdin.buffer.read(8193))
        stage = 41
        ns = os.stat("/proc/self/ns/net")
        if [ns.st_dev, ns.st_ino] != net:
            return stage
        count = matches = 0
        for check in range(2):
            stage = 42
            seen = set()
            with os.scandir("/proc") as tasks:
                for task in tasks:
                    if task.name.isdigit() and int(task.name) != os.getpid():
                        seen.add(task.name)
                        if len(seen) > 128:
                            return 49
            if not seen or seen != expected.keys():
                # A second-pass mismatch follows an exact first pass. Never retry
                # a failed comparison or inspect descriptors of unexpected tasks.
                if check:
                    return 53
                if seen - expected.keys():
                    return 52 if expected.keys() - seen else 50
                return 51
            for pid in seen:
                stage = 43
                with open(f"/proc/{pid}/stat", "rb") as stream:
                    fields = stream.read(4096).rsplit(b") ", 1)[1].split()
                if fields[0] in (b"Z", b"X") or int(fields[19]) != expected[pid]:
                    return stage
                stage = 41
                if not os.path.samestat(ns, os.stat(f"/proc/{pid}/ns/net")):
                    return stage
                if check:
                    continue
                stage = 44
                with os.scandir(f"/proc/{pid}/fd") as entries:
                    for entry in entries:
                        count += 1
                        if count > 32768:
                            return 45
                        if os.readlink(entry.path) == f"socket:[{inode}]":
                            matches += 1
                            if matches > 1:
                                return 47
        return 40 if matches == 1 else 46
    except PermissionError:
        return stage
    except Exception:
        return 48


def _mapping(pids: set[int]) -> dict[str, int]:
    if not 1 <= len(pids) <= 128:
        raise ValueError
    mapping = {}
    for pid in pids:
        with Path(f"/proc/{pid}/status").open("rb") as stream:
            lines = stream.read(16384).splitlines()
        [line] = [line for line in lines if line.startswith(b"NSpid:")]
        _, host, local = line.split()
        if int(host) != pid or not local.isdigit() or int(local) <= 0:
            raise ValueError
        mapping[local.decode("ascii")] = process(pid)[0]
    if len(mapping) != len(pids) or "1" not in mapping:
        raise ValueError
    return mapping


def diagnose(connection: Owned, launch: str, cohort: Members, image: str) -> str:
    stage = "inspect"
    try:
        if not re.fullmatch("[0-9a-f]{64}", launch):
            return stage
        # Only fixed-size fields leave inspect, even on a mismatch.
        fmt = (
            '{{.Id}} {{eq .HostConfig.NetworkMode "host"}} {{.State.Running}} '
            '{{eq .Config.Image ' + json.dumps(image) + '}}'
        )
        info = subprocess.check_output(
            ["docker", "inspect", "--type", "container", "--format", fmt, launch],
            stderr=subprocess.DEVNULL, timeout=4,
        )
        if info.split() != [launch.encode(), b"true", b"true", b"true"]:
            return stage
        stage = "host_mapping"
        before = _mapping(cohort())
        stage = "client"
        sock = connection.verified_socket()
        inode = server_inode(sock, monotonic() + 0.25)
        net = os.stat("/proc/self/ns/net")
        data = json.dumps([[net.st_dev, net.st_ino], inode, before]).encode()
        if len(data) > 8192:
            return "input_limit"
        stage = "exec"
        source = inspect.getsource(_helper) + "\nraise SystemExit(_helper())"
        result = subprocess.run(
            ["docker", "exec", "-i", launch, "/usr/bin/python3", "-I", "-S", "-B", "-c", source],
            input=data, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=6,
        )
        stage = "changed_cohort"
        if _mapping(cohort()) != before:
            return stage
        stage = "changed_client"
        if connection.verified_socket() is not sock:
            return stage
        if server_inode(sock, monotonic() + 0.25) != inode:
            return stage
        return STATUS.get(result.returncode, "exec_failed")
    except subprocess.TimeoutExpired:
        return "timeout"
    except Exception:
        return stage
