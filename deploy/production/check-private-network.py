"""Check actual Docker isolation for the known services of one CI project."""

import json
import subprocess
import sys
from collections import Counter


def docker(*args):
    return subprocess.check_output(["docker", *args], text=True).strip()


def check(project, distributed):
    # Query only membership, port mappings and Compose labels. Full inspection
    # also includes service environment variables, which must stay out of logs.
    selector = ["--filter", f"label=com.docker.compose.project={project}"]
    names = {}
    networks = {}
    for network in docker("network", "ls", *selector, "-q").splitlines():
        actual, name, internal = docker(
            "network",
            "inspect",
            "-f",
            '{{.Name}} {{index .Labels "com.docker.compose.network"}} {{.Internal}}',
            network,
        ).split()
        networks[name] = internal
        names[actual] = name
    if {k for k, v in networks.items() if v == "true"} != {"app", "catalog"}:
        raise SystemExit("The app and catalog networks must both be internal")

    required = {
        "lakespace-metadata-db": {"app"},
        "lakespace-redis": {"app"},
        "lakespace-lake": {"app", "catalog"},
        "lakespace-polaris": {"catalog"},
        "lakespace-catalog-db": {"catalog"},
        "lakespace-gateway": {"app", "catalog"},
        "lakespace-edge": {"front"},
        "lakespace-server": {"front"},
        "lakespace-frontend": {"front"},
    }
    if distributed:
        required.update(
            {
                "lakespace-worker-scheduler": {"catalog"},
                "lakespace-executor": {"catalog"},
            }
        )
    running = Counter()
    for container in docker("ps", *selector, "-q").splitlines():
        service, remainder = docker(
            "inspect",
            "-f",
            '{{index .Config.Labels "com.docker.compose.service"}} '
            "{{json .NetworkSettings.Networks}}\t{{json .NetworkSettings.Ports}}",
            container,
        ).split(" ", 1)
        attachments, bindings = remainder.split("\t")
        running[service] += 1
        if (
            service in required
            and {names.get(n) for n in json.loads(attachments)} != required[service]
        ):
            raise SystemExit(f"Unexpected network membership for {service}")
        published = {
            port: value for port, value in json.loads(bindings).items() if value
        }
        if service == "lakespace-edge":
            if set(published) != {"8443/tcp", "4406/tcp"} or any(
                b["HostIp"] != "127.0.0.1"
                for group in published.values()
                for b in group
            ):
                raise SystemExit(
                    "Only the two loopback edge ports may be published in CI"
                )
        elif published:
            raise SystemExit(f"Unexpected host binding on {service}")
    for service in required:
        if running[service] != (2 if service == "lakespace-executor" else 1):
            raise SystemExit(f"Missing or unexpected replica for {service}")
    print(
        "Private state networks and loopback-only edge verified on running containers"
    )


if __name__ == "__main__":
    check(sys.argv[1], sys.argv[2] == "compose.multi-node.yaml")
