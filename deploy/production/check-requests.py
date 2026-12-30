"""Exercise the disposable stack through its TLS edge, emitting only the query ID."""

import http.client
import json
import ssl
import sys
from urllib.parse import urlsplit
from uuid import UUID


def check(edge, certificate, passwords):
    url = urlsplit(edge)
    if url.scheme != "https" or url.hostname != "localhost" or not url.port:
        raise SystemExit("Expected a loopback HTTPS edge")
    tls = ssl.create_default_context(cafile=certificate)

    def call(path, token=None, body=None, expected=200):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        client = http.client.HTTPSConnection(
            "localhost", url.port, context=tls, timeout=45
        )
        try:
            payload = json.dumps(body) if body is not None else None
            client.request(
                "POST" if payload else "GET", "/api/v1/" + path, payload, headers
            )
            response = client.getresponse()
            if path == "auth/login" and response.status == 401:
                body_text = response.read()
                reason = "login"
                if b"The data engine did not accept this role" in body_text:
                    reason = "gateway role"
                elif b"Invalid username or password" in body_text:
                    reason = "user store"
                raise SystemExit(f"{body['username']} refused at {reason}")
            if response.status != expected:
                raise SystemExit(
                    f"{path} returned HTTP {response.status}, expected {expected}"
                )
            if expected == 200:
                return json.loads(response.read())
        finally:
            client.close()

    def login(user, role):
        password = passwords.readline().strip()
        if not password:
            raise SystemExit("Missing fixture password")
        auth = call("auth/login", body={"username": user, "password": password})
        if auth["status"] != "AUTHENTICATED" or auth["active_role"].lower() != role:
            raise SystemExit(f"Unexpected active role or login status for {user}")
        return auth["access_token"]

    reader = login("compose_reader", "checker")
    monitor = login("compose_monitor", "accountadmin")
    metrics = "monitoring/metrics/fe"
    call(metrics, reader, expected=403)
    before = call(metrics, monitor)["metrics"]
    (result,) = call("query/execute", reader, {"sql": "SELECT 42"})
    if (
        not result["success"]
        or result["rows"] != [[42]]
        or not result["engine_query_ids"]
    ):
        raise SystemExit("Expected SELECT 42 with a gateway query ID")
    after = call(metrics, monitor)["metrics"]
    if after["query_success"] <= before["query_success"]:
        raise SystemExit("Cluster Monitor did not observe a successful statement")
    for field in (
        "queries_running",
        "queries_queued",
        "query_cancelled",
        "result_cache_hits",
        "connection_total",
        "query_latency_ms",
    ):
        if not isinstance(after[field], (int, float)) or after[field] < 0:
            raise SystemExit(f"Invalid Cluster Monitor metric {field}")
    print("Cluster Monitor reflected the query and refused the reader", file=sys.stderr)
    return str(UUID(result["engine_query_ids"][-1]))


if __name__ == "__main__":
    print(check(sys.argv[1], sys.argv[2], sys.stdin))
