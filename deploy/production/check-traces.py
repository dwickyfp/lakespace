"""Verify a single disposable edge query without logging application data."""

import json
import re
import sys
from pathlib import Path
from uuid import UUID

HTTP = "POST /api/v1/query/execute"
SQL = "lakespace.sql.execute"
AUDIT = "lakespace-gateway audit: "


def attributes(span):
    return {a["key"]: a["value"] for a in span["attributes"]}


def span_of(record):
    (resource,) = record["resourceSpans"]
    (scope,) = resource["scopeSpans"]
    (span,) = scope["spans"]
    return span


def validate(record):
    """Allow only the exporter schema for this route before staging any data."""
    span = span_of(record)
    http = span["name"] == HTTP
    attrs = attributes(span)
    if http:
        expected = {
            "http.request.method": {"stringValue": "POST"},
            "http.route": {"stringValue": "/api/v1/query/execute"},
            "http.response.status_code": {"intValue": "200"},
        }
    else:
        ids = attrs["lakespace.query_ids"]["arrayValue"]["values"]
        if not 1 <= len(ids) <= 16:
            raise ValueError
        expected = {
            "lakespace.sql.status": {"stringValue": "success"},
            "lakespace.query_ids": {
                "arrayValue": {
                    "values": [
                        {"stringValue": str(UUID(i["stringValue"]))} for i in ids
                    ]
                }
            },
        }
    if attrs != expected or len(attrs) != len(span["attributes"]):
        raise ValueError
    for key, length in [("traceId", 32), ("spanId", 16)]:
        if not re.fullmatch(f"[a-f0-9]{{{length}}}", span[key]) or not int(
            span[key], 16
        ):
            raise ValueError
    fields = {
        "traceId",
        "spanId",
        "name",
        "kind",
        "startTimeUnixNano",
        "endTimeUnixNano",
        "attributes",
        "status",
    }
    if not http:
        fields.add("parentSpanId")
    if (
        set(span) != fields
        or span["kind"] != (2 if http else 1)
        or span["status"] != {"code": 0}
    ):
        raise ValueError
    if not all(
        re.fullmatch("[0-9]{19}", span[k])
        for k in ("startTimeUnixNano", "endTimeUnixNano")
    ):
        raise ValueError
    if record != {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {
                            "key": "service.name",
                            "value": {"stringValue": "lakespace-query"},
                        }
                    ]
                },
                "scopeSpans": [{"scope": {"name": "lakespace.api"}, "spans": [span]}],
            }
        ]
    } or any(set(a) != {"key", "value"} for a in span["attributes"]):
        raise ValueError


def select(query_id, source):
    records = [
        json.loads(line)
        for line in sys.stdin
        if line.startswith('{"resourceSpans":') and len(line) <= 4096
    ]
    (sql,) = (
        r
        for r in records
        if span_of(r)["name"] == SQL
        and {"stringValue": query_id}
        in attributes(span_of(r))["lakespace.query_ids"]["arrayValue"]["values"]
    )
    child = span_of(sql)
    (http,) = (
        r
        for r in records
        if span_of(r)["name"] == HTTP
        and span_of(r)["traceId"] == child["traceId"]
        and span_of(r)["spanId"] == child["parentSpanId"] != child["spanId"]
    )
    validate(http)
    validate(sql)
    source.write_text(
        "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in (http, sql))
    )


def identity(span):
    return (
        span["name"],
        span["traceId"],
        span["spanId"],
        span.get("parentSpanId", ""),
        attributes(span),
    )


def main():
    _, query_file, directory, action = sys.argv
    query_id = str(UUID(Path(query_file).read_text().strip()))
    source = Path(directory) / "input.jsonl"
    if action == "select":
        select(query_id, source)
        return True
    http, sql = [span_of(json.loads(line)) for line in source.read_text().splitlines()]
    if action == "audit":
        events = [
            json.loads(line.removeprefix(AUDIT))
            for line in sys.stdin
            if line.startswith(AUDIT)
        ]
        if any(
            e.get("event") == "statement"
            and e.get("outcome") == "ok"
            and e.get("principal") == "compose_reader"
            and e.get("role") == "checker"
            and e.get("query_id") == query_id
            and e.get("trace_id") == sql["traceId"]
            and e.get("parent_span_id") == sql["spanId"]
            for e in events
        ):
            return True
        sys.exit("No matching Flight statement audit")
    if action == "received":
        output = Path(directory) / "output/received.jsonl"
        received = [
            span_of(json.loads(line)) for line in output.read_text().splitlines()
        ]
        return len(received) == 2 and all(
            any(identity(span) == identity(expected) for span in received)
            for expected in (http, sql)
        )
    return False


if __name__ == "__main__":
    try:
        sys.exit(0 if main() else 1)
    except (KeyError, TypeError, ValueError, AttributeError, OSError):
        sys.exit(1)
