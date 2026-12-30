"""HTTP-to-query traces contain bounded operational data only."""

import asyncio
import json
import threading
from uuid import uuid4

import httpx
import pytest
from fastapi import FastAPI

from app.core.config import settings
from app.modules.query.repository import QueryResult
from app.modules.query.service import _observe_sql_execution
from app.modules.query_autopilot.telemetry import EXECUTION
from app.observability import traces
from app.observability.http import HTTPMetricsMiddleware, metrics_response


@pytest.fixture
def lines(monkeypatch):
    output: list[bytes] = []
    monkeypatch.setattr(settings, "LAKESPACE_TRACE_SAMPLE_PERCENT", 100)
    monkeypatch.setattr(traces._exporter, "submit", output.append)
    return output


def _span(line: bytes) -> dict:
    assert line.endswith(b"\n") and line.count(b"\n") == 1
    (resource,) = json.loads(line)["resourceSpans"]
    assert resource["resource"]["attributes"] == [
        {
            "key": "service.name",
            "value": {"stringValue": f"lakespace-{settings.LAKESPACE_PROCESS_ROLE}"},
        }
    ]
    (span,) = resource["scopeSpans"][0]["spans"]
    assert len(bytes.fromhex(span["traceId"])) == 16
    assert len(bytes.fromhex(span["spanId"])) == 8
    assert 0 < int(span["startTimeUnixNano"]) <= int(span["endTimeUnixNano"])
    return span


async def test_concurrent_requests_export_isolated_query_spans(lines):
    app = FastAPI()
    app.add_middleware(HTTPMetricsMiddleware)
    app.add_api_route("/metrics", metrics_response)
    barrier = asyncio.Barrier(2)
    identifiers = [str(uuid4()), str(uuid4())]
    parents = {}

    @_observe_sql_execution
    async def execute(sql: str, index: int):
        identity = EXECUTION.get()
        await asyncio.wait_for(barrier.wait(), timeout=3)
        parents[index] = await asyncio.to_thread(traces.statement_traceparent)
        identity.query_ids.extend(["canary", "canary" * 6, *([identifiers[index]] * 18)])
        return QueryResult(error="canary" if index else None)

    @app.get("/items/{name}")
    async def items(name: str, index: int):
        await execute("SELECT 'canary'", index)
        assert traces.statement_traceparent() is None
        return traces.CURRENT_TRACE.get().trace_id

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        responses = await asyncio.gather(
            *(
                client.get(
                    f"/items/canary?index={i}",
                    headers={"authorization": "canary", "traceparent": "canary"},
                )
                for i in range(2)
            )
        )
        metrics = await client.get("/metrics")
    assert len(lines) == 4
    assert responses[0].json() != responses[1].json()
    assert b"canary" not in b"".join(lines)
    assert traces.CURRENT_TRACE.get() is None
    for i, response in enumerate(responses):
        trace_id = response.json()
        assert trace_id not in metrics.text and identifiers[i] not in metrics.text
        sql, http = [s for s in map(_span, lines) if s["traceId"] == trace_id]
        assert http["name"] == "GET /items/{name}" and http["kind"] == 2
        assert "parentSpanId" not in http
        assert sql["parentSpanId"] == http["spanId"] != sql["spanId"]
        assert parents[i] == f"00-{trace_id}-{sql['spanId']}-01".encode()
        assert sql["status"]["code"] == (2 if i else 0)
        attrs = {a["key"]: a["value"] for a in sql["attributes"]}
        assert (
            attrs["lakespace.query_ids"]["arrayValue"]["values"]
            == [{"stringValue": identifiers[i]}] * 14
        )


@pytest.mark.parametrize("error", [asyncio.CancelledError, RuntimeError])
async def test_sql_failure_propagates_without_leaking_or_leaving_context(lines, error):
    @_observe_sql_execution
    async def query():
        raise error("canary")

    async def run(scope, receive, send):
        await query()

    with pytest.raises(error, match="canary"):
        await HTTPMetricsMiddleware(run)({"type": "http"}, None, None)
    assert traces.CURRENT_TRACE.get() is None
    assert b"canary" not in b"".join(lines)
    sql, http = map(_span, lines)
    assert sql["status"] == http["status"] == {"code": 2}
    cancelled = error is asyncio.CancelledError
    assert sql["attributes"] == [
        {
            "key": "lakespace.sql.status",
            "value": {"stringValue": "cancelled" if cancelled else "error"},
        }
    ]
    assert http["attributes"][-1]["value"]["intValue"] == ("499" if cancelled else "500")


async def test_stream_failure_preserves_sent_status_and_marks_span_failed(lines):
    async def stream(scope, receive, send):
        await send({"type": "http.response.start", "status": 200})
        raise RuntimeError("interrupted")

    async def send(message):
        assert message["status"] == 200

    with pytest.raises(RuntimeError, match="interrupted"):
        await HTTPMetricsMiddleware(stream)({"type": "http"}, None, send)
    (span,) = map(_span, lines)
    assert span["attributes"][-1]["value"]["intValue"] == "200"
    assert span["status"] == {"code": 2}
    assert traces.CURRENT_TRACE.get() is None


async def test_unsampled_request_has_no_sql_or_http_spans(monkeypatch, lines):
    monkeypatch.setattr(settings, "LAKESPACE_TRACE_SAMPLE_PERCENT", 1)
    monkeypatch.setattr(traces.secrets, "randbelow", lambda n: 1)

    async def run(scope, receive, send):
        assert traces.CURRENT_TRACE.get() is None
        traces.finish_sql(traces.begin_sql(), "success", [])

    await HTTPMetricsMiddleware(run)({"type": "http"}, None, None)
    assert lines == []


async def test_sink_failure_does_not_change_response(monkeypatch, lines):
    def broken(line):
        raise OSError("canary")

    monkeypatch.setattr(traces._exporter, "submit", broken)
    app = FastAPI()
    app.add_middleware(HTTPMetricsMiddleware)

    @app.get("/")
    async def run():
        traces.finish_sql(traces.begin_sql(), "success", [])
        return "ok"

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        assert (await client.get("/")).json() == "ok"
    assert traces.CURRENT_TRACE.get() is None


def test_blocked_writer_drops_overflow_and_drains_on_close(monkeypatch):
    from types import SimpleNamespace

    started, release = threading.Event(), threading.Event()
    writes = []

    def write(fd: int, line: bytes):
        writes.append(line)
        if len(writes) == 1:
            started.set()
            release.wait(timeout=2)
            raise BrokenPipeError
        return len(line)

    monkeypatch.setattr(traces, "os", SimpleNamespace(write=write))
    exporter = traces._StdoutExporter()
    exporter.submit(b"first\n")
    try:
        assert started.wait(timeout=2)
        for _ in range(256):
            exporter.submit(b"queued\n")
        exporter.submit(b"overflow\n")
        assert writes == [b"first\n"]
    finally:
        release.set()
        exporter.close()
    assert writes == [b"first\n"] + [b"queued\n"] * 256
    assert not exporter._worker.is_alive()


async def test_exporter_writes_otlp_json_to_stdout(monkeypatch, capfdbinary):
    exporter = traces._StdoutExporter()
    monkeypatch.setattr(settings, "LAKESPACE_TRACE_SAMPLE_PERCENT", 100)
    monkeypatch.setattr(traces, "_exporter", exporter)

    async def run(scope, receive, send):
        await send({"type": "http.response.start", "status": 204})

    async def consume(message):
        assert message["status"] == 204

    try:
        await HTTPMetricsMiddleware(run)({"type": "http", "path": "/canary"}, None, consume)
    finally:
        exporter.close()
    output = capfdbinary.readouterr().out
    assert b"canary" not in output
    assert _span(output)["name"] == "GET unmatched"


async def test_only_statement_calls_receive_the_exported_sql_span(lines, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from unittest.mock import Mock

    import pyarrow as pa

    from app.sql_frontend.engine import gateway

    transport = Mock()
    transport.get_flight_info.return_value = SimpleNamespace(
        app_metadata=b"", endpoints=[], schema=pa.schema([]), total_records=0
    )
    metadata = Mock()
    metadata.read.side_effect = [gateway._bytes_field(1, b"handle"), None]
    transport.do_put.return_value = (Mock(), metadata)
    monkeypatch.setattr(gateway.flight, "FlightClient", lambda *a, **kw: transport)
    monkeypatch.setattr(gateway.flight, "FlightCallOptions", lambda **kw: dict(kw["headers"]))
    client = gateway.GatewayClient("grpc://unused")
    session = gateway.GatewaySession(client, "private-token")
    monkeypatch.setattr(session, "_prepared", lambda sql: nullcontext((b"handle", {})))

    @_observe_sql_execution
    async def inner():
        assert b"traceparent" not in session._options()
        session.query("SELECT 1")
        session.bound_query("SELECT ?", pa.record_batch({"value": [1]}))
        session.update("USE SCHEMA public")
        return QueryResult()

    @_observe_sql_execution
    async def outer():
        return await inner()

    async def run(scope, receive, send):
        assert b"traceparent" not in session._statement_options()
        await outer()
        assert b"traceparent" not in session._statement_options()

    await HTTPMetricsMiddleware(run)({"type": "http"}, None, None)
    sql, http = map(_span, lines)
    expected = f"00-{http['traceId']}-{sql['spanId']}-01".encode()
    calls = transport.get_flight_info.call_args_list + transport.do_put.call_args_list
    assert len(calls) == 4
    for call in calls:
        assert call.args[-1] == {
            b"authorization": b"Bearer private-token",
            b"traceparent": expected,
        }
    assert b"private-token" not in b"".join(lines)
