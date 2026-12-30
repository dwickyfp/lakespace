"""Sample HTTP requests and their SQL executions as OTLP JSON lines on stdout.

Only generated identifiers, registered route templates and bounded outcomes cross
the export boundary. Flight statements carry the sampled SQL span as their parent.
"""

from __future__ import annotations

import atexit
import json
import os
import secrets
import threading
import time
from contextvars import ContextVar, Token
from dataclasses import dataclass
from queue import Queue
from uuid import UUID

from app.core.config import settings
from app.observability.metrics import TRACE_SPANS_DROPPED


class _StdoutExporter:
    """One process-local writer. Never wait on the log collector in a request."""

    def __init__(self) -> None:
        self._lines: Queue[bytes | None] = Queue(maxsize=257)  # reserve a slot for shutdown
        self._lock = threading.Lock()
        self._worker: threading.Thread | None = None
        self._closed = False

    def submit(self, line: bytes) -> None:
        with self._lock:
            if self._closed or len(line) > 4096 or self._lines.qsize() >= 256:
                TRACE_SPANS_DROPPED.inc()
                return
            if self._worker is None:
                worker = threading.Thread(target=self._write, name="lakespace-traces", daemon=True)
                worker.start()
                self._worker = worker
            self._lines.put_nowait(line)

    def _write(self) -> None:
        while (line := self._lines.get()) is not None:
            try:
                # A single write within Linux PIPE_BUF preserves JSON line boundaries.
                if os.write(1, line) != len(line):
                    TRACE_SPANS_DROPPED.inc()
            except OSError:
                TRACE_SPANS_DROPPED.inc()

    def close(self) -> None:
        with self._lock:
            if self._closed or self._worker is None:
                return
            self._closed = True
            self._lines.put_nowait(None)
        self._worker.join(timeout=0.5)


_exporter = _StdoutExporter()
atexit.register(_exporter.close)


@dataclass(frozen=True)
class RequestTrace:
    trace_id: str
    span_id: str
    started_ns: int
    parent_span_id: str | None = None


CURRENT_TRACE: ContextVar[RequestTrace | None] = ContextVar("lakespace_trace", default=None)


def _identifier(size: int) -> str:
    # W3C Trace Context reserves the all-zero trace and span identifiers.
    return f"{1 + secrets.randbelow((1 << (size * 8)) - 1):0{size * 2}x}"


def sample_request() -> RequestTrace | None:
    try:
        if secrets.randbelow(100) >= settings.LAKESPACE_TRACE_SAMPLE_PERCENT:
            return None
        return RequestTrace(_identifier(16), _identifier(8), time.time_ns())
    except OSError:
        TRACE_SPANS_DROPPED.inc()
        return None


def begin_sql() -> Token[RequestTrace | None] | None:
    parent = CURRENT_TRACE.get()
    if parent is None:
        return None
    try:
        span = RequestTrace(parent.trace_id, _identifier(8), time.time_ns(), parent.span_id)
        return CURRENT_TRACE.set(span)
    except OSError:
        TRACE_SPANS_DROPPED.inc()
        return None


def statement_traceparent() -> bytes | None:
    """Only the active SQL span can propagate. Never reuse inbound HTTP headers."""
    span = CURRENT_TRACE.get()
    if span is None or span.parent_span_id is None:
        return None
    return f"00-{span.trace_id}-{span.span_id}-01".encode("ascii")


def _string(key: str, value: str) -> dict:
    return {"key": key, "value": {"stringValue": value}}


def _export(
    trace: RequestTrace,
    name: str,
    attributes: list[dict],
    *,
    error: bool,
) -> None:
    span = {
        "traceId": trace.trace_id,
        "spanId": trace.span_id,
        "name": name,
        "kind": 1 if trace.parent_span_id else 2,  # INTERNAL (query service), SERVER (HTTP)
        "startTimeUnixNano": str(trace.started_ns),
        "endTimeUnixNano": str(max(trace.started_ns, time.time_ns())),
        "attributes": attributes,
        "status": {"code": 2 if error else 0},
    }
    if trace.parent_span_id:
        span["parentSpanId"] = trace.parent_span_id
    service = f"lakespace-{settings.LAKESPACE_PROCESS_ROLE}"
    record = {
        "resourceSpans": [
            {
                "resource": {"attributes": [_string("service.name", service)]},
                "scopeSpans": [{"scope": {"name": "lakespace.api"}, "spans": [span]}],
            }
        ]
    }
    _exporter.submit((json.dumps(record, separators=(",", ":")) + "\n").encode())


def finish_http(method: str, route: str, status: int, *, completed: bool) -> None:
    trace = CURRENT_TRACE.get()
    if trace is None:
        return
    try:
        attributes = [
            _string("http.request.method", method),
            _string("http.route", route),
            {"key": "http.response.status_code", "value": {"intValue": str(status)}},
        ]
        _export(
            trace,
            f"{method} {route}",
            attributes,
            error=not completed or status >= 500 or status == 499,
        )
    except Exception:
        # An exporter failure must neither replace an application error nor log its data.
        TRACE_SPANS_DROPPED.inc()


def finish_sql(token: Token[RequestTrace | None] | None, status: str, query_ids: list[str]) -> None:
    if token is None:
        return
    trace = CURRENT_TRACE.get()
    CURRENT_TRACE.reset(token)
    if trace is None:
        return
    try:
        values = []
        for raw in query_ids[:16]:
            if len(raw) != 36:
                continue
            try:
                canonical = str(UUID(raw))
            except ValueError:
                continue
            if raw == canonical:
                values.append({"stringValue": canonical})
        attributes = [_string("lakespace.sql.status", status)]
        if values:
            attributes.append(
                {"key": "lakespace.query_ids", "value": {"arrayValue": {"values": values}}}
            )
        _export(
            trace,
            "lakespace.sql.execute",
            attributes,
            error=status != "success",
        )
    except Exception:
        TRACE_SPANS_DROPPED.inc()
