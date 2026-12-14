# Architecture 10: LakeSpace Observability

> Prometheus metrics exported by LakeSpace's runtime processes, and the gateway's own counters.

---

## Architecture

```text
LakeSpace API :8000/metrics ──┐
Scheduler :9101/metrics ──────┼──> an operator's Prometheus-compatible scraper
Workers :9102, :9106-9111 ────┘

LakeSpace gateway (Metrics Flight action) ──> LakeSpace monitoring API
                                              (Cluster Monitor, Production Health)
```

The worker ports are the task worker (9102) and the ML, notebook, automation,
autopilot, maintenance and outbox workers (9106 to 9111). A separate MySQL
proxy process exports port 9104. Nothing scrapes the LakeSpace gateway; its
statement, latency, session and pool counters are read through the gateway's
`Metrics` Flight action by the app's monitoring service (under `ACCOUNTADMIN`,
or as the `svc_monitoring` service principal for the health sampler).

LakeSpace ships no Prometheus, Grafana or alert rules. The bundled
development observability stack (Prometheus, Grafana, exporters and their
dashboards) was removed on 14 December 2026, together with the `app` profile
it scraped. LakeSpace's admin-gated monitoring API provides detailed query,
audit, task and readiness records.

## Implementation

`backend/app/observability/metrics.py` defines the shared low-cardinality
contract. FastAPI records request rate, latency, and in-flight work using route
templates, including nested-router prefixes and aliases. Object IDs never become
labels. The root Prometheus scrape is excluded; a business endpoint ending in
`/metrics` retains its full API route label and is still measured.
`QueryService.execute()` records every SQL statement that passes
through LakeSpace's query pipeline, including direct calls from features and batch
calls from the editor or MySQL proxy. Sources are restricted to `web`,
`mysql_proxy`, and `internal`. The proxy records listener availability,
connections, and command results.

The embedded AI Search indexer reports successful polling age, poll and
reconciliation errors, active builds, bounded outcomes, and duration. It uses
no index names or user data as metric labels.

The standalone scheduler, task worker, and Studio Auto worker each expose a
small Prometheus HTTP endpoint. Scheduler metrics cover leadership, ticks,
due/published graphs, invalid schedules, overlap skips, and enqueue failures.
The task worker reports active graph attempts, outcomes, duration, Redis group
lag plus pending deliveries, and reconciliation results. Its migration job
runner reports active jobs, bounded operation/outcome, duration, and queue
polling errors. Studio Auto reports active runs, outcomes, duration, claim and
polling errors, and loop heartbeat. Process and Python runtime metrics are
emitted by `prometheus-client` on each endpoint.

The task worker heartbeat is updated by its consumer loop after successful
polling and while all execution slots are occupied. This distinguishes a
stalled consumer from its independent Redis liveness task without treating a
long valid job as stalled. Queue depth is sampled from the consumer group in
the main consume loop. Redis returns an unknown lag after some stream
mutations; LakeSpace exports `NaN` then instead of a false zero. Each scaled
worker observes the same consumer-group backlog, so aggregate the queue with
`max`, not `sum`.

A query process (`LAKESPACE_PROCESS_ROLE=query`) reports
`lakespace_service_up{service="query"}`. Admission and AI function load are
exported by every API process: `lakespace_query_admission_active`,
`lakespace_query_admission_refused_total{source}`,
`lakespace_llm_function_requests_total{function,status}` and
`lakespace_llm_function_tokens_total{function,kind}`.

## Integration Points

- **Query engine:** gateway health and query counters are shown in
  LakeSpace's own [Cluster Monitor](13-cluster-monitor.md) and Production
  Health pages.

## Configuration

Metrics contain no SQL text, usernames, task IDs, storage paths, or
credentials. In development the metrics ports bind to the host; restrict
access to them at the host firewall. A service with no scrape target is not
healthy by omission: an operator's scraper should alert on a missing target.
