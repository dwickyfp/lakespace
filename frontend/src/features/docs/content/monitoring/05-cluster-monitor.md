---
title: Cluster Monitor
description: Check that the query engine and LakeSpace's background services are up and answering.
---

## What it is

LakeSpace runs every query on its **query engine**. Background services of its
own keep sessions, schedule tasks and run them. The **Cluster Monitor** shows
whether each of them is up, and how queries are going.

## Before you start

Use an administrator role, such as `ACCOUNTADMIN`. Only `ACCOUNTADMIN` reads
the query counters.

## Open the page

In the sidebar, under **Monitor**, click **Cluster
Monitor**. The service cards refresh every 15 seconds; **Refresh** updates the
whole page at once.

## What the page shows

| Section | What it tells you |
| --- | --- |
| Service cards | **Query engine** is ready to serve queries; **Session store** answers a connection check; **Scheduler** has a current leadership lease; **Workers** have a recent heartbeat. Each card shows **Healthy**, **Unhealthy**, or **Unknown** with a short note. |
| **At last refresh** | **Running** counts queries in progress across all workload pools. **Queued** counts queries waiting for a place. **Connections** counts active sessions. Select **Refresh** to check again. |
| **Since the query engine started** | **Success rate** shows the share of queries that succeeded. **Failed** and **Cancelled** count failures and cancellations. **Result cache hits** counts how often the engine reused a saved result. These totals reset when the engine restarts. |

**Average latency** measures how long the engine takes to get a result ready.
**p95 latency** and **p99 latency** estimate how long it takes for 95% and 99%
of queries, respectively. These figures cover the same period since startup.

A dash means the figure is unavailable. A zero means the engine reported zero.

When the query engine is not ready, the page title shows **Query engine not
ready**.

## What to do when something is down

- An unhealthy **Query engine** is not serving queries. Queries, the
  Explorer and dashboards fail until it is ready again.
- An unhealthy **Scheduler** has no current leadership lease. Unhealthy
  **Workers** have no recent heartbeat. **Unknown** means LakeSpace could not read
  that signal; it does not confirm that the process stopped. These indicators
  do not prove that a particular task completed. Check its run history and
  [Production Health](/docs/monitoring/production-health) for the alert rules.
