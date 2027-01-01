# Production validation runbook

The checks TASK_ENHANCEMENT lists under "Validasi produksi di luar P0" and
STAB-5 need an environment that CI and a single cloud host do not have:
separate physical hosts, the production network, the production trace
collector and production-size data. This runbook says what to set up, which
existing check to run for each item, what counts as a pass and what to keep
as evidence. Nothing here has run in such an environment yet.

Record for every run: the LakeSpace commit and image digests, the metadata
schema and engine migration versions, the hosts (CPU, memory, disks,
network), the Compose file and its resource limits, the commands, their
output and exit status, and the times. Keep failed attempts beside passing
ones. A check that did not run is not a pass.

## Prerequisites

| Item | Needed for | State on 1 January 2027 |
|---|---|---|
| Two or more isolated hosts with Docker, on one private network | Scheduler failover across hosts, STAB-5, R23, R25 to R27 | Not available |
| TLS between the gateway, the scheduler and executors | Executors on another host | **Not built.** gRPC and Flight between engine processes are plain inside one Compose network ([distributed workers](../../docs/architecture/native-engine/DISTRIBUTED_WORKERS.md#open)). Executors must not run on another host until this exists |
| The production trace collector and its access policy | Trace delivery | Not available |
| A copy store on another host with object lock (COMPLIANCE, 91 days) | Off-host retention, timed site-loss restore | Not available; CI uses a second RustFS server on the same runner |
| Production-size data and its connector sources | Timed restore, connector replay, DR-006 | Not available |

Until TLS between engine processes exists, the multi-host items below stop
at their first step. Single-host evidence (CI's full-stack, scheduler and
canary checks, and `lakespace-dr` drills) shows recovery on one host only.

## 1. Private network, access limits, traces and Cluster Monitor

1. Deploy `compose.yaml` (or `compose.multi-node.yaml`) from a reviewed
   deployment directory ([README](README.md#first-start)).
2. Run `python3 check-private-network.py <project> [--distributed]` on the
   host. Pass: the `app` and `catalog` networks are internal and only the
   edge publishes a port.
3. From a host outside the private network, try every engine and database
   port (Flight SQL, the scheduler, executors, PostgreSQL, Redis, Polaris,
   the object store). Pass: each connection is refused or times out.
4. Send one query through the edge with a known `X-Request-ID`; confirm the
   HTTP span, the SQL span and the gateway audit event reach the production
   collector with the same ID (the CI version is `check-traces.sh`). Pass:
   all three arrive and no secret is in any attribute.
5. Open Cluster Monitor as an administrator and as a role without the
   monitoring privilege. Pass: the administrator sees running and queued
   queries, cancellations and cache use; the other role is refused.

## 2. Scheduler failover across hosts and writer control

Needs two hosts and TLS between engine processes (see prerequisites).

1. Host A runs the gateway and the scheduler; hosts A and B run one
   executor each.
2. Start a long distributed read (TPC-H Q18 at SF5 or larger) and, while it
   runs, stop the scheduler on host A (`docker stop`, then power off the
   host for the host-loss variant).
3. Pass: the statement either completes through the gateway's local
   fallback or fails with a retryable error before any row reaches the
   client; no partial result is delivered; after a scheduler starts again
   (on host B for the host-loss variant), the next statement on the same
   Flight SQL session uses both executors (`check-scheduler.sh` asserts the
   same on one host).
4. Writer control: begin a long `INSERT ... SELECT` on host A, cut host A's
   network, start a gateway on host B against the same metadata and
   catalog. Pass: the new writer's commit lands, the old writer's late
   commit is refused by Polaris, and the table shows exactly one of the two
   snapshots (#921 checks the single-host form).

## 3. Disaster recovery at production size (OPS-7)

1. Stop the gateways in the maintenance window and take a checkpoint:
   `lakespace-dr checkpoint --stack-dir <stack> --out /backups/cp-<date>`.
2. Back up the secrets in the same window:
   `sh backup-secrets.sh backup <deployment> /backups/secrets-<date>.enc`
   ([README](README.md#back-up-the-secrets)).
3. Copy both off the host: `lakespace-dr copy ... --to s3://<copy bucket>`,
   then `lakespace-dr retention --checkpoint ... --from ...`. Pass: both
   report `VERIFIED` and every version is locked for at least 90 days.
4. Site loss: on a new host, provision the stack, restore the secrets
   (`backup-secrets.sh restore`) **before** `init-secrets.sh`,
   `lakespace-dr fetch`, reload the objects, `lakespace-dr restore`, check
   for `VERIFIED`, then admit writes. Record the incident time and the time
   writes resumed and run `lakespace-dr objectives --loss host`.
   Pass: RPO at most 24 hours and RTO at most 4 hours, exit status 0.
5. Service loss (host survives, one database or the store lost): the same
   with `--loss service`. Pass: RTO at most 1 hour.
6. Connector replay and DR-006: after the restore, resume every connector
   and stream pipeline from its saved position. Pass: no change is skipped
   or applied twice (compare source row counts and checksums with the
   sink), and a transaction the catalog accepted before the switch is
   neither lost nor duplicated under the replacement writer.

The largest run so far (1 January 2027) used
`LAKESPACE_DR_ORDERS=50000000 bash engine/scripts/offhost-copy.sh` on one
cloud host (4 cores, 15 GB), with the copy store as a second object store
server on the same host: 50 million rows in 31 objects (151.6 MB). The
checkpoint took 2.9 s and the copy 5.1 s; after the local checkpoint and
the table's objects were deleted, fetch took 2.3 s, reloading the objects
0.7 s and the restore to `VERIFIED` 4.1 s, and the restored table's totals
matched. Recovery from the copy took 7.3 s, loss to native read 29 s. This
is not a production-size or cross-host result.

## 4. Canary and rollback between versions

`check-canary.sh` rehearses the route on one host with one build. In
production:

1. Run the current release and the candidate release side by side behind
   the edge, both on the same metadata epoch (a candidate that needs a new
   epoch is not a canary: it is a migration, with its own checkpoint).
2. Route a cohort (a header or a share of sessions) to the candidate for a
   fixed window. Compare error rate, p95 latency and result checksums of a
   fixed query set between the cohorts.
3. Roll back by routing every session to the current release. Pass: no
   session errors during the switch, the candidate drains, and the current
   release serves every query of the fixed set with the same checksums.

## 5. Multi-host benchmarks (STAB-5, R23, R25 to R27)

Needs the hosts and TLS above. Then run the Benchmarks workflow's harness
(`backend/tests/benchmark/engine/tpch_gateway.py` and `tpch_load.py`)
against a gateway whose scheduler has executors on every host, at SF5 and
SF10, with 1, 8, 32 and 64 sessions (PERF-9). Record per query the warm and
cold times, CPU and peak memory per host, bytes read per host, shuffle bytes
and spill, with the same measures on one host as the baseline. Pass: every
answer matches, and each added host reduces the time of the large scans
(Q1, Q9, Q18, Q21). Kill one executor during a run and check the statement
completes or fails cleanly before any row is sent.
