# Engine benchmark

## BI harness

[`cases.py`](cases.py) holds BI cases over the TPC-H lab dataset
(`python -m tests.benchmark.tpch_lab.seed` prints its SQL).
[`runner.py`](runner.py) runs them in a serial reference pass, a warm-up pass,
closed-loop runs at each concurrency and open-loop runs at each arrival rate.
`EnginePortExecutor` runs the cases through the Engine Port
(`app.sql_frontend.engine`) as one caller with one role, and `HttpExecutor`
through `POST /query/execute`. [`oracle.py`](oracle.py) compares results
losslessly and [`report.py`](report.py) aggregates the raw records; the
report states correctness first and is "not signed off". See
[BASELINE.md](../../../../docs/architecture/native-engine/BASELINE.md).

## TPC-H on the gateway (W5 R14)

[`tpch_gateway.py`](tpch_gateway.py) measures the LakeSpace engine on TPC-H.
It generates the eight tables at a scale factor with DuckDB, starts a
gateway on the disposable catalog stack (`engine/catalog-stack`, Polaris and the
RustFS object store) and loads the tables into Iceberg with `CREATE TABLE ... AS SELECT`
from the generated Parquet. It then runs the 22 TPC-H queries through Flight
SQL, one session and one statement at a time: one cold pass, then warm passes.
The engine runs dbgen's query text with two spellings in LakeSpace's own form
(`DATE_PART(year, t)` for `EXTRACT(YEAR FROM t)`, `SUBSTRING(s, a, n)` for
`SUBSTRING(s FROM a FOR n)`), as TPC-H allows for minor syntax variants.
The same queries also run over the Parquet files as the gateway's static
tables. DuckDB answers every query over the same files.

Each result is compared under the query's written ORDER BY/LIMIT contract
(`CONTRACTS` in the script, checked against dbgen's query text at the start).
Rows may change places only among rows tied on the ORDER BY keys; rows of a
query without ORDER BY compare as a multiset, so a duplicate row counts as
often as it occurs; and at a LIMIT cut, rows tied on the keys may differ,
because SQL leaves open which of them survive. The report states each match's
order (`exact`, `ties_reordered`, `limit_boundary_tie` or `unordered`) and its
values: `exact`, or `within_tolerance` when a number equals DuckDB's only within
the tolerance (relative 1e-9, absolute 0.011). Tolerance is never reported as
exact equality.

With `--ballista N` it then starts a Ballista scheduler and `N` executors
(2 task slots each, all from `LAKESPACE_GATEWAY_BIN`) and a second
gateway whose reads of the same database go to them, and runs the Iceberg
track again as `iceberg_ballista`. Each query records how many scan
partitions the executors ran; 0 means the gateway kept the statement (see
[DISTRIBUTED_WORKERS](../../../../docs/architecture/native-engine/DISTRIBUTED_WORKERS.md)).

With `--starrocks-image` it then starts that StarRocks all-in-one image on the
host network as a **CI-only baseline**; StarRocks is never part of the
product. `starrocks_iceberg` reads the same Iceberg tables through an external
REST catalog on the same Polaris, as the planner principal with vended
credentials. Nothing writes the tables after the load, so StarRocks reads the
snapshot LakeSpace read. `starrocks_native` reads StarRocks' own copy of them
(`CREATE TABLE ... AS SELECT`, then `ANALYZE TABLE ... WITH SYNC MODE`).
StarRocks runs with its query cache and its data cache off, so it reads from
the object store as LakeSpace does; the report lists the session settings it
accepted. Its query text is dbgen's, with `SUBSTRING(s, a, n)`.

With `--duckdb-iceberg` DuckDB, the same version that generates the data,
reads the same Iceberg tables with its `iceberg` extension as a second
**CI-only baseline** (`duckdb_iceberg`). Each table's current metadata file
and the storage credentials Polaris vends for it are read once through the
REST catalog as the planner principal; DuckDB then reads each table with
`iceberg_scan` of that file, so it makes no catalog call per query while
LakeSpace loads the table from the catalog for every statement. It runs in
the harness process with its default threads, and its query text is dbgen's
own. Its peak resident memory is that process's (`duckdb`), which also holds
the idle answer connection. A DuckDB error or wrong answer leaves that query
out of the comparison without failing the run. When a baseline ran, the
report opens with every engine's warm p50 per query side by side and the
fastest of those that answered correctly.

Engines run one after another on the same host, with the same passes. The
gateway's result cache would answer a repeated query from memory, so the run
reads the gateway's `lakespace_gateway_result_cache_hits_total` before and
after its tracks and fails if any answer came from the cache. On the
`iceberg` track it also reads `lakespace_gateway_scan_io_total` around every
attempt, so the report lists each query's reads (catalog loads, metadata
files, manifest lists, manifests, Parquet opens, footer and Parquet bytes,
and what the scan cache answered) for
its cold attempt and its last warm one, and the gateway's
`lakespace_gateway_statement_stage_micros_total`, so the report also splits
each query's last warm attempt into stages measured on the gateway
(prepare with its catalog share, handoff, first batch, execute, transfer)
beside the client's time, with the row groups the scans planned and
skipped. The report
compares each pair of tracks on the queries both answered correctly: the
other engine's warm p50 divided by LakeSpace's, per query and as a geometric
mean (above 1 means LakeSpace was faster). Timings are reported, never gated.

CI's "Engine TPC-H SF1 benchmark (gateway, Ballista, StarRocks baseline)" job
runs it with `--ballista 2`, `--duckdb-iceberg` and StarRocks 4.2.1 pinned
by digest, on release
builds of the gateway and the worker, and keeps the output as the
`tpch-sf1-gateway` artifact.

The "Benchmarks" workflow (`.github/workflows/bench.yml`) runs the same
harness at a larger scale factor (5 by default) nightly on main and on
demand (Actions, "Run workflow", with the scale factor and warm passes as
inputs), without Ballista or the A/B, and keeps the output as the
`tpch-sf<scale>-gateway` artifact. There the tables are larger than the
caches, so it shows whether a gain measured at SF1 holds on more data.

On a pull request the job also builds the gateway from the pull request's
base and runs a same-run A/B (`LAKESPACE_GATEWAY_BASE_BIN`): after the
cache tracks, both gateways start side by side with the `iceberg_data_cache`
settings, each fills its cache with one pass over the 22 queries (answers
checked), and then each query runs 4 rounds of 2 warm passes on each, the
side that goes first alternating. `ab.json` keeps every pass, each query's
medians and their ratio (the change over its base), and the geometric mean
of the ratios; the report states it. Runs on different runners moved by
±10–50% per query, so a change is judged on this comparison, not on
totals from two runs. A wrong answer on either side fails the run.
To run it by hand, start the catalog stack (see its README; check
`docker compose ls` first) and build the gateway:

```sh
cd backend
LAKESPACE_GATEWAY_BIN=../engine/target/release/lakespace-gateway \
LAKESPACE_INSPECT_TEST_CATALOG=../engine/catalog-stack LAKESPACE_BENCH_PROFILE=release \
uv run --locked --with duckdb==2.0.1 python -m tests.benchmark.engine.tpch_gateway \
    --scale 1 --warm 5 --out <output directory>
```

The output directory gets `environment.json`, `raw_results.jsonl`,
`summary.json`, `report.md` and the gateway's audit log. The gateway's
configuration holds the stack's credentials; it is written to a private
temporary directory and removed after the run.

The run passes only when every table loads in full and each LakeSpace track
(`iceberg`, `parquet` and, with `--ballista`, `iceberg_ballista`) runs all 22
queries with one cold and `--warm` warm attempts (six by default), each
matching DuckDB, and no answer came from the result cache. A load error, a
query error (also on a warm attempt after a good cold one), a mismatch, a
missing track, query or attempt, a result-cache answer, or a run that aborts
part way exits 1. A StarRocks track must run, but a StarRocks error or wrong
answer only leaves that query out of the comparison; the report shows it. The report and the raw results are still written; the
report lists every failure first and marks the totals of an incomplete track
as partial. A green CI job therefore means a complete run, but read the
artifact for the numbers.

### Optional mixed Flight SQL load

Pass `--mixed-load` to `tpch_gateway` to start a separate cache-enabled gateway
after the serial tracks and before the disposable tables are dropped. This
requires Linux /proc and the same catalog stack as the ordinary TPC-H run.
Use a fresh output directory. For example, from backend/ with the stack ready,
the release binary selected and DuckDB installed:

```bash
python -m tests.benchmark.engine.tpch_gateway --scale 5 --warm 5 \
  --mixed-load --mixed-seconds 300 --mixed-identity shared \
  --mixed-soak 1800 --out /path/to/new/output
```

Each client holds its own authenticated Flight SQL session. The default
`--mixed-identity distinct` signs each session for a separate read-only
principal. With `--mixed-identity shared` all sessions use the same principal
and role, with unique signed session IDs. Run both with the same pool settings.
The same seeded order repeats blocks of 12 one-month orders KPIs,
five analytical queries (Q3/Q7/Q12/Q19/Q20) and three rotating through four
heavy queries (Q9/Q17/Q18/Q21). KPI answers are compared exactly after
canonicalization. TPC-H queries keep their existing order and value contracts.
Cached results are disabled and any result hit fails the run.

Use `--mixed-slots 3 3 2` to test an eight-slot pool on the mixed track only.
The three shares are interactive, analytical and heavy. The benchmark uses an
8 GiB memory pool, 16 GiB spill limit, 64 waiting places and 30 s queue timeout.
The gateway classifies each statement independently of the benchmark labels.
Omitting the option preserves the gateway pool settings. The local SF5
Parquet screen on four CPUs found queue timeouts at 32 sessions with every
class split tested, including splits that met the dashboard latency target.
Treat these settings as experimental. Compare against an
equal total FIFO pool as well as the product default.

Closed-loop phases use 1, 8, 32 and 64 clients for 120 seconds per level.
Use `--mixed-seconds 300` for a longer sample. Through 32 sessions, every
request must succeed, every session must be served and each workload group
must finish work. At 8 and 32 sessions at least 100 dashboard requests must
match, with end-to-end p95 at most 1 s and 2 s respectively. At 32 sessions
the heavy workload p95 must also be at most 120 s. Latency includes dispatch
lag and the initial burst. At 64 sessions require progress in every group,
only attributed admission refusals and a successful post-drain probe within
2 s. The phase records probe latency separately from the delay between the
last completion and the probe. A missed gate records `limited_at`, stops
escalation before open-loop and soak, and makes the CLI exit 1. A missing
phase fails its gate. Repeat undersampled trials at longer duration.

For a targeted diagnostic, `--mixed-level 32 --mixed-count 200` sends
exactly 120 dashboard, 50 analytical and 30 heavy requests. Refusals count
towards the budget. `--mixed-count` replaces `--mixed-seconds` per closed
phase. The optional `--mixed-level` selects only 1, 8 or 32 sessions. Either
option skips open-loop and disallows soak. The summary marks the run as
`diagnostic`. A diagnostic cannot certify the full sequence. Compare controls
and candidates in alternating order on the same gateway binary, data, cache
state and limits. Keep individual trials and compare resource costs only
when the completed work matches.

For local operator-level investigation add `--mixed-memory` to `--mixed-load`.
Without a preset pool or class shares this selects FIFO with 16 running places,
8 GiB memory, 16 GiB spill, 64 waiting places and a 30 second queue timeout.
It enables memory diagnostics only on the mixed gateway. Each phase writes
`memory.jsonl` with the zero-based index of the matching entry in
`requests.jsonl`. Admission refusals have no stream. An arrival without a free
client never reaches the gateway. Duplicate or missing audit events fail the
diagnostic. A reservation refusal may lead to a successful spill. Only a
terminal error counts as a failed query. Use a separate uninstrumented run
under the same limits for timing.

To test local physical operators independently, use
`--mixed-local-shared-build` for narrow hash builds or
`--mixed-local-run-sum` for partial decimal sums over adjacent keys.
Both require `--mixed-load` and default to off. They only affect local
gateway execution, including read-only Iceberg scans and local Parquet
fixtures. The shared build heuristic targets two to four partitions.
The sum rule tolerates unsorted keys and can increase
exchange volume on scattered data. Keep input files, active slots,
time limits and target partitions identical between trials. Check
`EXPLAIN ANALYZE` for the probe exchanges and `RunSumExec` before
attributing a timing change to either option. Use separate processes
for memory diagnostics and latency measurements.

Use `--mixed-compact-sort-views` independently to evaluate the local
hash-join to full-sort optimization. It has the same pool settings as
`--mixed-memory` and leaves profiling off unless both flags are given.
Compare only runs with identical data, pool limits and scheduling. The
serial and distributed tracks are unchanged.

For mixed-load experiments, add `--mixed-adaptive` together with
`--mixed-slots SHORT NORMAL HEAVY`. Compare to the same split without
adaptation and FIFO with the same total places. The summary reports
sampled minimum and maximum background admission targets when present.
Use `--mixed-early-admission` with `--mixed-adaptive` to react to queued
dashboard requests. When dashboard reads borrow more than their share,
the temporary background target falls to two until an aged waiter or the
end of the burst restores the regular target. With `--mixed-slots`,
`--mixed-pressure-partitions` limits busy local background reads to two
target partitions. Concurrent interactive reads share a CPU-based planning
budget. A single interactive read competing with busy background work
also targets at most two. The explicit `--mixed-local-partitions LIMIT`
(1 to 1024) remains an upper bound.

For an adaptive pool, `--mixed-max-interactive LIMIT` caps simultaneous
interactive grants. It requires `--mixed-adaptive` and a positive limit
leaving at least two slots for other classes. A lower cap can move time
from execution to the queue. Measure client latency including that wait.
With `--mixed-pressure-partitions`, independently test
`--mixed-single-partition-background` to target one partition for new
local background reads when background grants alone reach the available
CPU count, with a minimum of two grants. Both options are off by default.

For example, hold `--mixed-load --mixed-count 200 --mixed-level 32
--mixed-slots 3 4 9 --mixed-adaptive --mixed-early-admission
--mixed-pressure-partitions` constant. Compare a control without a cap
with limits 2, 3 and 4, then vary only the background setting for the
same limit. Repeat with both values of `--mixed-identity` and check
progress, rejection reasons, memory and spill alongside p95 latency.

Where Linux provides per-thread `schedstat`, `resources.jsonl` also
records cumulative phase-local `sched_cpu_ns`, runnable `sched_wait_ns`
and `sched_thread_intervals`. Only consecutive observations of the same
thread with nondecreasing counters contribute. The sums omit thread churn
and can exceed wall time. Zero wait can reflect disabled kernel accounting.
Compare with gateway CPU ticks, cgroup throttling and admission times.
These counters cannot attribute a thread's wait to a specific query.

Test `--mixed-early-dimension` and `--mixed-large-join-filters` separately.
`--mixed-join-reduction` continues to enable both. Use
`--mixed-grouped-join-filter` for eligible joins before grouping and
`--mixed-aggregate-reuse` for eligible repeated sums.
The CLI never opts into immutable static Parquet reuse. A local fixture
using the Python harness directly can set `immutable_parquet_reuse=True`
only with aggregate reuse and unchanging, verified files for the entire run.
These flags leave serial execution unchanged. Start with all options off,
keep timeout, queue, data, memory and client settings identical, and
check rejection counts, per-class progress, CPU, spill and recovery
alongside client latency. A shorter dashboard p95 with queue timeouts
at 32 sessions still fails the mixed-load objective.

At phase end the harness waits up to two seconds for outstanding cleanup and
records `pool_after_drain`. Slots and queue must be empty. Pool memory and
spill must be at or below their pre-phase values. RSS may remain above its
starting level after cleanup.

Once all four stages pass, open-loop phases use the highest fully
served concurrency for 60 seconds at 50%, 80%,
100% and 120% of the best fully served closed-loop throughput. Open-loop time
includes delay from scheduled release. A request with no free session is
recorded as client_at_capacity, separate from gateway rejections. Optional
soak uses the highest fully served level. A correctness error, unexpected
gateway error, incomplete metrics, pool that fails to drain, failed recovery
probe or blocked soak fails the run. Check limited_at and outcomes even when
the measurement completed. Completion alone does not establish a service SLO.

Each phase writes `requests.jsonl` in completion order, with a zero-based
`submission` to reconstruct the offered sequence. It records the workload
group and client times for schema and first batch when available.
`admission.jsonl` references the zero-based line in `requests.jsonl` and
records the gateway class, queue time, refusal reason or stream timings,
including poll counters and planning partition limit when available.
`fifo` indicates admission without class scheduling. Client-side drops
have no gateway decision. In `summary.json`, `groups` drives the service
objectives and `admission_classes` describes actual scheduling decisions.
These can differ for the same request. Percentiles use successful requests. p99 with
fewer than 100 is marked unreliable. Throughput includes drain time.
CPU, physical I/O and RSS refer to the gateway process. Where available,
cgroup v2 throttling deltas cover every process in the same quota. A separate
thread samples gauges in `resources.jsonl` at 250 ms intervals and can miss
peaks. It sums active and waiting counts by class and retains the oldest
wait across pools. Mid-phase timeouts increment `missed_samples`. The first
and last samples are required. The queue depth integral estimates total
waiting time across statements.
Compare only like-for-like data, resource budgets, cache policies and clients.
Never publish the working directory or private gateway logs with a report.


## Star joins on the gateway

The Benchmarks workflow runs SSB and a four-query TPC-DS subset once per
workflow on trial 1. To reproduce the subset, use the gateway and disposable
catalog setup above and run from `backend/`.

```sh
uv run --locked --with duckdb==2.0.1 python -m tests.benchmark.engine.ssb_gateway \
  --workload store_sales --scale 1 --warm 3 --out /tmp/tpcds
```

DuckDB generates SF1 with dsdgen. The gateway loads the same six Parquet
tables used for the reference answers. Q3, Q52, Q55 and Q96 keep their
original numbers in the raw attempts, failures and summary. The report
records the SQL digest and table counts. A short load, a missing query, a
wrong answer, an incomplete series or a gateway result-cache hit fails the
run. The timings cover these queries only and do not represent a full
TPC-DS result. The default workload remains SSB.

The TPC-H Ballista track records each successful attempt’s scan partition
p50, p95 and maximum elapsed time in milliseconds, plus rows, bytes read
and partition counts per executor. See `partitions` in the raw attempts
and query summary. Times cover scan partitions, including any retries
reported by the executors. They exclude other stages. A zero count means
no executor reported a completed scan.

## Stream pipelines on the gateway

[`pipeline_gateway.py`](pipeline_gateway.py) measures `CREATE STREAM
PIPELINE`. DuckDB generates an `orders` fact table and a `customers`
dimension (`--orders`, default 2,000,000; `--customers`, default 100,000),
and the gateway loads both into Iceberg. Two query shapes, a `GROUP BY`
over the join (`grouped`) and one row per order with `PRIMARY KEY`
(`keyed`), each run once as LakeSpace chooses (`AUTO`) and once with
`REFRESH_MODE = FULL`, the baseline that recomputes the whole query.

```sh
uv run --locked --with duckdb==2.0.1 python -m tests.benchmark.engine.pipeline_gateway \
  --out /tmp/pipeline
```

It times, from the engine database's run records:

- **One change at a time:** an `INSERT`, `UPDATE` and `DELETE` of each
  `--changes` size (default 1, 1,000 and 100,000 rows), `--repeats` times,
  with one pipeline following and the others suspended. Freshness is the
  source commit to the end of the first run that started after it.
- **Continuous inserts:** both `AUTO` pipelines following a writer that
  inserts `--stream-rows` orders every `--stream-every` seconds for
  `--stream-seconds`.
- **Compaction:** reads of the keyed target after the stream's runs, then
  after one compaction.

After every change each target is compared with its query over the current
sources; a difference, a failed run or a timeout fails the run. Timings are
reported, not gated.
