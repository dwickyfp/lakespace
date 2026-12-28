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
(`lakespace-worker`, 2 task slots each, `LAKESPACE_WORKER_BIN`) and a second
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
runs it with `--ballista 2`, `--duckdb-iceberg` and StarRocks 4.2.0 pinned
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
uv run --locked --with duckdb==1.1.3 python -m tests.benchmark.engine.tpch_gateway \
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

## Star joins on the gateway

The Benchmarks workflow runs SSB and a four-query TPC-DS subset once per
workflow on trial 1. To reproduce the subset, use the gateway and disposable
catalog setup above and run from `backend/`.

```sh
uv run --locked --with duckdb==1.1.3 python -m tests.benchmark.engine.ssb_gateway \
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
uv run --locked --with duckdb==1.1.3 python -m tests.benchmark.engine.pipeline_gateway \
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
