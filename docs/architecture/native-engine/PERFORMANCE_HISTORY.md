# LakeSpace performance history

This page records the work done to make LakeSpace faster, in order, with what
was measured. It keeps the history in one place, so the next change can be
compared with the last and a dropped idea is not tried again blind.

[BASELINE.md](BASELINE.md) holds the full benchmark method and the detailed
write-up of rounds 0 to 3. This page summarizes those and records everything
after them.

**Each performance pull request adds an entry here**, newest first, in the
form described in [How to add an entry](#how-to-add-an-entry).

## How to read the numbers

These conventions apply to the standard CI comparison. Local experiments
and larger scale factors specify their own data path, host and repeat count.

- The benchmark is TPC-H at scale factor 1 in CI (job `engine-tpch`, artifact
  `tpch-sf1-gateway`). Each query runs one cold pass and 5 warm passes, one
  statement at a time. Every answer is checked against DuckDB; a run that
  gets a query wrong fails.
- Each run happens on one shared GitHub runner (4 CPUs, 15.6 GiB), with the
  catalog, the object store, the gateway and the client on that one host.
  Runner speed varies by up to about a third between runs: the same code took
  5.88 s in one run and 7.81 s in another. **Compare runs by ratios taken
  within each run** (LakeSpace against StarRocks on the same Iceberg tables,
  or against StarRocks native), not by totals across runs.
- "Warm total" is the sum of the 22 queries' median warm times.
- "Geomean vs native" is the geometric mean, over the 22 queries, of
  StarRocks-native time divided by LakeSpace time. 1.0 means equal and higher
  is faster.
- "Cache off" is the Iceberg track with the data block cache off. "Cache on"
  is the same track with the 512 MiB in-memory data cache.
- Result caches are off on every engine (`USE_CACHED_RESULT = FALSE` for
  LakeSpace). StarRocks runs on its default settings. Nothing is tuned per
  query.
- Single runs only. Where a run is the only one, it shows a direction, not a
  trend.

### Comparing independent paired trials (B01)

The Benchmarks workflow publishes `tpch-paired-report/paired.json` for
three successful paired trials. Each ratio compares the candidate with its
base on the same host. The report keeps host details and sums of warm query
medians separate because hosted runners can differ. It reports the median
and sample variance of the three ratios and lists queries slower in all
three trials. Three observations cannot establish tail latency.

Replaying SF5 run 50067433815 gave a median geometric mean ratio of 1.2019
and sample variance 0.004197. The runners included both AWS and Azure.
An incomplete set, mixed revisions or datasets, failed correctness checks
or reported result-cache hits invalidate the comparison.

### Concurrent cold reads (R06, 2026-12-18)

Eight synchronized readers of one 131,072-row Parquet group on the
in-memory Iceberg store produced seven distinct Arrow buffers before
coordination. With coordination, all eight saw one buffer in ten
consecutive local repetitions. This measures duplication, not latency
on a remote store. All rows are compared against the source.

Only identical storage scopes, immutable file generation, group and
missing columns share a notification. The registry accepts 256 concurrent
fills, up to 32 waiters each and projections up to 128 missing columns.
A waiter rechecks its own cache after at most one second. Overflow,
cancelled or failed fills and evictions can cause independent reads.
A late result cannot refill the cache after same-size invalidation.

### Cold reads and cache weights in CI

Run 50193316060 passed after a Docker registry EOF on the initial
Polaris pull. SF1 geomean ratio was 1.0282. Concurrent reuse is
checked separately because the timing harness runs one query at a time.
Run 50195050410 reported 401,972,216 decoded bytes and 133,674,694
block bytes in the Q12 cache peak sample, with a gateway peak RSS of
738.1 MiB. These figures have different clocks. The cache weights do
not account for all resident memory.

### Integration and block size trials (2026-12-18)

At `d96a3a5d7`, CI 50209254260 gave a Q12 SF1 latency ratio of
0.840 and suite geomean ratio of 0.9736. SF5 run 50209254213
returned 0.936, 0.874 and 0.991 for Q12 and a median suite geomean
ratio of 0.9485. Q4 lost all three trials (median 1.155). Q16 was
variable at 0.604, 1.410 and 1.326. This comparison included R06
and R07 and does not isolate the estimator.

Separately, `976e432e5` against `1dfaf0950` in 50202445496 reduced
aligned block size from 1 MiB to 256 KiB. Three SF5 suite geomean
ratios were 0.8751, 0.9240 and 0.7813. Median ratios were 0.858 for
Q12 and 0.454 for Q4. Q3 and Q17 lost every trial (medians 1.062
and 1.084). Q12 went from 523–556 MB fetched on the earlier SF5
estimate trial to 242–252 MB on the small-block candidate. These
byte counts are across different runs. Test the combined changes
against main before drawing a conclusion.

The next measurement splits time spent widening compact columns into
`decoded_decimal_widen_nanos` and `decoded_other_widen_nanos`.
Both exclude unchanged arrays. They sum across partitions and can
overlap, so neither is a fraction of client elapsed time.

## Totals over time

| Date | Run | Commit | LakeSpace cache off, warm | LakeSpace cache on, warm | StarRocks on Iceberg | StarRocks native | DuckDB on Iceberg | Geomean vs native (off / on) |
|---|---|---|---:|---:|---:|---:|---:|---|
| 2027-01-01 | [53134181288 (#924, pool defaults from measured options)](#pool-defaults-from-measured-options) | 5807c49c3 | 4.23 s | 0.89 s | 5.44 s | 1.61 s | 1.48 s | 0.359 / 1.735 |
| 2027-01-01 | [Local Parquet, SF5 warm 44.02 → 40.83 s and mixed SF5/SF10](#mixed-flight-sql-load-on-local-parquet) | 5c1491f1 + experimental tree b44885f2 | — | — | — | — | — | — |
| 2026-12-28 | 52310782359 (#875, disk tier on by default) | 6a11cc73a | 8.91 s | 1.47 s | 12.00 s | 2.44 s | 20.11 s | 0.268 / 1.626 |
| 2026-12-28 | local SF1, cloud host (#870 final) | 870d4e1 | 8.30 s | 1.82 s | 11.74 s | 2.90 s | not run (Trino 23.62 s, 21 queries) | 0.337 / 1.554 |
| 2026-12-28 | local SF1, cloud host (#870) | 3aa823e | 8.03 s | 1.33 s | 9.89 s | 2.38 s | not run (Trino 18.65 s, 21 queries) | 0.279 / 1.659 |
| 2026-12-15 | 49434242198 (#801, B1) | cf832a9c6 | 5.32 s | 2.12 s | 8.94 s | 2.13 s | 11.95 s | 0.373 / 0.981 |
| 2026-12-15 | 49371869151 (#800, A5) | f0b066c2d | 6.25 s | 2.79 s | 9.77 s | 2.34 s | 13.28 s | 0.368 / 0.849 |
| 2026-12-15 | 49366741160 (#799, dropped) | c3c49d4c9 | 5.90 s | 4.33 s | 9.63 s | 2.35 s | 12.98 s | 0.377 / 0.519 |
| 2026-12-14 | 49334712296 (#794) | a94eb3dc9 | 6.61 s | 4.51 s | 9.74 s | 2.20 s | not measured | 0.323 / 0.470 |
| 2026-12-14 | 49311579453 (#793) | 2986d56eb | 5.88 s | 4.40 s | 9.31 s | 2.44 s | not measured | 0.381 / 0.515 |
| 2026-12-14 | 49305537651 (#792, slower runner) | 84ae76ea2 | 7.81 s | 5.56 s | 11.71 s | 2.91 s | 16.61 s | 0.364 / 0.504 |
| 2026-12-14 | 49272722907 (#790 final) | 0ef00bcaf | 6.08 s | 4.53 s | 9.83 s | 2.61 s | not measured | 0.395 / 0.537 |
| 2026-12-14 | 49246496640 (data disk tier) | e0ec43069 | see [BASELINE](BASELINE.md#data-block-disk-tier-data-cache-plan-step-3) | — | — | — | not measured | — |
| 2026-12-14 | 49227914843 (data cache in memory) | 643b7870e | 5.91 s | 5.37 s | — | — | not measured | — |
| 2026-12-14 | 49202369077 (phase 3) | 80eedad12 | 5.80 s | not built | ratio 0.61 | — | not measured | — |
| 2026-12-14 | 49199900478 (phase 2) | dbc6dd868 | 6.47 s | not built | ratio 0.66 | — | not measured | — |
| 2026-12-14 | 49197152840 (phase 1) | 4137d91df | 8.61 s | not built | ratio 0.83 | — | not measured | — |
| 2026-12-14 | 49195060923 (phase 0) | 35ecc4a6d | 8.27 s | not built | ratio 0.90 | 2.37 s | not measured | — |
| 2026-12-14 | 49149673830 (roadmap start) | 769228905 | 7.75 s | not built | ratio 0.93 | 1.59 s | not measured | — |
| 2026-12-07 | 47771873869 (first signed run) | 409410457 | 16.06 s | not built | not run | not run | not run | — |

"Ratio" in the StarRocks-on-Iceberg column means LakeSpace's warm total
divided by StarRocks on Iceberg's, in the same run, as BASELINE.md recorded
it then. Below 1.0, LakeSpace was faster.

The DuckDB, StarRocks-on-Iceberg and StarRocks-native tracks exist only from
the runs that added them. The DuckDB track exists only from #792, so runs on
branches cut before #792 merged don't have it.

## Entries

### Evolved tables keep the direct read path

On 2 January 2027 a table whose schema changed reads through the direct
path when every column the scan reads is a plain top-level primitive, each
older schema holds it with the same type or one that promotes to the
current one (int to long, float to double, decimal precision at equal
scale), its initial default is a primitive or absent, and the table has no
name mapping and no row lineage. Until then any added, renamed or promoted
column among the read columns sent the scan to iceberg-rust's field-ID
reader (`names_stable` false). The planner now also records `ids_mapped`
(`parquet_read.rs::mapped_by_id`), and the decoded reader finds each column
by field ID (`decoded.rs::columns_of`): a column missing from an older file
takes its default or NULL, a promoted column is cast, a file without field
IDs is refused, and statistics pruning is skipped for a file whose names or
types differ. A column added later that is an identity partition source
stays on the field-ID reader, which fills it from the file's partition data.
Ranges with delete files stay on the field-ID reader, as before.

Local, SF1 `lineitem` split into two tables that each hold half the rows
from a CTAS and half from a later `INSERT`. On the evolved table, between
the two writes: `ADD COLUMN l_note VARCHAR DEFAULT 'none'`, `RENAME COLUMN
l_comment TO l_remark`, INT to BIGINT and REAL to DOUBLE on two extra
columns, and `ADD COLUMN l_score INT`. Product data disk cache, median of
two rounds with the binaries alternating, warm is the best of three
repeats after the first run. Answers matched between the tables and the
binaries, and the old rows read `l_note = 'none'` and `l_score` NULL.

| Query | Plain table, new binary | Evolved, before | Evolved, after |
| --- | --- | --- | --- |
| Widened columns, group by and sum | 22 ms | 43 ms | 21 ms |
| Renamed column, `LIKE '%final%'` | 44 ms | 154 ms | 45 ms |
| Q1 on unchanged columns | 85 ms | 84 ms | 90 ms |
| Q6 on unchanged columns | 19 ms | 20 ms | 19 ms |

Before, both changed-column queries read no direct ranges; after, they read
the same 24 ranges as the plain table. The Iceberg Java fixture test
`stable_projection_across_three_partition_specs` now checks that the
renamed column and the column added with default 7 are read directly.

### Kept plans no longer hold their hash tables in the pool

On 2 January 2027 the plan cache in `lakespace-sql` (`plan_cache.rs`) puts
back a reset copy of a read's physical plan when the read ends, instead of
the plan that ran. The plan that ran keeps its operators' state until it is
dropped: a hash join's build side, with its memory reservation in the
workload pool, stayed in every kept plan between runs. A plan is kept per
principal, role and query, so with eight readers each running the same
thirteen queries the cache held about 4 GB of a 4.6 GB pool on a 15.7 GiB
host, and the next statement's hash join was refused with
`LAKESPACE_RESOURCE_EXHAUSTED` because a build side cannot spill. The new
test `a_kept_plan_holds_no_memory_between_runs` found 101 bytes still
reserved after one small join before the change, and none after it.

**Measured** with the mixed Flight SQL load (`tpch_load.py`, distinct
principals, 60 s a phase, answer cache off) on local Iceberg TPC-H SF5 with
the product cache settings, same host as the entries below:

| Phase | Before: requests, refusals | After: requests/s, all correct | Dashboard p95 | Heavy p95 |
|---|---|---|---|---|
| 1 session | 489 to 536, none | 10.69 | 19 ms | 489 ms |
| 8 sessions | 273 to 583, 4 to 8 refused | 9.92 | 297 ms | 3.88 s |
| 32 sessions | not reached | 8.64 | 924 ms | 11.74 s |
| 64 sessions | not reached | 8.90 | 767 ms | 21.86 s |
| open 50/80/100/120% of 10.69/s | not reached | 5.35, 8.43, 8.84, 9.63 | 133 to 903 ms | 1.10 to 16.99 s |

At 32 sessions Q21 waited for admission 6.3 s at p95 and ran 5.5 s, Q18
waited 6.4 s and ran 5.6 s. Every phase passed the load's acceptance gates, every recovery probe was
correct within 23 ms, and the pool drained after each phase. Serially, two
alternating rounds at SF5 against the build before: cold 9.79 and 9.22 s
became 8.86 and 9.00 s, warm 3.85 and 3.84 s became 3.81 and 3.77 s.

The same load at SF10 (60 million `lineitem` rows, generated by DuckDB
and loaded into Iceberg on the same host) also passed every gate:

| Phase | Requests/s | Correct | Dashboard p95 | Heavy p95 |
|---|---|---|---|---|
| 1 session | 4.63 | 278 of 278 | 25 ms | 1.16 s |
| 8 sessions | 3.91 | 247 of 247 | 518 ms | 9.51 s |
| 32 sessions | 3.85 | 298 of 298 | 1.23 s | 25.31 s |
| 64 sessions | 4.21 | 383 of 401 | 1.01 s | 39.86 s |
| open 50/80/100/120% of 4.63/s | 2.32, 3.59, 3.70, 3.42 | all that ran | 166 ms to 1.65 s | 2.00 to 27.05 s |

At 64 sessions the 18 others were `queue_timeout` refusals, each counted
by the pool's admission counter, and the recovery probe answered correctly
in 55 ms. At 8 sessions the monthly `orders` aggregate sent its first
batch in 202 ms at p50 and 497 ms at p95.

**Tried and dropped** on the way, each with the same load before the cause
was found:

- Running a read again when the pool refuses it memory before its first
  row, once others free enough. The refused attempt's built hash tables
  stay referenced by the statement's plan while it waits, so it waited for
  memory it held itself (Q9 waited 30 s and still failed).
- Holding new background grants while such a read waits: 273 requests in
  the 8-session phase instead of 470, heavy p95 29.5 s.
- Letting operators that can spill hold at most half of the pool: 583
  requests and 6 refusals at 8 sessions. Not needed once kept plans hold
  no memory, so not kept.

### RustFS request size, measured and left at 8 MiB

On 2 January 2027 ranged GETs against the local RustFS 1.1.0 of the
catalog stack read three TPC-H SF1 lineitem objects (408 MiB) in full at
each request size, with 4 and 16 requests in flight, two passes each, from
one Python client on the same host. RustFS CPU is its process time during
the pass. The raw results stay outside the repository with the run's notes.

| Request | MiB/s, 4 in flight | p95, 4 | MiB/s, 16 in flight | p95, 16 | RustFS CPU a pass |
|---|---|---|---|---|---|
| 256 KiB | 119 to 123 | 13 ms | 119 to 120 | 63 to 67 ms | 2.1 to 2.3 s |
| 1 MiB | 446 to 460 | 14 ms | 479 to 482 | 61 ms | 0.7 s |
| 2 MiB | 758 to 766 | 15 to 16 ms | 714 to 722 | 66 to 68 ms | 0.5 s |
| 4 MiB | 611 to 708 | 47 to 50 ms | 377 to 548 | 164 to 218 ms | 0.6 to 1.0 s |
| 8 MiB | 577 to 774 | 64 to 82 ms | 338 to 439 | 455 to 469 ms | 0.5 to 1.2 s |
| 16 MiB | 494 to 522 | 189 to 210 ms | 405 to 438 | 762 to 832 ms | 0.7 to 0.9 s |

At 256 KiB the client, not RustFS, sets the rate. 2 MiB is the steadiest
and, with 16 in flight, about twice as fast as 8 MiB with a seventh of its
p95. A gateway that joins cold block runs up to 2 MiB instead of 8 MiB
(`COLD_RUN_BYTES`) was then measured end to end, four alternating rounds
against the same build: TPC-H SF1 cold was about 2.5% faster in five of
six rounds, but SF5 cold was 13.38, 13.62, 13.15 and 13.42 s against
13.61, 12.44, 12.89 and 13.50 s, and warm moved both ways. The gateway
keeps 8 MiB because the end-to-end result is within noise.

### Star joins order their filtered dimensions first

On 2 January 2027 `lakespace-sql` gained `star_order.rs`, a logical rule
that runs after DataFusion's own rules and before `EarlyDimension`. A chain
of plain inner equijoins where every key pair joins one fact relation to one
dimension, and no dimension's columns meet another join, is rebuilt with the
dimensions that carry a filter on their own scan first, in written order,
and the rest after them. The qualified output schema is restored exactly or
the rewrite is declined. The rule starts only from the first node above a
chain that is neither a join nor a projection passing columns on, so a star
inside a longer chain (TPC-H Q21, whose `nation` joins `supplier`) keeps the
order the other rules chose. SSB Q4.1 lists `dates` first; before this rule
all six million fact rows at SF1 went through the join with the unfiltered
`dates` before `customer`, `supplier` and `part` could drop any.

The same change makes the decoded cache's dictionary lookup answer false
for a null answer in one pass (the null-keeping variant from #930 wrote a
second bitmap per row and slowed scan filters, Q10's by half), and writes a
filter's answers for the rows an earlier conjunct kept through their
positions instead of walking every row.

**Measured** on the same local host and stack as the entry below, four
alternating rounds of a fresh gateway, against the #930 build. All answers
matched (704 TPC-H and 416 SSB per comparison).

| Workload | Cold total | Warm total | Queries that moved (warm) |
|---|---|---|---|
| SSB SF1 | 1.61 → 1.63 s | 0.49 → 0.45 s | Q4.1 87 → 48 ms, Q2.3 35 → 29 ms |
| TPC-H SF1 | 2.84 → 2.74 s | 1.15 → 1.18 s (within noise) | none beyond noise; Q21 plan unchanged |

**Tried and dropped: a key bitmap in front of the join filter.** A hash
join's dynamic filter carries DataFusion's `KeyRangeBitmap` of its build
keys. Turning it into one bit a key over the filter's bounds and testing it
before the exact lookup dropped 5,995,127 of Q17's 6,001,215 rows at SF1
before the lookup ran, but the scan's dynamic filter time did not fall
(41 ms before, 34 to 64 ms after, four rounds). The lookup through
DataFusion's array map is already about a bit test; the code was removed.

### Decoded cache: dictionary filters by table, one-pass compaction, first reads without a copy

On 1 January 2027 the decoded column cache (`lakespace-iceberg`
`decoded.rs`) changed in three places, all on the path TPC-H and SSB take
through the cache:

- **Filters on dictionary strings.** A filter on a string kept as a
  dictionary is evaluated once per distinct value, as before. Each row's
  answer is now read from a table by its one-byte key, 64 rows per word,
  instead of widening the keys to four bytes and gathering. A null answer
  stays null, so the filter drops the same rows.
- **Compaction in one pass.** A string chunk becomes a dictionary in one
  hashing pass that stops at the 257th value, instead of a counting pass and
  a cast. A decimal of at most 18 digits narrows from its decoded values in
  one pass, without an eight-byte copy between.
- **First reads.** A chunk decoded on a cache miss goes to the query as
  decoded. Its compacted copy for the cache is made on the blocking pool;
  scans waiting for the same chunk still wait for that copy, so none
  decodes it twice.

**Measured** on one 4-CPU cloud host, local catalog stack (Polaris and
RustFS), TPC-H SF1 on Iceberg, a fresh gateway with the product cache per
round, one cold and three warm passes, binaries alternating. All 704 answers
per comparison matched DuckDB.

| Comparison | Rounds | Cold total, before → after | Warm total, before → after | Queries that moved |
|---|---:|---|---|---|
| Dictionary table and one-pass compaction vs `main` 63c1518 | 4 | 3.89 → 3.46 s (median) | 1.55 → 1.47 s | Q19 warm 67 → 40 ms, Q12 58 → 49 ms, Q19 cold 247 → 134 ms |
| First reads without a copy, on top | 4 | 2.99 → 2.80 s | unchanged (1.22 s) | Q2, Q3, Q4 cold |

The second comparison ran on a quieter host than the first, so compare the
ratios, not the totals. The CI same-run A/B and the SF5 run at the end of
this work are recorded with the final benchmark.

### Shared decodes under many cold sessions (STAB-1, 2027-01-01)

A scan that finds another scan already decoding the same chunks of a row
group waits for it (up to one second) instead of decoding them again. Up
to 32 scans could wait on one leader; past that, each later scan decoded
the chunks itself. The new counters `decoded_fill_waits`,
`decoded_fill_wait_timeouts`, `decoded_fill_wait_misses`,
`decoded_fill_wait_micros` and `decoded_fill_unshared` measure it
(the `lakespace_gateway_scan_io_total` kinds in the [engine README](../../../engine/README.md#run-the-gateway)).

One cold row group of 262,144 `BIGINT` values, read by N scans started
together on 8 worker threads (unit test
`many_sessions_share_one_decode_up_to_the_waiter_limit`, memory storage):

| Sessions | Decodes with 32 waiters | Decodes with 256 waiters |
|---:|---:|---:|
| 1, 8, 32 | 1 | 1 |
| 64 | 8 | 1 |
| 128 | 8 | 1 |
| 256 | — | 1 |

No wait ran out and no waiter had to decode afterwards. The limit is now
256 waiters per chunk set (and 256 chunk sets filling at once). A serial
TPC-H run never waits, so the change shows only with concurrent sessions.
The serial path stayed within noise: the pull request's same-run SF1 A/B
gave 1.024, and three paired SF1 trials (Benchmarks run 53156699718, warm 5)
gave 1.007, 1.029 and 0.999.

### Pool defaults from measured options

On 1 January 2027, #924 measured the 17 workload pool options that
`7fe3bc9` had added switched off. The options that helped became the
gateway's only behavior, and the gateway now refuses the rest as unknown
pool keys. One cloud host ran each option alone against a control on static
TPC-H Parquet. DuckDB 1.2.2 generated the data and checked every answer.
Every run matched.

**Serial, one option at a time.** The table gives the geometric mean of the
warm p50 ratio, option divided by control. Below 1 is faster. Two control
builds measured the noise: 0.973 at SF1 (four rounds) and 0.977 at SF5 (two rounds).

| Option | SF1 | SF5 | Queries that moved | Outcome |
|---|---:|---:|---|---|
| `grouped_join_filter` | 0.921 | — | Q17 0.59 | Always on |
| `early_dimension` | 0.952 | — | Q7 0.80, Q21 0.80 | Always on; the rules moved to `lakespace-sql` |
| `local_run_sum` | within noise | — | Q18 0.65 to 0.84 | Always on for local plans |
| `local_shared_build` | within noise | 0.914 | — | Always on for local plans |
| `aggregate_reuse`, `compact_sort_views`, `large_join_filters` | within noise | inconsistent | — | Removed |
| `local_join_reduction`, `local_query_partitions`, `immutable_parquet_reuse` | within noise | — | — | Removed |

**Admission under mixed load.** Each run sent 200 requests over 32 sessions
on one shared account, with 12 dashboard, 5 analytical and 3 heavy requests
in every 20 and seed `20261130`. "Candidate" is the three-class scheduler
with adaptive lending, early release, pressure-sized partitions and one
partition for background work. The default now gives a 16-slot pool 6/6/4
class slots.

| Run | SF | Correct / sent | Requests per s | Dashboard p95 | Analytical p95 | Heavy p95 |
|---|---:|---:|---:|---:|---:|---:|
| FIFO 16 slots, 2 rounds | 1 | 200/200, 200/200 | 16.4, 16.5 | 1.69 s, 1.66 s | 4.11 s, 4.37 s | 8.03 s, 8.66 s |
| Candidate, 2 rounds | 1 | 200/200, 200/200 | 18.5, 18.4 | 0.49 s, 0.41 s | 4.52 s, 4.51 s | 4.79 s, 4.75 s |
| FIFO 16 slots, 2 rounds | 5 | 195/200, 194/200 | 2.26, 2.16 | 11.8 s, 10.3 s | 28.2 s, 29.9 s | 49.6 s, 49.3 s |
| #924 build, 2 rounds | 5 | 200/200, 200/200 | 2.62, 2.84 | 1.03 s, 1.02 s | 33.3 s, 32.4 s | 36.9 s, 34.4 s |

FIFO lost 11 requests at SF5 to memory limits; the classified pool lost none.
The cost is a slower analytical p95 at SF5 (about 33 s against 29 s)
because dashboards and heavy requests no longer wait behind them.
Per-query memory profiles, once `memory_diagnostics`, are now always on.

**Final serial run, old main binary against #924.** SF1 warm total fell from
3.34 s to 3.12 s (geomean 0.956; Q7 0.74, Q17 0.65, Q21 0.82). SF5 fell from
16.39 s to 13.25 s (geomean 0.871; Q7 0.59, Q17 0.43, Q18 0.76, Q21 0.41).

**CI on Iceberg.** Run 53134181288 on `5807c49c3` matched 22 of 22 on every
track. The same-run A/B against the base, data cache on, gave a geometric
mean of 0.950. Q7 fell to 0.41, Q18 to 0.67 and Q21 to 0.75. Q10 (1.31),
Q8 (1.19) and Q12 (1.18) each moved by 10 to 16 ms on queries of about
50 ms, and the local serial runs at SF1 and SF5 moved them by less than 10%.

The Benchmarks workflow (run 53134181294) ran the same A/B at SF5 on three
runners. All three matched 22 of 22. The geometric means were 0.913, 0.853
and 0.910. Q21 (0.52 to 0.57) and Q7 (0.67 to 0.69) fell on every runner.
The slowest query differed on each runner (Q1 1.15, Q19 1.44, Q11 1.49), so
no single query regressed consistently. With the data cache on, LakeSpace
against StarRocks native was 1.207, 1.150 and 1.199.

### Mixed Flight SQL load on local Parquet

On 1 January 2027 the local operator experiment used base `5c1491f1`
and tree `b44885f2b8d10de8c9bb9617cb42c7189beda3c3`. The
[later merge](https://github.com/dwickyfp/lakespace/commit/dfb9573e6484727096d5455d05eb5f5a7a61ddd8)
includes further changes to admission, diagnostics and worker startup.
The measurements below apply only to that earlier experimental tree.
The Iceberg cache and native comparison columns above are blank because
these runs used local Parquet. They cannot establish REV-13.

**Serial SF5.** Runs `serialA5`, `serialB5`, `serialB5r` and `serialA5r`
compared the same build with `local_shared_build` and `local_run_sum`
both disabled (A) or both enabled (B). Each pass ran the 22 queries once
with best-effort cold reads and three times warm. All 352 attempts matched
the result contract. The mean of the two warm totals per mode fell from
44.02 s to 40.83 s. The mean first-pass total fell from 46.80 s to 44.53 s.
In the separate focused A/B/B/A measurements in `operators.csv`, Q18
median CPU time fell from 10.255 s to 5.040 s. Q21 median elapsed time
rose from 3,701 ms to 3,728 ms. These trials changed both rules together.

**Concurrent requests.** One AMD EPYC 9V74 host provided 4 vCPUs and 16 GiB of RAM.
The gateway used an 8 GiB pool, two local partitions, adaptive admission
and 3/4/9 class slots. The `both` profile enabled both operator rules
alongside the local join and reuse settings in the experiment. Each
authenticated session ran one request at a time. The mix was 12 dashboard,
5 analytical and 3 heavy requests per 20, with seed `20261130`.
The table reports p95 in milliseconds for correct responses only.
CPU seconds include work during drain. RSS is the sampled process peak.

| Run in `mixed.csv` | SF | Sessions | Accounts | Correct / sent | Dashboard p95 | Heavy p95 | CPU seconds | RSS GiB | Queue timeouts |
|---|---:|---:|---|---:|---:|---:|---:|---:|---:|
| `both_5_timeds` | 5 | 1 | shared | 126/126 | 224 | 4,777 | 240.21 | 1.11 | 0 |
| `both_5_timeds` | 5 | 8 | shared | 264/264 | 675 | 35,351 | 492.17 | 2.55 | 0 |
| `both_5_timeds` | 5 | 32 | shared | 303/304 | 1,192 | 88,066 | 578.40 | 3.75 | 1 |
| `both_5_seriess` | 5 | 32 | shared | 200/200 | 1,461 | 84,681 | 385.92 | 3.15 | 0 |
| `both_5_seriesd` | 5 | 32 | distinct | 198/200 | 1,716 | 78,636 | 363.47 | 3.31 | 2 |
| `both_5_seriess` | 5 | 64 | shared | 174/200 | 3,272 | 68,299 | 267.71 | 4.33 | 26 |
| `both_10_seriess` | 10 | 8 | shared | 200/200 | 1,234 | 80,860 | 820.28 | 3.80 | 0 |

The 120-second SF5 series stopped at 32 sessions. All 182 dashboard
requests completed, but one Q21 waited 30.031 s for admission and timed
out. During that wait, 90 samples showed a median of 13 running and
19 queued requests. The gateway averaged 3.79 vCPUs. Across the phase,
Q18 accounted for 32.1% of summed successful stream durations. The
streams overlap, so this share cannot be read as CPU usage or as the
fraction of the Q21 delay attributable to Q18.

The shared-account 200-request series reached 64 sessions and its
recovery probe took 121 ms. The fixed-count SF10 series stopped at eight
sessions because dashboard p95 exceeded 1 s. For these dashboard requests,
p95 admission wait was 5 µs and p95 time to first batch was 1.208 s.
Profile the scan and aggregation before changing queue limits for SF10.

Open-loop and sustained load checks remain outstanding.
The [mixed-load procedure](../../../backend/tests/benchmark/engine/README.md#optional-mixed-flight-sql-load)
defines the separate Iceberg run to perform on the current build.

The archived local evidence bundle `LakeSpace-Operators-SF5-evidence-5c1491f1.zip`
has SHA-256 `e79d4be2c2b395e1dd6a46e4317ec1c3292abb8e7fc83650cfddfdf487ab395c`.
It includes `mixed.csv`, `impact.csv`, `operators.csv`, `waiting-window.csv`,
`stream-times.csv` and the experiment recipe.

### Read path, phase 1 (#893)

The gateway reuses catalog lookups within a statement, evaluates filters at
the cached width where possible, and reuses physical plans after binding and
authorization. A cancelled or failed execution discards its plan. The block
cache groups consecutive missing 256 KiB blocks into requests of at most
8 MiB and can overlap the next requested run. This cap is a candidate for
measurement. RustFS throughput at each size is still unverified.

Compare the gateway data-cache track against StarRocks native at SF5. Require
all 22 answers to match, no cached query results, a warm geometric mean
above 1.5× and cold parity in both the geometric mean and total time.
The paired report records each trial independently. Two independent
successful runs are needed before making a performance claim.

In the [first SF1 run](https://github.com/dwickyfp/lakespace/actions/runs/52583138196/job/162705478432)
at `110dd399`, all 22 answers matched on each LakeSpace track. With
the host-sized memory cache and 16 GiB disk tier, cold and warm p50
totals were 2.335 s and 1.051 s. StarRocks native took 2.276 s and
1.679 s. The per-query native-to-LakeSpace geometric means were 1.130
cold and 1.665 warm. Warm Q5, Q7, Q9 and Q19 still trailed native.
The 64 MiB memory and 2 GiB disk stress track is a separate comparison.
Trino could not bind Q15's grouping alias. The follow-up uses the input
column in Trino's GROUP BY and keeps the output alias for the join.

The [SF5 workflow](https://github.com/dwickyfp/lakespace/actions/runs/52583138238)
tested merge candidate `1bfb01ef` against `98abfd5d`. Each host matched
all 22 LakeSpace answers with zero result cache hits. The first three
ratios compare native with LakeSpace on the same host, so higher is better.
The last column uses alternating passes with a fixed 512 MiB cache and
reports candidate time divided by base time, so lower is better.

| Trial | Warm geomean | Cold geomean | Cold total ratio | Cold seconds, LakeSpace / native | Paired candidate / base |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1.222 | 1.051 | 0.854 | 11.23 / 9.59 | 1.003 |
| 2 | 1.110 | 0.849 | 0.700 | 16.20 / 11.34 | 0.925 |
| 3 | 1.021 | 0.923 | 0.837 | 17.32 / 14.50 | 0.989 |

0 of 3 trials met the target. The median paired ratio was 0.989.
Warm queries slower than native on every host included Q7, Q9, Q12, Q17, Q19, Q20.
These trials belong to a single workflow run. SSB SF5 matched 13/13,
with 6.00 s warm for the cache track and 2.84 s for DuckDB on Parquet.
The four TPC-DS store-sales queries at SF1 matched, with both warm totals
rounding to 0.06 s. The full TPC-DS workload remains unmeasured.

#### Final paired measurements at b476b6f0

[SF1](https://github.com/dwickyfp/lakespace/actions/runs/52597658449/job/162756977610)
matched 22/22 on all ten tracks. The paired candidate/base time ratio was
0.886. Cold and warm totals were 3.43 s and 1.51 s for the product cache,
against 4.29 s and 3.35 s for native.

[SF5](https://github.com/dwickyfp/lakespace/actions/runs/52597658395)
matched all 22 answers on each of three hosts. The first two ratios use
native time divided by LakeSpace time. The last compares the candidate
with the base under a fixed cache budget.

| Trial | Warm geomean | Cold geomean | Cold seconds, LakeSpace / native | Candidate / base |
|---|---:|---:|---:|---:|
| 1 | 1.011 | 0.751 | 11.41 / 7.09 | 1.042 |
| 2 | 1.061 | 0.766 | 11.23 / 7.20 | 0.977 |
| 3 | 1.024 | 0.747 | 12.16 / 8.25 | 0.920 |

Across both runs in [#893](https://github.com/dwickyfp/lakespace/pull/893),
none of six trials met the combined target. Q7, Q9, Q12, Q19 and Q20
trailed native on every host. SSB matched 13/13 with warm totals of 5.58 s
for the gateway cache and 2.55 s for DuckDB Parquet. The TPC-DS subset
matched 4/4. The RustFS request-size sweep remains open.

#### Earlier dependency upgrade runs

Before #875, [SF1](https://github.com/dwickyfp/lakespace/actions/runs/52476868434)
matched 22/22 with warm cache totals of 1.71, 1.36 and 1.28 s.
The proposed base lacked migrations 0043 and 0044, so this run gives no
paired comparison with that base. The [SF5 rerun](https://github.com/dwickyfp/lakespace/actions/runs/52501400143)
at b9868ff recorded warm cache totals of 6.11, 5.93 and 5.77 s against
5.07, 6.21 and 5.36 s for native.

### Refill of compaction output to the disk tier (2026-12-29)

The last step of the foyer design ([DATA_CACHE_DESIGN.md](DATA_CACHE_DESIGN.md)
section 6): after a binpack rewrite or `compact` commits, when at least half
of the replaced files were cached in the process, the new files go to the
data block disk tier in 16 MiB runs, never to memory
(`data_disk_cache_refilled`). Not measured: TPC-H and SSB do not compact, so
their numbers are those of #875 below. Unit tests cover the threshold, the
disk-only fill, the seal, a later scan served without a store read and the
drop with the file.

### Front door gate on the proxy's own cost (2026-12-29, #886)

Not a TPC-H change: the BR0 gate (`backend/scripts/benchmark_front_door.py`,
CI job "Backend performance (BR0 proxy gate)") measures `lakespace-server` in
front of one Uvicorn worker.

- The dependency upgrade (FastAPI 0.169, Starlette 1.11, Uvicorn 0.58) made
  the application about four times faster on the gate's fixture: 712 reads/s
  direct on #878's run, 4,668 reads/s on #886's.
- The ratio of proxied to direct throughput fell from 0.998 to 0.385. Accepted
  connections kept Nagle on, so a proxied body waited for the client's delayed
  ACK of its head. `lakespace-server` now sets TCP_NODELAY on each accepted
  connection, and edits forwarded headers in place: the ratio rose to 0.938,
  0.941 and 0.969 over three CI runs. Locally the proxy spends 37-39 us of
  CPU per proxied read (strace: two writes and two reads per request).
- Owner decision: the gate now fails on the proxy's own cost, added p99 over
  1 ms, an SSE frame delayed by over 20 ms or proxy CPU over 25% of the
  application's CPU for the same reads, and reports the throughput ratio
  without failing on it, since that ratio divides by the application's rate.
- A first limit of 60 us of proxy CPU per read failed in CI: the proxy spent
  95-97 us per read there, on a runner where the app itself answered 2,193
  reads/s against 4,668 in an earlier run. Microseconds follow the runner's
  speed, so the limit is a share: about 0.15-0.18 locally and 0.21 in CI.

### The data block disk tier as RisingWave runs foyer, on by default (2026-12-28, #875)

Commits 4ad50b8, c66f606 and 6a11cc7. Research and design:
[DATA_CACHE_DESIGN.md](DATA_CACHE_DESIGN.md) section 6.

- **What changed.** Evicted blocks wait in a queue bounded in bytes (8 MiB
  per flusher, was 8 blocks), are sealed by one to four threads (was one)
  and written by up to four foyer flushers and two reclaimers (was one
  each); a read looks for all its missing blocks on disk at once (was one
  after another). The bootstrap turns the tier on at 16 GiB for the gateway
  and each executor; the TPC-H and SSB cache tracks run with it, as a
  deployment does.
- **Measured, SF1** (CI run 52310782359, one run): cache on 1.47 s warm
  against StarRocks native 2.44 s, geomean 1.626 (21 of 22 faster); cold
  3.21 s against 3.27 s. Disk tier on vs off at 64 MiB of memory: geomean
  1.586 (20 of 22), with 0 blocks skipped (run 49246496640, before: 1.48
  with 7,655 of 7,969 evicted blocks skipped). Same-run A/B against the
  base, memory cache only (the A/B gateways have no disk tier): 1.009.
- **Measured, SF5** (Benchmarks run 52310782374, three trials on three
  runners):
  - Cache on (default memory and 16 GiB disk) against StarRocks native,
    warm totals 7.33 / 8.20 / 8.34 s against 7.37 / 8.88 / 9.29 s, geomean
    0.999 / 1.101 / 1.047, 11 to 12 of 22 faster. Cold totals 19.4 to
    27.4 s against 11.9 to 13.5 s. At SF5 the default memory cache holds
    most of the working set on these runners, so the disk tier served
    blocks in one trial only (7,461 warm hits).
  - Disk tier on vs off at 64 MiB of memory: geomean 2.062 / 2.719 /
    2.872, warm totals 21.2 to 25.4 s against 57.3 to 82.9 s, warm passes
    reading 0 to 1.8 MB from the store against about 9.9 GB, 0 blocks
    skipped.
  - SSB SF5 cache track (512 MiB memory, 16 GiB disk): warm total 7.43 s,
    geomean 376 ms, against DuckDB on local Parquet 7.83 s and 588 ms; the
    same track with memory only took 12.1 s in #870's run.
  - Paired A/B against the base (memory cache only): median 1.021 (1.140,
    0.913, 1.021), within the runners' noise; Q1 and Q9 slower in all three.
- **Still open.** Cold passes stay about twice StarRocks native at SF5.
  Refill after OPTIMIZE and compaction (RisingWave's refill) is the next
  step; a restart test with a key finding blocks on disk is not covered.

### String dictionaries in the decoded cache, faster executor loss and the final run (2026-12-28, #870)

Commits de4892d, 34cb57e and 870d4e1, after the entry below.

- **String dictionaries.** A cached string chunk with at most 256 distinct
  values is kept as one-byte keys into its values. A filter on one such
  column is evaluated once per distinct value and looked up by key, so ship
  mode, brand and segment predicates no longer compare every row's bytes
  (Q12's profile had about half its CPU in string comparison). Scans widen
  the chunk back to plain strings with a lookup per byte width; the general
  cast had made Q1 slower. Same SF5 tables, fast builds: Q12 290 to 200 ms,
  Q19 about 25% faster, Q1 unchanged.
- **Executor loss.** Executors send a heartbeat every 5 s and the scheduler
  counts one lost after 20 s (Ballista: a minute and three minutes). With
  one of two executors killed during TPC-H Q21 at SF1, the statement took
  24 s instead of 158 s and returned the same rows (the job failed over to
  the gateway: the lost executor held a finished stage's output). See
  [DISTRIBUTED_WORKERS](DISTRIBUTED_WORKERS.md).
- **Cache eviction stays TinyLFU.** Least recently used eviction (tried in
  1fe7104) helped TPC-H SF5 Q13 but failed when one statement reads more
  than the cache holds: SSB SF5 with a 512 MiB cache had 948 misses and no
  hits per warm pass and ran slower than with no cache (27.8 s against
  29.3 s); TinyLFU gives 12.1 s.

Distributed checks on the cloud host (SF1, 2 executors of 2 slots, 1 GiB
cache each): 22 of 22 correct with and without executor caches; 4 sessions
running the 22 queries at once, all correct in 11 s; CTAS, INSERT, DELETE, a
join and DROP of a table while the cluster serves reads matched DuckDB; a
restarted executor takes tasks again. With every executor gone, new jobs
wait in the scheduler until one registers (then finish correctly).

Final run, one host (4 CPUs, 15.6 GiB), commit 870d4e1 for LakeSpace;
Trino, StarRocks on Iceberg and StarRocks native from the same day's runs
on this host (SF5 StarRocks native measured separately after its first load
ran out of disk). Warm p50 totals, all LakeSpace tracks 22 of 22 correct:

| Track | SF1 | SF5 |
|---|---:|---:|
| LakeSpace, cache off | 8.30 s | 49.55 s |
| LakeSpace, cache on (default size) | 1.82 s | 5.78 s |
| LakeSpace on Ballista, 2 executors | 10.07 s | 56.48 s |
| LakeSpace on Ballista, 1 GiB executor caches | 4.45 s | 27.39 s |
| StarRocks native | 2.90 s | 7.69 s |
| StarRocks on Iceberg | 11.74 s | 66.49 s |
| Trino on Iceberg (21 queries, Q15 refused) | 23.62 s | 91.28 s |
| Cache on vs StarRocks native | 19 of 22 faster, geomean 1.554 | 16 of 22, 1.216 |
| Cache off vs StarRocks on Iceberg | 20 of 22, 1.473 | 19 of 22, 1.354 |
| Cache off vs Trino | 21 of 21, 3.214 | 21 of 21, 2.238 |
| Ballista vs StarRocks on Iceberg | 16 of 22, 1.221 | 18 of 22, 1.202 |
| Ballista vs the gateway | 0.829 | 0.888 |

SSB SF5 (13 queries, 512 MiB cache): cache off 27.16 s, cache on 12.06 s,
DuckDB on local Parquet 6.51 s. Flights 1 and 3 match or beat DuckDB with
the cache; flights 2 and 4 read more than 512 MiB per statement.

On one host Ballista costs a fixed 60 to 90 ms per statement for stage
scheduling and shuffles (shuffle width 2, 4 or 8 made no difference) and
its executors share the gateway's CPUs, so it is slower than one gateway;
a multi-host run is still to do. The host's speed varied by up to a
quarter between runs on the same day (the cache-off track, whose code did
not change, took 45.25, 57.01 and 49.55 s at SF5).

Still slower than StarRocks native with the cache: SF1 Q6, Q12, Q17;
SF5 Q7, Q12, Q15, Q17, Q19, Q21.

### Large data files, a memory-sized data cache and pipelined cached scans (2026-12-28, #870)

Commits b1d1d13 and 3aa823e. Diagnosis first, from nightly SF5 run
52073047289 on main: the same engine took 16.5 s on local Parquet,
64.7 s on Iceberg with the cache off and 31.2 s with the 512 MiB cache,
against StarRocks native at 9.2 s. Three causes:

- **Small files.** `INSERT` and `CREATE TABLE AS SELECT` closed their
  files after each 64 MiB of buffered Arrow memory: SF1 lineitem was 57
  files of 3.2 MB with one row group each, SF5 282. Every scan paid a
  footer and several small requests per file.
- **Small requests.** On the benchmark's object store (one CPU), 256 KiB
  ranged GETs gave 148 MB/s, 1 MiB 340 MB/s and 8 MiB 408 MB/s (boto3,
  one 3.5 MB lineitem file, 1 to 16 readers).
- **A fixed cache.** The data cache was 512 MiB whatever the machine, so
  warm SF5 passes still read the store (Q19 fetched 356 MiB per pass).

Changes:

- One rolling writer per statement: files roll at the table's target size
  with full 128 Ki-row groups.
- The built-in default pool takes half of the memory the process may use
  (cgroup limit, else the machine's), at least 2 GiB; the default data
  cache takes half of the pool beyond 2 GiB (3 GiB of an 8 GiB pool).
- The decoded column reader streams row groups, three in flight and the
  next range's footer ahead, instead of materializing whole ranges, and
  yields once per row group: a fully cached GROUP BY took 140, 250, 380 or
  500 ms by how many partitions shared one runtime thread.
- Benchmarks: Trino 479 on the same Iceberg tables; the cache track at the
  gateway's default size.

Measured on the 4-CPU, 15.6 GiB cloud host, one run each, warm p50 totals:

| Track | SF1 | SF5 |
|---|---:|---:|
| LakeSpace, cache off | 8.03 s | 45.25 s |
| LakeSpace, cache on (default size) | 1.33 s | 6.11 s |
| LakeSpace, local Parquet | 2.69 s | 13.36 s |
| StarRocks native | 2.38 s | 8.24 s |
| StarRocks on Iceberg | 9.89 s | 59.11 s |
| Trino on Iceberg (21 queries, Q15 refused) | 18.65 s | 86.22 s |
| Geomean, cache on vs StarRocks native | 1.659 (19 of 22 faster) | 1.221 (13 of 22) |
| Geomean, cache off vs StarRocks on Iceberg | 1.310 | 1.367 |
| Geomean, cache off vs Trino | 2.655 | 2.325 |

CI on b1d1d13 (cache 1.5 GiB then): SF1 job 161501925484 had cache on 1.43 s
against StarRocks native 2.35 s (geomean 1.523), DuckDB on Iceberg
16.41 s; the three SF5 jobs (161501858906, -914, -673) 9.3 to 12.0 s against 6.8 to 7.5 s, DuckDB
54 to 87 s. The same-run A/B at a fixed 512 MiB cache gave 0.764 at SF1
and 0.832 to 0.871 at SF5 (below 1 is faster).

Still slower than StarRocks native with the cache: SF1 Q12, Q19, Q20;
SF5 Q2, Q6, Q7, Q10, Q12, Q13, Q17, Q19, Q20. Without the cache,
StarRocks on Iceberg wins Q17 and Q19.

### Aligned cache block trial and MERGE calibration (2026-12-18)

Run 50234084936 compared 512 KiB (79f572e61) with 256 KiB (9bb25a184)
at SF5. All tracks passed the oracle. Cache-on candidate/base ratios
below 1 favor larger blocks.

| Query | Trial 1 | Trial 2 | Trial 3 | Median |
|---|---:|---:|---:|---:|
| Q6 | 0.520 | 0.564 | 1.340 | 0.564 |
| Q12 | 0.982 | 0.971 | 0.929 | 0.971 |
| Q17 | 0.968 | 0.723 | 1.443 | 0.968 |
| Q4 | 1.341 | 1.955 | 1.753 | 1.753 |
| Suite geomean | 1.0008 | 1.0182 | 1.1222 | 1.0182 |

Reject the global change. Q12 improved consistently but Q4, Q7, Q8, Q9,
Q10 and Q21 lost all three trials. Q6 and Q17 reversed in trial three.
The 256 KiB disk key and RAM budget remain unchanged.

The sparse DELETE results below motivate a separate
[MERGE trial](M3_WRITE_AMPLIFICATION.md#matched-deletes-in-merge).
Its costs include key matching. The DELETE numbers alone cannot
establish whether this change pays.

### MERGE source batches (M04, 2026-12-18)

Against #852, keep the original Arrow arrays, compute key bounds and
build the index in batch order. Gather by global row ordinal from just
the input batches each output uses. The first test rejected fields with
different inferred nullability. Applying the first schema by position
preserves the previous concatenation semantics. Integration fixtures
split multi-row sources to exercise both writers and duplicate detection.

Local macOS arm64 debug probe, three alternating fresh test processes
per variant under `/usr/bin/time -l`. Build 64 batches of 8,192 consecutive
Int64 keys with 16 columns sharing each batch's key buffer. Compare
concatenating first against retaining batches, then build the key range,
index all 524,288 distinct keys and take every row in ordered windows of
8,192. Median peak RSS fell from 146.75 to 77.31 MiB. Both took 0.47 s.
Sharing exaggerates the relative memory saving. This excludes I/O,
random matching, change capture and commit. The full source and index
must still fit in memory. Reverting the gather code needs no format change.

### Paired reads and adaptive writes (#851 and #852, 2026-12-18)

Six SF5 trials compared the same reader against a5b27b30f. Each trial
checked all 22 queries on five tracks. The following rows use the median
of three warm totals per run. Additional Parquet, small RAM and disk totals
were 13.87 / 54.21 / 28.30 s and 13.87 / 65.63 / 28.38 s respectively.

| PR head | Run | Off (s) | On (s) | StarRocks Iceberg (s) | Native (s) | DuckDB Iceberg (s) | Native / LakeSpace geomean off / on |
|---|---|---:|---:|---:|---:|---:|---|
| 5259772c7 | 50222005087 | 56.34 | 27.99 | 53.46 | 7.08 | 81.88 | 0.117 / 0.236 |
| 0c3e884be | 50222671072 | 68.93 | 36.21 | 56.76 | 7.26 | 98.59 | 0.105 / 0.210 |

Cache-on paired candidate/base suite geomeans were 0.8784, 0.9653,
0.8620 and 0.8097, 0.9905, 0.8853. Q12 ratios were 0.807, 0.878,
0.829 and 0.820, 0.805, 0.830. Keep the reader for the repeatable suite
and Q12 gains and Q4 recovery (median 0.620). Investigate Q6 (1.296,
four losses) and Q17 (1.261, five losses). Even the unchanged control
50194587736 lost Q17 three times. In a separate comparison of warm
cache-on to off on the candidates, Q6 ratios ranged from 0.796 to 1.921
(median 0.996). Across all warm cache-on attempts the mean summed
decimal widening time was 26 ms against 4,056 ms decoded read time.
These counters can overlap. SF1 suite ratios were 1.018 and 0.980,
Q12 0.820 and 0.435 in 50222005067 and 50222671126.

The latter run also passed the 132-case write matrix. Including one
subsequent read and compaction, unset versus forced CoW DELETE took
548/620 and 528/616 ms on v2, 776/925 and 763/890 ms on v3 (one and
100 matches). UPDATE took 537/577 and 534/583 ms on v2, 767/878 and
745/877 ms on v3. Dense 25,000-row cases stayed on CoW. This conservative
choice can lose to forced MoR. See [mode limits](M3_WRITE_AMPLIFICATION.md).

### M05 bounded update selection (2026-12-18)

Run 50192665141 passed the matrix but aborted in the subsequent Iceberg
Java write gate with a stack overflow. The original workflow skipped
the matrix upload on failure. The follow-up boxes the mutation future
and writer branches and keeps the matrix even if a later gate fails.

In runs 50079748925, 50094668457 and 50126883266 the total of update,
next full read and full compaction was lower for forced MoR in all 12
point and clustered comparisons with pruning. On 50126883266 the v2
one-row case took 745 ms versus 836 ms, and v3 took 1,103 ms versus
1,254 ms. The 100-row cases took 733 versus 849 ms and 1,096 versus
1,290 ms. Later reads can erase this advantage. The
[bounded update policy](M3_WRITE_AMPLIFICATION.md) adds an unset track
to measure selection overhead and verify the chosen writer.

### Ordered date filters (R09 and R10, experiment, 2026-12-18)

DataFusion can fall back to 20% for a conjunction of comparisons between
columns, a date window and a set of categories. The experiment registers
a statistics provider on direct Iceberg filters. It multiplies the window
fraction of the date range by the selected fraction of categories and
divides by the number of possible strict orderings of the date chain.
This assumes exchangeable dates and uniform category frequencies. Neither
assumption is guaranteed. Only an inexact fallback can change, and the
provider does not change the predicate or the join threshold.

DuckDB 1.1.3 dbgen at SF1 produced 6,001,215 line items, a 2,554-day
receipt span, seven modes and 30,988 matching rows for the line-item
conjuncts of Q12. With these inputs the formula gives 40,841 rows
(q-error 1.32 versus 38.73 for 20%). Q-error is the larger of estimated
and actual rows divided by the smaller, using a floor of one for zero.

On `4258e860a` against `1dfaf0950` the provider reported 1,200,243
before and 40,841 after for SF1. In TPC-H it adjusted only Q12.
CI 50191998564 passed with Q12 at 74.9 vs 134.1 ms. Independent paired
trials in 50203282664 returned 90.2/127.0, 56.8/124.2 and 62.9/119.9 ms.
The median candidate/base ratio was 0.525 for Q12 and 0.9765 for the
suite geomean. Q1 and Q4 were slower in all three trials.

At SF5 (50191996557) the estimate went from 5,999,959 to 204,081.
Both exceed the 131,072-row join threshold. Q12 ratios were 1.060,
0.932 and 1.011. The median suite geomean ratio was 0.9863. Q2, Q16
and Q20 were slower in every trial. Q2 and Q16 median regressions
were 14% and 21.3%. The unchanged-engine control (50194587736)
also varied, including Q16 at 0.996, 1.266 and 1.550. No SF5 latency
gain is established. Recheck unrelated queries during integration.

### Adaptive integration checks (2026-12-18)

SF1 within-host candidate/base ratios before integration. These runs
cover different revisions and cannot be multiplied to infer a combined gain.

| Change | Commit | CI run | Geometric mean | Largest slowdown |
|---|---|---|---:|---|
| #832 evolved projections | da816e841 | 50085540548 | 1.0297 | Q14 1.950 |
| #833 gateway | 13f9e2b38 | 50090088861 | 0.9585 | Q17 1.205 |
| #835 mutation | 8db8bb380 | 50094668457 | 0.9767 | Q5 1.116 |
| #837 counters | bb9951591 | 50085759948 | 0.9612 | Q17 1.085 |
| #840 statistics | 8baa7f3f7 | 50090500292 | 0.9983 | Q18 1.172 |

The second 44-case write run (50094668457) repeated the reduction from
four files to one for all eight point and clustered comparisons. Update
times were 103–276 ms with pruning and 184–371 ms without it. Each
paired update was faster with pruning. Read and compaction costs still
depend on format and density.

Integration run 50110980665 incorrectly expected a cache hit from a
local Java fixture. Only covered object-store paths are admitted. The
local test checks that a repeat decodes all 1,300 rows. The v2/v3
catalog fixture checks cache reuse after schema evolution with vended
storage credentials and an unchanged ID projection.

The first multi-node job in 50066464246 failed when host port 443 was
occupied. Run 50090088861 passed with a dynamically assigned loopback
port. The paired report control (50086568777) measured 0.9663, 0.9909
and 1.0135 on unchanged engine code.

### Round 15b: the fast scan reads evolved tables' untouched columns (2026-12-16, open)

- **What** (adaptive-engine review R16, first part): a delete-free range was
  read by column name (decoded cache or `ParquetSource`) only when the table
  had ever had one schema; any `ALTER TABLE ... ADD COLUMN` sent every later
  scan to iceberg-rust's field-id reader. It now qualifies when each column
  the scan reads has the same id, name, type and nullability in every schema
  the table has had, and no schema used the name for another id. A column
  added, renamed, promoted or made optional, read by the scan, still goes to
  the field-id reader. Position deletes on the fast path stay open.
- **Measured:** TPC-H tables never evolve, so the benchmark does not show
  it. On a4c8f77e9, [50065895146](https://github.com/dwickyfp/lakespace/actions/runs/50065895146)
  passed the Java fixture for a stable projection across three specs, a
  renamed predicate with a default and a later snapshot with deletes.
  The SF1 candidate/base geomean was 0.9562, with Q13 at 1.512 and Q19
  at 1.120. The earlier run 49849884974 measured 0.9907 overall and
  1.298 for Q19. These tables never change schema. No speedup on evolved
  data can be inferred from either run.

### Round 15: mutations read only candidate files and stream them (2026-12-16)

- **Why:** adaptive-engine review M01 and M02. UPDATE, DELETE and MERGE
  read every live data file of the table, planned the whole table's scan
  again for each file, and collected each file's rows, kept and matched,
  before writing.
- **What:** the writer receives the statement's bound condition (one-table
  UPDATE and DELETE) or each MERGE key's source range, converts it with the
  scan's filter conversion, and skips a live file only when its manifest
  bounds or null counts prove no row matches (`prune.rs`; inclusive bounds,
  anything unknown keeps the file). One scan planning pass serves the
  statement. A copy-on-write rewrite streams each file through the predicate
  into its writer; rows before the first match are held up to 64 MiB, then
  read again and checked by position. Merge-on-read keeps no unchanged rows.
  New counters `mutation_files_read` and `mutation_files_pruned`. M05
  (choosing the mode from the matched fraction) is deferred; the reasons are
  in the review.
- **Read regression check:** SF1 [49849987719](https://github.com/dwickyfp/lakespace/actions/runs/49849987719)
  measured a candidate/base latency geomean of 1.081. Q14 medians were
  58.7 versus 18.5 ms and Q13 was 67.8 versus 43.5 ms. Repeat before
  drawing conclusions. The repeat at 672e8820a (run 50066170354)
  measured 0.9528. These reads do not measure mutation speed.
- **Write evidence:** run 50079748925 at 99a36e22b recorded 44 cases
  on 200,000 rows in four files. Pruning reduced reads from four files to
  one in all eight point and clustered comparisons across v2/v3 and both
  modes. Updates took 83–225 ms with bounds and 129–284 ms without them.
  For 200 scattered rows, v2 MoR wrote 10,638 bytes against 598,637 for
  CoW. Update, next read and full compaction took 161/25/468 ms against
  469/21/439 ms. At 50% the same comparison was 497/226/921 ms against
  486/19/406 ms. For v3 at 50% it was 383/44/719 ms against 696/19/670 ms.
  The read after compaction preserved row counts and sums. These single
  observations on small files do not establish a default policy.

### Adaptive baseline at 09a61eeae (2026-12-17)

The SF1 and SF5 runs below used different runners. Each total sums the
22 warm medians. All queries matched the oracle under the harness tolerances.

| Run | Scale | Warm passes | Cache off | Cache on | StarRocks Iceberg | StarRocks native | DuckDB Iceberg |
|---|---|---:|---:|---:|---:|---:|---:|
| [49854759611](https://github.com/dwickyfp/lakespace/actions/runs/49854759611) | SF1 | 5 | 7.69 s | 2.25 s | 12.95 s | 2.79 s | 16.77 s |
| [49998875982](https://github.com/dwickyfp/lakespace/actions/runs/49998875982) | SF5 | 3 | 45.09 s | 27.64 s | 50.90 s | 5.96 s | 71.39 s |

SF5 SSB matched 13/13, with 27.52 s off and 15.70 s on. SF5 TPC-H Q6
took 1004.4 ms off and 1062.7 ms on. The first two warm cache passes
each hit 468 chunks and missed 660, decoding all 29,999,795 rows. The last
hit 733 and missed 395, decoding 19,923,635 rows. All three filtered out
29,429,796 rows before widening payloads. Measure direct scans on misses
separately from changing cache eviction.

The Benchmarks workflow runs three independent paired trials when the
workflow itself changes in a PR or a dispatch supplies a full baseline
commit in `base_sha`. Each trial builds both gateways on one runner and
uses the existing alternating cache-on comparison. Read `commits.json`
and `ab.json` in each trial artifact. Ratios are candidate time divided
by baseline time. Preserve all three reports, including outliers. SSB runs
once. Ordinary nightly runs retain their existing names and cost.

### Round 15a: the scan predicate drops rows inside the decoded scan (2026-12-16, open)

- **What** (adaptive-engine review R05): the decoded path dropped rows only
  by dynamic join filters; the scan's own predicate ran above it, after
  every payload column of every row had been widened and sliced. The
  predicate (the deterministic Iceberg predicate `ParquetSource` already
  uses as a row filter) is now evaluated on its own columns first, and the
  payload columns are filtered while still narrow. It keeps running while
  it drops at least half the rows after a 256K-row trial (dynamic filters
  need 99%), since a row it drops saves widening every payload column; the
  filter above still runs, so answers do not change. New counters
  `static_rows_pruned`, `static_filter_rows`, `static_filter_micros`.
- **Measured:** in the combined benchmark (one run for all of this batch).

### Adaptive read experiments after round 15a (2026-12-17)

- **R01, rejected.** [Run 50067433815](https://github.com/dwickyfp/lakespace/actions/runs/50067433815)
  compared a8438520d (#838) with its base at SF5. With at least 90% of
  the decoded tier occupied, the first 16 groups all incomplete and some
  but fewer than half the projected chunks present, the partition used
  DataFusion's direct reader. The three trials bypassed 5640, 4713 and
  3668 ranges in the cache track. Candidate/base geomeans were 1.2581,
  1.2019 and 1.1289. Q6 ratios were 1.432, 2.449 and 2.463. Q15 was
  14.943, 10.027 and 5.999. The direct reader gives up existing partial
  hits and the opportunity to fill the missing columns. Do not ship this rule.
- **Control.** The same three paired trials on #836 (no change to the
  read algorithm, [50064561974](https://github.com/dwickyfp/lakespace/actions/runs/50064561974))
  gave 1.0922, 1.0275 and 1.0210. Q6 ratios were 1.023, 1.797 and 0.809.
  Treat single runner ratios with care even when the answers match.
- **R05, deferred.** At 0e791b8b7 (#837), a static filter with all keys
  cached could avoid reading missing payload if it rejected every row.
  [SF1 run 50066935278](https://github.com/dwickyfp/lakespace/actions/runs/50066935278)
  skipped zero chunks on the main cache track. The geomean was 1.0064
  and Q14 was 1.702. Remove the shortcut until a workload demonstrates
  an end-to-end gain.
- **B02.** Retain only counters for cold, partial and complete groups,
  read time (I/O plus decode), compact time (including cache insertion)
  and logical bytes widened (including predicate keys). Timings sum wall
  microseconds across partitions. Widened bytes do not measure RSS.

### Round 14: new tables written with Snappy instead of zstd (2026-12-16, rejected)

- **Why:** a perf profile of the gateway on TPC-H SF5 without the caches
  (diagnostic run 49813626635, cache-off Iceberg track, 183,727 samples)
  spent 18% of its CPU in zstd decompression, 26% in Parquet value
  decoding, 10% in aggregation and 9% probing join hash tables. The
  writer's default codec is Snappy (`files.rs`), but Polaris, like Iceberg
  Java, stores `write.parquet.compression-codec=zstd` on a table created
  without one, so every LakeSpace table is zstd.
- **What** ([#828](https://github.com/dwickyfp/lakespace/pull/828),
  closed): CREATE TABLE and CTAS named `snappy`.
- **Measured:** SF5 run 49823893028 landed on a slower runner (StarRocks
  native 10.17 s against 7.06 s in main's nightly 49795212066), so only
  ratios within each run count. StarRocks native ÷ LakeSpace without the
  caches: 0.13 against 0.168 on main; LakeSpace's cache-off total as a
  share of DuckDB's, which read the same files: 0.66 against 0.53. Files
  grew 24% (Q1's cold read 340 MB against 274 MB). SF1 (run 49823899781):
  cache-off warm total 5.69 s against 5.70 s.
- **Conclusion:** rejected. The decompression Snappy saves is lost again
  reading a quarter more bytes through the object store. Tables stay zstd;
  the remaining cache-off cost is Parquet value decoding, aggregation and
  join probing.

### Round 13: the decoded scan streams one row group at a time (2026-12-16, not merged)

- **What** (adaptive-engine review R03,
  [#827](https://github.com/dwickyfp/lakespace/pull/827), closed):
  `decoded.rs::range_batches` collected every row group of a range before
  the first batch went up; it would open a range once and yield each row
  group's batches before reading the next.
- **Measured:** same-run SF1 A/B 1.004 (run 49813716567); the cache
  track's gateway peak RSS 935 MiB, within main's recent 954 to 1005 MiB.
- **Conclusion:** not merged, nothing measurable. Ranges are split at
  4 MiB, so nearly every range holds one row group and there was nothing
  to stream. Worth revisiting only for tables with many small row groups.

### Round 11: the decoded cache admits a stable fraction of whole row groups (2026-12-16, rejected)

- **Why:** at SF5, warm Q6 found 495 of its 1128 chunks in the decoded
  cache, yet decoded all 30 million rows: the cache held scattered
  columns, so every row group missed one (run 49573074057).
- **What** (adaptive-engine review R01,
  [#823](https://github.com/dwickyfp/lakespace/pull/823), closed): under
  eviction pressure the cache admitted whole row groups, only a fraction
  of them chosen by a fixed hash of file and row group, so the same ones
  stayed; the rest were decoded without being kept.
- **Measured**, two versions:
  - Shrinking whenever a quarter of inserted bytes were evicted: same-run
    SF1 A/B 1.054 (run 49782554495; Q19 1.67, Q13 1.42); at SF5 (run
    49782548255) cache-on took 0.98 of cache-off's time, against 0.73 on
    main.
  - Shrinking only when under half the demand hit and a quarter of the
    inserts were evicted: SF1 A/B 0.989 (run 49791138136, 29 chunks
    bypassed: neutral); SF5 (run 49802600968) cache-on 0.948 of
    cache-off, against 0.726 on main's same-day nightly (run
    49795212066); decoded hits fell from 62,942 to 39,249.
- **Conclusion:** rejected. The cache's own frequency-based admission
  (moka's TinyLFU) keeps more useful chunks than a uniform subset, even
  with scattered columns. The SF5 cache-on gap is capacity, not policy.

### Round 12: repeated strings kept as dictionaries in the decoded cache (2026-12-16, rejected)

- **What** (adaptive-engine review R04 for strings,
  [#825](https://github.com/dwickyfp/lakespace/pull/825), closed): a string
  chunk kept as a dictionary with 8- or 16-bit keys when smaller, cast
  back to strings when read, so more row groups fit the cache.
- **Measured:** same-run SF1 A/B 1.048 (run 49802859043; Q12 1.55, Q19
  1.35, Q1 1.20: the cast back costs more than it saves while the cache
  fits). SF5 (run 49802862320): cache-on 0.778 of cache-off against 0.726
  on main; decoded hits unchanged (62,343).
- **Conclusion:** rejected. At SF5 the cache is filled by lineitem's
  numeric columns (about 660 MB of quantity, price, discount, tax, dates
  and keys), not by strings, so smaller strings add no hits. With a 384
  MiB decoded cache, SF5 speed is set by decoding Parquet, which is what
  to profile next (review item R08).

### TPC-H SF5: the first larger-scale baseline (2026-12-15)

- **What:** the Benchmarks workflow
  ([#815](https://github.com/dwickyfp/lakespace/pull/815)) runs the same
  harness at SF5 nightly: 30 million lineitem rows, no Ballista, no A/B.
- **Measured**, run 49573074057 (main with #818), 22 of 22 correct in every
  track:
  - Warm totals: LakeSpace cache off 40.49 s, cache on 29.64 s, DuckDB on
    Iceberg 71.31 s, StarRocks on Iceberg 49.49 s, StarRocks native 6.95 s.
    Cold: 42.67, 41.99, 71.43, 50.94 and 9.29 s.
  - Native ÷ LakeSpace geometric mean: 0.209 with the caches on, 0.153
    without. At SF1 the same build is about 1.05 with the caches on.
  - Q6, a filter and sum over four lineitem columns: cache on 886 ms, cache
    off 804 ms, StarRocks native 75 ms.
  - Gateway peak RSS 1796 MiB with the caches on, 1323 MiB without; spill
    172 MiB (Q18's aggregate).
- **Conclusion:** the parity at SF1 holds only while every scanned column
  fits the decoded cache. The benchmark's 512 MiB data cache gives it
  384 MiB, which SF5's lineitem columns do not fit, so warm queries decode
  Parquet again. Q6 is slower with the cache on than off: chunks are
  compacted and inserted and then evicted before they are read again.
  Against engines reading the same Parquet, LakeSpace stays ahead (cache
  off: DuckDB 0.08 and StarRocks on Iceberg about 0.12 of StarRocks
  native's speed, LakeSpace 0.153). Next: a cache that keeps a stable part
  of a working set larger than itself instead of churning, and faster
  decoding from Parquet.

### Round 10: hash joins build once below 2 million estimated rows (2026-12-15, not merged)

- **What** ([#819](https://github.com/dwickyfp/lakespace/pull/819)):
  DataFusion's `hash_join_single_partition_threshold_rows` from 131,072 to
  2,000,000 as the engine default. Q12's lineitem filter cannot be analysed
  and is estimated at 20% (1.2 million rows) though it keeps 31 thousand,
  so its join with orders repartitions all 1.5 million orders.
- **Measured:** same-run A/B, run 49580824718: 1.010. Q12 0.88 (spreads
  51–388 and 100–424 ms), Q7 0.73, Q14 0.55; Q13 1.59, Q10 1.40, Q9 1.27.
  22 of 22 correct.
- **Conclusion:** dropped. Joins that build hundreds of thousands of rows
  once (Q13's 150 thousand customers) lose more than Q12 gains. A better
  estimate of the filter, not a higher threshold, is what Q12 needs.

### Filter conjunct order (2026-12-15, not built)

- **Idea:** put Q12's date comparisons before its ship-mode `OR`, so the
  rest of the filter runs on the 14% of rows they keep.
- **Why not:** DataFusion 56 already orders conjuncts cheap-first
  (`reorder_predicates`), and it filters rows before a conjunct only when
  that conjunct is not cheap; string equality and `OR` count as cheap, so
  every conjunct runs on all rows whatever the order.

### Semi and anti joins below inner joins (2026-12-15, merged)

- **Found by** the new SF5 benchmark workflow
  ([#815](https://github.com/dwickyfp/lakespace/pull/815), run
  49548746726): at TPC-H SF5, Q18 ran out of memory on the gateway in the
  direct Parquet track and with the data cache on (2 GiB default pool, less
  the cache), after spilling 172 MiB. The other 21 queries matched in every
  track. #806's plan metrics at SF1 show why: Q18 joins customer, orders
  and lineitem in full (a 122.7 MB hash table of 1.5 million orders, and
  6 million joined rows) before the semi join from `o_orderkey IN
  (subquery)` keeps 57 orders. A hash join's build side cannot spill.
- **What:** a logical optimizer rule after DataFusion's filter pushdown
  moves a semi or anti join below an inner join, onto the side that holds
  all of its key columns, and below a projection that passes the keys
  through: `(A ⋈ B) ⋉ S = (A ⋉ S) ⋈ B`. Joins with a residual filter and
  null-aware anti joins (`NOT IN`) stay where they are. Q18's orders shrink
  to 57 rows before they meet customer and lineitem; Q20's semi join moves
  onto supplier.
- **Measured** ([#818](https://github.com/dwickyfp/lakespace/pull/818)),
  same-run A/B at SF1, run 49561645430: 0.962. Q18 0.656 (207 against
  316 ms; spreads 152–230 and 263–358 ms do not overlap), Q19 0.72, Q1
  0.79, Q10 0.79. Q6 read 1.58 with both spreads 27–62 ms; its plan has no
  semi join. 22 of 22 correct in every track. The SF5 run of the
  Benchmarks workflow on #815 checks the out-of-memory fix.

### Round 9: join filters only where they cross a grouped aggregate (2026-12-15, merged)

- **What:** B2's row filter in the decoded scan again, but a hash join
  keeps its dynamic filter only when its probe side reaches the scan through
  an aggregate grouped on the join key; every other join's probe side is
  shielded during DataFusion's last filter pushdown, so it keeps no filter
  and makes no probe partition wait. #806's plan metrics for Q17 show why:
  the subquery's partial aggregate spends 256 ms of compute (188 ms on
  group ids) on all 6 million lineitem rows, while the semi join above it
  builds on 6.09 thousand rows with 204 keys. A filter that passes the
  aggregate saves that aggregation; one that only meets a hash probe saves
  about what it costs (round 8).
- **Measured** ([#817](https://github.com/dwickyfp/lakespace/pull/817)),
  same-run A/B, three runs:
  - Run 49549666779, first attempt: 0.970. Q17 0.606 (129 against 212 ms).
  - Same run, second attempt: 0.925. Q17 0.467 (145 against 310 ms;
    spreads 100–241 and 218–348 ms).
  - Run 49578115750, after #818 merged: 1.005. Q17 0.694 (118 against
    171 ms).
  - Q19 read 1.25, 1.01 and 1.22, each time with its spreads overlapping
    (77–192 against 78–192 ms in the last), inside the A/A band of
    0.57–1.37 for one query; it is the query to watch. 22 of 22 correct in
    every track.

### Round 8: join filters only from joins that collect their build side once (2026-12-15, not merged)

- **What** ([#814](https://github.com/dwickyfp/lakespace/pull/814)): B2's
  row filter in the decoded scan, plus two physical optimizer rules around
  DataFusion's last filter pushdown. Before it, the probe side of each
  `Partitioned` hash join was wrapped in a node that takes no filter; after
  it, the wrappers were removed. Only `CollectLeft` joins, which build once
  and so make no probe partition wait, filled the scan's filter.
- **Measured:** same-run A/B, run 49520493780: 1.035 (slower). Q19 0.60,
  Q5 0.76 and Q15 0.86 as in B2; Q17 1.27, Q13 1.21, Q20 1.23 and Q22 1.27
  slower, though no Partitioned join kept a filter.
- **Conclusion:** the partition barrier is not the whole cost. Evaluating
  the filter in the scan costs about what the dropped rows save, and Q17
  lost its gain with only the `CollectLeft` filter. Join filters in the
  decoded scan are dropped for now; a cheaper evaluation (on the narrow
  cached keys, or by row group statistics only) would be a new item.

### Rust audit, read path: three per-batch costs removed (2026-12-15, merged)

- **What** (found by the read-path audit with the Rust skills in
  `.agents/skills/`):
  - The plan codecs asked whether a function is a LakeSpace one by
    building every LakeSpace function, for each scalar function of each plan
    written (result-cache keys, Ballista stages). They now look the name up
    in a set built once. Decoding still builds a fresh function, so
    FLATTEN's per-plan state starts clean.
  - Decimal columns kept in the decoded cache as Int8 or Int16 were widened
    through an Int64 copy, per batch. They now go straight to Decimal128.
  - A read spanning several cached data blocks copied every block whole,
    then sliced. It now copies only the bytes asked for.
- **Measured** ([#812](https://github.com/dwickyfp/lakespace/pull/812)),
  same-run A/B, run 49510788852:
  - First run: 0.961. Q6 0.66, Q13 0.68, Q19 0.86, Q15 0.89, Q3, Q4 and Q7
    about 0.91; Q12 1.52 with both sides between 69 and 210 ms.
  - Second run (same run, second attempt): 0.947. Q6 0.59, Q1 0.86, Q8
    0.89, Q14 0.89, Q17 0.90; nothing slower than 1.09.
  - Q6 faster in both runs fits the decimal widening: its filter and sum
    read three narrow decimal columns. 22 of 22 correct. Cache-on warm
    total 2.38 s against StarRocks native 2.35 s in the second run (native ÷
    LakeSpace geometric mean 1.041); cold 3.78 s against 3.14 s; cache off
    0.403. Gateway peak RSS with the cache 940 MiB, no spill.


### Round 7, B5: decoded chunks widened batch by batch (2026-12-15, merged)

- **Why:** Q1 with the decoded cache took longer than reading the Parquet
  files again (run 49454526312: 565 ms against 509 ms with the cache off
  and 292 ms for StarRocks native), with every chunk a cache hit. The scan
  widened a whole row group's columns (about 122,880 rows; Q1's four
  decimals at 16 bytes a value, about 2 MB a column) before yielding its
  first batch: fresh large buffers each query, filled long before the next
  operator reads them. The profile shows page faults and cgroup memory
  charging among the kernel's share.
- **What changed:** the scan keeps each batch's columns as the cache holds
  them (zero-copy slices) and widens one batch when it yields it, so the
  buffers are batch-sized and still in cache when the filter and
  aggregate read them. Answers and counters are unchanged.
- **Measured:**
  - Same-run A/B, run 49468704454: change ÷ base 0.942 (two builds of the
    same code: 1.003). Q1 0.86 (280 against 326 ms), Q13 0.70, Q19 0.83,
    Q14 0.85, Q3 0.89, Q7 0.90; slower Q12 1.21, Q17 1.14, Q15 1.07.
    Gateway peak RSS with the cache 1,009 MiB (base runs: 979-992).
  - Second same-run A/B, run 49473868053 (base: main with B4): 0.879.
    Q14 0.33, Q19 0.63, Q6 0.68, Q18 0.81, Q5 0.86, Q17 0.89; Q1 1.04
    this time, Q8 1.07. Cache-on warm time ÷ StarRocks native in that run
    0.944, gateway peak RSS with the cache 922 MiB. Merged as 493a25fab.
  - On main after the merge, run 49483562331: cache-on warm time ÷
    StarRocks native 1.026 (geometric mean; the run before, without B5,
    0.912), 22 of 22 correct. Between runners Q14 moved from 33 to 74 ms
    and Q17 from 208 to 294 ms; the same-run A/B, not this comparison,
    judges B5. Against native the cache-on track is not yet ahead in
    every run.

### Round 7, B2: join keys filter decoded chunks in the scan (2026-12-15, not merged)

- **What** ([#802](https://github.com/dwickyfp/lakespace/pull/802)): the
  decoded scan exposed the dynamic filters it holds, so hash joins filled
  them, and evaluated them on the join-key columns to drop rows before
  widening the rest; a filter was switched off scan-wide when it dropped
  less than 99% of its first 256 Ki rows.
- **Measured:** four same-run A/B runs, 1.012-1.026. Q19 0.40-0.55, Q17
  0.65-0.73 and Q5 0.63-0.83 faster in every run; Q3, Q4, Q8, Q10 and Q13
  1.2-1.6 slower in every run, also with the filter switched off.
- **Why it does not pay:** once a scan uses a join's filter, DataFusion
  56's hash join keeps a build accumulator, and every probe partition
  waits until all build partitions have reported before reading a row. The
  slowest build partition gates the probe side. Evaluating the filter cost
  10-12 ns a row (44 ns in Q13), about what a dropped row saves.
- **Left open:** using the filter only where the build side is collected
  once (no partition barrier). Details on the pull request's branch.

### Same-run A/B of a change against its base (2026-12-15, harness)

- **Why:** between CI runs a query's time moves by 10-50% and a track's
  geometric mean by about 20% (cache on ÷ StarRocks on Iceberg 0.207-0.252
  for the same code), so a few percent cannot be seen across runs.
- **What** ([#807](https://github.com/dwickyfp/lakespace/pull/807)): on a
  pull request, CI also builds the gateway of the pull request's base.
  After the tracks, both gateways run side by side with the decoded cache
  on: one pass each to fill the cache (answers checked), then 4 rounds of
  every query, the side that goes first alternating, 2 passes a side each
  round. `ab.json` holds each query's medians and the geometric mean of
  change ÷ base.
- **Its noise:** two builds of the same code, run 49454498665: geometric
  mean 1.003; one query's ratio ranged 0.57 (Q14) to 1.37 (Q19). A change
  is judged by the geometric mean, in two runs, and a single query's ratio
  only where it repeats.

### Round 7, B4: release builds with thin LTO and one codegen unit (2026-12-15, merged)

- **Why:** the release profile was Cargo's default (no LTO, 16 code
  generation units per crate), so generic Arrow and DataFusion kernels and
  the engine's own scan code were optimized apart. Warm queries are now
  bound by that compute.
- **What changed:** `[profile.release]` sets `lto = "thin"` and
  `codegen-units = 1`. It applies to every release build: the benchmark's
  gateway and worker and the images. Debug builds and tests are unchanged.
- **Cost:** longer release builds (CI's took 8 minutes before).
- **Measured:**
  - First run (49438731919, base A5 without B1): cache on ÷ StarRocks on
    Iceberg 0.239 against 0.241–0.252 for A5 on other runners; cache off
    0.549 against 0.543–0.580. Within the spread between runners.
  - With B1 merged in (49444089958): cache on ÷ StarRocks on Iceberg 0.202
    (B1 alone 0.207), ÷ StarRocks native 1.040 (1.019), ÷ Parquet 0.875
    (0.933); the Parquet track, also built with LTO, ÷ StarRocks on
    Iceberg 0.231 (0.222). Inside the spread between runners. Judged on
    the same-run A/B (#807).
  - Same-run A/B, run 49454526312: change ÷ base 0.922 (two builds of the
    same code: 1.003). 17 of 22 queries faster, among them Q14 0.41, Q18
    0.79, Q15 0.80, Q6 0.88, Q9 0.92; slower Q19 1.10, Q12 1.06, Q2 1.04,
    Q17 1.03, Q7 1.02. In the same run the cache-on track's warm time ÷
    StarRocks native was 0.987 (geometric mean), its first below 1.0, on
    this branch.
  - Second same-run A/B, run 49466986080: 0.946. Q13 0.62, Q14 0.77, Q22
    0.89, Q18 0.90; slower Q12 1.20 and Q17 1.15, as in the first run.
    Cache-on warm time ÷ StarRocks native in that run 0.962. Merged.
  - On main after the merge (4d178a78d), run 49473713976: cache-on warm
    time ÷ StarRocks native 0.912 (geometric mean), 22 of 22 answers
    correct on every track; warm totals 2.78 s against 2.84 s, cold 4.56 s
    against 3.94 s; cache off 2.81 times native's time. Gateway peak RSS
    with the cache 925 MiB, no spill.

### Round 7: where preparation time goes (2026-12-15, open)

- **Why:** preparing a statement took about 23 ms in A5's run (499 ms of the
  2.79 s cache-on warm total, 18%), and half or more of the time of the
  shortest queries (Q2, Q6, Q11, Q22). Catalog loads are 4–19 ms of it; the
  rest was not measured. Loading a query's tables together (A4) did not
  shorten it.
- **What changed:** measurement only. The gateway's stage counters gain the
  parts of `prepare`: `prepare_session` (the session's SQL state),
  `prepare_parse` (parsing and validation), `prepare_logical` (planning,
  catalog loads included), `prepare_govern` (authorization and policies) and
  `prepare_physical` (physical planning up to a stream). The TPC-H report
  reads them per query.
- **Measured** (run 49436282086, commit 042933272, cache-on track, sum of
  the 22 queries' last warm pass): prepare 528 ms. Planning the logical plan
  335 ms, of which catalog table loads 227 ms (one REST `loadTable` per
  table, 3.4–4.4 ms each, one after another); the physical plan 157 ms
  (about 7 ms a query); parsing 6 ms; authorization and policies 2 ms;
  the session's SQL state under 0.1 ms. The rest, about 28 ms, is pool
  admission and statement bookkeeping. Cache on ÷ StarRocks on Iceberg 0.241
  in the same run (0.252 for A5 alone): the counters cost nothing measurable.

### Round 7, B1: decoded chunks in the narrowest integer type (2026-12-15, open)

- **Why:** in A5's run (49371869151) the decoded cache missed in the warm
  passes of Q13, Q14, Q15, Q19 and Q20 (Q15: 95 misses and 9.8 M rows decoded
  again), because the chunks the 22 queries read do not fit in its 384 MiB.
  Those are among the queries furthest behind StarRocks native (Q15 3.0×,
  Q19 2.5×, Q14 2.4×).
- **What changed:** integer chunks and decimals of at most 18 digits are
  kept in the narrowest of 8, 16, 32 or 64-bit integers that holds the
  chunk's smallest and largest value, and widened to the scan's type when
  read. TPC-H's discount and tax take one byte a row instead of eight, and
  its keys, quantities and prices four. The cache's size limit is unchanged.
- **Tests:** round trips for every width, nulls, the largest 18-digit
  decimal and types that are kept as decoded; the decoded scan's integration
  tests now take turns, since they read process-wide counters (they failed
  when run together).
- **Measured** (run 49434242198, commit cf832a9c6, with A3's write layout):
  - Cache on ÷ StarRocks on Iceberg 0.207 (A5's run: 0.252). Cache off
    0.543.
  - Warm total with the cache 2.12 s against StarRocks native's 2.13 s;
    geomean vs native 0.981. Faster than StarRocks native in 13 of 22
    queries.
  - Warm passes decoded 0.9 M rows (A5: 12.8 M); misses only in Q13 (10)
    and Q14 (1).
  - Peak RSS of the cache-on gateway 961 MiB (A5: 1,075 MiB).
  - Merged as 84f14ba99.

### Round 7, A5: a cache of decoded column chunks (2026-12-15, open)

- **Why:** with the block cache warm, the gap left is decoding. In a local
  release benchmark on synthetic data (6 M rows, median of 7), Q6 took 44 ms
  from cached Parquet and 6.9 ms from the same columns already in Arrow
  memory; Q1 103 ms and 63–75 ms. Same-run CI ratios also put local Parquet
  at about 0.6 of LakeSpace's cache-on time, so the scan path, not the
  network, is what remains.
- **What changed:** `decoded_cache_bytes`, by default three quarters of the
  data cache's memory, keeps decoded Arrow column chunks, one per row group
  and column. The total cache memory does not change.
  - With it on, a delete-free range is read a whole row group at a time,
    keeping the row groups DataFusion's reader would give the range and
    skipping row groups by statistics. Each projected column chunk comes from
    the cache or is decoded through the same reader as before (block cache,
    footer cache and counters unchanged) and kept.
  - Rows are not filtered in the reader on this path; the scan's filters run
    above it. Page-index skipping does not apply.
  - Chunks are kept small: decimals of at most 18 digits are kept as 64-bit
    integers and widened when read. Strings stay `Utf8`, the table's type, so
    reading them back costs nothing.
  - Same rules as the block cache: only files a scan noted at their manifest
    size, only under the location the reading credential covers, no filling
    while a statement writes the file, maximum age, and drops on DROP TABLE,
    expiry and deletes.
  - The small and disk cache tracks of the TPC-H benchmark set it to 0, so
    they still measure data blocks alone.
- **Tests:** results equal Iceberg Java's reference rows for a table with and
  without deletion vectors; row groups are skipped by an equality; cache
  admission, size change, write and eviction rules; the decimal round trip.
- **Measured** (run 49371869151, commit f0b066c2d, measured without A3's
  write layout):
  - Cache on ÷ StarRocks on Iceberg in the same run: 0.252, against
    0.369–0.416 for every other branch of the round. Cache off: 0.580,
    unchanged.
  - Cache on ÷ local Parquet: 0.994 (1.6 in the runs before), so the phase A
    gate's first half is met in this run.
  - Warm total with the cache 2.79 s against StarRocks native's 2.34 s;
    geomean vs native 0.849 (0.47–0.55 before). Faster than StarRocks native
    in 10 of 22 queries.
  - Warm passes decoded 12.8 M rows instead of 158.7 M; 6,094 chunk hits,
    160 misses.
  - Peak RSS of the cache-on gateway 1,075 MiB against 758 MiB: the decoded
    chunks held in memory, within the cache's limit. Pool peak 124 MiB.
  - Merged as 6184daf54.

### Round 7, phase A: rows skipped before decode (2026-12-14, open)

The goal of phase A is for LakeSpace with its cache to be no slower than the
same queries over local Parquet files in the same run, and for row groups to
be skipped in Q14, Q15 and Q18. The plan's own estimate is about 4.40 s down
to 2.6–2.9 s warm with the cache; **this is an estimate, not a measurement.**

- **A1, more scan counters**
  ([#793](https://github.com/dwickyfp/lakespace/pull/793), second commit).
  - Counts pages skipped by the page index, rows decoded against rows
    returned, and uncompressed bytes. Uncompressed bytes are estimated from
    each column chunk's compressed-to-uncompressed ratio.
  - The TPC-H report shows them per query.
  - Measurement only; no behaviour changes.
- **A2, join filters filter rows in the reader**
  ([#797](https://github.com/dwickyfp/lakespace/pull/797), on top of #794).
  - When a scan has no static predicate, its dynamic filters are also used as
    a row filter inside the Parquet reader, so columns of rows a join would
    drop are not decoded.
  - A static range predicate still keeps row filtering off; see round 2.
  - Measured (runs 49341072653 and 49355119601): cache-on geomean divided by
    StarRocks on Iceberg 0.404 in the second run, against 0.415 and 0.416
    for #794 and #795 in the same CI round: within noise. Not merged.
- **A3, write layout** ([#796](https://github.com/dwickyfp/lakespace/pull/796)).
  - A table that names no codec is written with Snappy instead of zstd.
  - Row groups hold at most 128 Ki rows; the writer's own limit was about
    1 Mi. Pages hold at most 20 000 rows.
  - Existing files are not rewritten.
  - Measured in two runs (49340221231 and 49355105389, commit 995f6860a).
    The per-query geomean of cache-on time divided by StarRocks on Iceberg
    was 0.387 and 0.369, against 0.404–0.416 for the three other phase A
    branches in the same CI round (lower is better). That is about 8 % less
    time with the cache. Cache off did not change (0.574–0.592 against
    0.562–0.627). Q5 and Q8 gained most with the cache (0.27 against
    0.40–0.42).
  - Merged: it helps with the cache in both runs and slows no track.
- **A4, a query's tables load together**
  ([#795](https://github.com/dwickyfp/lakespace/pull/795)).
  - DataFusion's planner loads a statement's tables one after another. Now
    all of them are loaded from the catalog at once before planning.
  - Every load still goes to the catalog, so freshness is unchanged.
  - Measured (runs 49338406662 and 49355102362): prepare time in the cache-on
    track was about 480 ms per pass, the same as without it. The gain
    expected, about 5 ms on a statement with several tables, is below the
    spread between runners.
  - Same-run A/B (#807), run 49454536171: the change ÷ its base, geometric
    mean of the per-query medians 0.954 (the A/B of two builds of the same
    code: 1.003). Queries over several tables gained most: Q7 0.89, Q10
    0.90, Q22 0.90, Q11 0.93, Q20 0.94, Q5 0.94. Q1 and Q6 read one table,
    which this does not change; their 1.04 and 1.39 are the A/B's spread
    for one query.
  - Second same-run A/B, run 49459041883: 0.952. Q19 0.69, Q13 0.74, Q8
    0.83, Q18 0.88, Q12 0.89, Q5 0.90; Q1 1.42 (one table, base spread 238
    to 456 ms). Merged as bfc1e29b7.
  - The plan also proposed a snapshot cache invalidated on commit. It was set
    aside, because tables written by other engines would be read stale until
    the cache noticed.
- **A5, a cache of decoded Arrow data**: merged; see its entry above.
- **Gate:** cache on ÷ local Parquet 0.994 in run 49371869151, once. Row
  groups skipped in Q14, Q15 and Q18: none (`row_groups_pruned` 0), because
  TPC-H's files are not sorted on the filtered columns and the layout is not
  tuned per query. That half of the gate is not met.

### Round 6, item 3: dynamic filters reach the Iceberg scan (2026-12-14, open)

[#794](https://github.com/dwickyfp/lakespace/pull/794)

- **What changed:**
  - A hash join's build-side bounds and a TopK's running bound now reach the
    Iceberg scan, in DataFusion's post-optimization filter pushdown.
  - They prune row groups and pages when each file is opened.
  - They are reported as not applied, so the join or TopK still applies them
    and answers cannot change.
  - The same PR fixed an older bug: a scan task with an `IN` list could fail
    its round-trip check (`WHERE id IN (7, 1234, 250000)`). iceberg-rust keeps
    the list in a hash set, so its order changed between runs.
- **Measured** (run 49334712296, merge commit a94eb3dc9):
  - Cache off: 6.61 s warm.
  - Cache on: 4.51 s warm.
  - StarRocks on Iceberg: 9.74 s; StarRocks native: 2.20 s.
  - LakeSpace cache off divided by StarRocks on Iceberg: 0.679, against
    0.632 and 0.667 for the unchanged code in runs 49311579453 and
    49305537651. So there is no measurable gain.
  - Q12 was 330 ms, against 216 ms and 277 ms in those runs.
  - My unproven guess for Q12 is the cost of checking the dynamic filter as
    each file opens.
- **Status:** the rule is to keep an item only if it helps. This one is kept
  open only because A2 is built on it; both are decided on A2's run.

### Round 6, item 11: time per statement stage (2026-12-14, open)

[#793](https://github.com/dwickyfp/lakespace/pull/793)

- **What changed:**
  - The gateway adds up each statement's time per stage in
    `lakespace_gateway_statement_stage_micros_total{stage}`. The stages are
    prepare (admission, parsing, authorization, catalog loads and planning),
    handoff to the client, first batch, execute and transfer.
  - The catalog's share is counted separately.
  - Scans count row groups planned and skipped by statistics, by dynamic
    filters and by the page index.
  - The TPC-H report prints a stage table.
- **Measured** (run 49311579453, commit 2986d56eb), over 22 statements:
  - client time 5657 ms;
  - prepare 558 ms, of which catalog 266 ms;
  - execute 4997 ms;
  - transfer under 1 ms;
  - no row group skipped by statistics in any query.
- **What this showed:** execution is where the time goes, and the catalog is
  about 5% of it. TPC-H's files are not sorted on the filtered columns, so a
  file's statistics rarely exclude anything. That is what round 7 phase A
  works on.

### TPC-H harness: DuckDB on the same Iceberg tables (2026-12-14, merged)

[#792](https://github.com/dwickyfp/lakespace/pull/792), merge commit bf193fab6

- **What changed:** a new track runs DuckDB 1.1.3 with its Iceberg extension
  over the same Iceberg tables LakeSpace reads, as a second baseline.
- **Measured** (run 49305537651, a slower runner):
  - DuckDB on Iceberg: 16.61 s warm, geomean 0.161 vs native.
  - LakeSpace on the same tables: 7.81 s with the cache off, 5.56 s with it on.

### Read caches, exact metadata aggregates, result cache v2 (2026-12-14, merged)

[#790](https://github.com/dwickyfp/lakespace/pull/790). Details are in
[BASELINE.md](BASELINE.md#read-performance-roadmap-2026-12-14).

- **Phase 0: count reads, then stop rereading.**
  - Scan I/O counters.
  - One metadata load per statement; one manifest pass per snapshot.
  - 8 192-row batches with page selection; writers record page indexes.
  - Unfiltered `LIMIT` stops at the files it needs.
- **Phase 1: a process cache for metadata and Parquet footers.**
  - Keyed by credential scope.
  - Later given an encrypted disk tier (AES-256-GCM) for metadata only, which
    survives restarts.
  - Measured: the warm pass read no footers, but times did not move beyond
    noise.
- **Phase 2: DataFusion's Parquet reader for delete-free ranges.**
  - Gives row group and page pruning, projected columns only, and merged
    nearby reads.
  - Measured: warm 8.61 s to 6.47 s, and every query was faster. Bytes read
    went from 1.92 GB to 0.97 GB.
- **Phase 3: clustering keys and a result cache shared by one principal's
  sessions.**
  - Neither touches TPC-H: its tables are not clustered and the result cache
    is off.
  - Measured: 5.80 s, within noise.
- **Data block cache:**
  - aligned 1 MiB blocks in memory, taken from the query memory pool;
  - an optional encrypted disk tier;
  - writes never fill it;
  - age and eviction limits for deleted data.

  Measured, cache on against off in one run: 5.37 s against 5.91 s in run
  49227914843, and a geomean speedup of 1.42 in run 49246496640. In that same
  run the disk tier at 64 MiB of memory gave a geomean speedup of 1.48.
- **Exact `COUNT`, `MIN` and `MAX` from manifest statistics** for delete-free,
  unfiltered scans. Not measured: no TPC-H query is a bare aggregate.
- **Result cache v2:**
  - keyed on each table's data snapshot;
  - kept for an hour after last use;
  - switched with `USE_CACHED_RESULT`.

  Off in the benchmark.

### First signed TPC-H run (2026-12-07)

Run 47771873869, commit 409410457. All 22 queries match on Iceberg and on
local Parquet:

- Iceberg: 16.06 s warm.
- Local Parquet: 3.44 s.

This is the start of the record.

## Tried and dropped, or found slower

| What | Result | Source |
|---|---|---|
| Reading Iceberg strings as `Utf8View` ([#799](https://github.com/dwickyfp/lakespace/pull/799), closed) | Locally a string `IN` filter went from 36 to 8.3 ms. In CI run 49366741160, cache off ÷ StarRocks on Iceberg was 0.567 and cache on 0.412, inside the 0.562–0.627 and 0.369–0.416 of the same round. Q1 with the cache was 378 ms against about 286, and the pool peak 330 MiB against 168. It also broke a docs MERGE example (`INSERT ALL BY NAME` into a table with a VARCHAR column) with an internal error not found. Not worth the fix | This file, round 7 |
| Filtering rows inside the Parquet reader for every static predicate | Q6 1.7 times slower: a second decode pass for a predicate that keeps most rows. Now on only for a top-level equality (round 2), or for dynamic filters alone (A2) | BASELINE.md phase 2 |
| A foyer cache for Parquet data with OpenDAL's FoyerLayer | Not used: Parquet is never cached as whole files. Blocks are cached inside `io_cache`, sealed | BASELINE.md phase 1 |
| Checking an object's ETag before serving a cached block | Not built: the read that fills a block does not return the ETag, and an extra request per read was ruled out | BASELINE.md data cache |
| Dynamic filters that only prune (item 3 alone) | No measurable gain; Q12 slower in one run | Run 49334712296 |
| A metadata cache invalidated on commit (A4 as first planned) | Set aside: tables written by other engines would be read stale | #795 |

### B02 executor read accounting (2026-12-18)

In run 50194587573 all 228 per-attempt executor records reported zero
bytes, even for cold scans. The partition counter only included the
Iceberg reader. The direct Parquet path now counts storage fetches on
each reader, including extra bytes fetched for aligned blocks, excluding
cache hits. A reader retains its partition counter after opening. This
avoids subtracting process totals during concurrent reads. The first
local Clippy pass caught a private parameter in the public read API and
a misplaced documentation comment. The corrected wrapper preserves
the API. A concurrent local test checks separate counts on shared file IO.

Run 50203546628 reported nonzero reads for 205 of 228 executor samples.
On Q1 both workers still reported zero after the second attempt with
the data cache disabled. With no block key the reader had classified
the first request as a footer even if it did not touch the end of the
file. A local regression test reproduced a zero count on a second
10-byte data request. Direct readers now carry the manifest size even
when data blocks are disabled. Treat earlier cache-off timings as
potentially benefiting from accidental reuse.

### M04 source index experiment (2026-12-18)

On macOS arm64, three alternating runs of a local Rust debug test built
and probed an index of 500,000 distinct Int64 keys with every row matched.
The baseline at `1dfaf0950` used owned Arrow rows, a vector per key and
a hash set of matches. The candidate kept encoded bytes, first row and
count per key, borrowed probe keys and marked a bitmap. Both checked
500,000 matched positions in separate processes with the same test binary.

| Index | Peak RSS bytes from /usr/bin/time -l | Test times in seconds |
|---|---|---|
| Original | 179929088, 179912704, 179912704 | 0.87, 0.82, 0.83 |
| Compact | 87130112, 87130112, 87146496 | 0.54, 0.54, 0.55 |

This isolates the index. It excludes SQL planning, target IO, writing,
spill and distributed execution. The source still needs to fit in memory.

### M04 unmatched insert projection (2026-12-18)

A local macOS arm64 debug test projected two million unmatched rows
into eight Int64 columns sharing a single input array. The old projection
at `5259772` collected all indices and took the full batch. The new
iterator takes at most 8,192 source positions per batch. Three alternating
runs in separate processes checked the same two million output rows.

| Projection | Peak RSS bytes from /usr/bin/time -l | Test seconds |
|---|---|---|
| Whole | 168673280, 168624128, 168640512 | 0.22, 0.19, 0.19 |
| Windowed | 31145984, 31129600, 31113216 | 0.20, 0.20, 0.21 |

The median time increased by 0.01 s. This test isolates projection
and excludes the index, storage writes and optional change capture.
Both CoW and MoR stream the projected inserts into one table writer
after matching. The source, index and change capture can still grow
with the statement. The partitioned catalog gate checks duplicates
across windows and a required key failure after the first window.

## Open risks

- On shared runners, per-query times can move ±10% or more between runs.
  Keep local diagnostics separate from paired Iceberg comparisons.
- The defaults chosen in A3 (Snappy, 128 Ki-row groups) make files larger on
  disk. The size difference is not measured yet.
- [DataFusion #25244](https://github.com/apache/datafusion/issues/25244)
  is closed. Check remapping with same-named columns and reordered
  projections on the pinned engine before widening pushdown eligibility.
- On one cloud host, the final #870 measurement (`870d4e1`) gave warm
  native-to-LakeSpace geometric mean ratios of 1.554 at SF1 and 1.216
  at SF5. Six SF5 queries were still slower. Newer CI results above use
  different hosts and must be compared within each run.
- The decoded cache raises the gateway's resident memory by the decoded
  chunks it holds, up to its limit (about 320 MiB more in A5's run).

## Planned

Use [PERF-2](../../../TASK_ENHANCEMENT.md#perf-2-read-path-fase-2) to
measure object read sizes, column widening, filter placement and repeated
scans. Verify all 22 answers before comparing cold and warm timings against
StarRocks native under [PERF-5](../../../TASK_ENHANCEMENT.md#perf-5-cold-read-cache-off-dan-margin-sf5).
Report [mixed-load acceptance](../../../TASK_ENHANCEMENT.md#perf-9-beban-campuran-dan-pemulihan)
separately, including queue timeouts and recovery.

## How to add an entry

Add an entry at the top of [Entries](#entries), and a row to
[Totals over time](#totals-over-time), with:

- the date, the pull request and the commit;
- what changed technically and why;
- what was measured: the run id, the warm totals for every track, and the
  geomean vs StarRocks native, with the runner caveat if the run was slow;
- anything tried and dropped, in the table above;
- open risks.

Only measured numbers. Label every estimate as an estimate, and name the run
each number comes from.
