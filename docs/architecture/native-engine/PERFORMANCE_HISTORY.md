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

## Totals over time

| Date | Run | Commit | LakeSpace cache off, warm | LakeSpace cache on, warm | StarRocks on Iceberg | StarRocks native | DuckDB on Iceberg | Geomean vs native (off / on) |
|---|---|---|---:|---:|---:|---:|---:|---|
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

### Round 7, B2: join keys filter decoded chunks in the scan (2026-12-15, not merged)

- **Why:** the queries furthest behind StarRocks native in A5's run join a
  large table to a few keys: Q17 (5.1×), Q20 (2.9×), Q19 (2.5×). StarRocks
  sends the join's build-side keys to the scan as runtime filters, so the
  probe side never carries rows that cannot match. DataFusion 56 builds the
  same kind of filter (a hash join's key range and key set, a TopK's bound)
  and pushes it through repartitions, and through aggregates when it reads
  only grouping columns (Q17's and Q20's per-part subqueries), but the
  Iceberg scan dropped it.
- **What changed:**
  - The scan keeps the dynamic filters pushed to it after optimization
    (from [#794](https://github.com/dwickyfp/lakespace/pull/794)), and
    reports none as applied, so the join still applies them. Scan tasks
    compare an `IN` list's values as a set.
  - With the decoded cache on, a range's row groups are also skipped by the
    filters' current values against their statistics, and each row group's
    rows that the filters reject are dropped before they go up (new counter
    `dynamic_rows_pruned`). While the build side is not finished the filter
    is `true` and nothing is dropped.
  - With the cache off, the filters only prune row groups and pages in
    DataFusion's reader, as #794 measured.
  - The scan lists the filters it keeps among its expressions. DataFusion
    56's hash join fills its filter from the build side only when it finds
    it in the probe subtree's expressions; the scan did not list them, so a
    filter that reached only the scan (a partitioned join, where no filter
    operator sits above the probe scan) stayed `true`. This is also why #794
    measured no gain.
- **Tests:** a join keeps its answer and its probe scan skips row groups
  and drops rows, with the build side collected once and with both sides
  partitioned by the key; an empty build side; the TopK and plan tests of
  #794.
- **Measured:**
  - First run (49435332528, before the fix): no row was dropped and no row
    group skipped in any query (`dynamic_rows_pruned` and
    `row_groups_pruned_dynamic` 0); cache on ÷ StarRocks on Iceberg 0.252
    against B1's 0.207 on a runner where StarRocks native was 22% slower.
  - With the fix (49442175906): the probe scans dropped 0.1–17 M rows a
    query with the cache on (Q17 12.0 M, Q21 17.2 M); rows leaving the
    scans fell from 7.65 M to 1.04 M in Q3 and from 12.2 M to 0.21 M in
    Q17. Q17 took 97 ms against 163–226 ms before. Cache on ÷ StarRocks on
    Iceberg 0.216 (B1: 0.207); cache on ÷ Parquet 0.987 (B1: 0.933). Q1,
    Q6 and Q13, which have no dynamic filter, moved by 15–50% against
    Parquet between the two runs, so one run does not settle this.
  - The filters are now evaluated on the columns they read before the
    others are widened from the cache's narrow integers, and the rows they
    drop are never widened. In the profile of the cache-on track (#806)
    widening was 6.5% of CPU time. Run 49447407256: cache on ÷ StarRocks
    on Iceberg 0.246, ÷ StarRocks native 1.117 (1.112 in the first run
    with the fix, B1's run 1.019), ÷ Parquet 0.954. Against Parquet in
    the same run, Q3 and Q4 were slower in both runs with the filters
    (Q4 1.20 and 1.40 against 0.30–0.82 before), and Q5, Q19 and Q20
    faster. Not decided on these runs: judged on the same-run A/B
    (#807).
  - Same-run A/B, run 49454519908: change ÷ base 1.023 (two builds of the
    same code: 1.003). Faster: Q19 0.55, Q5 0.63, Q17 0.70, Q7 0.75, Q14
    0.82, Q6 0.84. Slower: Q13 1.63, Q4 1.61, Q10 1.46, Q3 1.33, Q8 1.31,
    Q22 1.25. Not a gain as it stood.
  - Cost of the filter, measured locally (release build, decoded fixtures):
    7-10 ns a row for a partitioned join's filter (a `CASE` over the hash
    partitions), 2-4 ns for a single build side. Where it drops few rows,
    that cost is not paid back.
  - So the scan tries each filter on the first 512 Ki rows of each
    partition and stops evaluating it if it dropped too few of them
    (counters `dynamic_filter_rows` and `dynamic_filter_micros` record the
    cost).
  - With a threshold of one third, run 49461610580: 1.026. The filters drop
    88-100% of rows in nearly every query, so none was switched off, and
    evaluating them cost 10-12 ns a row, about what a dropped row saves:
    the join repeats the same hash lookup. Q3, Q4 and Q8 (88-96% dropped)
    were slower again; Q17, Q19 and Q20 (99.8% and more) faster again; Q13's
    filter dropped nothing.
  - With 99%, run 49466585423: 1.025, and the counters show why: no
    filter was switched off. The trial was counted per partition, and a
    partition held fewer than 512 Ki rows (Q13 evaluated all of orders,
    1.5 M rows a query at 0% dropped and 44 ns a row; Q8 all of lineitem
    at 95.5%).
  - Now the trial is the scan's: every partition adds to one count held by
    the exec, and after 256 Ki rows a filter that dropped less than 99%
    is switched off in all of them.
  - Run 49473876699: 1.012. The trial now works (Q13 evaluated 336 Ki rows
    a query, Q3 696 Ki), yet Q4 1.50, Q10 1.45, Q3 1.39, Q8 1.30 and Q13
    1.23 stayed slower; Q19 0.40, Q17 0.65, Q5 0.80 and Q14 0.83 faster.
  - Why the cost remains with the filter off: once a scan uses a join's
    dynamic filter, DataFusion 56's hash join keeps a build accumulator,
    and every probe partition waits until all build partitions have
    reported (`WaitPartitionBoundsReport`) before it reads a row. The
    slowest build partition gates the whole probe side. Without B2 no scan
    used the filter, the join kept no accumulator and did not wait.
  - Not merged: four A/B runs at 1.012-1.026. What it shows: dropping rows
    in the scan pays only where nearly all rows go (Q17, Q19). A version
    worth trying uses the filter only for joins whose build side is small
    enough to be collected once (no partition barrier).

### Round 7, B3: mimalloc as the global allocator (2026-12-15, rejected)

- **What was tried:** the gateway and worker allocating with mimalloc
  (#804).
- **Measured** (run 49438674686, base A5 without B1): cache on ÷ StarRocks
  on Iceberg 0.247 against A5's 0.241–0.252 on other runners, so no
  measurable gain; the cache-on gateway's peak RSS 1,329 MiB against
  1,075 MiB. Not merged.

### Round 7, B4: release builds with thin LTO and one codegen unit (2026-12-15, open)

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
    this branch. Second A/B run: CI is running.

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
    for one query. Second run: CI is running.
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

## Open risks

- Every number above comes from single runs on shared runners; per-query
  times move ±10% or more between runs.
- The defaults chosen in A3 (Snappy, 128 Ki-row groups) make files larger on
  disk. The size difference is not measured yet.
- Dynamic filter pushdown depends on DataFusion's filter pushdown, which
  has an open upstream bug (apache/datafusion#25244).
- StarRocks native is still faster than LakeSpace with its cache: geomean
  0.981 in B1's single run (0.849 with A5 alone, 0.47–0.55 before). Q17,
  Q12, Q15, Q14 and Q1 are 1.8 to 4.1 times slower. **LakeSpace is not yet faster than StarRocks
  native.**
- The decoded cache raises the gateway's resident memory by the decoded
  chunks it holds, up to its limit (about 320 MiB more in A5's run).

## Planned

From the round 7 plan
([LakeSpace performance roadmap](https://claude.ai/artifact/54bhghAKXkgHWBtbUxvjAa)):

- **Phase B**, from the queries furthest behind StarRocks native: decoded
  chunks that fit (B1, above); then join filters applied to decoded chunks
  before the join (Q17, Q19, Q20), and planning time per statement (about
  23 ms, 18% of the cache-on warm total).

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
