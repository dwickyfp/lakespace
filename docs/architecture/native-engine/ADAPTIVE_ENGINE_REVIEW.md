# Adaptive engine specification: review against main and delivery plan

This file reviews the external "Adaptive Engine & Iceberg Performance
Implementation Specification" (audit baseline `ea4dc50a0`, 2026-12-15/16)
against main at `bdafa349b` (DataFusion and Ballista `=56.0.0`). It records
the status of each item with source evidence, corrects the claims that no
longer hold, and sets the order of delivery. Measurements live in
[PERFORMANCE_HISTORY.md](PERFORMANCE_HISTORY.md); this file only links them.

Status words: **open** (claim true, nothing done), **partial**, **done**,
**corrected** (the claim does not hold on main), **deferred** (not started
on purpose, with the reason).

## New evidence found during the review

The specification attributes the SF5 cache-on slowdown to churn. The
counters of run 49573074057 show a sharper cause. Warm Q6 found 495 of its
1128 column chunks in the decoded cache (44%), yet `rows_decoded` was 30
million, every row: the cache held scattered columns, so every row group
still missed one and was decoded. Q1, Q12 and Q14 show the same pattern.
A cache that keeps a stable subset is only useful if the subset is whole
row groups. This shaped R01 below.

## Read path, cache and memory

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| B01 harness | partial: SSB added (`ssb_gateway.py`, Benchmarks workflow); TPC-DS open | `backend/tests/benchmark/engine/tpch_gateway.py` checks every engine against DuckDB, runs a same-run A/B on pull requests (SF1) and SF5 nightly (`.github/workflows/bench.yml`). No TPC-DS, SSB or ClickBench; single runner, no repeated paired runs. | Add SSB (star joins, small dimension filters) to the same harness, then TPC-DS queries the engine supports. Keep native and Iceberg tables apart in reports. |
| B02 observability | partial | `io_stats.rs` counters per statement (cache hits, rows decoded, pruning, dynamic filters, stage times); plan metrics via the diagnostic branch only. | Keep adding a counter with each mechanism (R01 adds `decoded_cache_bypassed`, `decoded_admission_changes`). |
| R01 cache admission | rejected (Round 11) | `parquet_read.rs::read` sends every delete-free range through `decoded::read` when the cache is on; a miss decodes, compacts and inserts each chunk. | Measured in two versions and rejected: the cache's frequency-based admission beats a stable hash subset at SF5 (PERFORMANCE_HISTORY Round 11). |
| R03 streaming decoded scan | measured, not merged (Round 13) | `decoded.rs::range_batches` returns `Result<Vec<Piece>>` for a whole range; a miss uses `try_collect` per row group. | Yield per row group through a stream (`stream::unfold` over row groups), keeping one row group decoded at a time per partition. |
| R04 narrow decimals | open; strings rejected (Round 12) | `compact` narrows integers and decimals of at most 18 digits; `widen` rebuilds `Decimal128` per batch. | Measure widening's share first (a counter of widened bytes); only then try kernels on narrow types. |
| R05 late materialization | implemented for cached chunks (round 15a) | Since #817 the decoded path drops rows by dynamic join filters inside the scan (`RowFilter` with `FilterTrial`) and skips row groups by static and dynamic statistics; static predicates still run above the scan. `ParquetSource` uses row filters only for equality predicates (`selective`). | After R01: evaluate the static predicate on its own columns first inside the decoded path, materializing payload columns only for surviving rows, under the same trial rule as dynamic filters. |
| R06 single-flight decode | open | No in-flight coalescing; concurrent identical misses decode twice. | After R03, only if concurrent-scan measurements show duplicate decodes. |
| R07 memory accounting | open | The decoded cache's weight is `get_array_memory_size` of the cached array; slices held by operators are not charged. | Report RSS beside the pool peak (already in the harness); act only on a measured gap. |
| R08 decode profiling | done (Round 14 profile) | Historical note in `decoded.rs` (44 ms vs 7 ms over six million rows). | Profile with the existing perf diagnostic branch on SF5 Q6 cache-off. |

## Statistics and optimizer

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R02 NDV to DataFusion | open | Write side computes Theta NDV into Puffin (`lakespace-iceberg-write/src/stats.rs::refresh_statistics`); read side `lakespace-iceberg/src/stats.rs::scan_statistics` sets `distinct_count` unknown and `total_byte_size` Absent. The TPC-H harness never computes statistics, so wiring alone would not change the benchmark. | Read the snapshot's statistics file (already cached as metadata) into `distinct_count` as `Inexact`; estimate `total_byte_size` from manifest column sizes. Measure join plans on a table with statistics. |
| R09 correlated estimates | open | Q12's lineitem filter has column-to-column comparisons (`l_commitdate < l_receiptdate`), which DataFusion's interval analysis cannot estimate (default 20%); NDV does not help them. | Later; a sampled selectivity from the decoded cache is the cheapest source. |
| R10 join selection | partial | `semi_joins.rs` (#818) moves semi/anti joins below inner joins; global threshold raise rejected (Round 10). | Use better estimates from R02/R09; no global threshold change. |
| R11 runtime filters | partial (corrected) | `join_filters.rs` (#817) keeps dynamic filters only where the probe reaches a grouped aggregate; `FilterTrial` stops evaluating a filter that drops too few rows. | Done for local execution; revisit with R26. |
| R12 runtime feedback | deferred | None. | After R02/R09. |
| R13 spillable joins | open | `lakespace-gateway/src/pools.rs` uses `FairSpillPool` and a temp-size cap; sorts spill, hash joins cannot (`semi_joins.rs` header). | Escalate only on a reproduced OOM; SF5 passes since #818. |
| R14 aggregation | open | Upstream aggregation; spill measured on Q18 at SF5 (172 MiB). | No change until a profile shows it. |
| R15 metadata/plan cache | partial | `io_cache.rs` caches table metadata, manifests, footers and decoded footers by immutable path; `planner.rs` keeps 64 snapshots' live files. No plan cache (the result cache is separate and off in benchmarks). | Measure planning time per query (`stage_prepare_*` counters exist) before adding one. |

## Storage acceleration

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R16 delete/schema-aware fast scan | open (confirmed) | `parquet_read.rs::eligible` requires one schema, no name mapping, no row lineage and plain top-level columns; `exec.rs` sends a range to the fast path only if `names_stable` and it has no delete files. | After R01/R03: field-id resolution first (schema-evolved tables), then position deletes. |
| R17 external indexes | deferred | No bloom filters written (`files.rs`). | Measure page-index pruning on SSB first. |
| R18 layout | open; Snappy rejected (Round 14) | `files.rs`: 512 MiB target, Snappy, 131,072 rows per row group, 20,000 rows per page, page statistics, offset index, no bloom filters; only codec and target size are table properties. | A layout matrix run on the Benchmarks workflow before any default change. |
| R19–R21 | deferred | Clustering and compaction exist (`compaction.rs`); disk data tier exists. | After R01 shows what the memory tier keeps. |

## Distributed execution

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R22/R24 scan cost | open (confirmed) | `planner.rs::cost` = range length + 256 KiB per delete file; LPT packing; 4 MiB split target. | With R16 (delete cost) and measured decode rates. |
| R23 local vs distributed | partial (corrected) | `lakespace-sql/src/plan/cluster.rs` routes by eligibility (no transaction, shippable operators, pinned managed inputs), not by cost; a refused cluster runs locally. | Add a size floor from planned bytes once a multi-worker benchmark exists. |
| R25–R27 | deferred | No multi-worker benchmark in CI. | Needs a 2+ worker Benchmarks job first. |

## Mutation, CoW/MoR and clones

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| M01 candidate pruning | done (Round 15) | `prune.rs`: the bound condition of a one-table UPDATE or DELETE (`BoundRowChange::prune`), and each MERGE key's source range (`merge.rs::key_ranges`), become an Iceberg predicate through the scan's conversion (`filters.rs`); a live file is skipped only when its inclusive bounds or null counts prove no row matches. Missing bounds, other types, floating point, `NOT EQUAL`, `NOT IN` and `LIKE` keep the file. One scan planning pass per statement instead of one per file. Counters `mutation_files_read` and `mutation_files_pruned`. `UPDATE ... FROM`, `DELETE ... USING` and transaction COMMIT read every file. | Partition-value pruning is covered by the bounds of identity partitions only. |
| M02 streaming mutation | done (Round 15) | `actions.rs::rewrite_file` streams each file through the predicate into its writer (kept rows in file order, each batch followed by its new versions); unmatched rows before the first match are held up to 64 MiB, then counted and read again, checked by position, so the predicate sees each row once. `match_file` (merge-on-read) holds no kept rows and streams new versions into one writer. | MERGE still holds its source (M04). |
| M03/M04 distributed DML, MERGE | open (confirmed) | `merge.rs` concatenates the source (`concat_batches`) and indexes it in memory. | Separate design through the existing coordinator; not part of the read work. |
| M05 adaptive mode | deferred (Round 15) | `row_level.rs::mode_for` reads the Iceberg property only. Position-delete files (v2) and deletion vectors (v3) are standard and the reader applies them, so compatibility does not block it. Deferred because: the matched fraction is known only after the scan, while a copy-on-write rewrite now writes during it, so choosing afterwards needs a second design (new versions and positions first, kept rows on a second read for copy-on-write); the specification allows no default enablement before paired measurements against always-CoW and always-MoR, including later reads and compaction, and AGENTS.md allows no opt-in flag, so the only allowed form changes every table without a mode. | Run the paired write/read/compaction benchmark first; then the two-phase rewrite with the decision on actual matched rows per file (with M06). |
| M06/M07 | open | `compaction.rs`: under 75% or over 180% of target, delete ratio 0.3, 5 input files. | After M05. |
| M08 clone-safe GC | done (fail-closed) | `orphan.rs::shared_references` aborts on any unresolved member; `iceberg_source.rs` always passes the clone share lookup. Caveat: `shared: None` skips protection (only tests use it). | Keep; storage reclamation for unresolved members later. |

## Workstream A (R28–R32, A01, A02)

Deferred: the specification gates them on residual measured gaps, and the
read path items above come first.

## Delivery order

1. R01 (#823) and R04 for strings (#825): measured and rejected (Rounds 11
   and 12). At SF5 the 384 MiB decoded cache is filled by numeric columns;
   speed there is set by Parquet decoding.
2. R08 profile done (Round 14): at SF5 without the caches, 18% zstd
   decompression, 26% Parquet value decoding, 10% aggregation, 9% join
   probing. Snappy (Round 14) and streaming (Round 13) did not pay.
3. Next: Parquet value decoding (dictionary and RLE decoding of the
   integer and decimal columns), measured per column type.
4. R02 statistics wiring, with a statistics step for the benchmark tables
   recorded as such in the report.
5. R05 predicate-first decoding in the decoded path.
6. B01: SSB in the harness, then TPC-DS queries.
7. M01 mutation candidate pruning and M02 streaming (Round 15); M05
   deferred (see the table above).

Each step is one pull request with its PERFORMANCE_HISTORY entry; a step
that does not pay is recorded and dropped.
