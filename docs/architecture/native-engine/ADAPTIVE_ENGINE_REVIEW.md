# Adaptive engine specification: review against main and delivery plan

The original review compared the external "Adaptive Engine & Iceberg
Performance Implementation Specification" (baseline `ea4dc50a0`, 2026-12-15/16)
with `9bb25a184` and the M04 batch changes. The 2027-01-01 update covers
the benchmark harness, local filters, aggregation, plan reuse and layout
through `dfb9573e`. The [workspace](../../../engine/Cargo.toml) pins
DataFusion 56.1.0 and Ballista 56.0.0. See the
[current priorities](../../../TASK_ENHANCEMENT.md#prioritas-setelah-penggabungan-pr)
and [measurement history](PERFORMANCE_HISTORY.md).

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
| B01 harness | partial | The Benchmarks workflow covers paired SF1 and SF5 TPC-H trials, SSB and an SF1 TPC-DS subset (Q3, Q52, Q55, Q96). Both Iceberg tracks must match DuckDB on every attempt. The [mixed Flight SQL harness](../../../backend/tests/benchmark/engine/README.md#optional-mixed-flight-sql-load) records 1, 8, 32 and 64 sessions. | Verify SF5 and SF10 on Iceberg with shared and distinct accounts. Full TPC-DS and ClickBench remain open. |
| B02 observability | partial | [Scan counters](../../../engine/crates/lakespace-iceberg/src/io_stats.rs) include full, partial and cold groups, widening, pruning and timing. The gateway can record per-request admission and [operator memory](../../../engine/crates/lakespace-sql/src/plan/progress/memory.rs). | Correlate queue and operator costs with scan counters. Keep aggregate counters separate from individual query timings during concurrent runs. |
| R01 cache admission | rejected (Round 11 and #838) | `parquet_read.rs::read` sends every delete-free range through `decoded::read` when the cache is on; a miss decodes, compacts and inserts each chunk. | Measured in two versions and rejected: the cache's frequency-based admission beats a stable hash subset at SF5 (PERFORMANCE_HISTORY Round 11). |
| R03 streaming decoded scan | measured, not merged (Round 13) | `decoded.rs::range_batches` returns `Result<Vec<Piece>>` for a whole range; a miss uses `try_collect` per row group. | Yield per row group through a stream (`stream::unfold` over row groups), keeping one row group decoded at a time per partition. |
| R04 narrow decimals | profiling | Integer-backed decimals widen to Decimal128 per batch. Scan counters distinguish elapsed nanoseconds for decimal and other conversions. | Compare summed conversion time with decoding before changing kernels. The string experiment was rejected in Round 12. |
| R05 late materialization | implemented for cached chunks (round 15a) | Since #817 the decoded path drops rows by dynamic join filters inside the scan (`RowFilter` with `FilterTrial`) and skips row groups by static and dynamic statistics; the scan also evaluates static predicates before widening, after missing columns have been decoded. `ParquetSource` uses row filters only for equality predicates (`selective`). | The #837 trial skipped no payload chunks on SF1. Retain the counters only. |
| R06 single-flight decode | partial | `decoded/fills.rs` coordinates identical missing projections on a covered file generation within one storage scope. Concurrent readers check the cache independently. | Overlapping projections can still duplicate work. No speculative prefetch without I/O and memory evidence. |
| R07 memory accounting | partial | Gateway metrics expose approximate Moka weights for five memory tiers. The benchmark records the tier breakdown at each gateway's largest sampled cache total in `cache_at_peak_bytes`. Pool and RSS peaks can occur at different times. | Measure retention after eviction and in-flight allocations before changing admission. Cache weights can double count shared buffers and omit evicted slices. |
| R08 decode profiling | done (Round 14 profile) | Historical note in `decoded.rs` (44 ms vs 7 ms over six million rows). | Profile with the existing perf diagnostic branch on SF5 Q6 cache-off. |

## Statistics and optimizer

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R02 NDV to DataFusion | partial (#830) | The planner reads Theta NDV properties by field ID from the snapshot or a recent ancestor. Blob snapshot and sequence must match the source snapshot. Conflicting estimates for a field are discarded. Estimates remain inexact and capped at the scan row count. The harness requests REFRESH STATISTICS after load. | Check correlated predicates separately. Keep compressed sizes out of DataFusion’s broadcast threshold. |
| R09 correlated estimates | partial | A statistics provider refines fallback estimates for ordered dates with a bounded date window and category NDV. Q12 SF1 q-error fell from 38.73 to 1.32. | Histograms and skew feedback remain open. |
| R10 join selection | partial | Q12 SF1 crosses the existing row threshold with the refined estimate. Median paired latency ratio 0.525 at SF1 and 1.011 at SF5. A pure star joins its filtered dimensions first ([`star_order.rs`](../../../engine/crates/lakespace-sql/src/plan/star_order.rs)); SSB Q4.1 SF1 warm 87 → 48 ms. | The integrated reader improved Q12 in six SF5 pairs. Track Q6 and Q17 separately. |
| R11 runtime filters | partial | `join_filters.rs` limits pushdown to grouped probes. `FilterTrial` stops weak filters. The [local rule](../../../engine/crates/lakespace-gateway/src/grouped_filter.rs) verifies the producer ID before reusing an existing filter and leaves decoded Iceberg scans to the reader. | Check key remapping and row reduction through the cached path under PERF-2. Revisit distributed filtering with R26. |
| R12 runtime feedback | deferred | None. | After R02/R09. |
| R13 spillable joins | open | `lakespace-gateway/src/pools.rs` uses `FairSpillPool` and a temp-size cap; sorts spill, hash joins cannot (`semi_joins.rs` header). | Escalate only on a reproduced OOM; SF5 passes since #818. |
| R14 aggregation | partial | [Local partial SUM](../../../engine/crates/lakespace-gateway/src/run_sum.rs) combines adjacent groups on every local plan (TPC-H Q18 −16% at SF1, −30% at SF5, [measured](PERFORMANCE_HISTORY.md#pool-defaults-from-measured-options)). Aggregate reuse was removed: it gave no consistent gain. | Measure final aggregation, reservation and spill on concurrent Iceberg Q18. |
| R15 metadata/plan cache | partial | `planner.rs` keeps up to 64 live-file entries by metadata location and snapshot. [Read plans](../../../engine/crates/lakespace-sql/src/plan/plan_cache.rs) can be reused after fresh binding and authorization. The key includes the governed plan, snapshot, user, role, policy revision and settings. | Compare preparation time on hits and misses with the answer cache off. Recheck invalidation after a new commit or policy change. |

## Storage acceleration

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R16 delete/schema-aware fast scan | partial: evolved tables on the fast path (2 January 2027: added, renamed and promoted columns, defaults); deletes open | `parquet_read.rs::eligible` (`names_stable`) keeps a stable field ID, name, type and nullability across schemas; otherwise `parquet_read.rs::mapped_by_id` (`ids_mapped`) allows plain top-level primitive columns whose historical types only promote (int→long, float→double, decimal precision at equal scale), with a primitive or no initial default, no name mapping, no row lineage, and no identity partition source missing from an older schema. The decoded reader (`decoded.rs::columns_of`) then finds each column by field ID, fills a missing one with its default or NULL, refuses a file without field IDs, and skips statistics pruning unless names and types match. `exec.rs` sends a delete-free range to the fast path if `names_stable`, or `ids_mapped` with the decoded cache on. | Keep the field-ID reader for deletes until position filtering is verified. |
| R17 external indexes | deferred | No bloom filters written (`files.rs`). | Measure page-index pruning on SSB first. |
| R18 layout | partial | [File writer](../../../engine/crates/lakespace-iceberg-write/src/files.rs) emits page statistics and an offset index. [Compaction](../../../engine/crates/lakespace-iceberg-write/src/compaction.rs) can sort by table order or explicit keys. | Compare date ordering and file geometries in the Benchmarks workflow before any default change. |
| R19–R21 | deferred | Clustering and compaction exist (`compaction.rs`); disk data tier exists. | After R01 shows what the memory tier keeps. |

## Distributed execution

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R22/R24 scan cost | open (confirmed) | `planner.rs::cost` = range length + 256 KiB per delete file; LPT packing; 4 MiB split target. | With R16 (delete cost) and measured decode rates. |
| R23 local vs distributed | partial (corrected) | `lakespace-sql/src/plan/cluster.rs` routes by eligibility (no transaction, shippable operators, pinned managed inputs), not by cost; a refused cluster runs locally. | Add a size floor from planned bytes once a multi-worker benchmark exists. |
| R25–R27 | deferred | SF1 CI uses two Ballista executor processes on one runner. TPC-H records per-attempt scan partition times, rows and bytes per executor. | Needs a multi-host Benchmarks job first. |

## Mutation, CoW/MoR and clones

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| M01 candidate pruning | done (Round 15) | `prune.rs`: the bound condition of a one-table UPDATE or DELETE (`BoundRowChange::prune`), and each MERGE key's source range (`merge.rs::key_ranges`), become an Iceberg predicate through the scan's conversion (`filters.rs`); a live file is skipped only when its inclusive bounds or null counts prove no row matches. Missing bounds, other types, floating point, `NOT EQUAL`, `NOT IN` and `LIKE` keep the file. One scan planning pass per statement instead of one per file. Counters `mutation_files_read` and `mutation_files_pruned`. `UPDATE ... FROM`, `DELETE ... USING` and transaction COMMIT read every file. | Partition-value pruning is covered by the bounds of identity partitions only. |
| M02 streaming mutation | done (Round 15) | `actions.rs::rewrite_file` streams each file through the predicate into its writer (kept rows in file order, each batch followed by its new versions); unmatched rows before the first match are held up to 64 MiB, then counted and read again, checked by position, so the predicate sees each row once. `match_file` (merge-on-read) holds no kept rows and streams new versions into one writer. | MERGE still holds its source (M04). |
| M03/M04 distributed DML, MERGE | partial | MERGE uses one encoded key, first row and match count per distinct non-null source key, plus a bitmap for matched rows. Source batches remain in memory. Global ordinals avoid concatenating them. Unmatched inserts use windows of at most 8,192 source rows. | Bounded spill and distributed execution with single-commit recovery remain open. |
| M05 adaptive mode | partial, pinned UPDATE and DELETE | Explicit modes win. For a single eligible candidate, `MutationPlan::sparse_change` counts actual matches in a bounded stream. Both writers reuse the selection. The 132-case matrix covers both forced modes and unset through compaction. | Unset MERGE, transactions and uncertain costs retain CoW. Measure them separately before broadening the rule. |
| M06/M07 | open | `compaction.rs`: under 75% or over 180% of target, delete ratio 0.3, 5 input files. | After M05. |
| M08 clone-safe GC | done (fail-closed) | `orphan.rs::shared_references` aborts on any unresolved member; `iceberg_source.rs` always passes the clone share lookup. Caveat: `shared: None` skips protection (only tests use it). | Keep; storage reclamation for unresolved members later. |

## Workstream A (R28–R32, A01, A02)

Deferred: the specification gates them on residual measured gaps, and the
read path items above come first.

## Delivery order

The sequence below records the original review. Follow the
[performance backlog](../../../TASK_ENHANCEMENT.md#3-performa) for the next measurements.

1. R01 (#823) and R04 for strings (#825): measured and rejected (Rounds 11
   and 12). At SF5 the 384 MiB decoded cache is filled by numeric columns;
   speed there is set by Parquet decoding.
2. R08 profile done (Round 14): at SF5 without the caches, 18% zstd
   decompression, 26% Parquet value decoding, 10% aggregation, 9% join
   probing. Snappy (Round 14) and streaming (Round 13) did not pay.
3. Parquet value decoding (dictionary and RLE decoding of the
   integer and decimal columns), measured per column type.
4. R02 after #830. The v2/v3 statistics fixture checks a reordered projection in the DataFusion scan after refresh. Quantify join estimation error and planning overhead separately.
5. R05 partial-hit trial dropped after #837.
6. B01: TPC-DS after SSB (#834).
7. M01 mutation candidate pruning and M02 streaming (Round 15); M05
   restricted to measured single-file UPDATE and DELETE shapes.

Each step is one pull request with its PERFORMANCE_HISTORY entry; a step
that does not pay is recorded and dropped.
