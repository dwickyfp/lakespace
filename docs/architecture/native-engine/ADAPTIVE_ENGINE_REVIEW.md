# Adaptive engine specification: review against main and delivery plan

This file reviews the external "Adaptive Engine & Iceberg Performance
Implementation Specification" (audit baseline `ea4dc50a0`, 2026-12-15/16)
against main through `084880a6c` (DataFusion and Ballista `=56.0.0`). It records
the status of each item with source evidence, corrects the claims that no
longer hold, and sets the order of delivery. Measurements live in
[PERFORMANCE_HISTORY.md](PERFORMANCE_HISTORY.md); this file summarizes the decisions. Each of the 44 items has one row.

Status words: **open** (acceptance missing), **partial**, **done**,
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
| B01 harness | partial | TPC-H runs at SF1 and SF5 with paired trials on demand. The Benchmarks workflow also runs SSB and an SF1 TPC-DS subset (Q3, Q52, Q55, Q96) through Flight SQL. Both Iceberg tracks must match DuckDB on every attempt. | Keep the subset separate from full-suite results. ClickBench and larger scales remain open. |
| B02 observability | partial | `io_stats.rs` counters per statement (cache hits, rows decoded, pruning, dynamic filters, stage times); plan metrics via the diagnostic branch only. | Full, partial and cold groups, read and compaction timings, widening, mutation file counts and per-snapshot partition samples are recorded. Separate CPU from waiting time in follow-up profiles. |
| R01 cache admission | rejected (Round 11 and #838) | `parquet_read.rs::read` sends every delete-free range through `decoded::read` when the cache is on; a miss decodes, compacts and inserts each chunk. | Measured in two versions and rejected: the cache's frequency-based admission beats a stable hash subset at SF5 (PERFORMANCE_HISTORY Round 11). |
| R03 streaming decoded scan | measured, not merged (Round 13) | `decoded.rs::range_batches` returns `Result<Vec<Piece>>` for a whole range; a miss uses `try_collect` per row group. | Yield per row group through a stream (`stream::unfold` over row groups), keeping one row group decoded at a time per partition. |
| R04 narrow decimals | profiling | Integer-backed decimals widen to Decimal128 per batch. Scan counters distinguish elapsed nanoseconds for decimal and other conversions. | Across the six SF5 runs in the paired read review, summed decimal conversion averaged 26 ms against 4,056 ms decoded reads per warm attempt. These overlap. The string experiment was rejected in Round 12. |
| R05 late materialization | implemented for cached chunks (round 15a) | Since #817 the decoded path drops rows by dynamic join filters inside the scan (`RowFilter` with `FilterTrial`) and skips row groups by static and dynamic statistics; the scan also evaluates static predicates before widening, after missing columns have been decoded. `ParquetSource` uses row filters only for equality predicates (`selective`). | The #837 trial skipped no payload chunks on SF1. Retain the counters only. |
| R06 single-flight decode | partial | `decoded/fills.rs` coordinates identical missing projections on a covered file generation within one storage scope. Concurrent readers check the cache independently. | Overlapping projections can still duplicate work. No speculative prefetch without I/O and memory evidence. |
| R07 memory accounting | partial | Gateway metrics expose approximate Moka weights for five memory tiers. The benchmark records the tier breakdown at each gateway's largest sampled cache total in `cache_at_peak_bytes`. Pool and RSS peaks can occur at different times. | Measure retention after eviction and in-flight allocations before changing admission. Cache weights can double count shared buffers and omit evicted slices. |
| R08 decode profiling | done (Round 14 profile) | Historical note in `decoded.rs` (44 ms vs 7 ms over six million rows). | Repeat the profile after changing the reader before attributing new bottlenecks to the same kernels. |

## Statistics and optimizer

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R02 NDV to DataFusion | partial (#830) | The planner reads Theta NDV properties by field ID from the snapshot or a recent ancestor. Blob snapshot and sequence must match the source snapshot. Conflicting estimates for a field are discarded. Estimates remain inexact and capped at the scan row count. The harness requests REFRESH STATISTICS after load. | Check correlated predicates separately. Keep compressed sizes out of DataFusion’s broadcast threshold. |
| R09 correlated estimates | partial | A statistics provider refines fallback estimates for ordered dates with a bounded date window and category NDV. Q12 SF1 q-error fell from 38.73 to 1.32. | Histograms and skew feedback remain open. |
| R10 join selection | partial | Q12 SF1 crosses the existing row threshold with the refined estimate. Median paired latency ratio 0.525 at SF1 and 1.011 at SF5. | The integrated reader improved Q12 in six SF5 pairs. Track Q6 and Q17 separately. |
| R11 runtime filters | partial (corrected) | `join_filters.rs` (#817) keeps dynamic filters only where the probe reaches a grouped aggregate; `FilterTrial` stops evaluating a filter that drops too few rows. | Done for local execution; revisit with R26. |
| R12 runtime feedback | deferred | None. | After R02/R09. |
| R13 spillable joins | open | `lakespace-gateway/src/pools.rs` uses `FairSpillPool` and a temp-size cap; sorts spill, hash joins cannot (`semi_joins.rs` header). | Escalate only on a reproduced OOM; SF5 passes since #818. |
| R14 aggregation | open | Upstream aggregation; spill measured on Q18 at SF5 (172 MiB). | No change until a profile shows it. |
| R15 metadata/plan cache | partial | `io_cache.rs` caches table metadata, manifests, footers and decoded footers by immutable path; `planner.rs` keeps 64 snapshots' live files. No plan cache (the result cache is separate and off in benchmarks). | Runs 50222005067 and 50222671126 averaged 15.77 ms preparation per 83.43 ms warm cached SF1 attempt. At SF5 the six paired trials averaged 28.43 ms out of 1,427 ms. Reuse needs policy, principal, active role, parameter and snapshot invalidation tests. |

## Storage acceleration

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R16 delete/schema-aware fast scan | partial: untouched columns of evolved tables (round 15b); deletes open | `parquet_read.rs::eligible` requires a stable field ID, name, type and nullability across schemas, no name mapping, no row lineage and plain top-level columns; `exec.rs` sends a range to the fast path only if `names_stable` and it has no delete files. | Keep the field-ID reader for deletes until position filtering is verified. |
| R17 external indexes | deferred | No bloom filters written (`files.rs`). | Measure page-index pruning on SSB first. |
| R18 layout | open; Snappy rejected (Round 14) | `files.rs`: 512 MiB target, Snappy, 131,072 rows per row group, 20,000 rows per page, page statistics, offset index, no bloom filters; only codec and target size are table properties. | A layout matrix run on the Benchmarks workflow before any default change. |
| R19 clustering | partial | Compaction supports sort keys. | Establish incremental read savings against maintenance bytes before changing automatic layout. |
| R20 page cache | deferred | The data tier stores file ranges. It does not isolate encoded pages. | Separate repeated page decoding from decompression in a current profile. |
| R21 RAM and disk | partial | Encrypted disk and RAM share block geometry. 512 KiB lost all three SF5 suites to 256 KiB in 50234084936. | Retain 256 KiB. Disk-only block tests omit decoded caching, so they cannot justify a new cross-tier policy. |

## Distributed execution

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| R22 cache locality | open | The cluster benchmark starts workers with zero data cache. | Repeat with cache enabled and overlapping scans before assigning affinity. |
| R24 partition size | partial | `planner.rs::cost` uses range bytes plus 256 KiB per delete file. #854 groups timings by table snapshot and excludes ambiguous partition sets. | Compare within-scan time and bytes. Pooled timings over joins mix large and small tables. |
| R23 local vs distributed | partial (corrected) | `lakespace-sql/src/plan/cluster.rs` routes by eligibility (no transaction, shippable operators, pinned managed inputs), not by cost; a refused cluster runs locally. | Add a size floor from planned bytes once a multi-worker benchmark exists. |
| R25 skew | partial | Two executors on one host report per-attempt range bytes, fetched bytes, rows and elapsed time. | Measure key skew independently of file imbalance before splitting joins. |
| R26 distributed filters | deferred | Local dynamic filters use a shared in-process expression. | Measure the benefit after build-side completion and test late or lost worker messages. |
| R27 shuffle | open | SF1 uses two workers on the same runner. | Separate transport and serialization costs with per-stage bytes and CPU. A local scan counter cannot predict network throughput. |

## Mutation, CoW/MoR and clones

| Item | Status | Evidence on main | Plan |
|---|---|---|---|
| M01 candidate pruning | done (Round 15) | `prune.rs`: the bound condition of a one-table UPDATE or DELETE (`BoundRowChange::prune`), and each MERGE key's source range (`merge.rs::key_ranges`), become an Iceberg predicate through the scan's conversion (`filters.rs`); a live file is skipped only when its inclusive bounds or null counts prove no row matches. Missing bounds, other types, floating point, `NOT EQUAL`, `NOT IN` and `LIKE` keep the file. One scan planning pass per statement instead of one per file. Counters `mutation_files_read` and `mutation_files_pruned`. `UPDATE ... FROM`, `DELETE ... USING` and transaction COMMIT read every file. | Partition-value pruning is covered by the bounds of identity partitions only. |
| M02 streaming mutation | done (Round 15) | `actions.rs::rewrite_file` streams each file through the predicate into its writer (kept rows in file order, each batch followed by its new versions); unmatched rows before the first match are held up to 64 MiB, then counted and read again, checked by position, so the predicate sees each row once. `match_file` (merge-on-read) holds no kept rows and streams new versions into one writer. | MERGE still holds its source (M04). |
| M03 distributed UPDATE and DELETE | open | `row_change.rs::BoundRowChange` carries process-local match and assignment closures. `iceberg_source.rs::change_rows` wraps them for the coordinator. The pruning expression alone cannot authorize or select rows. | Transport exact bound operations through the existing write codec. Prove duplicate attempts, worker loss, CDC and unknown commits before enabling dispatch. |
| M04 MERGE | partial | MERGE uses one encoded key, first row and match count per distinct non-null source key, plus a bitmap for matched rows. Source batches remain in memory. Global ordinals avoid concatenating them. Unmatched inserts use windows of at most 8,192 source rows. | Bounded spill and distributed execution with single-commit recovery remain open. |
| M05 adaptive mode | partial, pinned UPDATE, DELETE and delete-only MERGE | Explicit modes win. For a single eligible candidate, `MutationPlan::sparse_change` counts actual matches in a bounded stream. Both writers reuse the selection. The 186-case matrix covers both forced modes and unset through compaction. | Other unset MERGE operations, transactions and uncertain costs retain CoW. Measure them separately before broadening the rule. |
| M06 hybrid commits | open | `rewrite_file` already produces no replacement when a DELETE removes every row. It still reads rows for the predicate and change capture. | Require exact coverage, delete applicability and one recoverable mixed snapshot with Java readback before skipping the scan. |
| M07 maintenance | partial | `compaction.rs` uses file-size thresholds and delete density. | Measure sustained reads and repeated sparse writes through maintenance. The single-compaction trial cannot calibrate job frequency. |
| M08 clone-safe GC | done (fail-closed) | `orphan.rs::shared_references` aborts on any unresolved member; `iceberg_source.rs` always passes the clone share lookup. Caveat: `shared: None` skips protection (only tests use it). | Keep; storage reclamation for unresolved members later. |

## Workstream A (R28–R32, A01, A02)

These experiments need a profile that identifies the specific residual cost.

| Item | Status | Evidence and required experiment |
|---|---|---|
| A01 versioned batches | deferred | The cache already shares immutable chunks. Measure retained buffers after eviction and test revocation before snapshot reuse. |
| A02 row-group reuse | deferred | Sparse changes already avoid full rewrites on eligible files. Measure residual dense rewrite costs and verify page metadata and v3 lineage with Java. |
| R28 compressed kernels | deferred | Narrow values already survive into filtering. Decimal widening alone accounts for little summed time at SF5. Require a kernel profile plus exact overflow and NULL behavior. |
| R29 fusion | deferred | Round 14 attributed 10% to aggregation. Measure operator boundaries and selectivity before replacing upstream kernels. |
| R30 native representation | deferred | No measured cost breakdown yet separates rebuild, invalidation and storage cost from warm reads. Preserve Iceberg as the authority. |
| R31 SIMD | deferred | The profile aggregates value decoding across types. Isolate a hot kernel on each supported architecture before specialization. |
| R32 materialization | deferred | The repeated benchmark disables result caching. It cannot establish production reuse, refresh cost or policy-safe substitution. |

## Delivery order

1. R01 (#823) and R04 for strings (#825): measured and rejected (Rounds 11
   and 12). At SF5 the 384 MiB decoded cache is filled by numeric columns;
   speed there is set by Parquet decoding.
2. R08 profile done (Round 14): at SF5 without the caches, 18% zstd
   decompression, 26% Parquet value decoding, 10% aggregation, 9% join
   probing. Snappy (Round 14) and streaming (Round 13) did not pay.
3. Next: Parquet value decoding (dictionary and RLE decoding of the
   integer and decimal columns), measured per column type.
4. R02 after #830. The v2/v3 statistics fixture checks a reordered projection in the DataFusion scan after refresh. Quantify join estimation error and planning overhead separately.
5. R05 partial-hit trial dropped after #837.
6. B01: #845 covers a four-query store-sales subset alongside SSB.
7. M01 mutation candidate pruning and M02 streaming (Round 15); M05
   restricted to measured single-file UPDATE, DELETE and matched-delete MERGE shapes.

Each step is one pull request with its PERFORMANCE_HISTORY entry; a step
that does not pay is recorded and dropped.
