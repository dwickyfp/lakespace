# M3-005 update write amplification (engine side)

Measured on 2026-12-01. This record measures what LakeSpace's Iceberg writer
(`lakespace-iceberg-write`) writes for one UPDATE. The gate is
`engine/crates/lakespace-iceberg-write/tests/it/write_amplification.rs`; it writes the
evidence file `write-amplification.json`.

## Method

For each format (v2, v3) and mode (copy-on-write, merge-on-read), the test
creates a fresh table: `orders(id long, region string, qty int)` written as
four appends, so it has four data files. It then runs one UPDATE (`qty + 1`)
of each shape:

- **1 row**;
- **100 rows, one file**: consecutive ids;
- **every file**: every k-th id, at 100 rows, 1% and 10% of the table.

What the test records:

- **Bytes written**: every data and delete file the update's snapshot added,
  each file counted once. A Puffin file that holds several deletion vectors
  counts once.
- **Data files rewritten**, and the update's wall time.
- **Full-read time** before and after the update: the median of three reads.
- **Correctness**: the row count and the sum of `qty` after each update.

**Write amplification (WA)** = bytes written / (rows updated × the table's
average stored bytes per row).

A second case runs ten single-row merge-on-read updates in a row, to show how
delete files accumulate.

**Setup**
- Apple M3 with 16 GiB.
- The catalog stack: Polaris 1.9.1 on PostgreSQL 17, and MinIO, all local in
  Docker.
- One coordinator process with vended credentials.
- Commit `ccf7aab9` plus this test.

**CI** runs the gate at 200 000 rows. The tables below use 1 000 000 rows
(`LAKESPACE_WA_ROWS=1000000`), which is 250 000 rows per file. The 200 000-row run
gives the same ratios.

Wall times are for a laptop with local object storage. Use them to compare
cases with each other, not as absolute figures.

## Results (1 000 000 rows, 4 data files)

| Format | Mode | Update | Rows | Files rewritten | Data KiB | Delete KiB | WA | Update ms | Read ms before → after | Live delete files |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---:|
| v2 | copy-on-write | 1 row | 1 | 1 | 511.1 | 0 | 251 307 | 752 | 66 → 77 | 0 |
| v2 | copy-on-write | 100 rows, one file | 100 | 1 | 512.6 | 0 | 2 521 | 803 | 69 → 53 | 0 |
| v2 | copy-on-write | 100 rows, every file | 100 | 4 | 2 068.4 | 0 | 10 171 | 1 672 | 61 → 86 | 0 |
| v2 | copy-on-write | 1%, every file | 10 000 | 4 | 2 079.3 | 0 | 102 | 1 607 | 65 → 66 | 0 |
| v2 | copy-on-write | 10%, every file | 100 000 | 4 | 2 044.5 | 0 | 10.1 | 1 762 | 73 → 68 | 0 |
| v2 | merge-on-read | 1 row | 1 | 0 | 1.3 | 1.8 | 1 516 | 440 | 69 → 74 | 1 |
| v2 | merge-on-read | 100 rows, one file | 100 | 0 | 1.8 | 2.0 | 18.9 | 468 | 70 → 71 | 1 |
| v2 | merge-on-read | 100 rows, every file | 100 | 0 | 1.7 | 7.8 | 46.6 | 482 | 79 → 78 | 4 |
| v2 | merge-on-read | 1%, every file | 10 000 | 0 | 32.6 | 36.5 | 3.4 | 546 | 69 → 95 | 4 |
| v2 | merge-on-read | 10%, every file | 100 000 | 0 | 297.3 | 288.1 | 2.9 | 851 | 93 → 190 | 4 |
| v3 | copy-on-write | 1 row | 1 | 1 | 1 015.1 | 0 | 499 158 | 971 | 65 → 66 | 0 |
| v3 | copy-on-write | 100 rows, one file | 100 | 1 | 1 018.2 | 0 | 5 007 | 969 | 65 → 66 | 0 |
| v3 | copy-on-write | 100 rows, every file | 100 | 4 | 4 088.3 | 0 | 20 102 | 3 077 | 80 → 76 | 0 |
| v3 | copy-on-write | 1%, every file | 10 000 | 4 | 4 106.0 | 0 | 202 | 2 434 | 62 → 63 | 0 |
| v3 | copy-on-write | 10%, every file | 100 000 | 4 | 4 064.8 | 0 | 20.0 | 2 591 | 65 → 70 | 0 |
| v3 | merge-on-read | 1 row | 1 | 0 | 2.3 | 0.4 | 1 314 | 517 | 64 → 83 | 1 |
| v3 | merge-on-read | 100 rows, one file | 100 | 0 | 3.0 | 0.6 | 17.8 | 507 | 71 → 64 | 1 |
| v3 | merge-on-read | 100 rows, every file | 100 | 0 | 3.1 | 1.7 | 23.6 | 516 | 76 → 72 | 1 |
| v3 | merge-on-read | 1%, every file | 10 000 | 0 | 64.9 | 21.1 | 4.2 | 609 | 72 → 73 | 1 |
| v3 | merge-on-read | 10%, every file | 100 000 | 0 | 593.2 | 129.6 | 3.6 | 856 | 73 → 100 | 1 |

Ten single-row merge-on-read updates in a row, one per data-file region:

| Format | Bytes written | Live delete files | Live delete KiB | Live data files | Read ms after |
|---|---:|---:|---:|---:|---:|
| v2 | 31 517 | 10 position-delete files | 18.1 | 14 | 112 |
| v3 | 27 400 | 4 deletion vectors (one per data file) | 1.7 | 14 | 154 |

A compaction afterwards leaves no delete files on either format.

## Findings

- **Copy-on-write cost depends on how many files an update touches, not on
  how many rows it changes.** Each touched file is rewritten whole. One row
  costs a 250 000-row file (WA about 250 000 on v2). The same 100 rows cost
  four times as much when they span all four files as when they sit in one.
  WA falls to about 10 only when 10% of the rows change. Keeping updates on
  few files (partitioning, clustering on the update key) is what lowers it.
- **v3 copy-on-write writes about twice the bytes of v2.** A rewritten v3
  file must carry `_row_id` and `_last_updated_sequence_number` as real
  columns, because rows that move keep their lineage (spec requirement).
  Appended files leave both columns to inheritance and stay small.
- **Merge-on-read writes about 2 to 4 times the changed bytes from 1% of rows
  upward.** A single-row update still costs about 1 to 3 KiB, which is the
  fixed cost of a small Parquet file plus a delete file.
  - On v3 the delete side is a deletion vector, 3 to 5 times smaller than the
    v2 position-delete Parquet. Deletion vectors from one commit share one
    Puffin file.
  - Every merge-on-read update also adds one small data file holding the new
    row versions (14 data files after ten updates).
- **Accumulation.** On v2 every update adds a position-delete file (10 files
  after ten updates). On v3 a data file keeps one deletion vector, and each
  new delete merges into it (4 files for 4 data files, at a tenth of the
  bytes). The v2 10% update shows the read cost of position deletes: a full
  read goes from 93 to 190 ms, against 73 to 100 ms on v3.
- **Which mode to choose.** Merge-on-read is cheaper to write for point and
  scattered updates. Copy-on-write keeps reads free of deletes and suits
  updates that touch most rows of the files they hit. Tables choose per
  statement type with `write.update.mode`, `write.delete.mode` and
  `write.merge.mode` (M3-006). The small data files and delete files that
  merge-on-read leaves behind are for M4 compaction.

## Choosing a mutation mode (M05)

Explicit Iceberg operation properties take precedence. Automatic selection requires a pinned target, no mode for that operation
and a pruning expression. It applies to UPDATE, DELETE and MERGE with
only one unconditional matched delete. MERGE uses `write.merge.mode`
independently of the DELETE property.
The transaction checks the actual candidate set and refuses unsupported
format versions before writing. It stays on CoW if there are live deletes,
multiple candidates, a partitioned or old spec, or a file outside 128–512 KiB
or below 50,000 rows. The observed sparse CoW rewrites were about 148 kB on v2 and 294 kB on v3.

The writer buffers up to 8 MiB plus the current batch. It reuses the batches
and their masks in the chosen writer. More than 100 matches, reaching the
memory limit, or a mismatch with the manifest count stops the experiment
and keeps CoW. A nonempty smaller selection qualifies for MoR only when
ten times the estimated delta bytes (4 KiB overhead plus the selected share
of compressed data) is less than one file rewrite. The factor ten models a
write, eight reads and one compaction. This byte budget is a guard, not a
prediction of future read frequency. Neither the property nor the table
format changes. The recorded transaction operation lets reconciliation
verify an uncertain commit without replaying the statement.

### Bounded UPDATE results

Run 50198998891 on `40037af9d` passed 78 UPDATE cases and the Iceberg
Java write gate. Each cell is elapsed milliseconds for one UPDATE, the
median of three subsequent full reads and one full compaction added
together. All six rows below used one candidate out of four files.

| Format | Matches | Explicit CoW | Explicit MoR | Unset | Selected |
|---|---:|---:|---:|---:|---|
| v2 | 1 | 952 | 830 | 803 | MoR |
| v2 | 100 | 934 | 876 | 824 | MoR |
| v2 | 25,000 | 897 | 1,348 | 912 | CoW |
| v3 | 1 | 1,342 | 1,233 | 1,203 | MoR |
| v3 | 100 | 1,358 | 1,210 | 1,187 | MoR |
| v3 | 25,000 | 1,360 | 1,279 | 1,342 | CoW |

The unset mode saved 10–16% against forced CoW for the four sparse
cases. Forced MoR was faster for the dense v3 case but slower for v2.
The dense fallback stays CoW. Run 50192665141 had passed the UPDATE
matrix before a stack overflow in the Java gate. That run was superseded.

Four CI matrices (50198998891, 50206306144, 50209254260 and 50206042475)
show the range of the unset/forced-CoW cost ratio for the same workload.
Ratios use each run’s combined time before taking the median.

| Format | Matches | Median | Range |
|---|---:|---:|---:|
| v2 | 1 | 0.936 | 0.843–1.065 |
| v2 | 100 | 0.889 | 0.810–0.973 |
| v2 | 25,000 | 0.993 | 0.853–1.025 |
| v3 | 1 | 0.923 | 0.875–1.117 |
| v3 | 100 | 0.897 | 0.872–1.310 |
| v3 | 25,000 | 1.020 | 0.987–1.042 |

At v3 with 100 matches run 50206306144 took 1,846 ms with the unset
mode against 1,409 ms with forced CoW. The sparse selection reduces
bytes written but does not guarantee a lower elapsed time on every run.

### DELETE calibration

The separate `delete_cases` array covers three bounded shapes, two
formats and three modes. Each of three trials rotates mode order and
starts each measurement with a fresh table. The gate verifies the
candidate count, matched rows, remaining quantity sum, physical delete
files and results after compaction. Both baseline runs used CoW when the DELETE property was absent.

Run 50206306144 recorded these median times for DELETE, one subsequent
full read and full compaction combined. Each mode ran three times.

| Format | Matches | CoW ms | MoR ms | Unset ms |
|---|---:|---:|---:|---:|
| v2 | 1 | 1,012 | 880 | 1,240 |
| v2 | 100 | 1,060 | 1,024 | 1,135 |
| v2 | 25,000 | 883 | 1,389 | 772 |
| v3 | 1 | 1,442 | 1,395 | 1,385 |
| v3 | 100 | 1,439 | 1,439 | 1,751 |
| v3 | 25,000 | 1,160 | 1,284 | 1,631 |

Both unset and explicit CoW used the same writer. Variation between
them exceeds the observed benefit of MoR in several cases. The v2
dense median full read increased from 24 ms to 215 ms under MoR.
That first run alone did not justify a change.

The independent repeat on main (50214517430) gave 499/567 and 515/577
ms for forced MoR/CoW on v2 with 1 and 100 matches. On v3 it gave
739/852 and 728/854 ms. Across both runs MoR won 21 of 24 paired
sparse trials. Dense results were mixed. The new unset track tests
automatic selection only in the same bounded sparse envelope as UPDATE.
It checks the actual file content type and transaction recovery. The
decision reads only the property for the affected operation.

### Matched deletes in MERGE

The matrix pairs DELETE and MERGE on separate fresh tables for each
shape and mode, rotating the mode order over three trials. MERGE builds
its key index inside the timed interval from an already available source.
The 54 additional cases in `merge_delete_cases` verify target pruning,
row count, quantity sum, selected writer and compaction. Unset cases
also observe the recorded MERGE intent. To revert automatic selection,
restore explicit modes and keep the observer for existing intents.

In 50334776186 (68fad9700) all 54 matched-delete cases passed. The
table gives the median of three total costs in milliseconds, including
one subsequent read and full compaction. Unset beat CoW in nine of
twelve sparse pairs. The v3 100-row case lost 1.3% at the median.
The v3 one-row unset trials ranged from 1,242 to 2,420 ms.

| Format | Matches | CoW | MoR | Unset |
|---|---:|---:|---:|---:|
| v2 | 1 | 890 | 794 | 807 |
| v2 | 100 | 1,261 | 956 | 902 |
| v2 | 25,000 | 813 | 1,290 | 770 |
| v3 | 1 | 1,727 | 1,321 | 1,417 |
| v3 | 100 | 1,379 | 1,215 | 1,397 |
| v3 | 25,000 | 1,200 | 1,231 | 1,199 |

## Not measured

- **Distributed rewrites.** Rewrites run in the coordinator process, one
  file at a time (see `actions`).
- **Partitioned tables, and files at production size.** The target is
  about 512 MiB; here a file is about 0.5 MiB on v2 and 1 MiB on v3. WA for
  a point copy-on-write update grows in proportion to file size.
