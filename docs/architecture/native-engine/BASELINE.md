# Engine benchmark harness

**The delegated review accepted the W5 R14 baseline on 2026-12-30.** See
[TPC-H SF1 on the gateway](#tpc-h-sf1-on-the-gateway).

The harness is in [`backend/tests/benchmark/engine/`](../../../backend/tests/benchmark/engine/README.md#run-the-harness-s3).
It runs cases through LakeSpace's HTTP Query API (`HttpExecutor`) or directly
through the Engine Port (`EnginePortExecutor`), with the same cases, oracle
and report on either path.

## What the harness measures

| Item | Implementation |
|---|---|
| B3 environment manifest | `environment.json`: run group id, LakeSpace git SHA, engine version, client host CPU and memory, dataset row counts and their hash, a hash of the query fixtures, controls and sign-off state. Fields that only apply to Iceberg or Ballista (snapshot ids, executor sizing, object store) do not apply to a run without Iceberg. |
| B6.1 latency-sensitive BI | Ten cases over the TPC-H lab dataset: session probe, KPI, Top-K, time intelligence with month-over-month change, crossfilter, two grouped aggregates (one with a 4-way join), drill-through, ordered preview and catalog metadata. Each case has deterministic filter variants. |
| B7 load shapes | Closed loop with N clients (default 1, 8, 32, 64) for a fixed duration, and open loop at fixed arrival rates. Open-loop latency counts from the scheduled release, and requests over the in-flight bound are recorded as not admitted. |
| B8 cache regimes | `COLD_BEST_EFFORT` (the first execution of each variant in a run; engine caches cannot be cleared through the product path) and `WARM` (after warm-up). The engine query cache must be off, or the run refuses to start. LakeSpace's Query API has no result cache. |
| B9 correctness oracle | Lossless, type-tagged canonical rows. Unordered results compare as a multiset and ordered results keep their order. Each request is checked against the run's reference result and recorded as match, mismatch, error, truncated or not admitted. |
| B10 timing | `query_total_ms` is client-perceived: HTTP request to response, including authentication, frontend, policy and transport. `engine_ms` is what LakeSpace reports for the engine. |
| B14 output | `raw_results.jsonl` with one record per request: case, class, load mode, level, cache mode, correctness, hashes and timings. `summary.json` and `report.md` hold nearest-rank p50/p95/p99 per group from raw samples, a seeded bootstrap 95% interval for p95, error and mismatch counts, and a flag on p99 values with fewer than 100 samples. |

Not covered yet: B6.2 batch, B6.3 DML/concurrency, ETL and maintenance
suites, server-side resource metrics (B11) and fault experiments (B12).

## Limits to state with every result

- The TPC-H lab dataset is about scale factor 0.01. It is deterministic and
  checks the path end to end; it is not production-sized. Production BI
  numbers need the LakeSpace corpus at production volume.
- A single-host Compose stack shares CPU between the client, the LakeSpace
  backend and the gateway. Record the host and keep it idle during a run.
- The HTTP Query API returns at most 5,000 rows per statement. A truncated
  result is recorded as `TRUNCATED`, not as a match.


## TPC-H SF1 on the gateway

Decided 2026-12-07 by the coordinator under the owner's delegation: the
signed benchmark is TPC-H at scale factor 1 on the LakeSpace gateway, run in
CI, with the coordinator's sign-off in place of the owner's signature. The
tool is
[`tpch_gateway.py`](../../../backend/tests/benchmark/engine/tpch_gateway.py)
and the CI job `engine-tpch` (named "Engine TPC-H SF1 benchmark (gateway,
Iceberg)" for the run below), whose `tpch-sf1-gateway` artifact holds `environment.json`, `raw_results.jsonl`,
`summary.json` and `report.md`.

What it runs: DuckDB 1.1.3 generates the eight tables. The gateway loads them
into Iceberg on the catalog stack (Polaris and MinIO on one host) with
`CREATE TABLE ... AS SELECT`. The 22 queries then run through Flight SQL, one
session and one statement at a time: one cold pass and 5 warm passes, on
Iceberg and, as a second track, on the same Parquet files as the gateway's
static tables. DuckDB answers every query over the same files and each
result is compared. The engine runs dbgen's query text with two spellings in
LakeSpace's own form (`DATE_PART(year, t)`, `SUBSTRING(s, a, n)`).

Run: CI run 47771873869, branch commit 409410457 (merge commit
`b00f9a3fc`), release build of the gateway, 4 CPUs and 15.6 GiB
(GitHub-hosted `ubuntu-24.04`). Load: region 1.18 s; nation 0.31 s; supplier 0.34 s; customer 0.73 s; part 0.49 s; partsupp 0.92 s; orders 1.35 s; lineitem 5.49 s.

Result: **22 of 22 queries match DuckDB on both tracks; none is refused or
wrong.**

| Track | Cold pass, 22 queries | Warm median, 22 queries | Warm median, geometric mean |
|---|---:|---:|---:|
| Iceberg | 16.1 s | 16.06 s | 646.7 ms |
| Parquet | 3.45 s | 3.44 s | 142.7 ms |

| Query | Iceberg cold ms | Iceberg warm p50 ms | Iceberg warm p95 ms | Parquet warm p50 ms |
|---|---:|---:|---:|---:|
| Q1 | 822 | 768 | 836 | 260 |
| Q2 | 403 | 343 | 377 | 93 |
| Q3 | 905 | 867 | 934 | 106 |
| Q4 | 731 | 778 | 820 | 90 |
| Q5 | 714 | 680 | 712 | 134 |
| Q6 | 595 | 760 | 1098 | 89 |
| Q7 | 820 | 891 | 1571 | 182 |
| Q8 | 771 | 781 | 1433 | 128 |
| Q9 | 745 | 761 | 844 | 204 |
| Q10 | 890 | 874 | 886 | 162 |
| Q11 | 276 | 288 | 293 | 91 |
| Q12 | 938 | 918 | 946 | 129 |
| Q13 | 285 | 267 | 331 | 116 |
| Q14 | 697 | 677 | 695 | 90 |
| Q15 | 1210 | 1306 | 1317 | 191 |
| Q16 | 178 | 192 | 264 | 94 |
| Q17 | 808 | 809 | 849 | 239 |
| Q18 | 918 | 885 | 886 | 322 |
| Q19 | 869 | 834 | 878 | 207 |
| Q20 | 769 | 764 | 800 | 129 |
| Q21 | 1480 | 1412 | 1474 | 300 |
| Q22 | 273 | 209 | 283 | 88 |

Limits to state with these numbers:

- A shared 4-CPU CI runner with the catalog, the object store, the gateway
  and the client on one host. The earlier run 47764781364, on another
  runner, took 10.6 s warm on Iceberg for the 18 queries it ran, against
  13.4 s here: compare runs only on the same runner class, and treat a single
  run as indicative.
- The cold pass is best effort: it follows the load, and the object store and
  the operating system keep their caches.
- One client, one statement at a time: no concurrency, no load shapes (B7)
  and no server-side resource metrics (B11).
- The Iceberg track's gap to Parquet is the cost of reading through the
  catalog and the object store (S3 API over loopback), not of the queries.

### W5 R14 sign-off

On 2026-12-30 WIB, Codex accepted this historical SF1 report under the
owner's delegation of the technical decisions in TASK_ENHANCEMENT.md.
[CI job 146470713494](https://github.com/dwickyfp/lakespace/actions/runs/47771873869/job/146470713494)
built the release gateway at `b00f9a3fc50724a935c69df6a09f613e0665995c`.
The job recorded 6,001,215 lineitem rows. Both tracks contain Q1 through Q22
exactly once, each marked as matching DuckDB. Summing the logged warm p50
values gives 16.0635 s on Iceberg and 3.4412 s on Parquet. The corresponding
geometric means round to 646.7 ms and 142.7 ms.

This review covers only the M6-006 baseline. The owner separately
[approved the benchmark for W5 R14](W5_R14_APPROVAL.md) on 2026-12-30.
Production capacity, recovery and cutover still require separate evidence.
Use new paired runs to judge SF5.

## Read-performance roadmap (2026-12-14)

Every performance change since, with its measured result, is listed in
[PERFORMANCE_HISTORY.md](PERFORMANCE_HISTORY.md).

The owner asked for the gateway's Iceberg read path to be made faster in
phases on PR #790, each compared with the CI TPC-H run before it. The
starting point is CI run 49149673830 (commit 769228905): Iceberg warm p50
7.75 s total (geometric mean 313.1 ms), cold 8.36 s; the same queries over
local Parquet files take 1.99 s (76.0 ms). Ballista is out of scope. Every
phase keeps snapshot pinning, Iceberg compatibility and atomic commits, adds
no other engine, and never caches whole Parquet files.

### Phase 0: count, then stop rereading

The gateway now counts the reads a scan makes, by kind, in
`lakespace_gateway_scan_io_total{kind}` (`io_stats.rs`): catalog loads,
metadata files, manifest lists, manifests, Parquet opens, footer probes and
bytes, Parquet range reads and bytes, Puffin reads. The TPC-H harness reads
them around every Iceberg attempt and reports each query's reads, cold and
warm.

Design choices:

- **One metadata load per statement.** A storage profile keeps the last 32
  loaded tables, keyed by table, metadata location and credential
  generation. A vended credential's reload starts a new generation, and an
  entry goes when its credential expires, so a cached table never outlives
  the credential it was read with. The gateway's `open()` already loads the
  table from the catalog to resolve its current metadata; that load is kept
  (when the vended credential covers the location) and the scan reuses the
  probe's binding instead of loading the table a second time.
- **One manifest pass per snapshot.** Split offsets and file statistics come
  from a process cache of 64 snapshots keyed by metadata location and
  snapshot id (snapshots with more than 200 000 files are not kept). The
  manifests of an immutable snapshot cannot change, so no invalidation is
  needed; access is still decided before planning.
- **Larger batches, page selection.** The scan reads 8 192-row batches with
  row selection on, so a predicate can skip pages through the column and
  offset indexes. The writer now writes page-level statistics and offset
  indexes in every data file (tested).
- **Unfiltered `LIMIT`.** With no filter and no delete files, the plan keeps
  the first files whose manifest row counts reach the limit. A file without
  a row count, or with deletes, before the limit is reached keeps the whole
  plan.

Result, CI run 49195060923 (commit 35ecc4a6d), 22 of 22 match, no
result-cache answers. This runner was slower for every engine: the tracks
this phase does not touch took longer too (local Parquet 1.99 s to 2.58 s,
StarRocks native 1.59 s to 2.37 s). So the comparison is against the other
engines in the same run:

| Run | Iceberg warm p50 total | Iceberg / StarRocks on the same Iceberg | Iceberg / local Parquet |
|---|---:|---:|---:|
| Baseline 49149673830 | 7.75 s | 0.93 | 3.89 |
| Phase 0 49195060923 | 8.27 s | 0.90 | 3.21 |

Reads per warm pass (22 statements): 72 catalog loads, no metadata file and
no manifest read, 1 711 Parquet opens each with a 64 KiB footer probe
(111 MB of footers), 4 372 Parquet range reads, 2.04 GB in all. A data file
split into several ranges reads its footer once per range.

### Phase 1: a process cache for metadata and footers

Every storage profile's `FileIO` reads through one process cache
(`io_cache.rs`):

- **Metadata files, manifest lists and manifests**, whole, up to 256 MiB.
  Iceberg never rewrites these files, so a path always names the same bytes
  and an entry is never stale. The cache answers only reads made with a
  profile's live credential after the statement was authorized; a hit saves
  the store's round trip, not the access decision. Every key starts with a
  scope: a per-process keyed digest of the storage's configuration and
  credentials. Only a `FileIO` holding the same credentials as the one that
  read a file gets its entry, so a credential vended for one table never
  reads another table's cached files (see the Phase 3 result for the defect
  this fixed).
- **Parquet footers**: the first range read of each opened data file (its
  footer probe), keyed by file and range, up to 128 MiB, separate from the
  metadata cache. Data pages were not cached in this phase; the block cache
  below came later. No whole-file cache for Parquet.

Hits are counted as `metadata_cache_hits` and `footer_cache_hits`.

Design choice: the roadmap named a foyer `HybridCache` (memory plus a local
disk tier). Every foyer release depends on a crate with a RustSec
"unmaintained" notice (`paste` in 0.21–0.22, `bincode` in 0.20), which
`cargo deny` refuses, and adding an exception was held for the owner. The
cache is therefore in memory on `moka`, which iceberg-rust already uses (no
new crate). The disk tier waits for that decision; for one long-lived
gateway the memory tier holds the working set of metadata.

The owner allowed the `cargo deny` exception on 14 December 2026 (the
FoyerLayer stays off for Parquet), then chose a disk tier that survives
restarts. Built (`io_cache`, foyer 0.22.6, `RUSTSEC-2024-0436` ignored in
`deny.toml` with that reason):

- Only metadata files, manifest lists and manifests go to disk, written when
  read, up to 1 GiB. Footers and Parquet stay off disk.
- A disk entry is keyed by the store endpoint and the full path, without the
  credential, so it outlives a restart and a credential refresh. Its own
  authorization: only a storage built for one table's vended credential uses
  the disk, and it is served an entry only for a file under that table's
  location, which the profile sets on the storage (`lakespace.covers`)
  from the catalog's answer for a table the statement was authorized to read.
  Another table, a sibling sharing a name prefix, another bucket, a path
  with `..` or empty segments, or the same path on another store (endpoint
  and region are in the key) misses. A profile's own key covers the
  profile's root, which it reads anyway; a local directory profile keeps the
  memory tier only. Data cache plan step 1 asked for a file size in the key
  too: a metadata read names only a path (the size of a metadata file is not
  known before reading it), and these paths are UUID-named, so the
  metadata key has none; the data block cache will.
- Iceberg never rewrites a path (LakeSpace writes UUID names; the catalog's
  metadata files are UUID-named), so a path names one content for good.
- One process owns a directory (a lock file); another process finds it in use
  and keeps metadata in memory only, as it does when the directory cannot be
  opened (a warning is logged). The directory is mode 0700.
- The image sets `LAKESPACE_METADATA_CACHE_DIR=/var/cache/lakespace-metadata`;
  both Compose files mount a named volume there. The default outside the
  image is the system temporary directory. The production gateway's `/tmp` is
  a memory tmpfs, which is why the volume is needed.
- Disk hits count as `metadata_cache_hits` and also as
  `metadata_disk_cache_hits` (`lakespace_gateway_scan_io_total`).
- Tested: path keys and the location check (unit), entries surviving a close
  and reopen, and a second opener refused (unit). A gateway restart reading
  from disk is not covered by a stack test; the TPC-H run starts a fresh
  runner, so its cold pass is unchanged, unless the harness restarts the
  gateway between tracks.

#### Data block cache in memory (data cache plan, step 2)

Built (`io_cache::read_blocks`, read through `CountedRead` in `io_stats.rs`;
design: [DATA_CACHE_DESIGN.md](DATA_CACHE_DESIGN.md)):

- Parquet data ranges are read in aligned 256 KiB blocks, kept in memory, by
  default the smaller of 512 MiB and a tenth of the queries' memory
  (`data_cache_bytes` in the gateway's and a worker's configuration; 0 turns
  it off). Missing blocks next to each other are fetched in one request.
  Footer probes keep their own cache.
- Key: store endpoint and region, path, the file's size from its manifest,
  and the block number. Disk keys include the block size so a restart cannot
  interpret old offsets at the new alignment. No credential is in the key; the same covers check
  as the metadata disk tier decides which storage may be served a block.
- Only files a scan noted with their manifest size are served or filled.
  Reads the writers make themselves (OPTIMIZE and DML file rewrites,
  position deletes) and delete files read the store directly. The scans of
  a statement that writes (CTAS, INSERT, UPDATE, DELETE, MERGE) are served
  blocks but add none: the gateway marks each statement on its session, and
  while such a scan reads a file no block of it is added (tested: the
  gateway's mark per statement kind, and the no-fill rule on the cache). A
  scan run on a Ballista executor does not carry the mark and fills; writes
  are not distributed. A path read again with another size drops its blocks.
- A store that returns fewer bytes than the manifest records fails the
  read.
- Counters: `data_cache_hits` and `data_cache_misses`
  (`lakespace_gateway_scan_io_total`), in blocks.
- The memory is taken from the queries' memory (owner decision, 14 Dec
  2026): the data cache and the three metadata caches (each the smaller of
  its size and an eighth of the `default` pool, full size from 2 GiB) come
  out of the `default` pool at start, and the gateway refuses to start when
  they would take more than half of it. An executor with
  `memory_pool_bytes` takes them from that; without it, Ballista's own
  default applies and the caches are on top. `check-compose.py` repeats the
  half rule.
- Deleted data (owner decision): every entry, memory and disk, is served at
  most `cache_max_age_secs` (default a day) after it was cached. DROP TABLE,
  snapshot expiry and every delete through a storage profile (the orphan
  sweep, a write's cleanup) drop the files under the location from every
  tier at once, through an index by path. A row deleted from a table can
  therefore stay in this process's caches until one of those evictions or
  the age limit, never longer. Other processes (executors, a second
  gateway) are bounded by the age limit only. Disk entries from before a
  restart join the index when first read; the rest go by age.
- Overwritten files (owner decision): Iceberg data files are written once
  under unique names; that is an assumption the cache relies on. The guard
  the owner chose, comparing the object's ETag from the read that fills a
  block, is not built: iceberg-rust's `FileRead` returns only bytes, so the
  ETag is not available without an extra request, which the decision
  excludes. A path rewritten with another size drops its blocks; a path
  rewritten with the same size by an external writer is served old bytes
  until eviction or the age limit.
- The TPC-H harness turns it off for every track except
  `iceberg_data_cache`, the Iceberg track again through a second gateway
  with 512 MiB, so the other tracks compare with earlier runs. The harness's
  gateways use the built-in 2 GiB `default` pool, so since the caches are
  taken from it the queries get 1.5 GiB on the other tracks (the metadata
  caches, which were outside the pool before) and 1 GiB on this one.
- Result, CI run 49227914843 (commit 643b7870e, before the pool budget),
  22 of 22 match on every track, one run: Iceberg warm p50 total 5.91 s
  without the cache, 5.37 s with it (per query, the time without divided
  by the time with: median 1.10, 13 queries faster by more than 5%, 3
  slower, Q4 1.79 to Q13 0.81). Within one run's noise for most queries
  (earlier runs moved ±10% per query); no claim beyond this run. The warm
  pass took 615 blocks from the cache and missed none, yet still read
  721 MB from the store (1 040 MB without the cache): the first read of each
  opened file was treated as its footer probe, and with the decoded footer
  cached that first read is data, so it bypassed the blocks. Fixed in the
  next commit (a first read is the footer probe only when it reaches the
  file's end); not yet measured.
- Tested in unit tests: block assembly over runs, a single block, the file's
  end, another size, a short store read, the covers and noted-file rules,
  the write no-fill rule, eviction of a location from every tier (a sibling
  sharing a name prefix stays), and the memory budget. Not yet tested: a
  stack test reading through the cache, and memory under concurrent load.

#### Data block disk tier (data cache plan, step 3)

Off unless `data_disk_cache_bytes` is set (at least 64 MiB). A block the
memory tier evicts for room goes through a queue of 8 to one writer thread,
which seals it (AES-256-GCM, the same key and age as the metadata disk tier;
the cache key with the file's size and block number as associated data)
and inserts it into a foyer cache whose memory and disk hold only sealed
entries. A full queue drops the block (`data_disk_cache_skipped`), which
also bounds the write rate. A block keeps the time it was first read from
the store, through disk and back, so its age is bounded from there. Blocks
expired, explicitly dropped or of a file no longer listed are never written.
A read looks in memory, then on disk (`data_disk_cache_hits`, also counted
in `data_cache_hits`), then the store; a disk hit goes back to memory
unless a scan feeding a write reads the file. DROP TABLE, expiry, file
deletes and a new size for a path remove the blocks from disk too. Without
OpenDAL's FoyerLayer: foyer is used inside `io_cache`, behind the seal.
- No ETag check (data cache plan, step 5): the GET that fills a block does
  not hand its ETag to LakeSpace, and no extra request is made for it, so a
  file rewritten in place at the same size outside LakeSpace can be served
  stale within the age limit. See DATA_CACHE_DESIGN §4.
- A limit of foyer: a delete does not wait for a write of the same key still
  being flushed, which can land after it. Such a block is served only if a
  scan notes the same path at the same size again (a write-once file kept
  by a current table) and within the age limit.
- TPC-H: `iceberg_small_cache` (64 MiB memory) and `iceberg_data_disk` (the
  same plus 2 GiB disk) compare the tier on and off at equal memory.
  Result, CI run 49246496640 (commit e0ec43069, SF1, one shared CI host,
  one run, 6 attempts per query; timings are not gated and one run is not
  a trend): all 22 queries matched the reference with the tier on and off.
  Warm p50 with the disk tier was lower on 21 of 22 queries, geometric mean
  speed 1.48 (warm p50 totals 5.44 s on, 8.19 s off; cold 6.19 s and
  8.84 s); Q11 was 1% slower. Over the run the tier served 13,090 blocks,
  wrote 314 and skipped 7,655 evicted blocks because its write queue (8)
  was full, so it holds far less than its 2 GiB: the gain comes from the
  blocks it did keep. The same run measured the 512 MiB memory cache
  against no cache at 1.42 (20 of 22 faster). These are one machine's
  numbers, not a promise of the same ratio elsewhere.
- Tested in unit tests: an evicted block is written sealed (not in the
  clear), read back from disk and then from memory without a store read; an
  altered entry is a counted miss and is removed; a new size and a dropped
  file remove it from disk; a queued block of a dropped file is not written;
  a size below 64 MiB is refused; the tier's memory is in the budget. Not
  tested: a restart with a key finding blocks (the metadata tier's restart
  test covers the shared code), and a stack test through the tier.

#### The metadata disk tier, sealed (owner decision, 14 Dec 2026)

Every disk entry is encrypted in the gateway, not only by the volume: AES-256-GCM
(`aes-gcm` 0.11.1, already in the tree through iceberg-rust), a random
96-bit nonce per write, and the cache key (store, path) as associated data,
so an entry cannot be moved to another key. The time it was written is
sealed with it; an entry older than the maximum age is a miss and is
removed. An entry that fails its check (another key, altered, cut short) is
a miss, counted as `cache_integrity_misses`, never an error to the query.
The key comes from the file named by `LAKESPACE_CACHE_KEY_FILE`
(64 hexadecimal digits; the Compose secret `gateway_cache_key`, made by
`init-secrets.sh`); it is never logged. Without it, a random key is made at
start and the directory's entries are removed, so the tier lasts only as
long as the process; a key file that cannot be read turns the tier off. The
directory stays mode 0700, owned by the gateway's user. Tested: a sealed
entry is not in the clear, opens only under its key, cache key and age;
entries survive a restart with the key and are gone without it.

Result, CI run 49197152840 (commit 4137d91df), 22 of 22 match. Every
footer probe of a warm pass now comes from the cache (1 711 hits, no
footer read, 111 MB less read). The time did not move beyond the run's noise
(per query within about ±10%, Q17 +28%, Q2 −29%): on a loopback object store
a footer read is cheap.

| Run | Iceberg warm p50 total | Iceberg / StarRocks on the same Iceberg | Iceberg / local Parquet |
|---|---:|---:|---:|
| Phase 0 49195060923 | 8.27 s | 0.90 | 3.21 |
| Phase 1 49197152840 | 8.61 s | 0.83 | 3.27 |

#### Exact COUNT, MIN and MAX from metadata (data cache plan, step 4)

A scan returns every row of every kept file when it has no delete files,
no predicate, no limit and no file list. Only then are its manifest
statistics marked exact: the row count, the null counts, and the bounds of
integer, date, timestamp (microsecond), decimal and boolean columns that
every file records. DataFusion's own `aggregate_statistics` rule then
answers `COUNT(*)`, `COUNT(col)`, `MIN(col)` and `MAX(col)` without reading
data. Everything else scans as before:
- delete files of any kind (position, equality, deletion vectors);
- a filter, including a row access policy's; a limit; an expression over the
  column, including a masking policy's (a mask's statistics are unknown, so
  a masked column's raw minimum never answers);
- string and binary bounds (truncated), float bounds (NaN is not in them),
  nanosecond timestamps, a column whose type was promoted since a file was
  written, and a column a file predates (no bounds or null count: a default
  value is not in the manifest).
- One aggregate that cannot be answered sends the whole statement to the
  scan.

This takes a writer's integer bounds as the column's actual minimum and
maximum, as Iceberg Java, iceberg-rust and Spark write them, and as
Iceberg's own Spark aggregate pushdown reads them; the Iceberg spec only
requires them to be bounds.

Tested (`lakespace-iceberg` fixture gate `metadata_aggregates`, Iceberg Java
fixtures): 38 statements over every snapshot of ICE-001 to ICE-006, and
ICE-005 and ICE-006 again under the current schema, each equal to a scan
of the same snapshot. The integer aggregates of the six first snapshots
came from metadata. Every statement over a snapshot with deletes, and every
filter, limit, expression, string or float case, was scanned. Not
measured: the time saved (no TPC-H query is a bare aggregate).

### Phase 2: DataFusion's Parquet reader for plain ranges

A range with no delete file to apply is plain Parquet. On such ranges the
scan now uses DataFusion's `ParquetSource` (`parquet_read.rs`): row group
and page pruning from the scan's predicate, only the projected columns
decoded, nearby byte ranges fetched together. Ranges with delete files stay
on iceberg-rust's reader, which applies them.

Design choices:

- **Names must be safe.** DataFusion matches columns by name, iceberg-rust by
  field id. The planner marks a scan `names_stable` only when the table has
  only ever had one schema, has no name mapping, reads no row lineage and
  every column read is a plain type (boolean, integers, floats, decimal,
  date, timestamps, string). Anything else stays on iceberg-rust's reader:
  a table with a renamed column never takes the new path (tested).
- **Same bytes, same credential.** The roadmap asked for an `ObjectStore`
  adapter over the scan's `FileIO`. A Parquet reader factory over `FileIO`
  does the same with one `FileRead` per file, so the footer probe, the
  counters and the footer cache work as on the other path, and the decoded
  footer is cached too (keyed by file and loaded page indexes).
- **Row filtering only when selective.** The predicate always prunes row
  groups and pages. Filtering rows inside the reader (`pushdown_filters`)
  costs a second decode pass and made Q6 1.7 times slower, so it is on only
  when the predicate has a top-level equality on a column. Filters still run
  above the scan.
- Ranges read this way are counted as `plain_ranges`.

Result, CI run 49199900478 (commit dbc6dd868), 22 of 22 match. Every query
is faster than in Phase 1 (Q3 0.35×, Q15 0.48×, Q12 0.51×, Q6 0.52×; the
slowest gain Q5 0.98×), while StarRocks on the same Iceberg moved 10.41 s to
9.81 s. A warm pass took 1 704 ranges through the new reader and read
0.97 GB of pages instead of 1.92 GB. 604 decoded footers with page indexes
were read again (0.74 GB): the 128 MiB decoded-footer cache does not hold
every `lineitem` file's indexes; sizing it is left to a measured follow-up.

| Run | Iceberg warm p50 total | Geomean | Iceberg / StarRocks on the same Iceberg | Iceberg / local Parquet |
|---|---:|---:|---:|---:|
| Phase 1 49197152840 | 8.61 s | 333.5 ms | 0.83 | 3.27 |
| Phase 2 49199900478 | 6.47 s | 248.5 ms | 0.66 | 2.37 |

### Phase 3: clustering keys and a principal-scoped result cache

**Clustering keys** (`CLUSTER BY`, `crate::clustering` in
`lakespace-iceberg-write`):

- Kept as the table property `lakespace.cluster-by`, holding Iceberg field
  ids rather than names, so `RENAME COLUMN` keeps a key and `DROP COLUMN`
  removes it. Not the Iceberg sort order: other engines would read a sort
  order as a promise about every file, which a clustered table does not
  make.
- `INSERT` and `COPY INTO` sort their rows by the keys in the plan, so the
  sort spills like any other DataFusion sort (a `COPY` that must keep file
  order for `ON_ERROR = CONTINUE` does not sort).
- Health measures overlap and depth per partition from the files' column
  bounds: two files overlap when their ranges overlap on every key. A sweep on
  the first key's lower bound keeps it near-linear on clustered tables; at
  most 20 million pairs are compared, past which the counts are lower bounds
  (`clustering_exact`). `SHOW TABLE HEALTH` adds `cluster_by` and
  `clustering_depth`.
- `OPTIMIZE` (binpack) on a clustered table also selects overlapping files,
  groups each partition's files in first-key order at most twice the target
  file size per group, and rewrites each group sorted (one key) or along a
  Hilbert curve over the keys' ranks (two to four keys; ranks rather than
  raw values, so skew and text keys spread evenly). Clustering rewrites in
  the coordinator, which bounds the group size.
- Files are named after their clustering run, and files of one run never
  count as overlapping each other. Without that, Hilbert output files, whose
  bounding boxes always overlap a little, would be rewritten on every run;
  with it, a run after a clustered state does nothing until a new write
  overlaps it (tested).
- Not done: `CREATE TABLE ... AS` with `CLUSTER BY` is refused (add the keys
  afterwards), dynamic table refreshes and `MERGE` do not sort, and the
  distributed rewriter is not used for clustering.

**Result cache.** The key no longer holds the session id or the access
epoch: sessions of one principal under one active role reuse each other's
results. It still holds the principal, the role, the policy revision, the
statement, its settings, bound values and the pinned snapshot of every
input, and the access check still runs at fetch. Tested: another session of
the same principal reuses; another principal with the same role, or the same
principal under another role, never does.

**Result cache v2 (after the Snowflake functions).** Design choices:

- The switch is Snowflake's session parameter, `USE_CACHED_RESULT`
  (default on), at account, user or session level; the TPC-H harness sets
  it to `FALSE` for every session it opens, so warm passes execute.
- A result is keyed on the rows each table holds: the binding's table UUID,
  schema id and data snapshot, the newest snapshot that is not a `replace`
  (compaction, delete-file and manifest rewrites keep every row), without
  the metadata file. A row-lineage read keys on its exact snapshot, which a
  rewrite changes. Execution still reads the snapshot just bound.
- A result is kept an hour after its last use and 24 hours at most, within
  16 MiB per result and 256 MiB per gateway, least recently used first.
  Memory only: a disk tier would hold query results at rest.
- Joins, unions, `LIMIT`, `DISTINCT`, windows and every immutable aggregate
  are eligible; volatile and session functions, user functions, subqueries
  and scans without a pinned Iceberg snapshot are not.
- Metrics: hits, lookups that did not reuse by reason (miss, ineligible,
  disabled), results dropped by reason (too large, evicted, expired), and
  the entries and bytes kept.
- Result, CI run 49219207145 (commit 572fa4521, Snowflake batch 1 and the
  cache), 22 of 22 match with `USE_CACHED_RESULT = FALSE` (warm passes
  read Parquet): Iceberg warm p50 5.85 s, against StarRocks on the same
  Iceberg 9.38 s (0.62) and local Parquet 2.58 s (2.27), within the
  Phase 3 run's 0.61 and 2.34. The Snowflake spellings change alone (run
  49215016847, commit 4212c00fd) gave 0.65 and 2.52 on a slower runner.
- Not done: a `loadTable` that answers "not modified" from the catalog, so
  a hit skips the table load. The gateway loads each table once per
  statement (Phase 0 cache), and whether Polaris answers a conditional load
  with 304 is not yet measured.

Result, CI run 49202369077 (commit 80eedad12), 22 of 22 match, no result
cache hit in the benchmark. The TPC-H tables are not clustered, so Phase 3
should not change the time: Iceberg / local Parquet is 2.34 against 2.37
(the runner was about 9% faster for every track; per query from 0.75× to
1.13×, within the run's noise).

The same run's stack gates failed, and the failure was in Phase 1:
`vended::executors_load_their_own_vended_credentials` re-creates a table at
a new location and checks that the new table's credential cannot read the
old table's metadata file. It could, from the metadata cache, which was
keyed by path alone. The caches are now keyed by credential scope as
described in Phase 1, and the decoded-footer cache of Phase 2 the same way.
A credential refresh therefore starts empty cache entries for that table.

| Run | Iceberg warm p50 total | Geomean | Iceberg / StarRocks on the same Iceberg | Iceberg / local Parquet |
|---|---:|---:|---:|---:|
| Phase 2 49199900478 | 6.47 s | 248.5 ms | 0.66 | 2.37 |
| Phase 3 49202369077 | 5.80 s | 219.2 ms | 0.61 | 2.34 |
| Phase 3 cache-scope fix 49207855445 | 8.38 s | — | 0.67 | 2.54 |

The fix run (commit 68a7d7ba4) passed every gate, the vended-credential one
included. Its runner was slower for every track (StarRocks on the same
Iceberg 12.44 s against 9.55 s); the caches still served the warm passes
(3 545 footer hits, no metadata or manifest read), so the ratios' movement is
read as runner noise, not as a cost of the scoped keys.

## Runs

| Date | Run group | Commit | Engine | Path and role | Result | Sign-off |
|---|---|---|---|---|---|---|
| 2026-12-07 | CI run 47771873869 | 409410457 | LakeSpace gateway (release) | TPC-H SF1, Flight SQL, one bench role | 22 of 22 match; Iceberg warm median 16.06 s total | Accepted by Codex under delegated review, 2026-12-30 WIB |

A later run against the LakeSpace engine records p50/p95/p99 per class at 8, 32 and 64 clients, cold and warm,
with the result cache off.
