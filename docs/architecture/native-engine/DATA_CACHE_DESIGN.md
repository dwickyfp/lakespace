# Data cache design: following Snowflake's cache layers

The gateway and workers cache aligned 256 KiB data blocks. Production
Compose enables the encrypted disk tier by default. Section 6 describes
the deployment settings. [Performance history](PERFORMANCE_HISTORY.md)
records the measurements. The comparison with other engines below reflects
the design research of 14 December 2026.

## 0. Snowflake caches data, not only metadata

| Layer | What it holds | Shared by | Lifetime | Invalidation |
|---|---|---|---|---|
| Persisted query results | Final result rows | Roles with the privileges, same query text | 24 h from last reuse, at most 31 days | Any change to the table's data or micro-partitions, reclustering included |
| Metadata (cloud services) | Per micro-partition min/max and row counts | The whole account | Part of the table | Updated with every commit |
| Warehouse local cache | File headers and individual columns, on the workers' local disk | One warehouse | Until the warehouse is suspended or scaled down | None needed: files never change |

Sources: the Query Profile page ("Metadata-based Result", "Percentage
scanned from cache"), the warehouse cache and warehouse considerations
pages in Snowflake's documentation, and the SIGMOD 2016 paper "The Snowflake
Elastic Data Warehouse" (LRU per worker, files assigned to workers by
consistent hashing over file names). "Metadata cache" is a community name,
not a term in Snowflake's documentation.

## 1. RisingWave and foyer (read at risingwave e54e866f)

- Two separate foyer `HybridCache`s: SST metadata, and data blocks keyed by
  `(sst_id, block_idx)`.
- Memory eviction is configurable; the code default is LRU with a 70%
  high-priority pool.
- The disk tier is optional per cache: foyer `BlockEngine` on an `FsDevice`,
  FIFO picker, throttle, compression off by default. Its documentation
  suggests 10% metadata, 90% data.
- Reads use `get_or_fetch`, which merges concurrent misses on one block;
  `NotFill` reads through without inserting.
- Restart: `RecoverMode::Quiet` in code. foyer checks a 64-bit checksum per
  entry on read and has no encryption at rest.
- Refill after compaction exists but is off by default.
- foyer is Apache-2.0.

## 2. LakeSpace before this plan

- `lakespace-iceberg/src/io_cache.rs`: metadata (256 MiB), footer probes
  (128 MiB) and decoded footers (128 MiB), all in memory, keyed by a
  per-process digest of the credentials.
- Parquet data pages are not cached. Both readers (DataFusion's and
  iceberg-rust's) read through `CountedStorage::reader` (`io_stats.rs`), the
  one place a data cache serves both.
- `stats.rs` gives DataFusion `Inexact` statistics only, so COUNT, MIN and
  MAX are never answered from metadata.
- LakeSpace's writers name files with UUIDs; external writers are outside
  that guarantee.

## 3. Design

### Layer A, results: done (result cache v2, `USE_CACHED_RESULT`).

### Layer B, aggregates answered from metadata

- `num_rows` is `Exact` only when the scan has no residual filter after
  pruning, no pruned file has a delete file, and every file has a
  `record_count`.
- A column's min/max is `Exact` only for integer, date, timestamp or decimal
  columns whose metrics mode is full and where every file has both bounds.
  Never strings (truncated bounds) or floats (NaN).
- DataFusion's own `AggregateStatistics` rule then answers COUNT(*), MIN and
  MAX. A wrong `Exact` is a silently wrong answer: differential tests against
  a real scan over deletes, schema evolution and external writers' metrics.

### Layer C, local data block cache

- In `CountedStorage`'s Parquet `FileRead`, so both readers, footer probes,
  page indexes and delete files use it. Not opendal's FoyerLayer (owner rule:
  never for Parquet; it caches whole objects).
- Fixed 256 KiB aligned blocks keyed `(store, path, file_size, block)`;
  adjacent missing blocks are fetched in one request. Exact-range keys would
  rarely repeat once page pruning and coalescing vary by predicate. The block
  size is measured with TPC-H, cache on and off.
- Each run of missing blocks is bounded at 8 MiB. One more requested run
  may be in flight. Cached blocks split runs and the last request stops
  at the manifest size. The decoded reader separately pipelines up to
  three retained row groups and two ranges.
- `store` is the endpoint and region (two stores can hold the same
  `s3://bucket/path`); `file_size` comes from the manifest, so a reused path
  with another size misses. No credential in the key.
- Every hit is authorized: the storage carries what its credential covers
  (a vended table's location, or a keyed profile's root) and is served an
  entry only under it.
- Reads check memory, then the encrypted local disk tier when enabled,
  then object storage. Compose provisions 16 GiB per cache process. A
  standalone process without a disk budget uses memory only.
- Fill only from SELECT scans; `NotFill` for OPTIMIZE, compaction, COPY,
  CTAS sources and DML rewrites; lower priority for scans larger than a share
  of the cache.
- Per-block `get_or_fetch`. Any cache error falls back to the store and is
  counted, never fails the query.

### Layer C', metadata and footers on disk

- The same key scheme and the same covers check (built; see BASELINE). A
  metadata read names only a path, so its key has no file size; those paths
  are UUID-named.
- Raw footers and page indexes come from the block cache; decoded footers
  stay in memory, with a larger, configurable budget.

### Multi-node (later)

Assign Ballista ranges by a hash of the data file path so a file keeps going
to the same executor (inferred: current assignment not checked).

## 4. Risks (owner decisions marked)

Decided on 14 December 2026 (the owner chose encryption; the three others
were decided for the owner on the owner's request). What is built is in
BASELINE.

- **Data at rest: encrypted in the application.** Every disk entry
  AES-256-GCM, a unique nonce, the cache key as associated data; a failed
  check is a counted miss. A configured key (a secret file) lets the tier
  survive a restart; without one, a random key per process and an emptied
  directory. Applies to the metadata disk tier already built (its manifest
  statistics are table data) and to any later disk tier. Directory 0700,
  non-root. Built.
- **Deleted data: bounded.** A maximum age per entry (default 24 h), and
  DROP TABLE evicts the location. Deletes evict their paths. Empty, pinned-only
  and dry-run expiries leave the cache intact. After a committed expiry, the
  process checks its indexed paths against the retained metadata and manifests
  outside the commit gate. This costs a retained-file walk when paths are
  indexed. If the walk fails, eviction covers the whole location. It never
  deletes objects. The index has 64 independently locked shards by path,
  each capped at 3,125 files. Same-path changes stay serialized.
- **Same path, same size: guarded without a request per read.** Iceberg data
  files are write-once with unique names (an assumption). The chosen guard
  was the ETag of the GET that fills a file's blocks, used only if that GET
  already returns it (owner decision, 14 Dec 2026: never an extra request).
  It does not: OpenDAL's S3 service records the response's ETag in its raw
  read reply, but iceberg-rust's storage (`iceberg-storage-opendal`) builds
  its operators internally, with no hook for a layer, and its `FileRead`
  returns the bytes of `Reader::read` only. Reaching it would take a fork
  (not allowed), a second S3 storage stack of LakeSpace's own beside
  iceberg-rust's, or a stat per file (an extra request). **Known limit, not
  built.** What bounds it instead: a block is served only for the size the
  manifest records for that path, under a location the reading credential
  covers, and for at most `cache_max_age_secs`; DROP TABLE, expiry and file
  deletes drop the path from every tier. A file overwritten in place at the
  same path and size, outside LakeSpace, can be served stale until then.
  Revisit if iceberg-rust's `FileRead` exposes read metadata.
- **Memory: taken from the query pool at start.** The pool gets its memory
  minus the caches; the gateway refuses to start when the caches would take
  more than half. The data cache defaults to the larger of (the smaller of
  512 MiB and a tenth of the pool) and half of the pool beyond 2 GiB,
  so a server-sized pool keeps a working set of several GiB. Built.
- **Writes do not fill.** The scans of CTAS, INSERT, UPDATE, DELETE and
  MERGE are served blocks but add none. Built.
- Credential leakage across tables: handled by the covers check; tested with
  a table re-created at a new and at the same location.
- Disk wear: `WriteOnEviction`, throttle and population rules.
- Benchmark honesty: a switch the TPC-H harness turns off; report runs with
  it on and off.

## 5. Plan

1. Shared key and authorization (store, path, size; covers) for the metadata
   disk tier (built).
2. Memory block cache with metrics and a switch; TPC-H on and off (built, see
   BASELINE; the TPC-H result and the decoded-footer budget are open).
3. Production Compose enables the data disk tier. It limits entry age,
   removes invalidated files and receives blocks evicted from memory.
4. Exact metadata aggregates with differential tests (built, see BASELINE).
5. Compaction refill is covered in section 6. Executor affinity by file
   path remains open.

## 6. The disk tier as RisingWave runs it (28 December 2026)

Research: foyer 0.22.6's source (`foyer-memory`, `foyer-storage`), and
RisingWave's documentation and foyer's RisingWave case study, read on
28 December 2026.

- **What RisingWave does.** Two `HybridCache`s (SST metadata, data blocks),
  each with a disk tier on the block engine: 4 flushers and 4 reclaimers,
  64 MiB files, an optional insert rate limit (0, unlimited, by default),
  about 10% of the disk for metadata and 90% for data, and `Quiet` recovery
  so a restart keeps the cache. After a compaction it refills the new SSTs'
  blocks to disk only (never memory), 64 consecutive blocks per request,
  and only for a unit whose old blocks were at least half recently used (a
  rotating "recent filter"). Concurrent misses on one block are one fetch.
- **What LakeSpace had.** The same foyer and the same sealing, but the data
  tier was configured in no deployment. Its feed dropped most blocks: one
  writer thread behind a queue of 8 blocks (run 49246496640: 314 blocks
  written, 7,655 skipped), foyer at its defaults (one flusher, one
  reclaimer, a 2-thread runtime), and a read looked for its missing blocks
  on disk one after another.
- **Built (this round).**
  - The feed: a queue bounded in bytes (8 MiB per flusher), sealed by half
    the CPUs (one to four threads), written by up to four flushers and two
    reclaimers (fewer on a small tier, which must keep many more 16 MiB
    blocks than buffers). The memory this takes is reserved from the pool
    (`io_cache::data_disk_memory`: 48 MiB at 64 MiB of disk, 120 MiB from
    4 GiB), and `check-compose.py` repeats the rule.
  - A read looks for all its missing blocks on disk at once.
  - On by default: the engine image's bootstrap gives the gateway and each
    executor 16 GiB in `/var/cache/lakespace-data`; the Compose files mount
    a volume there (one named volume for the gateway, an anonymous one per
    executor replica). 0 turns it off. No insert rate limit, as
    RisingWave's default: the byte-bounded queue and foyer's submit queue
    drop what the disk does not keep up with.
- **Not changed.** The memory tiers stay on moka's TinyLFU, which the same
  week measured against LRU (SSB SF5, 512 MiB: 12.1 s against 27.8 s warm);
  foyer's S3-FIFO is not needed for scan resistance. The I/O engine stays
  psync: Docker's default seccomp profile refuses io_uring.
- **Measured** (#875): see PERFORMANCE_HISTORY.md.
- **Refill after compaction (built after #875).** When a binpack rewrite or
  `compact` commits and at least half of the files it replaced have blocks
  or decoded chunks in this process's caches (`io_cache::replaced_were_cached`,
  RisingWave's 0.5 threshold, here by file), the files it added are read in
  64-block (16 MiB) runs through the table's own storage, sealed off the
  async threads and put on the disk tier only (`io_cache::refill`, counted
  as `data_disk_cache_refilled`). The files are noted at their manifest
  size first, so DROP TABLE, expiry and file deletes drop the refilled
  blocks, and a block is inserted only while its file is still listed at
  that size and generation. The reader is opened before the file is noted,
  so the refill adds nothing to the memory tiers. It runs in the background
  after the commit; a failed read only leaves the rest to be read from the
  store. Only the process that ran the rewrite is refilled. Tested in unit
  tests (threshold, disk only, sealed, served to a later scan without a
  store read, dropped with the file, nothing without a covered location);
  a catalog-stack test in #901 checks disk hits after compaction. TPC-H
  and SSB do not compact, so their times do not measure this operation.
- **Next.** Executor affinity by file path (section 5).

### Reusing physical plans

A gateway keeps up to 256 physical read plans. Each statement binds and
authorizes the read first. The cache key includes the governed plan, pinned
scan bindings, principal, active role, policy revision, database, schema,
parameters and planner options. A transaction, a missing identity or revision,
a volatile function or a user function precludes reuse. A hit takes the plan
out of the cache and resets its operators. Only a successful end of stream
returns it. A cancellation or stream error discards it.
