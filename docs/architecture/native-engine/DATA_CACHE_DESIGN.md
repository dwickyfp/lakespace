# Data cache design: following Snowflake's cache layers

Status: plan, approved by the owner on 14 December 2026 for implementation on
`feat/lakespace-next`. Research done the same day; what is built is recorded
in [BASELINE.md](BASELINE.md). Four risks in section 4 wait for an owner
decision. Points marked "inferred" were not read in a source.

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
- Fixed 1 MiB aligned blocks keyed `(store, path, file_size, block)`;
  adjacent missing blocks are fetched in one request. Exact-range keys would
  rarely repeat once page pruning and coalescing vary by predicate. The block
  size is measured with TPC-H, cache on and off.
- `store` is the endpoint and region (two stores can hold the same
  `s3://bucket/path`); `file_size` comes from the manifest, so a reused path
  with another size misses. No credential in the key.
- Every hit is authorized: the storage carries what its credential covers
  (a vended table's location, or a keyed profile's root) and is served an
  entry only under it.
- Tiers: memory first; a disk tier off unless configured (`WriteOnEviction`,
  quiet recovery, throttle, a maximum entry age, no compression).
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
  DROP TABLE, snapshot expiry and orphan removal drop every entry under the
  table's location, memory and disk, through an index by location. Built.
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
  512 MiB and a tenth of the pool) and a quarter of the pool beyond 2 GiB,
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
3. Disk tier for blocks, off by default, with age limit and `remove` hooks
   (built: written when the memory tier evicts, see BASELINE).
4. Exact metadata aggregates with differential tests (built, see BASELINE).
5. Later: executor affinity by file path; refill of OPTIMIZE output.
