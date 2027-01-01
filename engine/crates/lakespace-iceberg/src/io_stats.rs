//! Process-wide counts of the reads a scan makes, by kind of file.
//!
//! Every `FileIO` a storage profile builds reads through [`CountedFactory`],
//! which classifies each read by its path: table metadata (`*.metadata.json`),
//! manifest lists (`snap-*.avro`), manifests (other `*.avro`), Parquet data
//! and delete files, and Puffin deletion vectors. The first range read of an
//! opened Parquet file is its footer probe. Catalog table loads are counted
//! where they are made. The counts only grow; a caller measuring one
//! statement reads them before and after it (see the gateway's `/metrics`).

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use iceberg::io::{
    FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage, StorageConfig,
    StorageFactory,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// One counter per kind of read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counter {
    /// A table loaded from the catalog (REST `loadTable`), for a read or for
    /// vended credentials.
    CatalogLoads,
    /// Table metadata files read.
    MetadataReads,
    /// Manifest lists read.
    ManifestListReads,
    /// Manifests read.
    ManifestReads,
    /// Parquet files opened for reading.
    ParquetOpens,
    /// Footer probes: the first range read of each opened Parquet file.
    FooterReads,
    FooterBytes,
    /// Every Parquet range read, footers included.
    ParquetReads,
    ParquetBytes,
    /// Puffin deletion vector reads.
    PuffinReads,
    /// Metadata files, manifest lists and manifests served from the scan
    /// cache instead of the store ([`crate::io_cache`]).
    MetadataCacheHits,
    /// Of those, the ones served from the disk tier.
    MetadataDiskHits,
    /// Parquet footer probes served from the footer cache.
    FooterCacheHits,
    /// Parquet data blocks served from the data block cache, and blocks it
    /// fetched from the store.
    DataCacheHits,
    DataCacheMisses,
    /// Of the data block hits, the ones read from the disk tier.
    DataDiskHits,
    /// Blocks the memory tier evicted that were written to the disk tier,
    /// and those not written because the writer's queue was full.
    DataDiskWrites,
    DataDiskSkipped,
    /// Blocks of files a compaction wrote, put on the disk tier after its
    /// commit because the files it replaced were cached ([`crate::io_cache::refill`]).
    DataDiskRefilled,
    /// Cache entries read back from disk that failed their seal check (another
    /// key, or altered): a miss, never an error.
    CacheIntegrityMisses,
    /// Files dropped from every cache tier: by DROP TABLE, snapshot expiry,
    /// a file delete, or to make room in the cache's index.
    CacheEvictedFiles,
    /// Delete-free ranges read with DataFusion's Parquet reader
    /// ([`crate::parquet_read`]); every other range goes through iceberg-rust's.
    PlainRanges,
    /// Microseconds spent waiting for catalog table loads (added up when
    /// loads overlap).
    CatalogMicros,
    /// Row groups the scan planned to read, all ranges.
    RowGroupsPlanned,
    /// Of the delete-free ranges' row groups, those DataFusion's reader
    /// skipped by statistics, bloom filters or a limit, and those a dynamic
    /// filter (from a join or TopK) skipped.
    RowGroupsPruned,
    RowGroupsPrunedDynamic,
    /// Rows the page index skipped, and rows the reader's row filter removed.
    PageRowsPruned,
    FilterRowsPruned,
    /// Pages the page index skipped in the delete-free ranges.
    PagesPruned,
    /// Rows the delete-free ranges decoded (before the reader's row filter)
    /// and the rows they returned.
    RowsDecoded,
    RowsOut,
    /// Parquet data bytes the delete-free ranges fetched, as uncompressed
    /// bytes: each fetched range scaled by its column chunk's uncompressed to
    /// compressed ratio (an estimate per range, exact per whole chunk).
    DecompressedBytes,
    /// Column chunks of row groups the decoded cache served, and those it
    /// decoded because it did not hold them.
    DecodedCacheHits,
    DecodedCacheMisses,
    /// Rows of decoded chunks a dynamic filter (a join's build-side keys)
    /// dropped in the scan, before the operator that made it.
    DynamicRowsPruned,
    /// Rows the scan evaluated dynamic filters on, and the time that took
    /// (microseconds): what dropping `DynamicRowsPruned` cost.
    DynamicFilterRows,
    DynamicFilterMicros,
    /// Rows of decoded chunks the scan's own predicate dropped before the
    /// payload columns were widened, the rows it was evaluated on and the
    /// time that took (microseconds).
    StaticRowsPruned,
    StaticFilterRows,
    StaticFilterMicros,
    /// Row groups with all, some or none of the projected chunks in cache.
    DecodedFullGroups,
    DecodedPartialGroups,
    DecodedColdGroups,
    /// Wall time per group including I/O, summed across partitions.
    DecodedReadMicros,
    /// Concatenating and narrowing newly read columns.
    DecodedCompactMicros,
    /// Logical value bytes produced by widening numeric arrays, including filter keys.
    DecodedWidenBytes,
    /// Conversion time summed over batches and partitions, excluding unchanged arrays.
    DecodedDecimalWidenNanos,
    DecodedOtherWidenNanos,
    /// Row groups whose missing chunks another scan was already decoding,
    /// so this scan waited for it instead of reading them itself.
    DecodedFillWaits,
    /// Of those waits, the ones whose one-second bound ran out first.
    DecodedFillWaitTimeouts,
    /// Of those waits, the ones that still had chunks to decode afterwards
    /// (the leader failed, was cancelled, or its chunks were not kept).
    DecodedFillWaitMisses,
    /// Time spent in those waits (microseconds, summed across scans).
    DecodedFillWaitMicros,
    /// Row groups with missing chunks that decoded them without a shared
    /// turn because the fill table was full (32 waiters on one chunk set, or
    /// 256 chunk sets decoding at once): the same chunks may be read twice.
    DecodedFillUnshared,
    /// Live data files an UPDATE, DELETE or MERGE read, and those it skipped
    /// because their statistics show that no row matches.
    MutationFilesRead,
    MutationFilesPruned,
    DateFilterEstimates,
    DateFilterRowsBefore,
    DateFilterRowsAfter,
}

impl Counter {
    pub const ALL: [Counter; 58] = [
        Counter::CatalogLoads,
        Counter::MetadataReads,
        Counter::ManifestListReads,
        Counter::ManifestReads,
        Counter::ParquetOpens,
        Counter::FooterReads,
        Counter::FooterBytes,
        Counter::ParquetReads,
        Counter::ParquetBytes,
        Counter::PuffinReads,
        Counter::MetadataCacheHits,
        Counter::MetadataDiskHits,
        Counter::FooterCacheHits,
        Counter::DataCacheHits,
        Counter::DataCacheMisses,
        Counter::DataDiskHits,
        Counter::DataDiskWrites,
        Counter::DataDiskSkipped,
        Counter::DataDiskRefilled,
        Counter::CacheIntegrityMisses,
        Counter::CacheEvictedFiles,
        Counter::PlainRanges,
        Counter::CatalogMicros,
        Counter::RowGroupsPlanned,
        Counter::RowGroupsPruned,
        Counter::RowGroupsPrunedDynamic,
        Counter::PageRowsPruned,
        Counter::FilterRowsPruned,
        Counter::PagesPruned,
        Counter::RowsDecoded,
        Counter::RowsOut,
        Counter::DecompressedBytes,
        Counter::DecodedCacheHits,
        Counter::DecodedCacheMisses,
        Counter::DynamicRowsPruned,
        Counter::DynamicFilterRows,
        Counter::DynamicFilterMicros,
        Counter::StaticRowsPruned,
        Counter::StaticFilterRows,
        Counter::StaticFilterMicros,
        Counter::DecodedFullGroups,
        Counter::DecodedPartialGroups,
        Counter::DecodedColdGroups,
        Counter::DecodedReadMicros,
        Counter::DecodedCompactMicros,
        Counter::DecodedWidenBytes,
        Counter::DecodedDecimalWidenNanos,
        Counter::DecodedOtherWidenNanos,
        Counter::DecodedFillWaits,
        Counter::DecodedFillWaitTimeouts,
        Counter::DecodedFillWaitMisses,
        Counter::DecodedFillWaitMicros,
        Counter::DecodedFillUnshared,
        Counter::MutationFilesRead,
        Counter::MutationFilesPruned,
        Counter::DateFilterEstimates,
        Counter::DateFilterRowsBefore,
        Counter::DateFilterRowsAfter,
    ];

    /// The label the gateway exposes it under.
    pub fn label(self) -> &'static str {
        match self {
            Counter::CatalogLoads => "catalog_loads",
            Counter::MetadataReads => "metadata_reads",
            Counter::ManifestListReads => "manifest_list_reads",
            Counter::ManifestReads => "manifest_reads",
            Counter::ParquetOpens => "parquet_opens",
            Counter::FooterReads => "footer_reads",
            Counter::FooterBytes => "footer_bytes",
            Counter::ParquetReads => "parquet_reads",
            Counter::ParquetBytes => "parquet_bytes",
            Counter::PuffinReads => "puffin_reads",
            Counter::MetadataCacheHits => "metadata_cache_hits",
            Counter::MetadataDiskHits => "metadata_disk_cache_hits",
            Counter::FooterCacheHits => "footer_cache_hits",
            Counter::DataCacheHits => "data_cache_hits",
            Counter::DataCacheMisses => "data_cache_misses",
            Counter::DataDiskHits => "data_disk_cache_hits",
            Counter::DataDiskWrites => "data_disk_cache_writes",
            Counter::DataDiskSkipped => "data_disk_cache_skipped",
            Counter::DataDiskRefilled => "data_disk_cache_refilled",
            Counter::CacheIntegrityMisses => "cache_integrity_misses",
            Counter::CacheEvictedFiles => "cache_evicted_files",
            Counter::PlainRanges => "plain_ranges",
            Counter::CatalogMicros => "catalog_micros",
            Counter::RowGroupsPlanned => "row_groups_planned",
            Counter::RowGroupsPruned => "row_groups_pruned",
            Counter::RowGroupsPrunedDynamic => "row_groups_pruned_dynamic",
            Counter::PageRowsPruned => "page_rows_pruned",
            Counter::FilterRowsPruned => "filter_rows_pruned",
            Counter::PagesPruned => "pages_pruned",
            Counter::RowsDecoded => "rows_decoded",
            Counter::RowsOut => "rows_out",
            Counter::DecompressedBytes => "decompressed_bytes",
            Counter::DecodedCacheHits => "decoded_cache_hits",
            Counter::DecodedCacheMisses => "decoded_cache_misses",
            Counter::DynamicRowsPruned => "dynamic_rows_pruned",
            Counter::DynamicFilterRows => "dynamic_filter_rows",
            Counter::DynamicFilterMicros => "dynamic_filter_micros",
            Counter::StaticRowsPruned => "static_rows_pruned",
            Counter::StaticFilterRows => "static_filter_rows",
            Counter::StaticFilterMicros => "static_filter_micros",
            Counter::DecodedFullGroups => "decoded_full_groups",
            Counter::DecodedPartialGroups => "decoded_partial_groups",
            Counter::DecodedColdGroups => "decoded_cold_groups",
            Counter::DecodedReadMicros => "decoded_read_micros",
            Counter::DecodedCompactMicros => "decoded_compact_micros",
            Counter::DecodedWidenBytes => "decoded_widen_bytes",
            Counter::DecodedDecimalWidenNanos => "decoded_decimal_widen_nanos",
            Counter::DecodedOtherWidenNanos => "decoded_other_widen_nanos",
            Counter::DecodedFillWaits => "decoded_fill_waits",
            Counter::DecodedFillWaitTimeouts => "decoded_fill_wait_timeouts",
            Counter::DecodedFillWaitMisses => "decoded_fill_wait_misses",
            Counter::DecodedFillWaitMicros => "decoded_fill_wait_micros",
            Counter::DecodedFillUnshared => "decoded_fill_unshared",
            Counter::MutationFilesRead => "mutation_files_read",
            Counter::MutationFilesPruned => "mutation_files_pruned",
            Counter::DateFilterEstimates => "date_filter_estimates",
            Counter::DateFilterRowsBefore => "date_filter_rows_before",
            Counter::DateFilterRowsAfter => "date_filter_rows_after",
        }
    }
}

static COUNTS: [AtomicU64; Counter::ALL.len()] = [const { AtomicU64::new(0) }; Counter::ALL.len()];

/// Adds `n` to `counter`.
pub fn add(counter: Counter, n: u64) {
    COUNTS[counter as usize].fetch_add(n, Ordering::Relaxed);
}

/// The current value of `counter`.
pub fn get(counter: Counter) -> u64 {
    COUNTS[counter as usize].load(Ordering::Relaxed)
}

/// Adds the time since `started` to [`Counter::CatalogMicros`].
pub fn catalog_time(started: std::time::Instant) {
    add(Counter::CatalogMicros, started.elapsed().as_micros() as u64);
}

/// Every counter with its label, in a fixed order.
pub fn snapshot() -> Vec<(&'static str, u64)> {
    Counter::ALL.iter().map(|c| (c.label(), get(*c))).collect()
}

/// What a path holds, from its name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileKind {
    Metadata,
    ManifestList,
    Manifest,
    Parquet,
    Puffin,
    Other,
}

pub(crate) fn classify(path: &str) -> FileKind {
    let name = path.rsplit('/').next().unwrap_or(path);
    if name.ends_with(".metadata.json") {
        FileKind::Metadata
    } else if name.ends_with(".avro") {
        if name.starts_with("snap-") {
            FileKind::ManifestList
        } else {
            FileKind::Manifest
        }
    } else if name.ends_with(".parquet") {
        FileKind::Parquet
    } else if name.ends_with(".puffin") {
        FileKind::Puffin
    } else {
        FileKind::Other
    }
}

impl FileKind {
    /// Immutable Iceberg metadata, kept whole in the scan cache.
    fn cached(self) -> bool {
        matches!(
            self,
            FileKind::Metadata | FileKind::ManifestList | FileKind::Manifest
        )
    }
}

fn count_whole_read(kind: FileKind) {
    match kind {
        FileKind::Metadata => add(Counter::MetadataReads, 1),
        FileKind::ManifestList => add(Counter::ManifestListReads, 1),
        FileKind::Manifest => add(Counter::ManifestReads, 1),
        FileKind::Puffin => add(Counter::PuffinReads, 1),
        FileKind::Parquet | FileKind::Other => {}
    }
}

/// Wraps another factory so every storage it builds counts its reads.
#[derive(Debug, Serialize, Deserialize)]
pub struct CountedFactory {
    inner: Arc<dyn StorageFactory>,
}

impl CountedFactory {
    pub fn new(inner: Arc<dyn StorageFactory>) -> Self {
        Self { inner }
    }
}

#[typetag::serde(name = "lakespace_counted")]
impl StorageFactory for CountedFactory {
    fn build(&self, config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        let inner = self.inner.build(config)?;
        let scope = crate::io_cache::scope(config);
        let disk = crate::io_cache::covers(config);
        Ok(Arc::new_cyclic(|me| CountedStorage {
            inner,
            scope,
            disk,
            me: me.clone(),
        }))
    }
}

/// A built storage that counts its reads. It holds live configuration and is
/// never serialized (its factory is).
struct CountedStorage {
    inner: Arc<dyn Storage>,
    /// The credentials this storage reads with; its cache entries are its own.
    scope: crate::io_cache::Scope,
    /// What its credential covers: the files it may read from the cache
    /// tiers keyed without credentials (metadata on disk, data blocks).
    disk: Option<crate::io_cache::Covers>,
    /// Itself, for the input files it hands out to read through it.
    me: Weak<CountedStorage>,
}

impl fmt::Debug for CountedStorage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CountedStorage").finish_non_exhaustive()
    }
}

impl Serialize for CountedStorage {
    fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
        Err(serde::ser::Error::custom(
            "a built storage is never serialized",
        ))
    }
}

impl<'de> Deserialize<'de> for CountedStorage {
    fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
        Err(serde::de::Error::custom(
            "a built storage is never deserialized",
        ))
    }
}

impl CountedStorage {
    /// A metadata file from the memory tier, else from the disk tier when
    /// this storage's table holds it.
    async fn cached(&self, path: &str) -> Option<Bytes> {
        if let Some(bytes) = crate::io_cache::metadata_get(self.scope, path) {
            add(Counter::MetadataCacheHits, 1);
            return Some(bytes);
        }
        let bytes = crate::io_cache::disk_get(self.disk.as_ref()?, path).await?;
        add(Counter::MetadataCacheHits, 1);
        add(Counter::MetadataDiskHits, 1);
        crate::io_cache::metadata_put(self.scope, path, bytes.clone());
        Some(bytes)
    }

    async fn keep(&self, path: &str, bytes: &Bytes) {
        crate::io_cache::metadata_put(self.scope, path, bytes.clone());
        if let Some(disk) = &self.disk {
            crate::io_cache::disk_put(disk, path, bytes.clone()).await;
        }
    }

    fn this(&self) -> iceberg::Result<Arc<dyn Storage>> {
        self.me
            .upgrade()
            .map(|s| s as Arc<dyn Storage>)
            .ok_or_else(|| {
                iceberg::Error::new(iceberg::ErrorKind::Unexpected, "storage was dropped")
            })
    }
}

#[async_trait]
#[typetag::serde(name = "lakespace_counted_storage")]
impl Storage for CountedStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        self.inner.exists(path).await
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        self.inner.metadata(path).await
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        let kind = classify(path);
        if kind.cached()
            && let Some(bytes) = self.cached(path).await
        {
            return Ok(bytes);
        }
        count_whole_read(kind);
        let bytes = self.inner.read(path).await?;
        if kind.cached() {
            self.keep(path, &bytes).await;
        }
        if kind == FileKind::Parquet {
            add(Counter::ParquetOpens, 1);
            add(Counter::ParquetReads, 1);
            add(Counter::ParquetBytes, bytes.len() as u64);
        }
        Ok(bytes)
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        let kind = classify(path);
        if kind.cached()
            && let Some(bytes) = self.cached(path).await
        {
            return Ok(Box::new(CachedRead(bytes)));
        }
        if kind != FileKind::Parquet {
            let inner = self.inner.reader(path).await?;
            count_whole_read(kind);
            return Ok(inner);
        }
        let partition = DIRECT_READ.try_with(Clone::clone).ok();
        let footer_access = partition.as_ref().map_or_else(
            || crate::io_cache::FooterAccess::new(self.scope, path, None),
            |p| p.footer_access,
        );
        let inner = self.inner.reader(path).await?;
        add(Counter::ParquetOpens, 1);
        let blocks = self
            .disk
            .as_ref()
            .and_then(|covers| crate::io_cache::data_file(covers, path));
        Ok(Box::new(CountedRead {
            partition,
            footer_access,
            inner,
            scope: self.scope,
            path: path.to_string(),
            first: AtomicBool::new(true),
            blocks,
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        self.inner.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }

    // A deleted file leaves every cache tier, even if the delete fails.
    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        crate::io_cache::evict_file(path);
        self.inner.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        crate::io_cache::evict_location(path);
        self.inner.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        use futures::StreamExt;
        let paths = paths
            .inspect(|path| crate::io_cache::evict_file(path))
            .boxed();
        self.inner.delete_stream(paths).await
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Ok(InputFile::new(self.this()?, path.to_string()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Ok(OutputFile::new(self.this()?, path.to_string()))
    }
}

/// A cached metadata file read by range.
struct CachedRead(Bytes);

#[async_trait]
impl FileRead for CachedRead {
    async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<Bytes> {
        let (start, end) = (range.start as usize, range.end as usize);
        if start > end || end > self.0.len() {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "a read past the end of a cached file",
            ));
        }
        Ok(self.0.slice(start..end))
    }
}

tokio::task_local! {
    // FileIO can be shared between partitions. Only the reader opened
    // within this scope retains the counter, including on later polls.
    pub(crate) static DIRECT_READ: DirectRead;
}

#[derive(Clone)]
pub(crate) struct DirectRead {
    pub bytes: Arc<AtomicU64>,
    pub file_size: u64,
    pub footer_access: crate::io_cache::FooterAccess,
}

/// A Parquet file opened for range reads. Its first read, when it reaches the
/// file's end, is the footer probe, which the footer cache keeps; other reads
/// go through the data block cache when it serves the file, else the store.
struct CountedRead {
    footer_access: crate::io_cache::FooterAccess,
    partition: Option<DirectRead>,
    inner: Box<dyn FileRead>,
    scope: crate::io_cache::Scope,
    path: String,
    first: AtomicBool,
    /// The data block cache's key prefix and the file's manifest size, when
    /// the block cache may serve this file.
    blocks: Option<(Arc<str>, u64)>,
}

impl CountedRead {
    fn fetched(&self, bytes: u64) {
        add(Counter::ParquetBytes, bytes);
        if let Some(partition) = &self.partition {
            partition.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }
}

#[async_trait]
impl FileRead for CountedRead {
    async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<Bytes> {
        // The manifest size is available on direct scans even with the block
        // cache disabled. A cached footer can make the first request data.
        let size = self
            .partition
            .as_ref()
            .map(|p| p.file_size)
            .or_else(|| self.blocks.as_ref().map(|(_, size)| *size));
        let footer =
            self.first.swap(false, Ordering::Relaxed) && size.is_none_or(|size| range.end == size);
        let key = (self.scope, self.path.clone(), range.start, range.end);
        if footer && let Some(bytes) = self.footer_access.footer_get(&key) {
            add(Counter::FooterCacheHits, 1);
            return Ok(bytes);
        }
        if !footer
            && let Some((key, size)) = &self.blocks
            && let Some(read) = crate::io_cache::read_blocks(
                self.footer_access,
                key,
                &self.path,
                *size,
                range.clone(),
                |r| self.inner.read(r),
            )
            .await
        {
            let (bytes, blocks) = read?;
            add(Counter::DataCacheHits, blocks.hits);
            add(Counter::DataCacheMisses, blocks.misses);
            add(Counter::DataDiskHits, blocks.disk_hits);
            if blocks.misses > 0 {
                add(Counter::ParquetReads, 1);
                self.fetched(blocks.fetched);
            }
            return Ok(bytes);
        }
        let bytes = self.inner.read(range).await?;
        let n = bytes.len() as u64;
        add(Counter::ParquetReads, 1);
        self.fetched(n);
        if footer {
            add(Counter::FooterReads, 1);
            add(Counter::FooterBytes, n);
            self.footer_access.footer_put(key, bytes.clone());
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_are_classified_by_name() {
        let t = "s3://lake/wh/ns/t";
        assert_eq!(
            classify(&format!("{t}/metadata/00003-abc.metadata.json")),
            FileKind::Metadata
        );
        assert_eq!(
            classify(&format!("{t}/metadata/snap-1-1-abc.avro")),
            FileKind::ManifestList
        );
        assert_eq!(
            classify(&format!("{t}/metadata/abc-m0.avro")),
            FileKind::Manifest
        );
        assert_eq!(
            classify(&format!("{t}/data/00000-0-abc.parquet")),
            FileKind::Parquet
        );
        assert_eq!(
            classify(&format!("{t}/data/dv-abc.puffin")),
            FileKind::Puffin
        );
        assert_eq!(classify(&format!("{t}/data/x.orc")), FileKind::Other);
    }

    /// A file of `len` bytes that records the ranges read from it.
    struct Recorded {
        len: u64,
        reads: Arc<std::sync::Mutex<Vec<std::ops::Range<u64>>>>,
    }

    #[async_trait]
    impl FileRead for Recorded {
        async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<Bytes> {
            assert!(range.end <= self.len);
            self.reads.lock().unwrap().push(range.clone());
            tokio::task::yield_now().await;
            Ok(Bytes::from(vec![1u8; (range.end - range.start) as usize]))
        }
    }

    #[tokio::test]
    async fn a_late_block_cannot_replace_a_new_registration() {
        use crate::io_cache::{
            COVERS_PROP, FooterAccess, covers, data_file, evict_file, note_data_file, scope,
        };
        let path = "memory://warehouse/block-generation/data.parquet";
        let config =
            StorageConfig::new().with_prop(COVERS_PROP, "memory://warehouse/block-generation");
        let scope = scope(&config);
        let covers = covers(&config).unwrap();
        let open = |inner: Box<dyn FileRead>| CountedRead {
            footer_access: FooterAccess::new(scope, path, Some(4)),
            partition: None,
            inner,
            scope,
            path: path.into(),
            first: AtomicBool::new(true),
            blocks: data_file(&covers, path),
        };
        let fresh = || open(Box::new(CachedRead(Bytes::from_static(b"abcd"))));
        for resize in [false, true] {
            evict_file(path);
            note_data_file(path, 4);
            let reads = Arc::default();
            let old = open(Box::new(Recorded {
                len: 4,
                reads: Arc::clone(&reads),
            }));
            // A disk lookup can itself yield. Wait until the storage read
            // has actually started before cancellation or replacement.
            for attempt in 1..=2 {
                let mut pending = old.read(0..2);
                while reads.lock().unwrap().len() < attempt {
                    assert!(futures::poll!(&mut pending).is_pending());
                    tokio::task::yield_now().await;
                }
                if attempt == 1 {
                    continue;
                }
                if resize {
                    note_data_file(path, 8);
                } else {
                    evict_file(path);
                }
                note_data_file(path, 4);
                assert_eq!(&fresh().read(0..2).await.unwrap()[..], b"ab");
                assert_eq!(&pending.await.unwrap()[..], &[1, 1]);
                assert_eq!(&fresh().read(0..2).await.unwrap()[..], b"ab");
                assert_eq!(&old.read(0..2).await.unwrap()[..], &[1, 1]);
                assert_eq!(*reads.lock().unwrap(), [0..4, 0..4, 0..4]);
                assert_eq!(&fresh().read(0..2).await.unwrap()[..], b"ab");
            }
        }
    }

    #[tokio::test]
    async fn raw_footer_publication_requires_the_original_registration() {
        use crate::io_cache::{FooterAccess, evict_location, note_data_file, scope};
        let path = "memory://warehouse/raw-generation/data.parquet";
        let scope = scope(&StorageConfig::new());
        let key = (scope, path.to_string(), 0, 4);
        let access = || FooterAccess::new(scope, path, Some(4));
        let unknown = access();
        note_data_file(path, 4);
        let old = access();
        let open = || CountedRead {
            footer_access: old,
            partition: None,
            inner: Box::new(Recorded {
                len: 4,
                reads: Arc::default(),
            }),
            scope,
            path: path.into(),
            first: AtomicBool::new(true),
            blocks: None,
        };
        {
            let reader = open();
            let mut pending = reader.read(0..4);
            assert!(futures::poll!(&mut pending).is_pending());
        }
        assert!(old.footer_get(&key).is_none());
        let reader = open();
        let mut pending = reader.read(0..4);
        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(evict_location("memory://warehouse/raw-generation"), 1);
        note_data_file(path, 4);
        let current = access();
        current.footer_put(key.clone(), Bytes::from_static(b"PAR1"));
        pending.await.unwrap();
        unknown.footer_put(key.clone(), Bytes::from_static(b"late"));
        assert!(old.footer_get(&key).is_none());
        assert_eq!(
            current.footer_get(&key).unwrap(),
            Bytes::from_static(b"PAR1")
        );
        note_data_file(path, 8);
        note_data_file(path, 4);
        assert!(access().footer_get(&key).is_none());
    }

    #[tokio::test]
    async fn a_first_read_of_data_goes_through_the_block_cache_not_the_footer_cache() {
        let path = "s3://lake/wh/counted/data/first.parquet".to_string();
        let len = 3 * crate::io_cache::DATA_BLOCK_BYTES;
        crate::io_cache::note_data_file(&path, len);
        let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
        let total = Arc::new(AtomicU64::new(0));
        let footer_access = crate::io_cache::FooterAccess::new(
            crate::io_cache::scope(&StorageConfig::new()),
            &path,
            Some(len),
        );
        let open = || CountedRead {
            footer_access,
            partition: Some(DirectRead {
                bytes: total.clone(),
                file_size: len,
                footer_access,
            }),
            inner: Box::new(Recorded {
                len,
                reads: reads.clone(),
            }),
            scope: crate::io_cache::scope(&StorageConfig::new()),
            path: path.clone(),
            first: AtomicBool::new(true),
            blocks: Some((Arc::from(format!("store\n{path}").as_str()), len)),
        };
        // The decoded footer is cached, so the first read is data.
        open().read(10..20).await.unwrap();
        assert_eq!(
            total.load(Ordering::Relaxed),
            crate::io_cache::DATA_BLOCK_BYTES
        );
        open().read(10..20).await.unwrap();
        assert_eq!(
            total.load(Ordering::Relaxed),
            crate::io_cache::DATA_BLOCK_BYTES
        );
        assert_eq!(
            reads.lock().unwrap().clone(),
            vec![0..crate::io_cache::DATA_BLOCK_BYTES],
            "one block fetched, then served from the block cache"
        );
        // A first read that reaches the end is the footer probe.
        open().read(len - 8..len).await.unwrap();
        open().read(len - 8..len).await.unwrap();
        assert_eq!(
            reads.lock().unwrap().len(),
            2,
            "the footer cache served the second"
        );
    }
}
