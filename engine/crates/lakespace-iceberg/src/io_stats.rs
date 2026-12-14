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
}

impl Counter {
    pub const ALL: [Counter; 10] = [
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
        Ok(Arc::new_cyclic(|me| CountedStorage {
            inner,
            me: me.clone(),
        }))
    }
}

/// A built storage that counts its reads. It holds live configuration and is
/// never serialized (its factory is).
struct CountedStorage {
    inner: Arc<dyn Storage>,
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
        count_whole_read(kind);
        let bytes = self.inner.read(path).await?;
        if kind == FileKind::Parquet {
            add(Counter::ParquetOpens, 1);
            add(Counter::ParquetReads, 1);
            add(Counter::ParquetBytes, bytes.len() as u64);
        }
        Ok(bytes)
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        let kind = classify(path);
        let inner = self.inner.reader(path).await?;
        if kind != FileKind::Parquet {
            count_whole_read(kind);
            return Ok(inner);
        }
        add(Counter::ParquetOpens, 1);
        Ok(Box::new(CountedRead {
            inner,
            first: AtomicBool::new(true),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        self.inner.write(path, bs).await
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        self.inner.writer(path).await
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete(path).await
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        self.inner.delete_prefix(path).await
    }

    async fn delete_stream(&self, paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        self.inner.delete_stream(paths).await
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Ok(InputFile::new(self.this()?, path.to_string()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Ok(OutputFile::new(self.this()?, path.to_string()))
    }
}

/// A Parquet file opened for range reads.
struct CountedRead {
    inner: Box<dyn FileRead>,
    first: AtomicBool,
}

#[async_trait]
impl FileRead for CountedRead {
    async fn read(&self, range: std::ops::Range<u64>) -> iceberg::Result<Bytes> {
        let bytes = self.inner.read(range).await?;
        let n = bytes.len() as u64;
        add(Counter::ParquetReads, 1);
        add(Counter::ParquetBytes, n);
        if self.first.swap(false, Ordering::Relaxed) {
            add(Counter::FooterReads, 1);
            add(Counter::FooterBytes, n);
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
}
